# frozen_string_literal: true

require 'tzinfo'

module Shikibu
  # A schedule definition. Times are seconds for every, offset and
  # catchup_window; cron is a five-field Vixie expression or a descriptor.
  class Schedule
    attr_reader :id, :workflow, :framework, :input, :cron, :time_zone, :every, :offset,
                :overlap, :catchup_window, :paused, :note

    def initialize(id:, workflow:, framework: 'ruby', input: nil, cron: nil, time_zone: '',
                   every: nil, offset: 0, overlap: 'skip', catchup_window: 0, paused: false, note: '')
      @id = id
      @workflow = workflow
      @framework = framework
      @input = input
      @cron = cron
      @time_zone = time_zone
      @every = every
      @offset = offset
      @overlap = overlap
      @catchup_window = catchup_window
      @paused = paused
      @note = note
    end

    def to_h
      {
        id: id, workflow: workflow, framework: framework, input: input,
        cron: cron, time_zone: time_zone, every: every, offset: offset,
        overlap: overlap, catchup_window: catchup_window, paused: paused, note: note
      }
    end
  end

  # A run a schedule started.
  ScheduleRun = Struct.new(:instance_id, :fire_time, :started_at, :triggered, keyword_init: true) do
    def to_h
      {
        instance_id: instance_id, fire_time: fire_time, started_at: started_at, triggered: triggered
      }
    end
  end

  # A schedule's definition and durable state.
  ScheduleDescription = Struct.new(:schedule, :instance_id, :created_at, :updated_at, :next_fires,
                                   :running, :recent, :skipped, :missed, keyword_init: true) do
    def to_h
      {
        schedule: schedule.to_h, instance_id: instance_id, created_at: created_at, updated_at: updated_at,
        next_fires: next_fires, running: running, recent: recent.map(&:to_h), skipped: skipped, missed: missed
      }
    end
  end

  # Cron/interval schedules as instances of the built-in workflow
  # shikibu.schedule. The workflow state is its input and every change recurs.
  # rubocop:disable Metrics/ModuleLength, Naming/MethodParameterName
  module Schedules
    WORKFLOW_NAME = 'shikibu.schedule'
    CHANNEL = 'shikibu.schedule'
    FRAMEWORKS = %w[go python ruby].freeze
    OVERLAPS = %w[skip buffer_one allow_all cancel_other].freeze
    CANCEL_INITIAL_BACKOFF = 1.0
    CANCEL_MAX_BACKOFF = 30.0
    BUFFERED_DOWN_RECHECK = 30.0

    module_function

    def actor_name(id)
      "#{WORKFLOW_NAME}:#{id}"
    end

    def workflow_instance_id(id)
      "#{WORKFLOW_NAME}:#{id}:#{SecureRandom.uuid}"
    end

    # rubocop:disable Metrics
    def validate(schedule)
      invalid = ->(message) { raise InvalidArgumentError, message }
      invalid.call('empty schedule ID') if schedule.id.to_s.empty?
      invalid.call("schedule ID is #{schedule.id.bytesize} bytes, at most 200") if schedule.id.bytesize > 200
      invalid.call('empty workflow') if schedule.workflow.to_s.empty?
      invalid.call("unknown framework #{schedule.framework.inspect}") unless FRAMEWORKS.include?(schedule.framework)
      invalid.call("unknown overlap policy #{schedule.overlap.inspect}") unless OVERLAPS.include?(schedule.overlap)

      has_cron = !schedule.cron.to_s.empty?
      has_every = !schedule.every.nil? && schedule.every != 0
      invalid.call('exactly one of cron and every is required') if has_cron == has_every

      if has_cron
        begin
          Cron::Expression.parse(schedule.cron)
        rescue InvalidArgumentError => e
          invalid.call("invalid cron expression: #{e.message}")
        end
        if schedule.time_zone.to_s != ''
          begin
            TZInfo::Timezone.get(schedule.time_zone)
          rescue TZInfo::InvalidTimezoneIdentifier => e
            invalid.call("invalid time zone: #{e.message}")
          end
        end
        invalid.call('offset requires every, not cron') if schedule.offset.to_f != 0.0
      else
        invalid.call('time zone requires cron, not every') if schedule.time_zone.to_s != ''
        invalid.call("every is #{schedule.every}, at least 1s") if schedule.every.to_f < 1.0
        if schedule.offset.to_f.negative? || schedule.offset.to_f >= schedule.every.to_f
          invalid.call("offset #{schedule.offset} is outside [0, #{schedule.every})")
        end
      end
      invalid_catchup = schedule.catchup_window.to_f.negative? ||
                        (schedule.catchup_window.to_f != 0.0 && schedule.catchup_window.to_f < 10.0)
      invalid.call("catch-up window is #{schedule.catchup_window}, zero or at least 10s") if invalid_catchup

      invalid.call('input does not serialize: input is not JSON data') unless json_value?(schedule.input)
      begin
        JSON.generate(schedule.input) unless schedule.input.nil?
      rescue JSON::GeneratorError, TypeError, JSON::NestingError => e
        invalid.call("input does not serialize: #{e.message}")
      end

      {
        'id' => schedule.id,
        'workflow' => schedule.workflow,
        'framework' => schedule.framework,
        'input' => deep_json(schedule.input),
        'cron' => schedule.cron.to_s,
        'time_zone' => schedule.time_zone.to_s,
        'every' => schedule.every.nil? ? 0 : schedule.every.to_f,
        'offset' => schedule.offset.to_f,
        'overlap' => schedule.overlap,
        'catchup_window' => schedule.catchup_window.to_f,
        'paused' => schedule.paused ? true : false,
        'note' => schedule.note.to_s
      }
    end

    # rubocop:enable Metrics

    # JSON data consists of null, booleans, numbers, strings, arrays and
    # objects. Ruby's JSON generator happily stringifies arbitrary objects;
    # schedules reject those rather than silently changing the input's type.
    def json_value?(value)
      case value
      when nil, true, false, String, Integer, Float
        value.is_a?(Float) ? value.finite? : true
      when Array
        value.all? { |item| json_value?(item) }
      when Hash
        value.all? { |key, item| (key.is_a?(String) || key.is_a?(Symbol)) && json_value?(item) }
      else
        false
      end
    end

    def deep_json(value)
      JSON.parse(JSON.generate(value))
    end

    def normalize_state(state)
      state = deep_json(state || {})
      state['running'] ||= []
      state['recent'] ||= []
      state['skipped'] ||= 0
      state['missed'] ||= 0
      state['replies'] ||= []
      state['cancelling'] ||= {}
      state
    end

    def time_to_json(time)
      time.utc.iso8601(9)
    end

    def parse_time(value)
      return value if value.is_a?(Time)
      return nil if value.nil? || value.to_s.empty?

      Time.iso8601(value.to_s).utc
    end

    def rfc3339_nano(time)
      utc = time.utc
      base = utc.strftime('%Y-%m-%dT%H:%M:%S')
      fraction = utc.nsec.to_s.rjust(9, '0').sub(/0+\z/, '')
      fraction.empty? ? "#{base}Z" : "#{base}.#{fraction}Z"
    end

    def run_instance_id(schedule_id, fire_time)
      "#{schedule_id}-#{rfc3339_nano(fire_time)}"
    end

    def nanoseconds(time)
      (time.to_i * 1_000_000_000) + time.nsec
    end

    def time_from_nanoseconds(ns)
      Time.at(ns / 1_000_000_000, ns % 1_000_000_000, :nanosecond).utc
    end

    def seconds_to_nanoseconds(seconds)
      (seconds.to_r * 1_000_000_000).round
    end

    def floor_div_positive(a, b)
      # Ruby Integer#/ already floors, so no truncation adjustment.
      a / b
    end

    # The first fire time strictly after time, or nil.
    def first_fire_after(definition, time)
      time = time.utc
      if definition['cron'].to_s == ''
        every = seconds_to_nanoseconds(definition['every'])
        return nil if every <= 0

        base = seconds_to_nanoseconds(definition['offset'])
        diff = nanoseconds(time) - base
        q = floor_div_positive(diff, every)
        time_from_nanoseconds(base + ((q + 1) * every))
      else
        expression = Cron::Expression.parse(definition['cron'])
        zone_name = definition['time_zone'].to_s
        zone = zone_name.empty? ? TZInfo::Timezone.get('UTC') : TZInfo::Timezone.get(zone_name)
        expression.next_after(time, zone)&.utc
      end
    end

    # [latest fire time, number due] strictly after last_fire and at or before now.
    def due_fire_times(definition, last_fire, now)
      if definition['cron'].to_s.empty?
        first = first_fire_after(definition, last_fire)
        return [nil, 0] if first.nil? || first > now

        every = seconds_to_nanoseconds(definition['every'])
        base = seconds_to_nanoseconds(definition['offset'])
        first_index = floor_div_positive(nanoseconds(first) - base, every)
        last_index = floor_div_positive(nanoseconds(now) - base, every)
        return [time_from_nanoseconds(base + (last_index * every)), last_index - first_index + 1]
      end

      latest = nil
      count = 0
      cursor = last_fire
      loop do
        fire = first_fire_after(definition, cursor)
        break if fire.nil? || fire > now

        latest = fire
        count += 1
        cursor = fire
      end
      [latest, count]
    end

    def policy_buffers_fire?(policy)
      %w[buffer_one cancel_other].include?(policy)
    end

    def request_cancellation(state, id, now)
      state['cancelling'] ||= {}
      state['cancelling'][id] ||= {
        'next_retry' => time_to_json(now),
        'backoff' => CANCEL_INITIAL_BACKOFF
      }
    end

    def request_cancellation_for_running(state, now)
      state['running'].each { |id| request_cancellation(state, id, now) }
    end

    def remove_running(state, id)
      index = state['running'].index(id)
      return false unless index

      state['running'].delete_at(index)
      state['cancelling']&.delete(id)
      true
    end

    # Pure due-fire planning, a direct port of romancy's
    # planScheduleDueForTimes. state and times use Time objects here; the
    # returned hash is independent of the input state.
    # rubocop:disable Metrics
    def plan_due_for_times(state, now, latest_fire, due_count)
      state = Marshal.load(Marshal.dump(state))
      plan = {
        state: state,
        start_fire: nil,
        start: false,
        changed: false
      }
      definition = state['definition']
      return plan if definition['paused']

      running = !state['running'].empty?
      buffered = parse_time(state['buffered_fire'])
      if definition['overlap'] == 'cancel_other' && buffered && !running && due_count.positive? &&
         (definition['catchup_window'].to_f.zero? || now - latest_fire <= definition['catchup_window'].to_f)
        plan[:state]['buffered_fire'] = nil
        plan[:state]['skipped'] += 1
        buffered = nil
      end
      if buffered && !running
        plan[:start_fire] = buffered
        plan[:start] = true
        plan[:state]['buffered_fire'] = nil
        plan[:changed] = true
        running = true
      end
      return plan if due_count.zero?

      plan[:changed] = true
      plan[:state]['last_fire'] = time_to_json(now)
      plan[:state]['missed'] += due_count - 1
      if definition['catchup_window'].to_f != 0.0 && now - latest_fire > definition['catchup_window'].to_f
        plan[:state]['missed'] += 1
        return plan
      end

      if !running || definition['overlap'] == 'allow_all'
        unless plan[:start]
          plan[:start_fire] = latest_fire
          plan[:start] = true
        end
      elsif definition['overlap'] == 'buffer_one'
        if plan[:state]['buffered_fire'].nil?
          plan[:state]['buffered_fire'] = time_to_json(latest_fire)
        else
          plan[:state]['skipped'] += 1
        end
      elsif definition['overlap'] == 'cancel_other'
        plan[:state]['skipped'] += 1 unless plan[:state]['buffered_fire'].nil?
        plan[:state]['buffered_fire'] = time_to_json(latest_fire)
        request_cancellation_for_running(plan[:state], now)
      else
        plan[:state]['skipped'] += 1
      end
      plan
    end

    # rubocop:enable Metrics

    def refresh_running(ctx, state)
      alive = ctx.step('shikibu.schedule.running') do
        state['running'].select do |id|
          instance = ctx.storage.get_instance(id)
          instance && !Status::TERMINAL.include?(instance[:status])
        end
      end
      alive = deep_json(alive)
      changed = alive.length != state['running'].length
      if changed
        live = alive.to_h { |id| [id, true] }
        state['cancelling'].each_key { |id| state['cancelling'].delete(id) unless live[id] }
      end
      state['running'] = alive
      changed
    end

    def apply_due(ctx, state, now, workflow)
      return [state, false] if state['definition']['paused']

      last_fire = parse_time(state['last_fire']) || now
      latest, count = due_fire_times(state['definition'], last_fire, now)
      running_changed = false
      if !state['running'].empty? && (state['buffered_fire'] || count.positive? || !state['cancelling'].empty?)
        running_changed = refresh_running(ctx, state)
      end

      plan = plan_due_for_times(state, now, latest, count)
      new_state = normalize_state(plan[:state])
      start_schedule_run(ctx, new_state, plan[:start_fire], false) if plan[:start]
      cancel_changed = apply_due_cancellations(ctx, new_state, now, workflow)
      [new_state, plan[:changed] || running_changed || cancel_changed]
    end

    def start_schedule_run(ctx, state, fire_time, triggered)
      definition = state['definition']
      run = nil
      begin
        run = ctx.step('shikibu.schedule.start_run') do
          framework = definition['framework']
          input = definition['input']
          if framework == 'ruby'
            input = {} if input.nil?
            source_hash = Supervisor.child_source_hash(ctx.storage, definition['workflow'], framework)
          else
            input = framework == 'go' ? nil : {} if input.nil?
            source_hash = ''
            ctx.storage.save_workflow_definition(workflow_name: definition['workflow'], source_hash: '',
                                                 source_code: '')
          end
          started_at = Time.now.utc
          instance_id = run_instance_id(definition['id'], fire_time)
          Children.create_watched_instance(
            ctx,
            {
              instance_id: instance_id,
              workflow_name: definition['workflow'],
              source_hash: source_hash,
              owner_service: 'schedule',
              input_data: input,
              status: Status::RUNNING,
              framework: framework
            },
            "#{CHANNEL}:#{ctx.instance_id}"
          )
          {
            instance_id: instance_id,
            fire_time: time_to_json(fire_time),
            started_at: time_to_json(started_at),
            triggered: triggered
          }
        end
      rescue InstanceExistsError
        state['skipped'] += 1
        return nil
      end

      run = deep_json(run)
      state['running'] << run['instance_id']
      state['recent'] << run
      state['recent'] = state['recent'].last(10)
      run
    end

    def cancel_run_effect(ctx, instance_id)
      instance = ctx.storage.get_instance(instance_id)
      return { 'outcome' => 'ended' } if instance.nil? || Status::TERMINAL.include?(instance[:status])

      app = ctx.app
      raise 'cancelling a scheduled run needs the workflow\'s app' unless app

      begin
        cancelled = app.cancel_workflow(instance_id, reason: 'schedule overlap cancel_other')
        { 'outcome' => cancelled ? 'cancelled' : 'ended' }
      rescue WorkflowNotCancellableError
        { 'outcome' => 'not_cancellable' }
      rescue WorkflowNotFoundError
        { 'outcome' => 'ended' }
      rescue StandardError => e
        after = begin
          ctx.storage.get_instance(instance_id)
        rescue StandardError
          nil
        end
        return { 'outcome' => 'ended' } if after.nil? || Status::TERMINAL.include?(after[:status])

        { 'outcome' => 'retry', 'error' => e.message }
      end
    end

    def apply_due_cancellations(_ctx, state, now, workflow)
      return false if state['cancelling'].empty?

      running = state['running'].to_h { |id| [id, true] }
      changed = false
      state['cancelling'].keys.sort.each do |id|
        cancellation = state['cancelling'][id]
        unless running[id]
          state['cancelling'].delete(id)
          changed = true
          next
        end
        next if parse_time(cancellation['next_retry']) > now

        result = workflow.workflow_activity_cancel_run(id)
        result = deep_json(result)
        case result['outcome']
        when 'cancelled', 'ended', 'not_cancellable'
          state['cancelling'].delete(id)
        when 'retry'
          delay = cancellation['backoff'].to_f
          delay = CANCEL_INITIAL_BACKOFF if delay < CANCEL_INITIAL_BACKOFF
          cancellation['next_retry'] = time_to_json(now + delay)
          cancellation['backoff'] = [delay * 2, CANCEL_MAX_BACKOFF].min
          state['cancelling'][id] = cancellation
        else
          raise InvalidArgumentError, "unknown schedule cancel outcome #{result['outcome'].inspect}"
        end
        changed = true
      end
      changed
    end

    def receive_timeout(state, now)
      timeout = nil
      unless state['definition']['paused']
        fire = first_fire_after(state['definition'], now)
        timeout = fire - now if fire
      end
      state['cancelling'].each_value do |cancellation|
        wait = parse_time(cancellation['next_retry']) - now
        wait = 0 if wait.negative?
        timeout = wait if timeout.nil? || wait < timeout
      end
      timeout = BUFFERED_DOWN_RECHECK if state['buffered_fire'] && (timeout.nil? || timeout > BUFFERED_DOWN_RECHECK)
      timeout
    end

    def apply_message(ctx, state, raw, now)
      wire = deep_json(raw)
      if wire.is_a?(Hash) && wire['id'].is_a?(String) && !wire['id'].empty? && wire.key?('data')
        return apply_control_request(ctx, state, wire, now)
      end

      if wire.is_a?(Hash) && wire['type'] == 'DOWN' && wire['actor'].to_s != ''
        return remove_running(state, wire['actor'])
      end

      warn "[Shikibu::Schedules] schedule #{ctx.instance_id} ignored an unknown message"
      false
    end

    def apply_control_request(ctx, state, wire, now)
      reply_channel = Requests.reply_channel(ctx.instance_id, wire['id'])
      accepted = Requests.accept(ctx, reply_channel)
      return false unless accepted

      message = wire['data']
      unless message.is_a?(Hash)
        reason = 'failed to decode schedule control'
        Requests.reject(ctx, reply_channel, wire['id'], reason)
        return false
      end

      changed, rejection = apply_control(ctx, state, deep_json(message), now)
      if rejection
        Requests.reject(ctx, reply_channel, wire['id'], rejection)
        return false
      end
      unless changed
        Requests.respond(ctx, reply_channel, wire['id'], {})
        return false
      end

      state['replies'] << {
        'reply_channel' => reply_channel,
        'request_id' => wire['id'],
        'outcome' => 'done'
      }
      true
    end

    # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity
    def apply_control(ctx, state, message, now)
      case message['type']
      when 'pause'
        note = message['note'].to_s
        return [false, nil] if state['definition']['paused'] && state['definition']['note'] == note

        state['definition']['paused'] = true
        state['definition']['note'] = note
        state['updated_at'] = time_to_json(now)
        if state['buffered_fire']
          state['buffered_fire'] = nil
          state['skipped'] += 1
          state['cancelling'] = {}
        end
        [true, nil]
      when 'resume'
        was_paused = state['definition']['paused']
        note = message['note'].to_s
        return [false, nil] if !was_paused && state['definition']['note'] == note

        state['definition']['paused'] = false
        state['definition']['note'] = note
        state['updated_at'] = time_to_json(now)
        state['last_fire'] = time_to_json(now) if was_paused
        [true, nil]
      when 'update'
        definition = message['definition']
        return [false, 'update has no definition'] unless definition.is_a?(Hash)

        if definition['id'] != state['definition']['id']
          message = "update definition ID #{definition['id'].inspect} " \
                    "does not match schedule ID #{state['definition']['id'].inspect}"
          return [false, message]
        end
        return [false, nil] if state['definition'] == definition

        state['definition'] = definition
        state['updated_at'] = time_to_json(now)
        state['last_fire'] = time_to_json(now)
        if !policy_buffers_fire?(definition['overlap']) && state['buffered_fire']
          state['buffered_fire'] = nil
          state['skipped'] += 1
        end
        state['cancelling'] = {} if definition['overlap'] != 'cancel_other'
        [true, nil]
      when 'trigger'
        start_schedule_run(ctx, state, now, true)
        [true, nil]
      else
        [false, "unknown schedule control type #{message['type'].inspect}"]
      end
    end

    # rubocop:enable Metrics/AbcSize, Metrics/CyclomaticComplexity

    def publish_pending_replies(ctx, replies)
      replies.each do |reply|
        case reply['outcome']
        when 'done'
          Requests.respond(ctx, reply['reply_channel'], reply['request_id'], {})
        when 'rejected'
          Requests.reject(ctx, reply['reply_channel'], reply['request_id'], reply['reason'].to_s)
        else
          raise InvalidArgumentError, "unknown pending schedule reply outcome #{reply['outcome'].inspect}"
        end
      end
    end

    # Built-in schedule workflow. Every application registers it; its state
    # is the durable input carried by recur.
    class Workflow < Shikibu::Workflow
      workflow_name Schedules::WORKFLOW_NAME

      def execute(**input)
        state = Schedules.normalize_state(input)
        subscribe Schedules::CHANNEL, mode: :direct
        unless state['replies'].empty?
          Schedules.publish_pending_replies(ctx, state['replies'])
          state['replies'] = []
        end

        early_wakes = 0
        loop do
          now = schedule_now
          state, changed = Schedules.apply_due(ctx, state, now, self)
          recur_state(state) if changed

          timeout = Schedules.receive_timeout(state, now)
          # Wait until the fire time itself. A relative timeout added to the
          # clock at registration lands just after a whole second, which
          # round_up_deadline would turn into a second late.
          fire_deadline = timeout ? now + timeout : nil
          message = begin
            Shikibu::Channels.receive(ctx, Schedules::CHANNEL, timeout: timeout, mode: :direct, deadline: fire_deadline)
          rescue Shikibu::MessageTimeoutError
            early_wakes += 1
            recur_state(state) if early_wakes >= 3
            next
          end

          now = schedule_now
          changed = Schedules.apply_message(ctx, state, message.data, now)
          recur_state(state) if changed
          early_wakes = 0
        end
      end

      def recur_state(state)
        recur(**state.transform_keys(&:to_sym))
      end

      def schedule_now
        recorded = ctx.step('shikibu.schedule.now') do
          Schedules.time_to_json(Time.now.utc)
        end
        Schedules.parse_time(recorded)
      end

      def workflow_activity_cancel_run(instance_id)
        activity 'shikibu.schedule.cancel_run', transactional: false do
          Schedules.cancel_run_effect(ctx, instance_id)
        end
      end
    end

    def register_workflow!(app)
      app.register(Workflow) unless app.registered_workflows.key?(WORKFLOW_NAME)
    end

    # Management API implementation

    def create(app, schedule)
      definition = validate(schedule)
      now = Time.now.utc
      state = normalize_state(
        'definition' => definition,
        'created_at' => time_to_json(now),
        'updated_at' => time_to_json(now),
        'last_fire' => time_to_json(now),
        'running' => [],
        'buffered_fire' => nil,
        'recent' => [],
        'skipped' => 0,
        'missed' => 0,
        'replies' => [],
        'cancelling' => {}
      )
      instance_id = workflow_instance_id(definition['id'])
      name = actor_name(definition['id'])
      app.storage.transaction do
        app.storage.save_workflow_definition(workflow_name: WORKFLOW_NAME, source_hash: '', source_code: '')
        app.storage.create_instance(
          instance_id: instance_id,
          workflow_name: WORKFLOW_NAME,
          source_hash: '',
          owner_service: 'schedule',
          input_data: state,
          status: Status::RUNNING,
          framework: FRAMEWORK
        )
        holder = app.storage.whereis_actor(name)
        if holder
          held = app.storage.get_instance(holder)
          raise ScheduleExistsError, definition['id'] if held && !Status::TERMINAL.include?(held[:status])

          app.storage.unregister_own_actor_name(name, holder)
        end
        app.storage.register_actor_name(name, instance_id, framework: FRAMEWORK)
      end
      app.wake_resumption
      nil
    end

    def find_instance(app, id)
      instance_id = app.storage.whereis_actor(actor_name(id))
      raise ScheduleNotFoundError, id unless instance_id

      instance = app.storage.get_instance(instance_id)
      raise ScheduleNotFoundError, id if instance.nil? || Status::TERMINAL.include?(instance[:status])

      instance
    end

    def send_control(app, id, message, timeout: nil)
      instance = find_instance(app, id)
      type = message['type'] || message[:type]
      Requests.request(app, instance[:instance_id], "schedule.#{type}", deep_json(message),
                       channel: CHANNEL, timeout: timeout)
      nil
    rescue RequestUnansweredError, WorkflowNotFoundError
      raise ScheduleNotFoundError, id
    end

    def update(app, schedule, timeout: nil)
      definition = validate(schedule)
      send_control(app, schedule.id, { 'type' => 'update', 'definition' => definition }, timeout: timeout)
    end

    def pause(app, id, note: '', timeout: nil)
      find_instance(app, id)
      send_control(app, id, { 'type' => 'pause', 'note' => note }, timeout: timeout)
    end

    def resume(app, id, note: '', timeout: nil)
      find_instance(app, id)
      send_control(app, id, { 'type' => 'resume', 'note' => note }, timeout: timeout)
    end

    def trigger(app, id, timeout: nil)
      find_instance(app, id)
      send_control(app, id, { 'type' => 'trigger' }, timeout: timeout)
    end

    def delete(app, id)
      instance = find_instance(app, id)
      deadline = Time.now + 30
      loop do
        return nil unless app.cancel_workflow(instance[:instance_id], reason: "delete schedule #{id}")

        return nil
      rescue WorkflowLockedError
        raise MessageTimeoutError.new(CHANNEL, 30) if Time.now >= deadline

        sleep 0.05
      rescue WorkflowNotFoundError
        return nil
      end
    end

    def describe(app, id)
      instance = find_instance(app, id)
      state = normalize_state(instance[:input_data])
      describe_state(instance[:instance_id], state, Time.now.utc)
    rescue JSON::ParserError, TypeError
      raise Error, "failed to read schedule #{id}"
    end

    def describe_state(instance_id, state, now)
      definition = state['definition']
      input = definition['input']
      schedule = Schedule.new(
        id: definition['id'], workflow: definition['workflow'], framework: definition['framework'],
        input: input, cron: definition['cron'].empty? ? nil : definition['cron'],
        time_zone: definition['time_zone'], every: definition['every'].zero? ? nil : definition['every'],
        offset: definition['offset'], overlap: definition['overlap'],
        catchup_window: definition['catchup_window'], paused: definition['paused'], note: definition['note']
      )
      next_fires = []
      unless definition['paused']
        cursor = now
        while next_fires.length < 5
          fire = first_fire_after(definition, cursor)
          break unless fire

          next_fires << fire
          cursor = fire
        end
      end
      ScheduleDescription.new(
        schedule: schedule,
        instance_id: instance_id,
        created_at: parse_time(state['created_at']),
        updated_at: parse_time(state['updated_at']),
        next_fires: next_fires,
        running: state['running'].dup,
        recent: state['recent'].map do |run|
          ScheduleRun.new(instance_id: run['instance_id'], fire_time: parse_time(run['fire_time']),
                          started_at: parse_time(run['started_at']), triggered: run['triggered'])
        end,
        skipped: state['skipped'].to_i,
        missed: state['missed'].to_i
      )
    end

    def list(app)
      descriptions = []
      offset = 0
      loop do
        page = app.storage.list_instances(limit: 100, offset: offset, workflow_name: WORKFLOW_NAME)
        page.each do |row|
          next if row[:workflow_name] != WORKFLOW_NAME || Status::TERMINAL.include?(row[:status])

          begin
            descriptions << describe_state(row[:instance_id], normalize_state(row[:input_data]), Time.now.utc)
          rescue StandardError
            nil
          end
        end
        break if page.length < 100

        offset += 100
      end
      descriptions.sort_by { |description| description.schedule.id }
    end
  end
  # rubocop:enable Metrics/ModuleLength, Naming/MethodParameterName
end
