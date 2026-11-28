# frozen_string_literal: true

module Shikibu
  # Erlang-style child supervision as a library workflow.
  #
  # A supervisor is an ordinary actor (workflow) that starts a fixed set of
  # child actors, watches their statuses, and restarts them according to a
  # strategy. Parity with romancy/edda supervisors — see edda/supervisor.py
  # for the full design notes. Key points:
  #
  # - Restart = new instance, deterministic generation id "{sup}:{name}:gN"
  # - Poll is authoritative (no monitor/DOWN dependency — recur deletes
  #   channel subscriptions between iterations, so sleep bounds the poll
  #   interval instead)
  # - 'recurred' counts as alive
  # - Restarting a live child cancels it conditionally (stop_child): one
  #   that ended on its own meanwhile is judged by its actual status, and
  #   one that is already winding down (compensating) is left for the next sync
  # - History stays bounded because each iteration ends in recur
  # - A child may be a workflow of another runtime (Romancy: framework 'go',
  #   Edda: framework 'python'). Each runtime runs only the instances of its
  #   own framework, so the child row carries the child's framework and an
  #   empty source hash: this process cannot know the other runtime's hash,
  #   and an empty one matches any version of it
  #
  # Usage:
  #
  #   sup = Shikibu::Supervisor.define(
  #     "pipeline-sup",
  #     strategy: Shikibu::Supervisor::ONE_FOR_ONE,
  #     max_restarts: 5,
  #     within_seconds: 60,
  #     children: [
  #       Shikibu::Supervisor::ChildSpec.new(
  #         name: "worker", workflow: "my_worker",
  #         input: { x: 1 }, restart: Shikibu::Supervisor::TRANSIENT
  #       ),
  #       # A workflow that Edda runs
  #       Shikibu::Supervisor::ChildSpec.new(
  #         name: "summarizer", workflow: "summarize", framework: "python"
  #       ),
  #     ]
  #   )
  #   instance_id = sup.start(app)
  #
  module Supervisor
    PERMANENT = 0  # always restart, even on normal completion
    TRANSIENT = 1  # restart only on abnormal termination (failed/cancelled)
    TEMPORARY = 2  # never restart

    ONE_FOR_ONE = 0   # restart only the dead child
    ONE_FOR_ALL = 1   # restart all non-terminal children
    REST_FOR_ONE = 2  # restart the dead child and all started after it

    # framework names the runtime that runs the child's workflow: 'ruby'
    # (Shikibu, the default), 'go' (Romancy) or 'python' (Edda). Without an
    # input, a Go child gets null and a Ruby or Python child an empty hash.
    ChildSpec = Struct.new(:name, :workflow, :input, :restart, :framework, keyword_init: true) do
      def initialize(name:, workflow:, input: nil, restart: TRANSIENT, framework: FRAMEWORK)
        super
      end
    end

    DEAD = %w[completed failed cancelled].freeze

    def self.needs_restart?(mode, status)
      case mode
      when PERMANENT then true
      when TRANSIENT then %w[failed cancelled].include?(status)
      else false
      end
    end

    # Step 1: classify children. Never-spawned children are spawn-pending
    # (not dead, no cascade trigger, not counted toward intensity).
    # Mutates terminal/final_status on the child hashes; returns
    # [statuses, restart_flags, dead_idx].
    def self.classify(storage, state_children)
      statuses = []
      restart = []
      dead_idx = -1
      state_children.each_with_index do |c, i|
        if c['terminal']
          statuses[i] = 'terminal'
          restart[i] = false
          next
        end
        if c['instance_id'].to_s.empty?
          statuses[i] = ''
          restart[i] = true # initial spawn
          next
        end
        inst = storage.get_instance(c['instance_id'])
        status = inst ? inst[:status].to_s : 'failed'
        statuses[i] = status
        unless DEAD.include?(status)
          restart[i] = false
          next
        end
        if needs_restart?(c['spec']['restart'], status)
          restart[i] = true
          dead_idx = i if dead_idx == -1
        else
          c['terminal'] = true
          c['final_status'] = status
          restart[i] = false
        end
      end
      [statuses, restart, dead_idx]
    end

    # Step 2: expand the restart set per strategy. A temporary sibling
    # caught in the cascade is stopped, never restarted (SEMANTICS §7; OTP
    # does the same). Returns the indexes of the children to stop.
    def self.expand_restart_set(strategy, state_children, restart, dead_idx)
      return [] if dead_idx.negative?

      cascade = case strategy
                when ONE_FOR_ALL then 0...state_children.length
                when REST_FOR_ONE then dead_idx...state_children.length
                else []
                end
      stop = []
      cascade.each do |i|
        c = state_children[i]
        next if c['terminal'] || restart[i]

        if c['spec']['restart'] == TEMPORARY
          stop << i unless c['instance_id'].to_s.empty?
        else
          restart[i] = true
        end
      end
      stop
    end

    # Step 2b: stop the cascaded temporary siblings and retire them with
    # the status they ended in.
    def self.stop_children(storage, state_children, stop)
      stop.each do |i|
        c = state_children[i]
        status, stopped = stop_child(storage, c['instance_id'])
        next unless stopped

        c['terminal'] = true
        c['final_status'] = status
      end
    end

    # Cancel a live child the supervisor replaces or stops (dropping its
    # timers/subscriptions) and answer [status, stopped]. The cancel is
    # conditional: a child no longer cancellable ended on its own between
    # the sync's read and the cancel, and its actual status, not an assumed
    # cancellation, is what its restart mode applies to. One already winding
    # down (compensating) is not stopped; the next sync sees its outcome.
    # Any other failure raises and aborts the sync.
    def self.stop_child(storage, instance_id)
      return [Status::CANCELLED, true] if storage.cancel_instance(instance_id)

      inst = storage.get_instance(instance_id)
      return [Status::FAILED, true] unless inst # row missing: treat as crashed

      status = inst[:status].to_s
      [status, DEAD.include?(status)]
    end

    # Step 3: restart flagged children — cancel if alive, spawn next
    # generation. Returns how many replacements (initial spawns excluded).
    def self.respawn(storage, sup_instance_id, state_children, statuses, restart)
      restarted = 0
      state_children.each_with_index do |c, i|
        next unless restart[i]

        initial = c['instance_id'].to_s.empty?
        if !initial && !DEAD.include?(statuses[i])
          status, stopped = stop_child(storage, c['instance_id'])
          next unless stopped

          unless needs_restart?(c['spec']['restart'], status)
            # It ended on its own before the cancel landed (a transient
            # child completing normally): its restart mode decides
            c['terminal'] = true
            c['final_status'] = status
            next
          end
        end
        gen = c['generation'].to_i + 1
        c['instance_id'] = "#{sup_instance_id}:#{c['spec']['name']}:g#{gen}"
        c['generation'] = gen
        spawn_child(storage, c, parent_instance_id: sup_instance_id)
        restarted += 1 unless initial
      end
      restarted
    end

    def self.spawn_child(storage, child, parent_instance_id: nil)
      spec = child['spec']
      # A state recorded before ChildSpec#framework existed has none
      framework = spec['framework'] || FRAMEWORK
      storage.create_instance(
        instance_id: child['instance_id'],
        workflow_name: spec['workflow'],
        source_hash: child_source_hash(storage, spec['workflow'], framework),
        owner_service: 'supervisor',
        input_data: child_input(spec, framework),
        status: 'running',
        parent_instance_id: parent_instance_id,
        framework: framework
      )
    end

    # The source hash for a spawned child's row. The row references its
    # workflow definition, so the definition row must exist.
    def self.child_source_hash(storage, workflow_name, framework)
      unless framework == FRAMEWORK
        # Another runtime runs the child: its hash is unknown here, and an
        # empty one matches any version that runtime registers.
        storage.save_workflow_definition(workflow_name: workflow_name, source_hash: '', source_code: '')
        return ''
      end

      child_class = Shikibu.workflow_registry[workflow_name]
      if child_class
        storage.save_workflow_definition(
          workflow_name: workflow_name,
          source_hash: child_class.source_hash,
          source_code: child_class.source_code
        )
        return child_class.source_hash
      end

      # Not registered in this process (another Shikibu worker runs it): use
      # its recorded definition. None means no worker ever registered it.
      definition = storage.get_current_workflow_definition(workflow_name: workflow_name)
      raise WorkflowNotRegisteredError, workflow_name unless definition

      definition[:source_hash]
    end

    # The child's input, or its runtime's empty input when it has none: nil
    # (JSON null, the zero value of the input type) for Go, {} for Ruby and
    # Python, which take the input as keyword arguments.
    def self.child_input(spec, framework)
      return spec['input'] unless spec['input'].nil?

      framework == 'go' ? nil : {}
    end

    # One authoritative pass over the children, designed to run inside a
    # single activity (atomic + cached on replay).
    def self.sync_pass(storage, sup_instance_id, state_children, strategy)
      state_children = state_children.map(&:dup)
      statuses, restart, dead_idx = classify(storage, state_children)
      stop_children(storage, state_children, expand_restart_set(strategy, state_children, restart, dead_idx))
      restarted = respawn(storage, sup_instance_id, state_children, statuses, restart)
      {
        'children' => state_children,
        'restarted_count' => restarted,
        'alive_count' => state_children.count { |c| !c['terminal'] },
        'now' => Time.now.to_f
      }
    end

    def self.define(name, strategy: ONE_FOR_ONE, max_restarts: 0, within_seconds: 60, poll_seconds: 30, children: [])
      Class.new(Shikibu::Workflow) do
        workflow_name name

        define_method(:execute) do |state: nil|
          # Resumed instances see deeply-symbolized input keys (shikibu
          # parses stored input with symbol keys); normalize to strings.
          state = JSON.parse(JSON.generate(state)) if state.is_a?(Hash)
          if state.nil? || state['children'].nil? || state['children'].empty?
            state = Shikibu::Supervisor.initial_state(children)
          end

          out = activity(:sync) do
            Shikibu::Supervisor.sync_pass(ctx.storage, ctx.instance_id, state['children'], strategy)
          end
          out = JSON.parse(JSON.generate(out)) # normalize key types across replay
          state['children'] = out['children']

          Shikibu::Supervisor.check_intensity(state, out, max_restarts, within_seconds)

          if out['alive_count'].zero?
            next {
              'children' => state['children'],
              'total_restarts' => state['restarts'].length,
              'outcome' => 'completed'
            }
          end

          sleep poll_seconds
          recur(state: state)
        end
      end.tap(&:register!)
    end

    def self.initial_state(children)
      {
        'children' => children.map do |c|
          {
            'spec' => { 'name' => c.name, 'workflow' => c.workflow,
                        'input' => c.input, 'restart' => c.restart,
                        'framework' => c.framework },
            'instance_id' => '', 'generation' => 0
          }
        end,
        'restarts' => []
      }
    end

    def self.check_intensity(state, out, max_restarts, within_seconds)
      return unless out['restarted_count'].positive?

      cutoff = out['now'] - within_seconds
      state['restarts'] = state['restarts'].select { |t| t >= cutoff }
      out['restarted_count'].times { state['restarts'] << out['now'] }
      return unless max_restarts.positive? && state['restarts'].length > max_restarts

      raise 'supervisor: restart intensity exceeded'
    end
  end
end
