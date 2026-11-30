# frozen_string_literal: true

require 'spec_helper'

RSpec.describe Shikibu::Cron::Expression do
  def utc(year, month, day, hour, minute, sec = 0)
    Time.utc(year, month, day, hour, minute, sec)
  end

  def expect_next(spec, start, want, zone = 'UTC')
    expression = described_class.parse(spec)
    tz = zone.is_a?(String) ? TZInfo::Timezone.get(zone) : zone
    expect(expression.next_after(start, tz)).to eq(want)
  end

  describe '.parse' do
    it 'rejects malformed and unsupported syntax with the field and item in the error' do
      cases = [
        ['* * * *', 'fields', '* * * *'],
        ['0 * * * * *', 'fields', '0 * * * * *'],
        ['0 0,,3 * * *', 'hour', '0,,3'],
        ['60 * * * *', 'minute', '60'],
        ['0 0 1 13 *', 'month', '13'],
        ['0 0 1 FOO *', 'month', 'FOO'],
        ['0 10-2 * * *', 'hour', '10-2'],
        ['*/0 * * * *', 'minute', '*/0'],
        ['*/x * * * *', 'minute', '*/x'],
        ['0 0 L * *', 'day of month', 'L'],
        ['0 0 15W * *', 'day of month', '15W'],
        ['0 0 * * 5#3', 'day of week', '5#3'],
        ['0 0 ? * *', 'day of month', '?'],
        ['H 0 * * *', 'minute', 'H'],
        ['@reboot', 'descriptor', '@reboot'],
        ['@every', 'descriptor', '@every'],
        ['@sometimes', 'descriptor', '@sometimes'],
        ['0 0 30 2 *', 'day of month', '30'],
        ['0 0 31 4,6 *', 'day of month', '31'],
        ["* * *\n* *", 'fields', '* * *\\n* *']
      ]
      cases.each do |spec, field, bad|
        expect { described_class.parse(spec) }.to raise_error(Shikibu::InvalidArgumentError) do |error|
          expect(error.message).to include(field).and include(bad)
        end
      end
    end

    it 'preserves the trimmed original text and accepts case-insensitive descriptors' do
      fields = "  0,30   */6\t1-15/7 JAN,JUL *  "
      expect(described_class.parse(fields).to_s).to eq(fields.strip)
      expect(described_class.parse("  @DaIlY\t").to_s).to eq('@DaIlY')
    end
  end

  describe '#next_after in UTC' do
    cases = [
      ['every minute', '* * * * *', [2026, 1, 15, 10, 30, 45], [2026, 1, 15, 10, 31, 0]],
      ['hourly descriptor', '@hourly', [2026, 1, 15, 10, 30, 0], [2026, 1, 15, 11, 0, 0]],
      ['daily at three', '0 3 * * *', [2026, 1, 15, 2, 59, 59], [2026, 1, 15, 3, 0, 0]],
      ['strictly after exact fire time', '0 3 * * *', [2026, 1, 15, 3, 0, 0], [2026, 1, 16, 3, 0, 0]],
      ['workday steps same day', '*/15 9-17 * * MON-FRI', [2026, 1, 16, 17, 44, 0], [2026, 1, 16, 17, 45, 0]],
      ['workday steps across weekend', '*/15 9-17 * * MON-FRI', [2026, 1, 16, 17, 45, 0], [2026, 1, 19, 9, 0, 0]],
      ['lists ranges and steps', '0,30 */6 1-15/7 JAN,JUL *', [2026, 1, 8, 11, 59, 0], [2026, 1, 8, 12, 0, 0]],
      ['lists ranges and steps across months', '0,30 */6 1-15/7 JAN,JUL *', [2026, 1, 15, 18, 30, 0],
       [2026, 7, 1, 0, 0, 0]],
      ['start with step', '5/20 * * * *', [2026, 1, 15, 10, 5, 0], [2026, 1, 15, 10, 25, 0]],
      ['start with step next hour', '5/20 * * * *', [2026, 1, 15, 10, 46, 0], [2026, 1, 15, 11, 5, 0]],
      ['seven is sunday', '0 12 * * 7', [2026, 1, 18, 11, 59, 0], [2026, 1, 18, 12, 0, 0]],
      ['friday through sunday range', '0 9 * * 5-7', [2026, 1, 15, 10, 0, 0], [2026, 1, 16, 9, 0, 0]],
      ['weekday names case insensitive', '0 9 * * mon-fri', [2026, 1, 18, 10, 0, 0], [2026, 1, 19, 9, 0, 0]],
      ['month names in stepped range', '0 0 1 jan-jul/2 *', [2026, 1, 1, 0, 0, 0], [2026, 3, 1, 0, 0, 0]],
      ['dom or dow uses friday', '0 0 13 * 5', [2026, 1, 14, 0, 0, 0], [2026, 1, 16, 0, 0, 0]],
      ['dom or dow uses thirteenth', '0 0 13 * 5', [2026, 1, 12, 0, 0, 0], [2026, 1, 13, 0, 0, 0]],
      ['starred dom requires both', '0 0 */2 * 1', [2026, 1, 6, 0, 0, 0], [2026, 1, 19, 0, 0, 0]],
      ['year boundary', '0 0 1 1 *', [2026, 12, 31, 23, 59, 0], [2027, 1, 1, 0, 0, 0]],
      ['next leap day', '0 0 29 2 *', [2027, 1, 1, 0, 0, 0], [2028, 2, 29, 0, 0, 0]],
      ['leap day across non-leap century', '0 0 29 2 *', [2096, 3, 1, 0, 0, 0], [2104, 2, 29, 0, 0, 0]]
    ]
    cases.each do |name, spec, start, want|
      it name do
        expect_next(spec, utc(*start), utc(*want))
      end
    end

    it 'evaluates all descriptors' do
      [
        ['@yearly', utc(2026, 3, 5, 12, 0), utc(2027, 1, 1, 0, 0)],
        ['@annually', utc(2026, 3, 5, 12, 0), utc(2027, 1, 1, 0, 0)],
        ['@monthly', utc(2026, 3, 5, 12, 0), utc(2026, 4, 1, 0, 0)],
        ['@weekly', utc(2026, 1, 19, 12, 0), utc(2026, 1, 25, 0, 0)],
        ['@daily', utc(2026, 1, 19, 12, 0), utc(2026, 1, 20, 0, 0)],
        ['@midnight', utc(2026, 1, 19, 12, 0), utc(2026, 1, 20, 0, 0)],
        ['@hourly', utc(2026, 1, 19, 12, 30), utc(2026, 1, 19, 13, 0)]
      ].each { |spec, start, want| expect_next(spec, start, want) }
    end

    it 'saturates arbitrarily large steps' do
      expect_next('1/999999999999999999999999999999 * * * *',
                  utc(2026, 1, 15, 10, 0, 0), utc(2026, 1, 15, 10, 1, 0))
    end

    it 'has a ten-year search limit' do
      expression = described_class.parse('0 0 29 2 */7')
      expect(expression.next_after(utc(2088, 2, 29, 0, 0, 0), TZInfo::Timezone.get('UTC'))).to be_nil
    end
  end

  describe 'time zones and DST' do
    def transition(zone_name, forward)
      zone = TZInfo::Timezone.get(zone_name)
      zone.transitions_up_to(Time.utc(2027, 1, 1), Time.utc(2026, 1, 1)).each do |tr|
        before = tr.previous_offset.utc_total_offset
        after = tr.offset.utc_total_offset
        return [Time.at(tr.at.to_i).utc, before, after] if forward ? after > before : after < before
      end
      raise "no transition for #{zone_name}"
    end

    def local_clock(zone, year, month, day, hour, minute)
      zone.local_time(year, month, day, hour, minute).utc
    end

    it 'implements the New York skipped and repeated minute rules' do
      zone = TZInfo::Timezone.get('America/New_York')
      spring, = transition('America/New_York', true)
      fall, = transition('America/New_York', false)
      expect_next('30 2 * * *', spring - (2 * 3600), spring, zone)
      local = zone.utc_to_local(spring)
      expect_next('30 2 * * *', spring, local_clock(zone, local.year, local.month, local.day + 1, 2, 30), zone)
      # Only the instant matters; the offset attached to the start time does not.
      expect_next('30 2 * * *', (spring - 60).getlocal('+09:00'), spring, zone)
      expect_next('0 * * * *', spring - 60, spring, zone)
      expect_next('0 * * * *', spring, spring + 3600, zone)

      first_half_one = fall - (30 * 60)
      expect_next('30 1 * * *', fall - (2 * 3600), first_half_one, zone)
      local = zone.utc_to_local(first_half_one)
      next_day = local_clock(zone, local.year, local.month, local.day + 1, 1, 30)
      expect_next('30 1 * * *', first_half_one, next_day, zone)
      expect_next('30 1 * * *', first_half_one + 60, next_day, zone)
      expect_next('0 * * * *', fall - (90 * 60), fall - 3600, zone)
      expect_next('0 * * * *', fall - 3600, fall + 3600, zone)
    end

    it 'implements the London transition rules' do
      zone = TZInfo::Timezone.get('Europe/London')
      spring, = transition('Europe/London', true)
      fall, = transition('Europe/London', false)
      expect_next('30 1 * * *', spring - (90 * 60), spring, zone)
      local = zone.utc_to_local(spring)
      expect_next('30 1 * * *', spring, local_clock(zone, local.year, local.month, local.day + 1, 1, 30), zone)
      expect_next('0 * * * *', spring - 60, spring, zone)
      expect_next('0 * * * *', spring, spring + 3600, zone)
      first_half_one = fall - (30 * 60)
      expect_next('30 1 * * *', fall - (90 * 60), first_half_one, zone)
      local = zone.utc_to_local(first_half_one)
      expect_next('30 1 * * *', first_half_one, local_clock(zone, local.year, local.month, local.day + 1, 1, 30), zone)
      expect_next('0 * * * *', fall - (90 * 60), fall - 3600, zone)
      expect_next('0 * * * *', fall - 3600, fall + 3600, zone)
      spring_day = zone.utc_to_local(spring)
      noon = local_clock(zone, spring_day.year, spring_day.month, spring_day.day, 12, 0)
      expect_next('0 12 * * *', spring + (2 * 3600), noon, zone)
    end

    it 'implements the half-hour Lord Howe transition rules' do
      zone = TZInfo::Timezone.get('Australia/Lord_Howe')
      spring, = transition('Australia/Lord_Howe', true)
      fall, = transition('Australia/Lord_Howe', false)
      expect_next('15 2 * * *', spring - (90 * 60), spring, zone)
      local = zone.utc_to_local(spring)
      expect_next('15 2 * * *', spring, local_clock(zone, local.year, local.month, local.day + 1, 2, 15), zone)
      expect_next('30 2 * * *', spring - 60, spring, zone)
      expect_next('30 2 * * *', spring, spring + (24 * 3600), zone)
      expect_next('45 1 * * *', fall - 3600, fall - (15 * 60), zone)
      first_quarter_two = fall - (15 * 60)
      local = zone.utc_to_local(first_quarter_two)
      expect_next('45 1 * * *', first_quarter_two, local_clock(zone, local.year, local.month, local.day + 1, 1, 45),
                  zone)
      expect_next('30 2 * * *', fall - 3600, fall + 3600, zone)
    end

    it 'evaluates wall-clock time in Tokyo and UTC' do
      tokyo = TZInfo::Timezone.get('Asia/Tokyo')
      expect_next('0 9 * * *', utc(2026, 1, 14, 23, 30), utc(2026, 1, 15, 0, 0), tokyo)
      expect_next('30 23 * * *', utc(2026, 1, 15, 14, 0), utc(2026, 1, 15, 14, 30), tokyo)
      expect_next('*/20 1-5 * * *', utc(2026, 1, 15, 19, 50), utc(2026, 1, 15, 20, 0), tokyo)
      expect_next('15 4 * * *', utc(2026, 1, 15, 4, 0), utc(2026, 1, 15, 4, 15))
      expect_next('0 0 1 * *', utc(2026, 1, 15, 4, 0), utc(2026, 2, 1, 0, 0))
    end
  end

  # Ports of romancy's property tests. Go's math/rand source is replaced by a
  # seeded Ruby Random; the oracle, not the generated sequence, defines truth.
  describe 'property tests' do
    def truncate_minute(time)
      Time.at((time.to_i / 60) * 60).utc
    end

    def wall_minute_key(local)
      Time.utc(local.year, local.month, local.day, local.hour, local.min, 0)
    end

    def make_field(text, values)
      { text: text, values: values, star: text.start_with?('*') }
    end

    def all_values(min, max)
      (min..max).to_set
    end

    def stepped_values(first, last, step)
      first.step(last, step).to_set
    end

    def list_field(values)
      make_field(values.join(','), values.to_set)
    end

    def random_minute_field(rng)
      case rng.rand(6)
      when 0
        make_field('*', all_values(0, 59))
      when 1
        steps = [2, 3, 5, 10, 15, 20]
        step = steps[rng.rand(steps.length)]
        make_field("*/#{step}", stepped_values(0, 59, step))
      when 2
        count = 1 + rng.rand(5)
        values = []
        seen = {}
        while values.length < count
          value = rng.rand(60)
          next if seen[value]

          seen[value] = true
          values << value
        end
        list_field(values)
      when 3
        lo = rng.rand(45)
        hi = lo + 5 + rng.rand(14)
        hi = 59 if hi > 59
        make_field("#{lo}-#{hi}", stepped_values(lo, hi, 1))
      when 4
        lo = rng.rand(30)
        hi = 35 + rng.rand(25)
        step = 2 + rng.rand(8)
        make_field("#{lo}-#{hi}/#{step}", stepped_values(lo, hi, step))
      else
        first = rng.rand(20)
        step = 5 + rng.rand(20)
        make_field("#{first}/#{step}", stepped_values(first, 59, step))
      end
    end

    def random_hour_field(rng)
      case rng.rand(6)
      when 0, 1
        make_field('*', all_values(0, 23))
      when 2
        steps = [2, 3, 4, 6, 8]
        step = steps[rng.rand(steps.length)]
        make_field("*/#{step}", stepped_values(0, 23, step))
      when 3
        count = 2 + rng.rand(5)
        values = []
        seen = {}
        while values.length < count
          value = rng.rand(24)
          next if seen[value]

          seen[value] = true
          values << value
        end
        list_field(values)
      when 4
        lo = rng.rand(15)
        hi = lo + 4 + rng.rand(8)
        hi = 23 if hi > 23
        make_field("#{lo}-#{hi}", stepped_values(lo, hi, 1))
      else
        lo = rng.rand(8)
        hi = 12 + rng.rand(12)
        step = 2 + rng.rand(5)
        make_field("#{lo}-#{hi}/#{step}", stepped_values(lo, hi, step))
      end
    end

    def random_month_field(rng, month)
      return make_field('*', all_values(1, 12)) if rng.rand(10) < 7
      return make_field(month.to_s, [month].to_set) if rng.rand(2).zero?

      list_field([month, (month % 12) + 1])
    end

    def random_day_fields(rng, start, zone)
      local = zone.utc_to_local(start)
      days = []
      weekdays = []
      seen_day = {}
      seen_weekday = {}
      3.times do |i|
        # Go normalizes the overflowing day+i into the next month; adding whole UTC days is the same instant.
        date = Time.utc(local.year, local.month, local.day, 0, 0, 0) + (i * 86_400)
        unless seen_day[date.day]
          seen_day[date.day] = true
          days << date.day
        end
        weekday = date.wday
        unless seen_weekday[weekday]
          seen_weekday[weekday] = true
          weekdays << weekday
        end
      end

      all_dom = make_field('*', all_values(1, 31))
      all_dow = make_field('*', all_values(0, 6))
      dom_list = list_field(days)
      dow_list = list_field(weekdays)

      case rng.rand(7)
      when 0, 1, 2
        [all_dom, all_dow]
      when 3
        [dom_list, all_dow]
      when 4
        if rng.rand(2).zero?
          [all_dom, make_field('*/2', stepped_values(0, 6, 2))]
        else
          [all_dom, dow_list]
        end
      when 5
        # Both fields are restrictive, and the starred day-of-week field
        # makes the day rule an intersection rather than a union.
        [dom_list, make_field('*/2', stepped_values(0, 6, 2))]
      else
        [dom_list, dow_list]
      end
    end

    def generate_expression(rng, start, zone)
      minute = random_minute_field(rng)
      hour = random_hour_field(rng)
      month = random_month_field(rng, zone.utc_to_local(start).month)
      dom, dow = random_day_fields(rng, start, zone)
      spec = [minute[:text], hour[:text], dom[:text], month[:text], dow[:text]].join(' ')
      { spec: spec, minute: minute, hour: hour, dom: dom, month: month, dow: dow }
    end

    def oracle_matches(expr, wall)
      return false unless expr[:minute][:values].include?(wall.min)
      return false unless expr[:hour][:values].include?(wall.hour)
      return false unless expr[:month][:values].include?(wall.month)

      dom_match = expr[:dom][:values].include?(wall.day)
      dow_match = expr[:dow][:values].include?(wall.wday)
      return dom_match && dow_match if expr[:dom][:star] || expr[:dow][:star]

      dom_match || dow_match
    end

    # The ordered (wall minute, instant) candidates of the oracle's minute
    # walk: the first instant at which each civil minute appears, plus every
    # civil minute a forward jump skips, assigned to the first instant after
    # the jump, in scan order. Depends only on the start and the zone, so the
    # four expressions of one start share one walk.
    def oracle_candidates(start, zone, horizon)
      scan = truncate_minute(start - (49 * 3600))
      finish = start + horizon
      first_seen = {}
      candidates = []
      previous = nil
      at = scan
      while at <= finish
        key = wall_minute_key(zone.utc_to_local(at))
        if previous
          diff = ((key - previous) / 60).to_i
          if diff > 1
            (1...diff).each do |skipped|
              candidates << [previous + (skipped * 60), at]
            end
          end
        end
        unless first_seen.key?(key)
          first_seen[key] = at
          candidates << [key, at]
        end
        previous = key
        at += 60
      end
      candidates
    end

    def oracle_centers(zone)
      transitions = zone.transitions_up_to(Time.utc(2027, 1, 1), Time.utc(2026, 1, 1))
      centers = transitions.first(20).map { |tr| Time.at(tr.at.to_i).utc }
      centers.empty? ? [Time.utc(2026, 3, 8, 7, 0, 0)] : centers
    end

    %w[America/New_York Europe/London Australia/Lord_Howe Asia/Tokyo UTC].each do |zone_name|
      it "matches the minute-walk oracle in #{zone_name}" do
        rng = Random.new(20_260_206)
        zone = TZInfo::Timezone.get(zone_name)
        oracle_centers(zone).each do |center|
          starts = [
            center - (36 * 3600),
            center - (2 * 3600),
            center - 60,
            center + 60,
            center + (90 * 60)
          ]
          starts.each do |start|
            candidates = oracle_candidates(start, zone, 14 * 24 * 3600)
            4.times do
              generated = generate_expression(rng, start, zone)
              expression = described_class.parse(generated[:spec])
              want = nil
              candidates.each do |wall_key, instant|
                if instant > start && oracle_matches(generated, wall_key)
                  want = instant
                  break
                end
              end
              raise "oracle found no fire time within two weeks for #{generated[:spec]} from #{start}" if want.nil?

              got = expression.next_after(start, zone)
              message = "next_after(#{start.utc}, #{zone_name}) for #{generated[:spec]} = #{got}, wants #{want}"
              expect(got).to eq(want), message
            end
          end
        end
      end

      it "maps wall minutes to monotonic instants in #{zone_name}" do
        zone = TZInfo::Timezone.get(zone_name)
        oracle_centers(zone).each do |center|
          scan_start = truncate_minute(center - (6 * 3600))
          scan_end = center + (6 * 3600)
          first_seen = {}
          missing = {}
          previous = nil
          at = scan_start
          while at <= scan_end
            key = wall_minute_key(zone.utc_to_local(at))
            if previous
              diff = ((key - previous) / 60).to_i
              if diff > 1
                (1...diff).each do |skipped|
                  missing[previous + (skipped * 60)] = at
                end
              end
            end
            first_seen[key] = at unless first_seen.key?(key)
            previous = key
            at += 60
          end

          start_key = wall_minute_key(zone.utc_to_local(scan_start))
          end_key = wall_minute_key(zone.utc_to_local(scan_end))
          last = nil
          wall = start_key
          while wall <= end_key
            instant = first_seen[wall] || missing[wall]
            raise "no instant observed or inferred for wall minute #{wall}" if instant.nil?
            raise "wall minute #{wall} maps to #{instant}, before previous instant #{last}" if last && instant < last

            last = instant
            wall += 60
          end
        end
      end
    end
  end
end
