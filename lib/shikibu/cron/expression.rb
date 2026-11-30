# frozen_string_literal: true

module Shikibu
  module Cron
    # A parsed Vixie-style five-field cron expression. Bitsets are Ruby
    # integers; bit i means value i is selected.
    class Expression
      DESCRIPTORS = {
        '@yearly' => '0 0 1 1 *',
        '@annually' => '0 0 1 1 *',
        '@monthly' => '0 0 1 * *',
        '@weekly' => '0 0 * * 0',
        '@daily' => '0 0 * * *',
        '@midnight' => '0 0 * * *',
        '@hourly' => '0 * * * *'
      }.freeze

      MONTH_NAMES = {
        'JAN' => 1, 'FEB' => 2, 'MAR' => 3, 'APR' => 4, 'MAY' => 5, 'JUN' => 6,
        'JUL' => 7, 'AUG' => 8, 'SEP' => 9, 'OCT' => 10, 'NOV' => 11, 'DEC' => 12
      }.freeze

      DOW_NAMES = {
        'SUN' => 0, 'MON' => 1, 'TUE' => 2, 'WED' => 3, 'THU' => 4, 'FRI' => 5, 'SAT' => 6
      }.freeze

      MAX_SEARCH_DAYS = 3700

      attr_reader :original, :dom, :months, :dow, :minute_list, :hour_list

      def self.parse(spec)
        trimmed = spec.to_s.strip
        fields = split_fields(trimmed)
        if fields.length == 1 && fields[0].start_with?('@')
          replacement = DESCRIPTORS[fields[0].downcase]
          raise InvalidArgumentError, "unknown cron descriptor #{fields[0].inspect}" unless replacement

          return parse_fields(trimmed, split_fields(replacement))
        end
        unless fields.length == 5
          raise InvalidArgumentError,
                "invalid cron expression #{trimmed.inspect}: got #{fields.length} fields, want 5 fields"
        end

        parse_fields(trimmed, fields)
      end

      def self.split_fields(text)
        text.scan(/[^ \t]+/)
      end

      def self.parse_fields(original, fields)
        minutes = parse_field('minute', fields[0], 0, 59)
        hours = parse_field('hour', fields[1], 0, 23)
        dom = parse_field('day of month', fields[2], 1, 31)
        months = parse_field('month', fields[3], 1, 12, MONTH_NAMES)
        dow = parse_field('day of week', fields[4], 0, 7, DOW_NAMES, fold_sunday: true)

        dom_star = fields[2].start_with?('*')
        dow_star = fields[4].start_with?('*')
        if dow_star && !days_can_occur?(dom, months)
          raise InvalidArgumentError,
                "invalid day of month field #{fields[2].inspect}: " \
                'no selected day of month occurs in the selected months'
        end

        new(original, dom, months, dow, bit_list(minutes, 0, 59), bit_list(hours, 0, 23), dom_star, dow_star)
      end

      def self.parse_field(name, text, min_value, max_value, names = nil, fold_sunday: false)
        bits = 0
        text.split(',', -1).each do |item|
          raise InvalidArgumentError, "invalid #{name} field #{text.inspect}: empty item" if item.empty?

          bits |= parse_item(name, text, item, min_value, max_value, names, fold_sunday: fold_sunday)
        end
        bits
      end

      def self.parse_item(field_name, field_text, item, min_value, max_value, names, fold_sunday: false)
        base = item
        step = 1
        if item.include?('/')
          parts = item.split('/', -1)
          raise item_error(field_name, field_text, item, 'invalid step syntax') unless parts.length == 2

          base = parts[0]
          unless digits?(parts[1])
            raise item_error(field_name, field_text, item, "step #{parts[1].inspect} is not a number")
          end

          step = parse_saturated_decimal(parts[1], max_value - min_value + 1)
          raise item_error(field_name, field_text, item, 'step must be at least 1') if step.zero?
        end
        raise item_error(field_name, field_text, item, 'missing range') if base.empty?

        lo = nil
        hi = nil
        if base == '*'
          lo = min_value
          hi = max_value
        elsif base.include?('-')
          parts = base.split('-', -1)
          raise item_error(field_name, field_text, item, 'invalid range syntax') unless parts.length == 2

          lo = parse_endpoint(field_name, field_text, item, parts[0], min_value, max_value, names)
          hi = parse_endpoint(field_name, field_text, item, parts[1], min_value, max_value, names)
          raise item_error(field_name, field_text, item, "range start #{lo} is greater than range end #{hi}") if lo > hi
        else
          lo = parse_endpoint(field_name, field_text, item, base, min_value, max_value, names)
          hi = item.include?('/') ? max_value : lo
        end

        bits = 0
        value = lo
        loop do
          bit = fold_sunday && value == 7 ? 0 : value
          bits |= 1 << bit
          break if step > hi - value

          value += step
        end
        bits
      end

      def self.parse_endpoint(field_name, field_text, item, text, min_value, max_value, names)
        raise item_error(field_name, field_text, item, 'empty range endpoint') if text.empty?

        return names[text.upcase] if names&.key?(text.upcase)

        unless digits?(text)
          raise item_error(field_name, field_text, item, "unknown name #{text.inspect}") if letters?(text) && names

          raise item_error(field_name, field_text, item, "invalid value #{text.inspect}")
        end

        value = text.to_i
        if value < min_value || value > max_value
          raise item_error(field_name, field_text, item, "value #{value} is outside #{min_value}-#{max_value}")
        end

        value
      end

      def self.parse_saturated_decimal(text, limit)
        value = 0
        text.each_char do |char|
          digit = char.ord - '0'.ord
          return limit if value > limit / 10 || (value == limit / 10 && digit > limit % 10)

          value = (value * 10) + digit
        end
        value
      end

      def self.item_error(field_name, field_text, item, message)
        InvalidArgumentError.new("invalid #{field_name} field #{field_text.inspect}: item #{item.inspect}: #{message}")
      end

      def self.digits?(text)
        !text.empty? && text.match?(/\A\d+\z/)
      end

      def self.letters?(text)
        !text.empty? && text.match?(/\A[A-Za-z]+\z/)
      end

      def self.bit_list(bits, min_value, max_value)
        (min_value..max_value).select { |value| bits.anybits?(1 << value) }
      end

      def self.days_can_occur?(dom, months)
        (1..12).any? do |month|
          next false if months.nobits?(1 << month)

          max_day = case month
                    when 2 then 29
                    when 4, 6, 9, 11 then 30
                    else 31
                    end
          (1..max_day).any? { |day| dom.anybits?(1 << day) }
        end
      end

      def initialize(original, dom, months, dow, minute_list, hour_list, dom_star, dow_star)
        @original = original
        @dom = dom
        @months = months
        @dow = dow
        @minute_list = minute_list.freeze
        @hour_list = hour_list.freeze
        @dom_star = dom_star
        @dow_star = dow_star
      end

      def to_s
        original
      end

      # The first fire time strictly after t. timezone is a TZInfo::Timezone;
      # nil means UTC. Returns nil when no fire exists within ten calendar
      # years after t.
      def next_after(time, timezone = nil)
        # TZInfo reads the wall-clock components of a Time as if they were UTC;
        # only the instant matters, so normalize any non-UTC offset first.
        time = time.getutc
        timezone ||= TZInfo::Timezone.get('UTC')
        limit = ten_years_after(time, timezone)
        zone = ZoneTable.new(timezone, time - (72 * 3600), limit + (72 * 3600))

        local = timezone.utc_to_local(time)
        start_wall = Time.utc(local.year, local.month, local.day, local.hour, local.min, 0) + 60
        start_date = Time.utc(start_wall.year, start_wall.month, start_wall.day, 0, 0, 0)

        MAX_SEARCH_DAYS.times do |day_offset|
          date = start_date + (day_offset * 86_400)
          next unless matches_date?(date)

          hours = hour_list
          hours = hours.select { |hour| hour >= start_wall.hour } if day_offset.zero?
          hours.each do |hour|
            minutes = minute_list
            if day_offset.zero? && hour == start_wall.hour
              minutes = minutes.select { |minute| minute >= start_wall.min }
            end
            minutes.each do |minute|
              wall = Time.utc(date.year, date.month, date.day, hour, minute, 0)
              instant = zone.resolve(wall)
              next unless instant && instant > time
              return nil if instant > limit

              return instant
            end
          end
        end
        nil
      end

      def matches_date?(date)
        return false if @months.nobits?(1 << date.month)

        dom_match = @dom.anybits?(1 << date.day)
        dow_match = @dow.anybits?(1 << date.wday)
        return dom_match && dow_match if @dom_star || @dow_star

        dom_match || dow_match
      end

      private

      def ten_years_after(time, timezone)
        local = timezone.utc_to_local(time)
        timezone.local_time(local.year + 10, local.month, local.day, local.hour, local.min, local.sec)
      end
    end
  end
end
