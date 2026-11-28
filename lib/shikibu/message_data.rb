# frozen_string_literal: true

module Shikibu
  # A channel message's data is JSON or bytes (SEMANTICS §3). Every runtime
  # stores bytes in a binary message (data_type 'binary', data_binary) and
  # receives them as its byte type: in Ruby a String in the binary encoding
  # (ASCII-8BIT), which is also what publishes bytes. A record of a receive
  # holds them in base64 with "data_type": "binary", the form that Edda and
  # Romancy write and read too.
  module MessageData
    module_function

    # Whether data is bytes: a String in the binary encoding.
    def bytes?(data)
      data.is_a?(String) && data.encoding == Encoding::BINARY
    end

    # The data and its data_type, as a record holds them: bytes in base64,
    # JSON data as it is.
    def encode(data)
      return { data: [data].pack('m0'), data_type: DataType::BINARY } if bytes?(data)

      { data: data, data_type: DataType::JSON }
    end

    # The data that a record holds: bytes when its data_type is binary.
    # Records without data_type hold JSON data.
    def decode(record)
      return record[:data] unless record[:data_type] == DataType::BINARY

      record[:data].to_s.unpack1('m0')
    end

    # The channel message rows that a read returns, as a step records them:
    # the bytes of a binary message in base64.
    def encode_rows(rows)
      rows.map { |row| row[:data_binary] ? row.merge(data_binary: [row[:data_binary]].pack('m0')) : row }
    end

    # The rows that encode_rows recorded, with the bytes of a binary message
    # back in data_binary.
    def decode_rows(rows)
      rows.map do |row|
        next row unless row[:data_type] == DataType::BINARY && row[:data_binary]

        row.merge(data_binary: row[:data_binary].to_s.unpack1('m0'))
      end
    end
  end
end
