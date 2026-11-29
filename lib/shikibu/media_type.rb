# frozen_string_literal: true

module Shikibu
  # Media-type helpers shared by CloudEvents ingress and egress.
  module MediaType
    module_function

    # A media type: a content type without its parameters, lowercased; nil
    # for none.
    def media_type_of(content_type)
      media_type = content_type.to_s.split(';', 2).first.to_s.strip.downcase
      media_type.empty? ? nil : media_type
    end

    # Whether a normalized media type is JSON: */json or */*+json.
    def json_media_type?(media_type)
      return false if media_type.nil?

      media_type.end_with?('/json', '+json')
    end
  end
end
