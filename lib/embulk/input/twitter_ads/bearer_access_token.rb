require "net/http"
require "uri"

module Embulk
  module Input
    module TwitterAds
      # Sends Ads API requests with an OAuth 2.0 user access token (`Authorization: Bearer`).
      #
      # It responds to `request(http_method, path)` like OAuth::AccessToken does for OAuth 1.0a,
      # so the code that calls the API does not depend on which of the two is used. The host is
      # chosen here for the same reason: callers pass a path starting with "/".
      #
      # The access token is read from a file on every request instead of being passed in the
      # config. An access token is valid for only 2 hours, and a transfer can run longer than
      # that, so the caller refreshes the token while the transfer is running and replaces the
      # file. The caller must replace it atomically (write another file and rename it over this
      # one), so that a request never reads a partly written token. This class never refreshes the
      # token itself: X issues single-use refresh tokens, and a refresh here would invalidate the
      # refresh token that the caller keeps.
      class BearerAccessToken
        # X documents OAuth 2.0 for the Ads API on this host.
        # @see https://docs.x.com/x-ads-api/fundamentals/making-authenticated-requests
        API_BASE_URL = "https://ads-api.x.com".freeze

        # The same as the default of the oauth gem, which sends the OAuth 1.0a requests.
        TIMEOUT_SEC = 60

        class AccessTokenFileError < StandardError; end

        def initialize(access_token_file:, logger:)
          @access_token_file = access_token_file
          @logger = logger
        end

        def request(http_method, path)
          raise ArgumentError, "path must start with \"/\": #{path}" unless path.start_with?("/")

          uri = URI.parse(API_BASE_URL + path)
          access_token = read_access_token
          response = send_request(http_method, uri, access_token)
          return response unless response.code == "401"

          # The file can be replaced while a request is on its way, and the token that the request
          # read may stop working then. If the file holds another token by now, send the request
          # once more with it instead of failing the whole transfer. A 401 means that X did not
          # process the request, so sending it again does not repeat anything.
          latest_access_token = read_access_token
          if latest_access_token != access_token
            @logger.info "X rejected the OAuth 2.0 access token (HTTP 401), and access_token_file has been " \
                         "replaced since the request was sent. Sending the request again with the new token."
            response = send_request(http_method, uri, latest_access_token)
            return response unless response.code == "401"
          end

          # The callers raise NotAuthorized for a 401 without saying why. With OAuth 2.0 the most
          # likely reason is a token that has expired or been revoked, which the caller of the
          # plugin can fix, so say so.
          @logger.warn "X rejected the OAuth 2.0 access token (HTTP 401). The token in access_token_file " \
                       "may have expired or been revoked. Access tokens are valid for 2 hours, and the plugin " \
                       "reads the file again on every request, so the file must be replaced with a refreshed token."
          response
        end

        private

        def send_request(http_method, uri, access_token)
          request = new_request(http_method, uri)
          request["Authorization"] = "Bearer #{access_token}"

          http = Net::HTTP.new(uri.host, uri.port)
          http.use_ssl = true
          http.open_timeout = TIMEOUT_SEC
          http.read_timeout = TIMEOUT_SEC
          http.request(request)
        end

        def new_request(http_method, uri)
          case http_method
          when :get
            Net::HTTP::Get.new(uri)
          when :post
            # Like the oauth gem, send the parameters in the query string with an empty body.
            request = Net::HTTP::Post.new(uri)
            request["Content-Length"] = "0"
            request
          else
            raise ArgumentError, "unsupported HTTP method: #{http_method}"
          end
        end

        def read_access_token
          access_token = File.read(@access_token_file).strip
          raise AccessTokenFileError, "access_token_file is empty: #{@access_token_file}" if access_token.empty?

          access_token
        rescue SystemCallError => e
          raise AccessTokenFileError, "cannot read access_token_file: #{e.message}"
        end
      end
    end
  end
end
