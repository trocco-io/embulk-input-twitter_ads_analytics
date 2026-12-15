require 'embulk/input/twitter_ads/bearer_access_token'
require 'webmock/rspec'
require 'logger'
require 'tempfile'

RSpec.describe Embulk::Input::TwitterAds::BearerAccessToken do
  let(:access_token_file) { Tempfile.new('access_token') }
  let(:logger) { instance_double(Logger, info: nil, warn: nil) }
  let(:bearer) { described_class.new(access_token_file: access_token_file.path, logger: logger) }

  def write_access_token(content)
    File.write(access_token_file.path, content)
  end

  # Replaces the file the way its caller must: write another file and rename it over this one.
  def replace_access_token(content)
    new_file = "#{access_token_file.path}.new"
    File.write(new_file, content)
    File.rename(new_file, access_token_file.path)
  end

  after { access_token_file.close! }

  describe '#request' do
    context 'with GET' do
      before do
        write_access_token("token-a\n")
        stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id?count=1000')
          .with(headers: { 'Authorization' => 'Bearer token-a' })
          .to_return(status: 200, body: '{"data":{}}')
      end

      it 'sends the access token in the file to ads-api.x.com, without the trailing newline' do
        response = bearer.request(:get, '/12/accounts/account_id?count=1000')
        expect(response.code).to eq('200')
        expect(response.body).to eq('{"data":{}}')
      end
    end

    context 'with POST' do
      before { write_access_token('token-a') }

      it 'sends the parameters in the query string with an empty body, like the oauth gem' do
        stub = stub_request(:post, 'https://ads-api.x.com/12/stats/jobs/accounts/account_id?entity=CAMPAIGN')
               .with(headers: { 'Authorization' => 'Bearer token-a', 'Content-Length' => '0' }) { |request| request.body.to_s.empty? }
               .to_return(status: 200, body: '{"data":{"id":"job"}}')

        bearer.request(:post, '/12/stats/jobs/accounts/account_id?entity=CAMPAIGN')
        expect(stub).to have_been_requested
      end
    end

    context 'when the file is replaced between requests' do
      it 'reads the file again on every request' do
        stub_a = stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
                 .with(headers: { 'Authorization' => 'Bearer token-a' })
        stub_b = stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
                 .with(headers: { 'Authorization' => 'Bearer token-b' })

        write_access_token('token-a')
        bearer.request(:get, '/12/accounts/account_id')
        replace_access_token('token-b')
        bearer.request(:get, '/12/accounts/account_id')

        expect(stub_a).to have_been_requested.once
        expect(stub_b).to have_been_requested.once
      end
    end

    context 'when X returns 401 and the file still holds the same token' do
      let!(:stub) do
        stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
          .to_return(status: 401, body: '{"errors":[{"code":"UNAUTHORIZED_ACCESS"}]}')
      end

      before { write_access_token('expired') }

      it 'returns the response without sending the request again, so that the caller raises NotAuthorized as before' do
        expect(bearer.request(:get, '/12/accounts/account_id').code).to eq('401')
        expect(stub).to have_been_requested.once
      end

      it 'warns that the access token may have expired' do
        bearer.request(:get, '/12/accounts/account_id')
        expect(logger).to have_received(:warn).with(/may have expired or been revoked/)
      end
    end

    context 'when X returns 401 and the file has been replaced while the request was on its way' do
      before { write_access_token('token-a') }

      it 'sends the request once more with the new token' do
        stub_a = stub_request(:post, 'https://ads-api.x.com/12/stats/jobs/accounts/account_id?entity=CAMPAIGN')
                 .with(headers: { 'Authorization' => 'Bearer token-a' })
                 .to_return do
                   replace_access_token('token-b')
                   { status: 401 }
                 end
        stub_b = stub_request(:post, 'https://ads-api.x.com/12/stats/jobs/accounts/account_id?entity=CAMPAIGN')
                 .with(headers: { 'Authorization' => 'Bearer token-b', 'Content-Length' => '0' })
                 .to_return(status: 200, body: '{"data":{"id":"job"}}')

        response = bearer.request(:post, '/12/stats/jobs/accounts/account_id?entity=CAMPAIGN')

        expect(response.code).to eq('200')
        expect(stub_a).to have_been_requested.once
        expect(stub_b).to have_been_requested.once
        expect(logger).to have_received(:info).with(/Sending the request again with the new token/)
        expect(logger).not_to have_received(:warn)
      end

      it 'sends the request only once more and warns when the new token is rejected as well' do
        stub_a = stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
                 .with(headers: { 'Authorization' => 'Bearer token-a' })
                 .to_return do
                   replace_access_token('token-b')
                   { status: 401 }
                 end
        stub_b = stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
                 .with(headers: { 'Authorization' => 'Bearer token-b' })
                 .to_return do
                   replace_access_token('token-c')
                   { status: 401 }
                 end

        expect(bearer.request(:get, '/12/accounts/account_id').code).to eq('401')
        expect(stub_a).to have_been_requested.once
        expect(stub_b).to have_been_requested.once
        expect(a_request(:get, 'https://ads-api.x.com/12/accounts/account_id')
                 .with(headers: { 'Authorization' => 'Bearer token-c' })).not_to have_been_made
        expect(logger).to have_received(:warn).with(/may have expired or been revoked/)
      end
    end

    context 'when X returns a status other than 401' do
      before do
        write_access_token('token-a')
        stub_request(:get, 'https://ads-api.x.com/12/accounts/account_id').to_return(status: 403)
      end

      it 'does not warn about the access token' do
        bearer.request(:get, '/12/accounts/account_id')
        expect(logger).not_to have_received(:warn)
      end
    end

    context 'when the file does not exist' do
      let(:bearer) { described_class.new(access_token_file: '/nonexistent/access_token', logger: logger) }

      it 'raises AccessTokenFileError without sending a request' do
        expect { bearer.request(:get, '/12/accounts/account_id') }
          .to raise_error(described_class::AccessTokenFileError, /cannot read access_token_file/)
        expect(a_request(:any, /ads-api\.x\.com/)).not_to have_been_made
      end
    end

    context 'when the file is blank' do
      before { write_access_token(" \n") }

      it 'raises AccessTokenFileError without sending a request' do
        expect { bearer.request(:get, '/12/accounts/account_id') }
          .to raise_error(described_class::AccessTokenFileError, /access_token_file is empty/)
        expect(a_request(:any, /ads-api\.x\.com/)).not_to have_been_made
      end
    end

    context 'when the path is a full URL' do
      before { write_access_token('token-a') }

      it 'raises ArgumentError, so that a request never goes to another host with the token' do
        expect { bearer.request(:get, 'https://ads-api.twitter.com/12/accounts/account_id') }
          .to raise_error(ArgumentError, /path must start with/)
      end
    end

    context 'with an HTTP method other than GET and POST' do
      before { write_access_token('token-a') }

      it 'raises ArgumentError' do
        expect { bearer.request(:delete, '/12/accounts/account_id') }
          .to raise_error(ArgumentError, /unsupported HTTP method/)
      end
    end
  end
end
