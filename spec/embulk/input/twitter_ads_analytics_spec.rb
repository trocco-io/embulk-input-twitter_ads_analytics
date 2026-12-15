require 'webmock/rspec'
require 'oauth'
require 'tempfile'

# Stub minimal Embulk framework so the plugin can be loaded without JRuby/Embulk runtime
module Embulk
  class InputPlugin
    def self.transaction(*); end
    def initialize(task, schema, index, page_builder)
      @task = task
      init
    end
    def init; end
  end

  module Plugin
    def self.register_input(*); end
  end

  class ConfigError < StandardError; end

  Column = Struct.new(:index, :name, :type, :format)

  def self.logger
    @logger ||= Logger.new(nil)
  end
end

require 'embulk/input/twitter_ads_analytics'

RSpec.describe Embulk::Input::TwitterAdsAnalytics do
  let(:account_id) { 'test_account' }
  let(:job_id) { 'test_job_123' }

  let(:plugin) do
    task = double('task', :[] => nil)
    allow(task).to receive(:[]).with('account_id').and_return(account_id)
    allow(task).to receive(:[]).with('timezone').and_return('UTC')
    instance = described_class.allocate
    instance.instance_variable_set(:@account_id, account_id)
    instance
  end

  let(:access_token) do
    consumer = OAuth::Consumer.new('key', 'secret', site: 'https://ads-api.twitter.com', scheme: :header)
    OAuth::AccessToken.from_hash(consumer, oauth_token: 'token', oauth_token_secret: 'token_secret')
  end

  let(:job_status_url) do
    encoded = URI.encode_www_form_component(job_id)
    "https://ads-api.twitter.com/12/stats/jobs/accounts/#{account_id}?job_ids=#{encoded}"
  end

  # Answers `param` like Embulk's DataSource: a missing parameter without a default is an error.
  class FakeConfig
    def initialize(values)
      @values = values
    end

    def param(name, _type, options = {})
      return @values[name] if @values.key?(name)
      return options[:default] if options.key?(:default)

      raise Embulk::ConfigError, "missing required param: #{name}"
    end
  end

  let(:oauth1_params) do
    {
      'consumer_key' => 'key',
      'consumer_secret' => 'secret',
      'oauth_token' => 'token',
      'oauth_token_secret' => 'token_secret',
    }
  end

  describe '.auth_task' do
    subject(:auth_task) { described_class.auth_task(FakeConfig.new(params)) }

    context 'with access_token_file' do
      let(:params) { { 'access_token_file' => '/tmp/access_token' } }

      it 'selects OAuth 2.0 and does not require the OAuth 1.0a parameters' do
        expect(auth_task).to eq('access_token_file' => '/tmp/access_token')
      end
    end

    context 'with both access_token_file and the OAuth 1.0a parameters' do
      let(:params) { oauth1_params.merge('access_token_file' => '/tmp/access_token') }

      it 'selects OAuth 2.0 and drops the OAuth 1.0a parameters' do
        expect(auth_task).to eq('access_token_file' => '/tmp/access_token')
      end
    end

    context 'with all of the OAuth 1.0a parameters' do
      let(:params) { oauth1_params }

      it 'selects OAuth 1.0a as before' do
        expect(auth_task).to eq(oauth1_params)
      end
    end

    # Embulk passes `access_token_file:` with no value (null in YAML) as an empty string.
    ['', " \n"].each do |blank|
      context "with access_token_file #{blank.inspect} and the OAuth 1.0a parameters" do
        let(:params) { oauth1_params.merge('access_token_file' => blank) }

        it 'treats access_token_file as not given and selects OAuth 1.0a' do
          expect(auth_task).to eq(oauth1_params)
        end
      end

      context "with access_token_file #{blank.inspect} only" do
        let(:params) { { 'access_token_file' => blank } }

        it 'raises ConfigError instead of selecting OAuth 2.0' do
          expect { auth_task }.to raise_error(Embulk::ConfigError, /Either access_token_file \(OAuth 2\.0\) or all of consumer_key/)
        end
      end
    end

    context 'without access_token_file and with some of the OAuth 1.0a parameters missing' do
      let(:params) { oauth1_params.reject { |name, _| %w[oauth_token oauth_token_secret].include?(name) } }

      it 'raises ConfigError naming the missing parameters' do
        expect { auth_task }.to raise_error(Embulk::ConfigError, /Missing: oauth_token, oauth_token_secret\z/)
      end
    end

    context 'without any authentication parameters' do
      let(:params) { {} }

      it 'raises ConfigError that mentions both ways to authenticate' do
        expect { auth_task }.to raise_error(Embulk::ConfigError, /Either access_token_file \(OAuth 2\.0\) or all of consumer_key/)
      end
    end
  end

  describe '.transaction' do
    def transaction_task(params)
      captured = nil
      described_class.transaction(FakeConfig.new(params)) do |task, _columns, _count|
        captured = task
        []
      end
      captured
    end

    let(:card_params) do
      { 'entity' => 'card', 'account_id' => account_id, 'columns' => [{ 'name' => 'id', 'type' => 'string' }] }
    end

    it 'passes access_token_file to the task for OAuth 2.0' do
      task = transaction_task(card_params.merge('access_token_file' => '/tmp/access_token'))
      expect(task).to include('access_token_file' => '/tmp/access_token', 'account_id' => account_id, 'entity' => 'CARD')
      expect(task.keys).not_to include('consumer_key', 'consumer_secret', 'oauth_token', 'oauth_token_secret')
    end

    it 'passes the OAuth 1.0a parameters to the task as before' do
      task = transaction_task(card_params.merge(oauth1_params))
      expect(task).to include(oauth1_params)
      expect(task).not_to have_key('access_token_file')
    end
  end

  describe '#get_access_token' do
    let(:access_token_file) { Tempfile.new('access_token') }
    let(:account_entity_url_query) { 'count=1000' }

    before do
      allow(Embulk.logger).to receive(:info)
      File.write(access_token_file.path, 'bearer-token')
    end

    after { access_token_file.close! }

    def plugin_with(ivars)
      instance = described_class.allocate
      { account_id: account_id, entity: 'ACCOUNT', request_entities_limit: 1000 }.merge(ivars).each do |name, value|
        instance.instance_variable_set(:"@#{name}", value)
      end
      instance
    end

    context 'with access_token_file' do
      let(:plugin) { plugin_with(access_token_file: access_token_file.path) }

      it 'sends the requests to ads-api.x.com with the access token in the file' do
        stub = stub_request(:get, "https://ads-api.x.com/12/accounts/#{account_id}?#{account_entity_url_query}")
               .with(headers: { 'Authorization' => 'Bearer bearer-token' })
               .to_return(status: 200, body: { 'data' => { 'id' => account_id } }.to_json)

        result = plugin.request_entities_one_page(plugin.get_access_token, nil)

        expect(stub).to have_been_requested
        expect(result[:data]).to eq([{ 'id' => account_id }])
      end

      it 'creates an async job with POST on ads-api.x.com' do
        plugin.instance_variable_set(:@entity, 'CAMPAIGN')
        plugin.instance_variable_set(:@metric_groups, ['ENGAGEMENT'])
        plugin.instance_variable_set(:@placement, 'ALL_ON_TWITTER')
        plugin.instance_variable_set(:@granularity, 'DAY')
        stub = stub_request(:post, %r{\Ahttps://ads-api\.x\.com/12/stats/jobs/accounts/#{account_id}\?})
               .with(headers: { 'Authorization' => 'Bearer bearer-token' })
               .to_return(status: 200, body: { 'data' => { 'id' => job_id } }.to_json)

        chunked_time = { start_time: '2026-12-01T00:00:00+0000', end_time: '2026-12-02T00:00:00+0000' }
        expect(plugin.create_async_job(plugin.get_access_token, ['c1'], chunked_time)).to eq(job_id)
        expect(stub).to have_been_requested
      end
    end

    context 'without access_token_file' do
      let(:plugin) do
        plugin_with(consumer_key: 'key', consumer_secret: 'secret', oauth_token: 'token', oauth_token_secret: 'token_secret')
      end
      let(:sent_requests) { [] }

      before do
        # Fix the nonce and the timestamp, so that the same request is signed the same way.
        allow_any_instance_of(OAuth::Client::Helper).to receive(:nonce).and_return('fixednonce')
        allow_any_instance_of(OAuth::Client::Helper).to receive(:timestamp).and_return('1765760000')
        stub_request(:any, %r{\Ahttps://ads-api\.twitter\.com/})
          .with { |request| sent_requests << request; true }
          .to_return(status: 200, body: { 'data' => { 'id' => job_id } }.to_json)
      end

      # Records the paths that the plugin passes to the access token.
      def spy_paths(access_token)
        paths = []
        allow(access_token).to receive(:request).and_wrap_original do |original, http_method, path, *rest|
          paths << path
          original.call(http_method, path, *rest)
        end
        paths
      end

      # Sends a request the way 0.9.0 did: a full URL on ads-api.twitter.com.
      def authorization_header_of_0_9_0(http_method, url)
        consumer = OAuth::Consumer.new('key', 'secret', site: 'https://ads-api.twitter.com', scheme: :header)
        OAuth::AccessToken.from_hash(consumer, oauth_token: 'token', oauth_token_secret: 'token_secret')
                          .request(http_method, url)
        sent_requests.last.headers['Authorization']
      end

      it 'signs GET requests to ads-api.twitter.com exactly as 0.9.0 did' do
        access_token = plugin.get_access_token
        paths = spy_paths(access_token)

        plugin.request_entities_one_page(access_token, nil)
        sent = sent_requests.last

        expect(paths).to eq(["/12/accounts/#{account_id}?#{account_entity_url_query}"])
        expect(sent.method).to eq(:get)
        expect(sent.uri.host).to eq('ads-api.twitter.com')
        expect(sent.headers['Authorization']).to match(/\AOAuth .*oauth_signature="[^"]+"/)
        expect(sent.headers['Authorization'])
          .to eq(authorization_header_of_0_9_0(:get, "https://ads-api.twitter.com#{paths.last}"))
      end

      it 'signs POST requests to ads-api.twitter.com exactly as 0.9.0 did' do
        plugin.instance_variable_set(:@entity, 'CAMPAIGN')
        plugin.instance_variable_set(:@metric_groups, ['ENGAGEMENT'])
        plugin.instance_variable_set(:@placement, 'ALL_ON_TWITTER')
        plugin.instance_variable_set(:@granularity, 'DAY')
        access_token = plugin.get_access_token
        paths = spy_paths(access_token)

        chunked_time = { start_time: '2026-12-01T00:00:00+0000', end_time: '2026-12-02T00:00:00+0000' }
        expect(plugin.create_async_job(access_token, ['c1'], chunked_time)).to eq(job_id)
        sent = sent_requests.last

        expect(paths.size).to eq(1)
        expect(paths.last).to start_with("/12/stats/jobs/accounts/#{account_id}?")
        expect(sent.method).to eq(:post)
        expect(sent.uri.host).to eq('ads-api.twitter.com')
        expect(sent.headers['Authorization']).to match(/\AOAuth .*oauth_signature="[^"]+"/)
        expect(sent.headers['Authorization'])
          .to eq(authorization_header_of_0_9_0(:post, "https://ads-api.twitter.com#{paths.last}"))
      end
    end
  end

  describe '.guess' do
    def guessed_column_names(entity:, metric_groups:)
      config = double('config')
      allow(config).to receive(:param).with('entity', :string).and_return(entity)
      allow(config).to receive(:param).with('metric_groups', :array).and_return(metric_groups)
      described_class.guess(config)['columns'].map { |column| column[:name] }
    end

    context 'when ENGAGEMENT is requested for an entity that reports clicks' do
      let(:column_names) { guessed_column_names(entity: 'CAMPAIGN', metric_groups: ['ENGAGEMENT']) }

      it 'offers link_clicks, which replaced url_clicks in the API response' do
        expect(column_names).to include('link_clicks')
      end

      it 'keeps offering url_clicks, which is still documented' do
        expect(column_names).to include('url_clicks')
      end

      it 'appends link_clicks last, so no pre-existing column changes position' do
        expect(column_names.last).to eq('link_clicks')
      end
    end

    %w[ACCOUNT FUNDING_INSTRUMENT].each do |entity|
      context "when ENGAGEMENT is requested for #{entity}, which does not report clicks" do
        let(:column_names) { guessed_column_names(entity: entity, metric_groups: ['ENGAGEMENT']) }

        it 'does not offer link_clicks' do
          expect(column_names).not_to include('link_clicks')
        end

        it 'does not offer url_clicks' do
          expect(column_names).not_to include('url_clicks')
        end
      end
    end

    context 'when ENGAGEMENT is not requested' do
      let(:column_names) { guessed_column_names(entity: 'CAMPAIGN', metric_groups: ['BILLING']) }

      it 'does not offer link_clicks' do
        expect(column_names).not_to include('link_clicks')
      end
    end
  end

  describe '#poll_job_status' do
    before do
      allow(Embulk.logger).to receive(:info)
      allow(Embulk.logger).to receive(:warn)
      allow(Embulk.logger).to receive(:error)
      allow(plugin).to receive(:sleep)
    end

    context 'when response data is missing the data key' do
      before do
        stub_request(:get, job_status_url)
          .to_return(status: 200, body: { 'request' => {} }.to_json)
      end

      it 'raises an error immediately' do
        expect { plugin.poll_job_status(access_token, job_id) }
          .to raise_error(StandardError, /Invalid response data/)
      end
    end

    context 'when response data array is empty initially then returns SUCCESS' do
      before do
        success_body = {
          'data' => [{ 'id' => job_id, 'status' => 'SUCCESS', 'url' => 'https://example.com/result' }]
        }.to_json

        stub_request(:get, job_status_url)
          .to_return(
            { status: 200, body: { 'data' => [] }.to_json },
            { status: 200, body: success_body }
          )
      end

      it 'continues polling and eventually returns job data' do
        result = plugin.poll_job_status(access_token, job_id)
        expect(result['status']).to eq('SUCCESS')
      end

      it 'logs a waiting message on empty response' do
        plugin.poll_job_status(access_token, job_id)
        expect(Embulk.logger).to have_received(:info).with(/not yet available/)
      end
    end

    context 'when response data array remains empty until max_polling_attempts' do
      before do
        stub_request(:get, job_status_url)
          .to_return(status: 200, body: { 'data' => [] }.to_json)
      end

      it 'raises a timeout error referencing the empty-data cause' do
        expect { plugin.poll_job_status(access_token, job_id) }
          .to raise_error(StandardError, /timed out: data remained empty after/)
      end
    end

    context 'when job status is SUCCESS' do
      let(:job_data) { { 'id' => job_id, 'status' => 'SUCCESS', 'url' => 'https://example.com/result' } }

      before do
        stub_request(:get, job_status_url)
          .to_return(status: 200, body: { 'data' => [job_data] }.to_json)
      end

      it 'returns job data' do
        result = plugin.poll_job_status(access_token, job_id)
        expect(result['status']).to eq('SUCCESS')
      end
    end

    context 'when job status is FAILED' do
      before do
        stub_request(:get, job_status_url)
          .to_return(status: 200, body: { 'data' => [{ 'id' => job_id, 'status' => 'FAILED' }] }.to_json)
      end

      it 'raises an error' do
        expect { plugin.poll_job_status(access_token, job_id) }
          .to raise_error(StandardError, /failed/)
      end
    end
  end
end
