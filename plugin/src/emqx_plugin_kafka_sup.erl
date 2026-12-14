%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Top-level OTP Supervisor for EMQX 6.3.3 Kafka Bridge Plugin.
%% Startup order (`rest_for_one`):
%%   1. emqx_plugin_kafka_producer   (wolff Kafka connection pool)
%%   2. emqx_plugin_kafka_worker_sup (sharded batching worker pool)
%%   3. emqx_plugin_kafka_sink_sup   (optional brod Kafka -> MQTT sink)
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    SupFlags = #{
        strategy => rest_for_one,
        intensity => 10,
        period => 30
    },
    Children = [
        #{
            id => emqx_plugin_kafka_producer,
            start => {emqx_plugin_kafka_producer, start_link, []},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [emqx_plugin_kafka_producer]
        },
        #{
            id => emqx_plugin_kafka_worker_sup,
            start => {emqx_plugin_kafka_worker_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [emqx_plugin_kafka_worker_sup]
        },
        #{
            id => emqx_plugin_kafka_sink_sup,
            start => {emqx_plugin_kafka_sink_sup, start_link, []},
            restart => permanent,
            shutdown => infinity,
            type => supervisor,
            modules => [emqx_plugin_kafka_sink_sup]
        }
    ],
    {ok, {SupFlags, Children}}.
