%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Supervisor for the optional Kafka -> EMQX Sink consumer group.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_sink_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    #{kafka := KafkaCfg, sink := SinkCfg} = emqx_plugin_kafka_config:get(),
    SupFlags = #{
        strategy => one_for_one,
        intensity => 10,
        period => 30
    },
    Children = case {maps:get(enabled, SinkCfg, false), maps:get(kafka_topics, SinkCfg, [])} of
        {true, Topics} when Topics =/= [] ->
            [
                #{
                    id => emqx_plugin_kafka_sink,
                    start => {emqx_plugin_kafka_sink, start_link, [KafkaCfg, SinkCfg]},
                    restart => permanent,
                    shutdown => 5000,
                    type => worker,
                    modules => [emqx_plugin_kafka_sink]
                }
            ];
        _ ->
            []
    end,
    {ok, {SupFlags, Children}}.
