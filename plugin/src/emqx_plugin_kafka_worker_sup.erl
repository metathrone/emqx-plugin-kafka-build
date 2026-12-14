%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Supervisor for the sharded multi-worker batching pool.
%% Stores the immutable tuple of worker registered names in
%% `persistent_term` for O(1) lock-free routing that survives worker
%% restarts transparently.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_worker_sup).

-behaviour(supervisor).

-include("emqx_plugin_kafka.hrl").

-export([
    start_link/0,
    start_link/2
]).

-export([init/1]).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    #{source := SourceCfg} = emqx_plugin_kafka_config:get(),
    start_link(SourceCfg, fun emqx_plugin_kafka_producer:produce_batch/3).

-spec start_link(map(), fun((binary(), [map()], pos_integer()) -> ok | {error, term()})) ->
    {ok, pid()} | {error, term()}.
start_link(SourceCfg, SendFun) ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, {SourceCfg, SendFun}).

init({SourceCfg, SendFun}) ->
    PoolSize = max(1, maps:get(worker_pool_size, SourceCfg, 4)),
    WorkerNames = [emqx_plugin_kafka_worker:worker_name(Idx) || Idx <- lists:seq(1, PoolSize)],
    persistent_term:put(?PT_WORKERS, list_to_tuple(WorkerNames)),
    persistent_term:put(?PT_RR_REF, atomics:new(1, [{signed, false}])),

    SupFlags = #{
        strategy => one_for_one,
        intensity => 20,
        period => 10
    },
    Children = [
        #{
            id => emqx_plugin_kafka_worker:worker_name(Idx),
            start => {emqx_plugin_kafka_worker, start_link, [
                emqx_plugin_kafka_worker:worker_name(Idx),
                Idx,
                SourceCfg,
                SendFun
            ]},
            restart => permanent,
            shutdown => 5000,
            type => worker,
            modules => [emqx_plugin_kafka_worker]
        }
        || Idx <- lists:seq(1, PoolSize)
    ],
    {ok, {SupFlags, Children}}.
