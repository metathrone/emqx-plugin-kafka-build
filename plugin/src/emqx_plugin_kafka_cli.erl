%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% EMQX 6.3.3 CLI commands for inspecting and reloading the plugin:
%%   emqx ctl emqx_plugin_kafka status
%%   emqx ctl emqx_plugin_kafka stats
%%   emqx ctl emqx_plugin_kafka reload
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_cli).

-export([cmd/1]).

-spec cmd([string()]) -> ok.
cmd(["status"]) ->
    PoolSize = emqx_plugin_kafka_dispatcher:pool_size(),
    Stats = emqx_plugin_kafka_metrics:snapshot(),
    emqx_ctl:print("EMQX 6.3.3 Kafka Bridge Plugin~n"),
    emqx_ctl:print("  worker_pool_size : ~p~n", [PoolSize]),
    emqx_ctl:print("  metrics          : ~p~n", [Stats]),
    ok;

cmd(["stats"]) ->
    Stats = emqx_plugin_kafka_metrics:snapshot(),
    maps:foreach(
        fun(K, V) -> emqx_ctl:print("  ~-16s : ~p~n", [K, V]) end,
        Stats
    ),
    ok;

cmd(["reload"]) ->
    _ = emqx_plugin_kafka_config:load(),
    emqx_ctl:print("Configuration reloaded successfully.~n"),
    ok;

cmd(_) ->
    emqx_ctl:usage([
        {"emqx_plugin_kafka status", "Show plugin runtime status"},
        {"emqx_plugin_kafka stats", "Show lock-free throughput and drop counters"},
        {"emqx_plugin_kafka reload", "Reload HOCON/EMQX plugin configuration"}
    ]).
