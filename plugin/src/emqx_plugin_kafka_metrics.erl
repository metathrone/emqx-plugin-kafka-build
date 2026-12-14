%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Lock-free per-scheduler telemetry counters backed by OTP `counters`
%% and `persistent_term`.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_metrics).

-include("emqx_plugin_kafka.hrl").

-export([
    init/0,
    inc/1,
    inc/2,
    snapshot/0,
    reset/0
]).

-spec init() -> ok.
init() ->
    Ref = counters:new(?CNT_MAX, [write_concurrency]),
    persistent_term:put(?PT_COUNTERS, Ref),
    ok.

-spec inc(pos_integer()) -> ok.
inc(Slot) ->
    inc(Slot, 1).

-spec inc(pos_integer(), integer()) -> ok.
inc(Slot, Delta) ->
    case persistent_term:get(?PT_COUNTERS, undefined) of
        undefined ->
            ok;
        Ref ->
            counters:add(Ref, Slot, Delta),
            ok
    end.

-spec snapshot() -> map().
snapshot() ->
    case persistent_term:get(?PT_COUNTERS, undefined) of
        undefined ->
            #{
                received => 0,
                dispatched => 0,
                batches_sent => 0,
                acked => 0,
                dropped => 0,
                failed => 0,
                sink_published => 0,
                sink_failed => 0
            };
        Ref ->
            #{
                received => counters:get(Ref, ?CNT_RECEIVED),
                dispatched => counters:get(Ref, ?CNT_DISPATCHED),
                batches_sent => counters:get(Ref, ?CNT_BATCHES_SENT),
                acked => counters:get(Ref, ?CNT_ACKED),
                dropped => counters:get(Ref, ?CNT_DROPPED),
                failed => counters:get(Ref, ?CNT_FAILED),
                sink_published => counters:get(Ref, ?CNT_SINK_PUBLISHED),
                sink_failed => counters:get(Ref, ?CNT_SINK_FAILED)
            }
    end.

-spec reset() -> ok.
reset() ->
    case persistent_term:get(?PT_COUNTERS, undefined) of
        undefined ->
            ok;
        Ref ->
            lists:foreach(
                fun(Slot) -> counters:put(Ref, Slot, 0) end,
                lists:seq(1, ?CNT_MAX)
            ),
            ok
    end.
