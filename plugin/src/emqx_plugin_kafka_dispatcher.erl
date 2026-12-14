%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Lock-free high-concurrency dispatcher routing MQTT messages across
%% the sharded worker pool with ordering guarantees and mailbox
%% overload backpressure.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_dispatcher).

-include("emqx_plugin_kafka.hrl").

-export([
    dispatch/2,
    select_worker_index/3,
    flush_all/0,
    pool_size/0
]).

-spec dispatch(#kafka_envelope{}, map()) -> ok | dropped | {error, no_workers}.
dispatch(#kafka_envelope{} = Env, SourceCfg) ->
    case persistent_term:get(?PT_WORKERS, undefined) of
        undefined ->
            emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
            {error, no_workers};
        WorkersTuple when tuple_size(WorkersTuple) > 0 ->
            PoolSize = tuple_size(WorkersTuple),
            OrderingMode = maps:get(ordering_mode, SourceCfg, topic),
            Idx = select_worker_index(OrderingMode, Env, PoolSize),
            WorkerName = element(Idx, WorkersTuple),
            MaxQueueLen = maps:get(max_queue_len, SourceCfg, 50000),
            Strategy = maps:get(overflow_strategy, SourceCfg, drop_newest),
            deliver(WorkerName, Env, MaxQueueLen, Strategy);
        _ ->
            emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
            {error, no_workers}
    end.

-spec select_worker_index(topic | key | round_robin, #kafka_envelope{}, pos_integer()) ->
    pos_integer().
select_worker_index(topic, #kafka_envelope{mqtt_topic = MqttTopic}, PoolSize) ->
    erlang:phash2(MqttTopic, PoolSize) + 1;
select_worker_index(key, #kafka_envelope{key = undefined, mqtt_topic = MqttTopic}, PoolSize) ->
    erlang:phash2(MqttTopic, PoolSize) + 1;
select_worker_index(key, #kafka_envelope{key = Key}, PoolSize) ->
    erlang:phash2(Key, PoolSize) + 1;
select_worker_index(round_robin, _Env, PoolSize) ->
    case persistent_term:get(?PT_RR_REF, undefined) of
        undefined ->
            1;
        Ref ->
            Seq = atomics:add_get(Ref, 1, 1),
            (Seq rem PoolSize) + 1
    end.

-spec flush_all() -> ok.
flush_all() ->
    case persistent_term:get(?PT_WORKERS, undefined) of
        undefined ->
            ok;
        WorkersTuple ->
            lists:foreach(
                fun(WorkerName) ->
                    case whereis(WorkerName) of
                        undefined -> ok;
                        Pid -> catch emqx_plugin_kafka_worker:flush(Pid)
                    end
                end,
                tuple_to_list(WorkersTuple)
            ),
            ok
    end.

-spec pool_size() -> non_neg_integer().
pool_size() ->
    case persistent_term:get(?PT_WORKERS, undefined) of
        undefined -> 0;
        WorkersTuple -> tuple_size(WorkersTuple)
    end.

%%--------------------------------------------------------------------
%% Internal Backpressure Delivery
%%--------------------------------------------------------------------

deliver(WorkerName, Env, MaxQueueLen, Strategy) ->
    case whereis(WorkerName) of
        undefined ->
            emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
            dropped;
        Pid ->
            case erlang:process_info(Pid, message_queue_len) of
                {message_queue_len, QLen} when QLen >= MaxQueueLen ->
                    handle_overload(Pid, Env, Strategy);
                {message_queue_len, _} ->
                    gen_server:cast(Pid, {enqueue, Env}),
                    ok;
                undefined ->
                    emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
                    dropped
            end
    end.

handle_overload(_Pid, _Env, drop_newest) ->
    emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
    dropped;
handle_overload(Pid, Env, block_sync) ->
    try
        ok = gen_server:call(Pid, {enqueue_sync, Env}, 5000),
        ok
    catch
        _:_ ->
            emqx_plugin_kafka_metrics:inc(?CNT_DROPPED),
            dropped
    end.
