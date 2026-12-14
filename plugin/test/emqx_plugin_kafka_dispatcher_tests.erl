-module(emqx_plugin_kafka_dispatcher_tests).

-include_lib("eunit/include/eunit.hrl").
-include("emqx_plugin_kafka.hrl").

high_concurrency_sharded_fifo_test() ->
    ok = emqx_plugin_kafka_metrics:init(),
    ok = emqx_plugin_kafka_metrics:reset(),

    Parent = self(),
    SendFun = fun(Topic, Batch, WorkerIdx) ->
        Parent ! {batch, Topic, WorkerIdx, Batch},
        emqx_plugin_kafka_metrics:inc(?CNT_BATCHES_SENT),
        emqx_plugin_kafka_metrics:inc(?CNT_ACKED, length(Batch)),
        ok
    end,
    SourceCfg = #{
        worker_pool_size => 4,
        ordering_mode => topic,
        batch_size => 25,
        batch_bytes => 65536,
        linger_ms => 5,
        max_queue_len => 10000,
        overflow_strategy => drop_newest
    },

    {ok, SupPid} = emqx_plugin_kafka_worker_sup:start_link(SourceCfg, SendFun),
    try
        %% Send 100 ordered messages on 4 distinct topics concurrently
        Topics = [<<"sensor/a">>, <<"sensor/b">>, <<"sensor/c">>, <<"sensor/d">>],
        lists:foreach(
            fun(T) ->
                lists:foreach(
                    fun(Seq) ->
                        Env = #kafka_envelope{
                            kafka_topic = binary:replace(T, <<"/">>, <<".">>, [global]),
                            key = T,
                            value = integer_to_binary(Seq),
                            headers = [],
                            ts = Seq,
                            mqtt_topic = T
                        },
                        ?assertEqual(ok, emqx_plugin_kafka_dispatcher:dispatch(Env, SourceCfg))
                    end,
                    lists:seq(1, 25)
                )
            end,
            Topics
        ),
        ok = emqx_plugin_kafka_dispatcher:flush_all(),

        ReceivedByTopic = collect_batches(#{}, 100),
        lists:foreach(
            fun(KTopic) ->
                Seqs = maps:get(KTopic, ReceivedByTopic, []),
                ?assertEqual([integer_to_binary(I) || I <- lists:seq(1, 25)], Seqs)
            end,
            [<<"sensor.a">>, <<"sensor.b">>, <<"sensor.c">>, <<"sensor.d">>]
        ),
        Stats = emqx_plugin_kafka_metrics:snapshot(),
        ?assertEqual(100, maps:get(dispatched, Stats)),
        ?assertEqual(100, maps:get(acked, Stats)),
        ?assertEqual(0, maps:get(dropped, Stats))
    after
        unlink(SupPid),
        exit(SupPid, shutdown)
    end.

collect_batches(Acc, 0) ->
    Acc;
collect_batches(Acc, Remaining) ->
    receive
        {batch, Topic, _WorkerIdx, Batch} ->
            Values = [maps:get(value, M) || M <- Batch],
            Prev = maps:get(Topic, Acc, []),
            collect_batches(Acc#{Topic => Prev ++ Values}, Remaining - length(Batch))
    after 3000 ->
        Acc
    end.
