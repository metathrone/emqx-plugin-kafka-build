-module(emqx_plugin_kafka_converter_tests).

-include_lib("eunit/include/eunit.hrl").
-include("emqx_plugin_kafka.hrl").

v3_binary_partition_key_and_topic_mapping_test() ->
    SourceCfg = #{
        enabled => true,
        topic_filters => [<<"plantA/json/#">>],
        exclude_filters => [],
        mqtt_group => <<>>,
        strip_topic_prefix => <<"plantA">>,
        kafka_topic_override => <<>>,
        binary_partition_key_enabled => true,
        partition_key_property => ?KAFKA_PARTITION_KEY_PROP
    },
    Body = <<"hello-world">>,
    Payload = <<16#01, 16#23, $A, $B, 0, 0, 0, 0, Body/binary>>,
    Msg = #message{
        id = <<"42">>,
        qos = 1,
        from = <<"dev-01">>,
        flags = #{retain => false, dup => false},
        headers = #{proto_ver => 4},
        topic = <<"plantA/json/device/temp">>,
        payload = Payload,
        timestamp = 1700000000000
    },
    ?assert(emqx_plugin_kafka_converter:should_forward(<<"plantA/json/device/temp">>, SourceCfg)),
    Env = emqx_plugin_kafka_converter:mqtt_to_kafka(Msg, SourceCfg),
    ?assertEqual(<<"device.temp">>, Env#kafka_envelope.kafka_topic),
    ?assertEqual(base64:encode(<<"AB">>), Env#kafka_envelope.key),
    ?assertEqual(Body, Env#kafka_envelope.value),
    ?assertEqual({<<"mqtt.protocol.version">>, <<"v3.1.1">>},
        lists:keyfind(<<"mqtt.protocol.version">>, 1, Env#kafka_envelope.headers)),
    ?assertEqual({<<"partitioned.protocol.version">>, <<"1">>},
        lists:keyfind(<<"partitioned.protocol.version">>, 1, Env#kafka_envelope.headers)).

v5_user_properties_and_shared_topic_mapping_test() ->
    SourceCfg = #{
        enabled => true,
        topic_filters => [<<"avro/#">>],
        exclude_filters => [<<"avro/factory/debug/#">>],
        mqtt_group => <<"stream-grp">>,
        strip_topic_prefix => <<>>,
        kafka_topic_override => <<>>,
        binary_partition_key_enabled => true,
        partition_key_property => ?KAFKA_PARTITION_KEY_PROP
    },
    Msg = #message{
        id = <<"77">>,
        qos = 1,
        from = <<"emqx-client-5">>,
        flags = #{retain => true, dup => false},
        headers = #{
            proto_ver => 5,
            properties => #{
                'User-Property' => [
                    {<<"kafka.partition.key">>, <<"dev-009">>},
                    {<<"tenant">>, <<"steel">>}
                ],
                'Content-Type' => <<"application/avro">>
            }
        },
        topic = <<"$share/stream-grp/avro/factory/line1">>,
        payload = <<"payload-v5">>,
        timestamp = 1700000001000
    },
    ?assertNot(emqx_plugin_kafka_converter:should_forward(<<"avro/factory/debug/x">>, SourceCfg)),
    Env = emqx_plugin_kafka_converter:mqtt_to_kafka(Msg, SourceCfg),
    ?assertEqual(<<"factory.line1">>, Env#kafka_envelope.kafka_topic),
    ?assertEqual(<<"dev-009">>, Env#kafka_envelope.key),
    ?assertEqual(<<"payload-v5">>, Env#kafka_envelope.value),
    ?assertEqual({<<"mqtt.protocol.version">>, <<"v5.0">>},
        lists:keyfind(<<"mqtt.protocol.version">>, 1, Env#kafka_envelope.headers)),
    ?assertEqual({<<"tenant">>, <<"steel">>},
        lists:keyfind(<<"tenant">>, 1, Env#kafka_envelope.headers)),
    ?assertEqual({<<"mqtt.content.type">>, <<"application/avro">>},
        lists:keyfind(<<"mqtt.content.type">>, 1, Env#kafka_envelope.headers)).

sink_topic_resolution_and_loop_guard_test() ->
    SinkCfg = #{mqtt_topic => <<>>, mqtt_qos => 1, mqtt_retain => false},
    ?assertEqual(
        <<"factory/line1">>,
        emqx_plugin_kafka_converter:resolve_sink_mqtt_topic(<<"factory.line1">>, [], SinkCfg)
    ),
    ?assertEqual(
        <<"override/topic">>,
        emqx_plugin_kafka_converter:resolve_sink_mqtt_topic(
            <<"factory.line1">>,
            [{?SINK_TARGET_TOPIC_HEADER, <<"override/topic">>}],
            SinkCfg
        )
    ),
    MqttMsg = emqx_plugin_kafka_converter:kafka_to_mqtt(
        <<"factory.line1">>,
        <<"factory/line1">>,
        {<<"k1">>, <<"val">>, [{<<"trace">>, <<"abc">>}], SinkCfg}
    ),
    ?assertEqual(sink, maps:get(?SINK_ORIGIN_HEADER, MqttMsg#message.headers)),
    ?assertEqual(<<"val">>, MqttMsg#message.payload).
