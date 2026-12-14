%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Stateless, high-performance MQTT <-> Kafka message converter with
%% 100% functional parity to kafka-connector-mqtt (v3.1.1 & v5.0):
%%   - MQTT v5.0 User-Property extraction (`kafka.partition.key` -> Kafka key,
%%     all other User-Properties -> Kafka headers)
%%   - Legacy MQTT v3.1.1 8-byte binary partition key header (`byte[1] == 0x23`)
%%     with Base64 key encoding & 8-byte payload stripping
%%   - Baosight MQTT topic -> Kafka topic mapping (strips `$share`, group,
%%     topic prefix, `avro`, `json`, joins remaining segments with `.`)
%%   - MQTT wildcard topic matching (`+` and `#`)
%%   - Kafka -> MQTT Sink record conversion & header propagation
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_converter).

-include("emqx_plugin_kafka.hrl").

-export([
    should_forward/2,
    topic_match/2,
    mqtt_to_kafka/2,
    map_mqtt_topic_to_kafka/2,
    resolve_sink_mqtt_topic/3,
    kafka_to_mqtt/3,
    extract_binary_partition_key/1
]).

%%--------------------------------------------------------------------
%% Topic Filter Matching (Source)
%%--------------------------------------------------------------------

-spec should_forward(binary(), map()) -> boolean().
should_forward(Topic, #{enabled := true, topic_filters := Filters, exclude_filters := Excludes}) ->
    MatchesInclude = case Filters of
        [] -> true;
        _ -> lists:any(fun(F) -> topic_match(Topic, F) end, Filters)
    end,
    MatchesInclude andalso
        not lists:any(fun(E) -> topic_match(Topic, E) end, Excludes);
should_forward(_Topic, _SourceCfg) ->
    false.

%% Uses EMQX native `emqx_topic:match/2` when running inside EMQX 6.3.3,
%% with an exact MQTT 3.1.1/5.0 spec-compliant pure Erlang fallback for tests.
-spec topic_match(binary(), binary()) -> boolean().
topic_match(Topic, Filter) when is_binary(Topic), is_binary(Filter) ->
    case erlang:function_exported(emqx_topic, match, 2) of
        true ->
            emqx_topic:match(Topic, Filter);
        false ->
            match_segments(
                binary:split(Topic, <<"/">>, [global]),
                binary:split(Filter, <<"/">>, [global])
            )
    end.

%%--------------------------------------------------------------------
%% MQTT -> Kafka Source Conversion
%%--------------------------------------------------------------------

-spec mqtt_to_kafka(#message{}, map()) -> #kafka_envelope{}.
mqtt_to_kafka(
    #message{
        id = MsgId,
        qos = Qos,
        from = From,
        flags = Flags,
        headers = MsgHeaders,
        topic = MqttTopic,
        payload = RawPayload,
        timestamp = Timestamp
    },
    SourceCfg
) ->
    NowMs = case is_integer(Timestamp) andalso Timestamp > 0 of
        true -> Timestamp;
        false -> erlang:system_time(millisecond)
    end,
    ProtoVer = detect_protocol_version(MsgHeaders),
    Retained = maps:get(retain, Flags, false),
    Duplicate = maps:get(dup, Flags, false),

    BaseHeaders = [
        {<<"mqtt.protocol.version">>, ProtoVer},
        {<<"mqtt.consume.time">>, integer_to_binary(NowMs)},
        {<<"mqtt.message.id">>, encode_msg_id(MsgId)},
        {<<"mqtt.message.topic">>, MqttTopic},
        {<<"mqtt.message.qos">>, integer_to_binary(Qos)},
        {<<"mqtt.message.retained">>, bool_to_bin(Retained)},
        {<<"mqtt.message.duplicate">>, bool_to_bin(Duplicate)},
        {<<"emqx.client.id">>, encode_from(From)}
    ],

    %% 1) Extract MQTT 5.0 properties & User-Properties
    PartitionKeyProp = maps:get(partition_key_property, SourceCfg, ?KAFKA_PARTITION_KEY_PROP),
    Props = extract_mqtt5_properties(MsgHeaders),
    {V5Key, V5Headers} = extract_user_properties(Props, PartitionKeyProp),
    ExtraPropHeaders = extract_mqtt5_meta_headers(Props),

    %% 2) Fallback to legacy v3 8-byte binary partition key header if no v5 key found
    BinaryKeyEnabled = maps:get(binary_partition_key_enabled, SourceCfg, true),
    {FinalKey, FinalPayload, BinaryHeaders} = case {V5Key, BinaryKeyEnabled} of
        {undefined, true} ->
            case extract_binary_partition_key(RawPayload) of
                {ok, ProtoByte, EncodedKey, StrippedPayload} ->
                    {EncodedKey, StrippedPayload, [
                        {<<"partitioned.protocol.version">>, integer_to_binary(ProtoByte)}
                    ]};
                none ->
                    {undefined, RawPayload, []}
            end;
        _ ->
            {V5Key, RawPayload, []}
    end,

    KafkaTopic = map_mqtt_topic_to_kafka(MqttTopic, SourceCfg),
    AllHeaders = BaseHeaders ++ BinaryHeaders ++ ExtraPropHeaders ++ V5Headers,

    #kafka_envelope{
        kafka_topic = KafkaTopic,
        key = FinalKey,
        value = FinalPayload,
        headers = AllHeaders,
        ts = NowMs,
        mqtt_topic = MqttTopic
    }.

%% Mirrors exact topic transformation from kafka-connector-mqtt (v3 + v5):
%%   strips empty segments, `$share`, mqtt_group, strip_topic_prefix, `avro`, `json`
%%   and joins remaining segments with `.`.
-spec map_mqtt_topic_to_kafka(binary(), map()) -> binary().
map_mqtt_topic_to_kafka(MqttTopic, SourceCfg) ->
    case maps:get(kafka_topic_override, SourceCfg, <<>>) of
        Override when is_binary(Override), byte_size(Override) > 0 ->
            Override;
        _ ->
            Group = maps:get(mqtt_group, SourceCfg, <<>>),
            Prefix = maps:get(strip_topic_prefix, SourceCfg, <<>>),
            Segments = binary:split(MqttTopic, <<"/">>, [global]),
            Filtered = [
                Seg || Seg <- Segments,
                Seg =/= <<>>,
                Seg =/= <<"$share">>,
                Seg =/= <<"avro">>,
                Seg =/= <<"json">>,
                (Group =:= <<>> orelse Seg =/= Group),
                (Prefix =:= <<>> orelse Seg =/= Prefix)
            ],
            case Filtered of
                [] -> MqttTopic;
                _ -> iolist_to_binary(lists:join(<<".">>, Filtered))
            end
    end.

%% Legacy Baosight MQTT v3.1.1 binary partition header:
%%   Length > 8 AND byte[1] == 0x23:
%%     byte[0]    -> partitioned.protocol.version
%%     byte[2..3] -> Base64-encoded Kafka partition key
%%     byte[8..]  -> actual message payload
-spec extract_binary_partition_key(binary()) ->
    {ok, byte(), binary(), binary()} | none.
extract_binary_partition_key(
    <<ProtoByte:8, ?BINARY_PARTITION_MAGIC:8, KeyBytes:2/binary, _Reserved:4/binary, Rest/binary>>
) when byte_size(Rest) > 0 ->
    {ok, ProtoByte, base64:encode(KeyBytes), Rest};
extract_binary_partition_key(_) ->
    none.

%%--------------------------------------------------------------------
%% Kafka -> MQTT Sink Conversion
%%--------------------------------------------------------------------

-spec resolve_sink_mqtt_topic(binary(), [{binary(), binary()}], map()) -> binary().
resolve_sink_mqtt_topic(KafkaTopic, KafkaHeaders, SinkCfg) ->
    case lists:keyfind(?SINK_TARGET_TOPIC_HEADER, 1, KafkaHeaders) of
        {_, Target} when is_binary(Target), byte_size(Target) > 0 ->
            Target;
        _ ->
            case maps:get(mqtt_topic, SinkCfg, <<>>) of
                Configured when is_binary(Configured), byte_size(Configured) > 0 ->
                    Configured;
                _ ->
                    binary:replace(KafkaTopic, <<".">>, <<"/">>, [global])
            end
    end.

-spec kafka_to_mqtt(binary(), binary(), {binary() | undefined, binary(), [{binary(), binary()}], map()}) ->
    #message{}.
kafka_to_mqtt(KafkaTopic, TargetMqttTopic, {Key, Payload, KafkaHeaders, SinkCfg}) ->
    Qos = maps:get(mqtt_qos, SinkCfg, 1),
    Retain = maps:get(mqtt_retain, SinkCfg, false),
    UserProps = build_mqtt5_user_props(KafkaTopic, Key, KafkaHeaders),
    Headers = #{
        ?SINK_ORIGIN_HEADER => sink,
        properties => #{
            'User-Property' => UserProps
        }
    },
    Flags = #{retain => Retain, dup => false},
    SafePayload = case Payload of
        undefined -> <<>>;
        Bin when is_binary(Bin) -> Bin;
        Other -> iolist_to_binary(io_lib:format("~p", [Other]))
    end,
    case erlang:function_exported(emqx_message, make, 6) of
        true ->
            emqx_message:make(?APP, Qos, TargetMqttTopic, SafePayload, Flags, Headers);
        false ->
            #message{
                id = integer_to_binary(erlang:unique_integer([positive, monotonic])),
                qos = Qos,
                from = ?APP,
                flags = Flags,
                headers = Headers,
                topic = TargetMqttTopic,
                payload = SafePayload,
                timestamp = erlang:system_time(millisecond)
            }
    end.

%%--------------------------------------------------------------------
%% Internal Helpers
%%--------------------------------------------------------------------

detect_protocol_version(Headers) when is_map(Headers) ->
    case maps:get(proto_ver, Headers, undefined) of
        5 -> <<"v5.0">>;
        <<"5">> -> <<"v5.0">>;
        v5 -> <<"v5.0">>;
        3 -> <<"v3.1.1">>;
        4 -> <<"v3.1.1">>;
        v3 -> <<"v3.1.1">>;
        v4 -> <<"v3.1.1">>;
        _ ->
            case maps:is_key(properties, Headers) of
                true -> <<"v5.0">>;
                false -> <<"v3.1.1">>
            end
    end;
detect_protocol_version(_) ->
    <<"v3.1.1">>.

extract_mqtt5_properties(Headers) when is_map(Headers) ->
    case maps:get(properties, Headers, undefined) of
        Props when is_map(Props) -> Props;
        _ -> #{}
    end;
extract_mqtt5_properties(_) ->
    #{}.

extract_user_properties(Props, PartitionKeyProp) ->
    RawList = case maps:get('User-Property', Props, undefined) of
        L when is_list(L) ->
            L;
        M when is_map(M) ->
            maps:to_list(M);
        _ ->
            case maps:get(<<"User-Property">>, Props, undefined) of
                L2 when is_list(L2) -> L2;
                M2 when is_map(M2) -> maps:to_list(M2);
                _ -> []
            end
    end,
    lists:foldl(
        fun({K, V}, {KeyAcc, HeadersAcc}) ->
            KB = to_binary(K),
            VB = to_binary(V),
            case KB =:= PartitionKeyProp of
                true -> {VB, HeadersAcc};
                false -> {KeyAcc, [{KB, VB} | HeadersAcc]}
            end
        end,
        {undefined, []},
        RawList
    ).

extract_mqtt5_meta_headers(Props) ->
    Candidates = [
        {'Content-Type', <<"mqtt.content.type">>},
        {'Response-Topic', <<"mqtt.response.topic">>},
        {'Correlation-Data', <<"mqtt.correlation.data">>},
        {'Message-Expiry-Interval', <<"mqtt.message.expiry.interval">>}
    ],
    lists:filtermap(
        fun({PropKey, HeaderKey}) ->
            case maps:find(PropKey, Props) of
                {ok, Val} when Val =/= undefined ->
                    {true, {HeaderKey, to_binary(Val)}};
                _ ->
                    false
            end
        end,
        Candidates
    ).

build_mqtt5_user_props(KafkaTopic, Key, KafkaHeaders) ->
    Base = [{<<"kafka.topic">>, KafkaTopic}] ++
        case Key of
            K when is_binary(K), byte_size(K) > 0 ->
                [{?KAFKA_PARTITION_KEY_PROP, K}];
            _ ->
                []
        end,
    Extra = [{to_binary(K), to_binary(V)} || {K, V} <- KafkaHeaders, K =/= ?SINK_TARGET_TOPIC_HEADER],
    Base ++ Extra.

encode_msg_id(undefined) -> <<"0">>;
encode_msg_id(Id) when is_integer(Id) -> integer_to_binary(Id);
encode_msg_id(Id) when is_binary(Id) ->
    %% EMQX GUID is 16-byte binary; hex-encode for clean Kafka string header
    case is_printable_ascii(Id) of
        true -> Id;
        false -> binary:encode_hex(Id, lowercase)
    end;
encode_msg_id(Other) ->
    iolist_to_binary(io_lib:format("~p", [Other])).

encode_from(undefined) -> <<>>;
encode_from(B) when is_binary(B) -> B;
encode_from(A) when is_atom(A) -> atom_to_binary(A, utf8);
encode_from(Other) -> iolist_to_binary(io_lib:format("~p", [Other])).

bool_to_bin(true) -> <<"true">>;
bool_to_bin(_) -> <<"false">>.

to_binary(B) when is_binary(B) -> B;
to_binary(A) when is_atom(A) -> atom_to_binary(A, utf8);
to_binary(I) when is_integer(I) -> integer_to_binary(I);
to_binary(L) when is_list(L) -> unicode:characters_to_binary(L);
to_binary(Other) -> iolist_to_binary(io_lib:format("~p", [Other])).

is_printable_ascii(<<>>) -> true;
is_printable_ascii(<<C, Rest/binary>>) when C >= 32, C =< 126 ->
    is_printable_ascii(Rest);
is_printable_ascii(_) -> false.

%% MQTT wildcard matcher (spec-compliant for `+` and `#`)
match_segments([], []) ->
    true;
match_segments(_, [<<"#">>]) ->
    true;
match_segments([_ | _], []) ->
    false;
match_segments([], [<<"#">> | _]) ->
    true;
match_segments([], [_ | _]) ->
    false;
match_segments([_H | T], [<<"+">> | FT]) ->
    match_segments(T, FT);
match_segments([H | T], [H | FT]) ->
    match_segments(T, FT);
match_segments(_, _) ->
    false.
