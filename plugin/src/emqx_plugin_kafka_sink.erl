%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% High-concurrency Kafka -> MQTT Sink bridge built on
%% `brod_group_subscriber_v2`.
%% Spawns one independent BEAM process per assigned Kafka partition
%% (parallel across partitions, strictly FIFO within each partition)
%% and publishes directly into EMQX 6.3.3 via `emqx:publish/1` with
%% loop-prevention headers.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_sink).

-behaviour(brod_group_subscriber_v2).

-include("emqx_plugin_kafka.hrl").

-export([
    start_link/2
]).

-export([
    init/2,
    handle_message/2
]).

-define(BROD_CLIENT_ID, emqx_plugin_kafka_sink_client).

-record(sink_state, {
    topic :: binary(),
    partition :: non_neg_integer(),
    sink_cfg :: map()
}).

%%--------------------------------------------------------------------
%% Public API
%%--------------------------------------------------------------------

-spec start_link(map(), map()) -> {ok, pid()} | {error, term()}.
start_link(KafkaCfg, SinkCfg) ->
    Endpoints = maps:get(endpoints, KafkaCfg, [{"127.0.0.1", 9092}]),
    ClientCfg = build_brod_client_cfg(KafkaCfg),
    case ensure_brod_client(Endpoints, ClientCfg) of
        ok ->
            GroupId = maps:get(group_id, SinkCfg, <<"emqx-plugin-kafka-sink">>),
            Topics = maps:get(kafka_topics, SinkCfg, []),
            BeginOffset = maps:get(begin_offset, SinkCfg, latest),
            CommitInterval = maps:get(offset_commit_interval_seconds, SinkCfg, 5),

            SubscriberCfg = #{
                client => ?BROD_CLIENT_ID,
                group_id => GroupId,
                topics => Topics,
                cb_module => ?MODULE,
                message_type => message,
                init_data => SinkCfg,
                consumer_config => [
                    {begin_offset, BeginOffset}
                ],
                group_config => [
                    {offset_commit_policy, commit_to_kafka_v2},
                    {offset_commit_interval_seconds, CommitInterval},
                    {rejoin_delay_seconds, 5}
                ]
            },
            brod_group_subscriber_v2:start_link(SubscriberCfg);
        {error, Reason} ->
            {error, Reason}
    end.

%%--------------------------------------------------------------------
%% brod_group_subscriber_v2 Callbacks
%%--------------------------------------------------------------------

init(#{topic := Topic, partition := Partition}, SinkCfg) ->
    {ok, #sink_state{
        topic = Topic,
        partition = Partition,
        sink_cfg = SinkCfg
    }}.

handle_message(KafkaMsg, #sink_state{topic = KafkaTopic, sink_cfg = SinkCfg} = State) ->
    {Key, Value, Headers} = extract_kafka_record(KafkaMsg),
    TargetMqttTopic = emqx_plugin_kafka_converter:resolve_sink_mqtt_topic(
        KafkaTopic, Headers, SinkCfg
    ),
    MqttMsg = emqx_plugin_kafka_converter:kafka_to_mqtt(
        KafkaTopic, TargetMqttTopic, {Key, Value, Headers, SinkCfg}
    ),
    try
        _ = emqx:publish(MqttMsg),
        emqx_plugin_kafka_metrics:inc(?CNT_SINK_PUBLISHED),
        {ok, commit, State}
    catch
        Class:Reason ->
            emqx_plugin_kafka_metrics:inc(?CNT_SINK_FAILED),
            logger:error("[emqx_plugin_kafka] sink publish failed for topic ~s: ~p:~p",
                [TargetMqttTopic, Class, Reason]),
            {ok, commit, State}
    end.

%%--------------------------------------------------------------------
%% Internal Helpers
%%--------------------------------------------------------------------

ensure_brod_client(Endpoints, ClientCfg) ->
    case brod:start_client(Endpoints, ?BROD_CLIENT_ID, ClientCfg) of
        ok -> ok;
        {error, {already_started, _}} -> ok;
        {error, Reason} ->
            logger:error("[emqx_plugin_kafka] failed to start brod client: ~p", [Reason]),
            {error, Reason}
    end.

build_brod_client_cfg(KafkaCfg) ->
    SslOpt = case maps:get(ssl_enabled, KafkaCfg, false) of
        true -> [{ssl, true}];
        false -> []
    end,
    SaslOpt = case maps:get(sasl_mechanism, KafkaCfg, none) of
        none ->
            [];
        Mech ->
            User = maps:get(sasl_username, KafkaCfg, <<>>),
            Pass = maps:get(sasl_password, KafkaCfg, <<>>),
            [{sasl, {Mech, User, Pass}}]
    end,
    [{auto_start_producers, false}] ++ SslOpt ++ SaslOpt.

%% Extracts key, value, and headers from brod `#kafka_message{}` tuple without
%% coupling to compile-time header layout changes across brod versions.
extract_kafka_record(Msg) when is_tuple(Msg), element(1, Msg) =:= kafka_message ->
    Key = element(3, Msg),
    Value = element(4, Msg),
    Headers = case tuple_size(Msg) >= 7 of
        true ->
            case element(7, Msg) of
                H when is_list(H) -> H;
                _ -> []
            end;
        false ->
            []
    end,
    {Key, Value, Headers};
extract_kafka_record(#{value := Value} = Map) ->
    {maps:get(key, Map, undefined), Value, maps:get(headers, Map, [])};
extract_kafka_record(_) ->
    {undefined, <<>>, []}.
