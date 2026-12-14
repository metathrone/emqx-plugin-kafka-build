%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Shared records and constants for EMQX 6.3.3 Kafka Bridge Plugin.
%%--------------------------------------------------------------------

-ifndef(EMQX_PLUGIN_KAFKA_HRL).
-define(EMQX_PLUGIN_KAFKA_HRL, true).

-define(APP, emqx_plugin_kafka).
-define(PLUGIN_NAME_VSN, <<"emqx_plugin_kafka-1.0.0">>).

%% Hook priority in EMQX 6.3.x
-ifndef(HP_HIGHEST).
-define(HP_HIGHEST, 1000).
-endif.

%% Persistent term keys (zero-lock O(1) read across all BEAM schedulers)
-define(PT_CONFIG, {?APP, config}).
-define(PT_WORKERS, {?APP, workers}).
-define(PT_RR_REF, {?APP, rr_ref}).
-define(PT_COUNTERS, {?APP, counters}).

%% Loop prevention header key for Sink -> EMQX published messages
-define(SINK_ORIGIN_HEADER, emqx_plugin_kafka_origin).

%% Legacy MQTT v3.1.1 binary partition header magic byte (0x23 = '#')
-define(BINARY_PARTITION_MAGIC, 16#23).

%% MQTT v5.0 User-Property key for Kafka partition key
-define(KAFKA_PARTITION_KEY_PROP, <<"kafka.partition.key">>).

%% Kafka header key for dynamic Sink target MQTT topic override
-define(SINK_TARGET_TOPIC_HEADER, <<"mqtt.target.topic">>).

%% Metrics counter slots (1-based for OTP `counters` module)
-define(CNT_RECEIVED, 1).
-define(CNT_DISPATCHED, 2).
-define(CNT_BATCHES_SENT, 3).
-define(CNT_ACKED, 4).
-define(CNT_DROPPED, 5).
-define(CNT_FAILED, 6).
-define(CNT_SINK_PUBLISHED, 7).
-define(CNT_SINK_FAILED, 8).
-define(CNT_MAX, 8).

%% EMQX #message{} record compatibility definition (matches emqx/include/emqx.hrl in EMQX 5.x/6.x)
-ifndef(EMQX_MESSAGE_RECORD).
-define(EMQX_MESSAGE_RECORD, true).
-record(message, {
    id :: binary() | undefined,
    qos = 0 :: 0 | 1 | 2,
    from :: atom() | binary() | undefined,
    flags = #{} :: map(),
    headers = #{} :: map(),
    topic = <<>> :: binary(),
    payload = <<>> :: binary(),
    timestamp = 0 :: integer(),
    extra = [] :: list() | map()
}).
-endif.

%% Envelope dispatched from EMQX hook process to sharded worker pool
-record(kafka_envelope, {
    kafka_topic :: binary(),
    key :: binary() | undefined,
    value :: binary(),
    headers = [] :: [{binary(), binary()}],
    ts :: integer(),
    mqtt_topic :: binary()
}).

-endif.
