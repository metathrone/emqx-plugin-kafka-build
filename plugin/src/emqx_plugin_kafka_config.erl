%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Configuration loader & hot-reload manager for EMQX 6.3.3.
%% Stores compiled runtime configuration in `persistent_term` so the
%% hot `message.publish` hook path performs zero locks and zero copies.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_config).

-include("emqx_plugin_kafka.hrl").

-export([
    load/0,
    get/0,
    put/1,
    normalize/1,
    on_config_changed/2,
    parse_endpoints/1,
    parse_topic_list/1,
    default_config/0
]).

-spec load() -> map().
load() ->
    Raw = load_raw_config(),
    Compiled = normalize(Raw),
    persistent_term:put(?PT_CONFIG, Compiled),
    Compiled.

-spec get() -> map().
get() ->
    case persistent_term:get(?PT_CONFIG, undefined) of
        undefined -> load();
        Cfg -> Cfg
    end.

-spec put(map()) -> ok.
put(RawOrCompiled) when is_map(RawOrCompiled) ->
    Compiled = normalize(RawOrCompiled),
    persistent_term:put(?PT_CONFIG, Compiled),
    ok.

%% EMQX 6.3.3 Dashboard / REST API dynamic plugin config update hook
-spec on_config_changed(map(), map()) -> ok.
on_config_changed(_OldConfig, NewConfig) ->
    Compiled = normalize(NewConfig),
    persistent_term:put(?PT_CONFIG, Compiled),
    logger:info("[emqx_plugin_kafka] configuration reloaded dynamically"),
    ok.

-spec default_config() -> map().
default_config() ->
    #{
        <<"kafka">> => #{
            <<"bootstrap_servers">> => <<"127.0.0.1:9092">>,
            <<"connection_pool_size">> => 4,
            <<"sasl_mechanism">> => <<"none">>,
            <<"sasl_username">> => <<>>,
            <<"sasl_password">> => <<>>,
            <<"ssl_enabled">> => false,
            <<"required_acks">> => <<"leader_only">>,
            <<"compression">> => <<"snappy">>,
            <<"partitioner">> => <<"first_key_dispatch">>,
            <<"max_batch_bytes">> => 1048576,
            <<"request_timeout_ms">> => 30000,
            <<"replayq_dir">> => <<>>
        },
        <<"source">> => #{
            <<"enabled">> => true,
            <<"topic_filters">> => <<"json/#;avro/#">>,
            <<"exclude_filters">> => <<>>,
            <<"mqtt_group">> => <<>>,
            <<"strip_topic_prefix">> => <<>>,
            <<"kafka_topic_override">> => <<>>,
            <<"message_type">> => <<"avro">>,
            <<"binary_partition_key_enabled">> => true,
            <<"partition_key_property">> => ?KAFKA_PARTITION_KEY_PROP,
            <<"worker_pool_size">> => 0,
            <<"ordering_mode">> => <<"topic">>,
            <<"batch_size">> => 500,
            <<"batch_bytes">> => 524288,
            <<"linger_ms">> => 10,
            <<"max_queue_len">> => 50000,
            <<"overflow_strategy">> => <<"drop_newest">>
        },
        <<"sink">> => #{
            <<"enabled">> => false,
            <<"group_id">> => <<"emqx-plugin-kafka-sink">>,
            <<"kafka_topics">> => <<>>,
            <<"mqtt_topic">> => <<>>,
            <<"mqtt_qos">> => 1,
            <<"mqtt_retain">> => false,
            <<"begin_offset">> => <<"latest">>,
            <<"offset_commit_interval_seconds">> => 5
        }
    }.

-spec normalize(map()) -> map().
normalize(Raw) ->
    Defaults = default_config(),
    KafkaRaw = merge_section(<<"kafka">>, Raw, Defaults),
    SourceRaw = merge_section(<<"source">>, Raw, Defaults),
    SinkRaw = merge_section(<<"sink">>, Raw, Defaults),

    WorkerPoolRaw = to_int(get_val(<<"worker_pool_size">>, SourceRaw, 0), 0),
    WorkerPoolSize = case WorkerPoolRaw of
        N when N > 0 -> N;
        _ -> max(4, erlang:system_info(schedulers_online) * 2)
    end,

    TopicFilters = parse_topic_list(get_val(<<"topic_filters">>, SourceRaw, <<>>)),
    ExcludeFilters = parse_topic_list(get_val(<<"exclude_filters">>, SourceRaw, <<>>)),
    StripPrefix = resolve_strip_prefix(
        to_bin(get_val(<<"strip_topic_prefix">>, SourceRaw, <<>>)),
        TopicFilters
    ),

    #{
        kafka => #{
            endpoints => parse_endpoints(to_bin(get_val(<<"bootstrap_servers">>, KafkaRaw, <<"127.0.0.1:9092">>))),
            connection_pool_size => max(1, to_int(get_val(<<"connection_pool_size">>, KafkaRaw, 4), 4)),
            sasl_mechanism => parse_sasl_mechanism(to_bin(get_val(<<"sasl_mechanism">>, KafkaRaw, <<"none">>))),
            sasl_username => to_bin(get_val(<<"sasl_username">>, KafkaRaw, <<>>)),
            sasl_password => to_bin(get_val(<<"sasl_password">>, KafkaRaw, <<>>)),
            ssl_enabled => to_bool(get_val(<<"ssl_enabled">>, KafkaRaw, false)),
            required_acks => parse_required_acks(to_bin(get_val(<<"required_acks">>, KafkaRaw, <<"leader_only">>))),
            compression => parse_compression(to_bin(get_val(<<"compression">>, KafkaRaw, <<"snappy">>))),
            partitioner => parse_partitioner(to_bin(get_val(<<"partitioner">>, KafkaRaw, <<"first_key_dispatch">>))),
            max_batch_bytes => max(1024, to_int(get_val(<<"max_batch_bytes">>, KafkaRaw, 1048576), 1048576)),
            request_timeout_ms => max(1000, to_int(get_val(<<"request_timeout_ms">>, KafkaRaw, 30000), 30000)),
            replayq_dir => to_bin(get_val(<<"replayq_dir">>, KafkaRaw, <<>>))
        },
        source => #{
            enabled => to_bool(get_val(<<"enabled">>, SourceRaw, true)),
            topic_filters => TopicFilters,
            exclude_filters => ExcludeFilters,
            mqtt_group => to_bin(get_val(<<"mqtt_group">>, SourceRaw, <<>>)),
            strip_topic_prefix => StripPrefix,
            kafka_topic_override => to_bin(get_val(<<"kafka_topic_override">>, SourceRaw, <<>>)),
            message_type => to_bin(get_val(<<"message_type">>, SourceRaw, <<"avro">>)),
            binary_partition_key_enabled => to_bool(get_val(<<"binary_partition_key_enabled">>, SourceRaw, true)),
            partition_key_property => to_bin(get_val(<<"partition_key_property">>, SourceRaw, ?KAFKA_PARTITION_KEY_PROP)),
            worker_pool_size => WorkerPoolSize,
            ordering_mode => parse_ordering_mode(to_bin(get_val(<<"ordering_mode">>, SourceRaw, <<"topic">>))),
            batch_size => max(1, to_int(get_val(<<"batch_size">>, SourceRaw, 500), 500)),
            batch_bytes => max(1024, to_int(get_val(<<"batch_bytes">>, SourceRaw, 524288), 524288)),
            linger_ms => max(1, to_int(get_val(<<"linger_ms">>, SourceRaw, 10), 10)),
            max_queue_len => max(100, to_int(get_val(<<"max_queue_len">>, SourceRaw, 50000), 50000)),
            overflow_strategy => parse_overflow_strategy(to_bin(get_val(<<"overflow_strategy">>, SourceRaw, <<"drop_newest">>)))
        },
        sink => #{
            enabled => to_bool(get_val(<<"enabled">>, SinkRaw, false)),
            group_id => to_bin(get_val(<<"group_id">>, SinkRaw, <<"emqx-plugin-kafka-sink">>)),
            kafka_topics => parse_topic_list(get_val(<<"kafka_topics">>, SinkRaw, <<>>)),
            mqtt_topic => to_bin(get_val(<<"mqtt_topic">>, SinkRaw, <<>>)),
            mqtt_qos => clamp_qos(to_int(get_val(<<"mqtt_qos">>, SinkRaw, 1), 1)),
            mqtt_retain => to_bool(get_val(<<"mqtt_retain">>, SinkRaw, false)),
            begin_offset => parse_begin_offset(to_bin(get_val(<<"begin_offset">>, SinkRaw, <<"latest">>))),
            offset_commit_interval_seconds => max(1, to_int(get_val(<<"offset_commit_interval_seconds">>, SinkRaw, 5), 5))
        }
    }.

-spec parse_endpoints(binary() | string()) -> [{string(), inet:port_number()}].
parse_endpoints(Raw) when is_list(Raw) ->
    parse_endpoints(list_to_binary(Raw));
parse_endpoints(Raw) when is_binary(Raw) ->
    Parts = [string:trim(P) || P <- binary:split(Raw, <<",">>, [global, trim_all])],
    lists:filtermap(fun parse_single_endpoint/1, Parts).

-spec parse_topic_list(binary() | string() | [binary()]) -> [binary()].
parse_topic_list(List) when is_list(List) ->
    case io_lib:printable_unicode_list(List) of
        true ->
            parse_topic_list(list_to_binary(List));
        false ->
            [to_bin(Item) || Item <- List, to_bin(Item) =/= <<>>]
    end;
parse_topic_list(Bin) when is_binary(Bin) ->
    Parts = binary:split(Bin, [<<";">>, <<",">>], [global, trim_all]),
    [Trimmed || P <- Parts, (Trimmed = string:trim(P)) =/= <<>>];
parse_topic_list(_) ->
    [].

%%--------------------------------------------------------------------
%% Internal helpers
%%--------------------------------------------------------------------

load_raw_config() ->
    case try_load_emqx_plugin_config() of
        {ok, Cfg} when is_map(Cfg) ->
            Cfg;
        _ ->
            case try_load_hocon_file() of
                {ok, Cfg} when is_map(Cfg) -> Cfg;
                _ -> default_config()
            end
    end.

try_load_emqx_plugin_config() ->
    case erlang:function_exported(emqx_plugins, get_config, 1) of
        true ->
            try
                case emqx_plugins:get_config(?PLUGIN_NAME_VSN) of
                    {ok, Cfg} when is_map(Cfg) -> {ok, Cfg};
                    Cfg when is_map(Cfg) -> {ok, Cfg};
                    _ -> error
                end
            catch
                _:_ -> error
            end;
        false ->
            error
    end.

try_load_hocon_file() ->
    PrivDir = case code:priv_dir(?APP) of
        {error, _} -> "priv";
        Dir -> Dir
    end,
    Path = filename:join(PrivDir, "config.hocon"),
    case filelib:is_file(Path) of
        true ->
            try
                hocon:load(Path)
            catch
                _:Reason ->
                    logger:warning("[emqx_plugin_kafka] failed to parse ~s: ~p", [Path, Reason]),
                    error
            end;
        false ->
            error
    end.

merge_section(Key, Raw, Defaults) ->
    DefaultSec = maps:get(Key, Defaults, #{}),
    AtomKey = binary_to_atom(Key, utf8),
    UserSec = case maps:find(Key, Raw) of
        {ok, V} when is_map(V) -> V;
        _ -> maps:get(AtomKey, Raw, #{})
    end,
    maps:merge(DefaultSec, normalize_map_keys(UserSec)).

normalize_map_keys(Map) ->
    maps:fold(
        fun(K, V, Acc) ->
            Acc#{to_bin(K) => V}
        end,
        #{},
        Map
    ).

get_val(Key, Map, Default) ->
    maps:get(Key, Map, Default).

parse_single_endpoint(<<>>) ->
    false;
parse_single_endpoint(Entry) ->
    case binary:split(Entry, <<":">>) of
        [Host, PortBin] ->
            HostStr = binary_to_list(string:trim(Host)),
            Port = to_int(string:trim(PortBin), 9092),
            {true, {HostStr, Port}};
        [Host] ->
            {true, {binary_to_list(string:trim(Host)), 9092}};
        _ ->
            false
    end.

resolve_strip_prefix(<<>>, _Filters) ->
    <<>>;
resolve_strip_prefix(Prefix, _Filters) ->
    Prefix.

parse_sasl_mechanism(<<"plain">>) -> plain;
parse_sasl_mechanism(<<"scram_sha_256">>) -> scram_sha_256;
parse_sasl_mechanism(<<"scram_sha_512">>) -> scram_sha_512;
parse_sasl_mechanism(_) -> none.

parse_required_acks(<<"none">>) -> none;
parse_required_acks(<<"0">>) -> none;
parse_required_acks(<<"all_isr">>) -> all_isr;
parse_required_acks(<<"all">>) -> all_isr;
parse_required_acks(<<"-1">>) -> all_isr;
parse_required_acks(_) -> leader_only.

parse_compression(<<"gzip">>) -> gzip;
parse_compression(<<"no_compression">>) -> no_compression;
parse_compression(<<"none">>) -> no_compression;
parse_compression(_) -> snappy.

parse_partitioner(<<"random">>) -> random;
parse_partitioner(_) -> first_key_dispatch.

parse_ordering_mode(<<"key">>) -> key;
parse_ordering_mode(<<"round_robin">>) -> round_robin;
parse_ordering_mode(_) -> topic.

parse_overflow_strategy(<<"block_sync">>) -> block_sync;
parse_overflow_strategy(_) -> drop_newest.

parse_begin_offset(<<"earliest">>) -> earliest;
parse_begin_offset(_) -> latest.

clamp_qos(Q) when Q =< 0 -> 0;
clamp_qos(1) -> 1;
clamp_qos(_) -> 2.

to_bin(B) when is_binary(B) -> B;
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8);
to_bin(L) when is_list(L) -> unicode:characters_to_binary(L);
to_bin(I) when is_integer(I) -> integer_to_binary(I);
to_bin(_) -> <<>>.

to_int(I, _Default) when is_integer(I) -> I;
to_int(B, Default) when is_binary(B) ->
    try binary_to_integer(B) catch _:_ -> Default end;
to_int(L, Default) when is_list(L) ->
    try list_to_integer(L) catch _:_ -> Default end;
to_int(_, Default) -> Default.

to_bool(true) -> true;
to_bool(<<"true">>) -> true;
to_bool("true") -> true;
to_bool(1) -> true;
to_bool(_) -> false.
