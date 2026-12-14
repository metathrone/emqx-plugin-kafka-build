%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% High-concurrency dynamic Kafka producer manager built on `wolff`.
%% Supports multi-client connection pooling, SASL/TLS, and ETS-cached
%% lock-free topic producer lookup (`read_concurrency => true`).
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_producer).

-behaviour(gen_server).

-include("emqx_plugin_kafka.hrl").

-export([
    start_link/0,
    produce_batch/3,
    handle_ack/3,
    status/0
]).

-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2
]).

-define(SERVER, ?MODULE).
-define(PRODUCER_ETS, emqx_plugin_kafka_producers_ets).

-record(state, {
    kafka_cfg :: map(),
    client_ids = [] :: [binary()],
    pool_size = 1 :: pos_integer()
}).

%%--------------------------------------------------------------------
%% Public API
%%--------------------------------------------------------------------

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

%% Non-blocking async batch produce called directly by sharded workers.
%% Uses ETS `read_concurrency` fast path; only calls gen_server on first-seen topic.
-spec produce_batch(binary(), [map()], pos_integer()) -> ok | {error, term()}.
produce_batch(KafkaTopic, Batch, WorkerIdx) when is_binary(KafkaTopic), is_list(Batch) ->
    case lookup_producers(KafkaTopic, WorkerIdx) of
        {ok, Producers} ->
            do_wolff_send(Producers, KafkaTopic, Batch);
        {error, Reason} ->
            emqx_plugin_kafka_metrics:inc(?CNT_FAILED, length(Batch)),
            {error, Reason}
    end.

-spec status() -> map().
status() ->
    gen_server:call(?SERVER, status, 5000).

%%--------------------------------------------------------------------
%% gen_server Callbacks
%%--------------------------------------------------------------------

init([]) ->
    process_flag(trap_exit, true),
    ets:new(?PRODUCER_ETS, [
        named_table,
        set,
        public,
        {read_concurrency, true}
    ]),
    #{kafka := KafkaCfg} = emqx_plugin_kafka_config:get(),
    PoolSize = maps:get(connection_pool_size, KafkaCfg, 4),
    ClientIds = start_wolff_clients(KafkaCfg, PoolSize),
    {ok, #state{
        kafka_cfg = KafkaCfg,
        client_ids = ClientIds,
        pool_size = max(1, length(ClientIds))
    }}.

handle_call({ensure_producers, KafkaTopic, Slot}, _From, #state{
    kafka_cfg = KafkaCfg,
    client_ids = ClientIds,
    pool_size = PoolSize
} = State) ->
    RealSlot = ((Slot - 1) rem PoolSize) + 1,
    Key = {KafkaTopic, RealSlot},
    case ets:lookup(?PRODUCER_ETS, Key) of
        [{_, Producers}] ->
            {reply, {ok, Producers}, State};
        [] ->
            ClientId = lists:nth(RealSlot, ClientIds),
            ProducerCfg = build_producer_cfg(KafkaCfg, RealSlot),
            case wolff:start_producers(ClientId, KafkaTopic, ProducerCfg) of
                {ok, Producers} ->
                    ets:insert(?PRODUCER_ETS, {Key, Producers}),
                    {reply, {ok, Producers}, State};
                {error, Reason} ->
                    logger:error("[emqx_plugin_kafka] failed to start wolff producers for topic ~s: ~p",
                        [KafkaTopic, Reason]),
                    {reply, {error, Reason}, State}
            end
    end;

handle_call(status, _From, #state{client_ids = ClientIds, pool_size = PoolSize} = State) ->
    TopicCount = ets:info(?PRODUCER_ETS, size),
    {reply, #{
        connection_pool_size => PoolSize,
        clients => ClientIds,
        active_topic_producers => TopicCount
    }, State};

handle_call(_Req, _From, State) ->
    {reply, {error, unknown_request}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #state{client_ids = ClientIds}) ->
    ets:foldl(
        fun({_Key, Producers}, ok) ->
            catch wolff:stop_producers(Producers),
            ok
        end,
        ok,
        ?PRODUCER_ETS
    ),
    lists:foreach(
        fun(ClientId) ->
            catch wolff:stop_and_delete_supervised_client(ClientId)
        end,
        ClientIds
    ),
    catch ets:delete(?PRODUCER_ETS),
    ok.

%%--------------------------------------------------------------------
%% Internal Helpers
%%--------------------------------------------------------------------

lookup_producers(KafkaTopic, WorkerIdx) ->
    PoolSize = maps:get(connection_pool_size, maps:get(kafka, emqx_plugin_kafka_config:get()), 4),
    Slot = ((WorkerIdx - 1) rem max(1, PoolSize)) + 1,
    case ets:lookup(?PRODUCER_ETS, {KafkaTopic, Slot}) of
        [{_, Producers}] ->
            {ok, Producers};
        [] ->
            gen_server:call(?SERVER, {ensure_producers, KafkaTopic, Slot}, 15000)
    end.

-spec handle_ack(non_neg_integer(), integer(), non_neg_integer()) -> ok.
handle_ack(_Partition, _BaseOffset, BatchLen) ->
    emqx_plugin_kafka_metrics:inc(?CNT_ACKED, BatchLen),
    ok.

do_wolff_send(Producers, KafkaTopic, Batch) ->
    BatchLen = length(Batch),
    emqx_plugin_kafka_metrics:inc(?CNT_BATCHES_SENT),
    AckFun = {fun ?MODULE:handle_ack/3, [BatchLen]},
    try
        _ = wolff:send(Producers, Batch, AckFun),
        ok
    catch
        Class:Reason ->
            emqx_plugin_kafka_metrics:inc(?CNT_FAILED, BatchLen),
            logger:error("[emqx_plugin_kafka] wolff:send failed for topic ~s: ~p:~p",
                [KafkaTopic, Class, Reason]),
            {error, {Class, Reason}}
    end.

start_wolff_clients(KafkaCfg, PoolSize) ->
    Endpoints = maps:get(endpoints, KafkaCfg, [{"127.0.0.1", 9092}]),
    ClientCfg = build_client_cfg(KafkaCfg),
    lists:map(
        fun(Idx) ->
            ClientId = iolist_to_binary([<<"emqx_plugin_kafka_client_">>, integer_to_binary(Idx)]),
            case wolff:ensure_supervised_client(ClientId, Endpoints, ClientCfg) of
                {ok, _Pid} ->
                    ClientId;
                {error, {already_started, _Pid}} ->
                    ClientId;
                {error, Reason} ->
                    logger:error("[emqx_plugin_kafka] failed to start wolff client ~s: ~p",
                        [ClientId, Reason]),
                    ClientId
            end
        end,
        lists:seq(1, PoolSize)
    ).

build_client_cfg(KafkaCfg) ->
    Base = #{
        connection_strategy => per_partition,
        min_metadata_refresh_interval => 3000,
        request_timeout => maps:get(request_timeout_ms, KafkaCfg, 30000)
    },
    WithSsl = case maps:get(ssl_enabled, KafkaCfg, false) of
        true -> Base#{ssl => true};
        false -> Base
    end,
    case maps:get(sasl_mechanism, KafkaCfg, none) of
        none ->
            WithSsl;
        Mech ->
            User = maps:get(sasl_username, KafkaCfg, <<>>),
            Pass = maps:get(sasl_password, KafkaCfg, <<>>),
            WithSsl#{sasl => {Mech, User, Pass}}
    end.

build_producer_cfg(KafkaCfg, Slot) ->
    Base = #{
        partitioner => maps:get(partitioner, KafkaCfg, first_key_dispatch),
        required_acks => maps:get(required_acks, KafkaCfg, leader_only),
        compression => maps:get(compression, KafkaCfg, snappy),
        max_batch_bytes => maps:get(max_batch_bytes, KafkaCfg, 1048576),
        max_linger_ms => 5,
        max_linger_count => 500
    },
    case maps:get(replayq_dir, KafkaCfg, <<>>) of
        Dir when is_binary(Dir), byte_size(Dir) > 0 ->
            SubDir = filename:join(binary_to_list(Dir), "pool_" ++ integer_to_list(Slot)),
            Base#{replayq_dir => SubDir};
        _ ->
            Base
    end.
