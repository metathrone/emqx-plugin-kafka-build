%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% Sharded high-concurrency batching worker process.
%% Each worker runs independently on its own BEAM scheduler slot,
%% accumulates Kafka envelopes per destination topic, and flushes
%% asynchronously when reaching `batch_size`, `batch_bytes`, or
%% `linger_ms`.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_worker).

-behaviour(gen_server).

-include("emqx_plugin_kafka.hrl").

-export([
    start_link/2,
    start_link/3,
    start_link/4,
    worker_name/1,
    flush/1
]).

-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2
]).

-record(state, {
    worker_idx :: pos_integer(),
    send_fun :: fun((binary(), [map()], pos_integer()) -> ok | {error, term()}),
    batch_size :: pos_integer(),
    batch_bytes :: pos_integer(),
    linger_ms :: pos_integer(),
    %% Map of KafkaTopic -> {RevMsgs, Count, Bytes}
    buffers = #{} :: #{binary() => {[map()], non_neg_integer(), non_neg_integer()}},
    total_count = 0 :: non_neg_integer(),
    timer_ref = undefined :: reference() | undefined
}).

%%--------------------------------------------------------------------
%% Public API
%%--------------------------------------------------------------------

-spec worker_name(pos_integer()) -> atom().
worker_name(WorkerIdx) when is_integer(WorkerIdx), WorkerIdx > 0 ->
    list_to_atom("emqx_plugin_kafka_worker_" ++ integer_to_list(WorkerIdx)).

-spec start_link(pos_integer(), map()) -> {ok, pid()} | {error, term()}.
start_link(WorkerIdx, SourceCfg) ->
    start_link(worker_name(WorkerIdx), WorkerIdx, SourceCfg, fun emqx_plugin_kafka_producer:produce_batch/3).

-spec start_link(pos_integer(), map(), fun((binary(), [map()], pos_integer()) -> ok | {error, term()})) ->
    {ok, pid()} | {error, term()}.
start_link(WorkerIdx, SourceCfg, SendFun) ->
    start_link(worker_name(WorkerIdx), WorkerIdx, SourceCfg, SendFun).

-spec start_link(atom(), pos_integer(), map(), fun((binary(), [map()], pos_integer()) -> ok | {error, term()})) ->
    {ok, pid()} | {error, term()}.
start_link(RegName, WorkerIdx, SourceCfg, SendFun) ->
    gen_server:start_link({local, RegName}, ?MODULE, {WorkerIdx, SourceCfg, SendFun}, []).

-spec flush(pid() | atom()) -> ok.
flush(Worker) ->
    gen_server:call(Worker, flush, 10000).

%%--------------------------------------------------------------------
%% gen_server Callbacks
%%--------------------------------------------------------------------

init({WorkerIdx, SourceCfg, SendFun}) ->
    process_flag(trap_exit, true),
    {ok, #state{
        worker_idx = WorkerIdx,
        send_fun = SendFun,
        batch_size = maps:get(batch_size, SourceCfg, 500),
        batch_bytes = maps:get(batch_bytes, SourceCfg, 524288),
        linger_ms = maps:get(linger_ms, SourceCfg, 10)
    }}.

handle_call({enqueue_sync, #kafka_envelope{} = Env}, _From, State) ->
    State1 = enqueue_envelope(Env, State),
    {reply, ok, State1};

handle_call(flush, _From, State) ->
    State1 = flush_all(State),
    {reply, ok, State1};

handle_call(_Req, _From, State) ->
    {reply, {error, unknown_request}, State}.

handle_cast({enqueue, #kafka_envelope{} = Env}, State) ->
    {noreply, enqueue_envelope(Env, State)};

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(linger_flush, State) ->
    State1 = State#state{timer_ref = undefined},
    {noreply, flush_all(State1)};

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    _ = flush_all(State),
    ok.

%%--------------------------------------------------------------------
%% Internal Micro-Batching Logic
%%--------------------------------------------------------------------

enqueue_envelope(#kafka_envelope{
    kafka_topic = Topic,
    key = Key,
    value = Value,
    headers = Headers,
    ts = Ts
}, #state{
    buffers = Buffers,
    total_count = TotalCount,
    batch_size = MaxCount,
    batch_bytes = MaxBytes
} = State) ->
    Msg = build_wolff_msg(Key, Value, Headers, Ts),
    MsgBytes = estimate_bytes(Key, Value),
    {RevList, Count, Bytes} = maps:get(Topic, Buffers, {[], 0, 0}),
    NewRevList = [Msg | RevList],
    NewCount = Count + 1,
    NewBytes = Bytes + MsgBytes,
    emqx_plugin_kafka_metrics:inc(?CNT_DISPATCHED),

    case NewCount >= MaxCount orelse NewBytes >= MaxBytes of
        true ->
            %% Flush this topic immediately; preserve FIFO order via lists:reverse/1
            flush_topic(Topic, lists:reverse(NewRevList), State),
            NewBuffers = maps:remove(Topic, Buffers),
            NewTotal = max(0, TotalCount - Count),
            maybe_cancel_timer(State#state{buffers = NewBuffers, total_count = NewTotal});
        false ->
            NewBuffers = Buffers#{Topic => {NewRevList, NewCount, NewBytes}},
            State1 = State#state{buffers = NewBuffers, total_count = TotalCount + 1},
            ensure_linger_timer(State1)
    end.

flush_all(#state{buffers = Buffers} = State) when map_size(Buffers) =:= 0 ->
    maybe_cancel_timer(State);
flush_all(#state{buffers = Buffers} = State) ->
    maps:foreach(
        fun(Topic, {RevList, _Count, _Bytes}) ->
            flush_topic(Topic, lists:reverse(RevList), State)
        end,
        Buffers
    ),
    maybe_cancel_timer(State#state{buffers = #{}, total_count = 0}).

flush_topic(_Topic, [], _State) ->
    ok;
flush_topic(Topic, OrderedBatch, #state{worker_idx = WorkerIdx, send_fun = SendFun}) ->
    _ = SendFun(Topic, OrderedBatch, WorkerIdx),
    ok.

ensure_linger_timer(#state{timer_ref = undefined, linger_ms = LingerMs} = State) ->
    Ref = erlang:send_after(LingerMs, self(), linger_flush),
    State#state{timer_ref = Ref};
ensure_linger_timer(State) ->
    State.

maybe_cancel_timer(#state{total_count = 0, timer_ref = Ref} = State) when Ref =/= undefined ->
    _ = erlang:cancel_timer(Ref),
    State#state{timer_ref = undefined};
maybe_cancel_timer(State) ->
    State.

build_wolff_msg(undefined, Value, Headers, Ts) ->
    #{value => Value, headers => Headers, ts => Ts};
build_wolff_msg(Key, Value, Headers, Ts) ->
    #{key => Key, value => Value, headers => Headers, ts => Ts}.

estimate_bytes(undefined, Value) when is_binary(Value) ->
    byte_size(Value) + 64;
estimate_bytes(Key, Value) when is_binary(Key), is_binary(Value) ->
    byte_size(Key) + byte_size(Value) + 64;
estimate_bytes(_, _) ->
    128.
