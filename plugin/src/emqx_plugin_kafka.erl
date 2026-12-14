%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% EMQX 6.3.3 Plugin Hook Entry Point.
%% Intercepts `'message.publish'` on the zero-blocking hot path and
%% dispatches matching messages into the sharded multi-worker pool.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka).

-include("emqx_plugin_kafka.hrl").

-export([
    load/1,
    unload/0,
    on_message_publish/2,
    on_config_changed/2,
    stats/0
]).

-spec load(list()) -> ok.
load(Env) ->
    hook('message.publish', {?MODULE, on_message_publish, [Env]}),
    logger:info("[emqx_plugin_kafka] loaded EMQX 6.3.3 hooks (worker_pool_size=~p)",
        [emqx_plugin_kafka_dispatcher:pool_size()]),
    ok.

-spec unload() -> ok.
unload() ->
    unhook('message.publish', {?MODULE, on_message_publish}),
    emqx_plugin_kafka_dispatcher:flush_all(),
    logger:info("[emqx_plugin_kafka] unloaded hooks and flushed pending batches"),
    ok.

%% EMQX 6.3.3 dynamic configuration reload callback
-spec on_config_changed(map(), map()) -> ok.
on_config_changed(OldConfig, NewConfig) ->
    emqx_plugin_kafka_config:on_config_changed(OldConfig, NewConfig).

-spec stats() -> map().
stats() ->
    emqx_plugin_kafka_metrics:snapshot().

%%--------------------------------------------------------------------
%% Hot Path: `'message.publish'` Hook Callback
%%
%% Runs inside the publishing MQTT client's BEAM process.
%% MUST remain non-blocking and lock-free:
%%   1) Skip `$SYS/` internal broker messages & Sink-originated messages
%%   2) O(1) `persistent_term` config read & topic filter match
%%   3) Convert to `#kafka_envelope{}` and async-cast to sharded worker
%%--------------------------------------------------------------------
-spec on_message_publish(#message{}, list()) -> {ok, #message{}}.
on_message_publish(#message{topic = <<"$SYS/", _/binary>>} = Message, _Env) ->
    {ok, Message};
on_message_publish(#message{topic = Topic, headers = Headers} = Message, _Env) ->
    case is_sink_echo(Headers) of
        true ->
            {ok, Message};
        false ->
            #{source := SourceCfg} = emqx_plugin_kafka_config:get(),
            case emqx_plugin_kafka_converter:should_forward(Topic, SourceCfg) of
                true ->
                    emqx_plugin_kafka_metrics:inc(?CNT_RECEIVED),
                    try
                        Envelope = emqx_plugin_kafka_converter:mqtt_to_kafka(Message, SourceCfg),
                        _ = emqx_plugin_kafka_dispatcher:dispatch(Envelope, SourceCfg)
                    catch
                        Class:Reason ->
                            emqx_plugin_kafka_metrics:inc(?CNT_FAILED),
                            logger:error("[emqx_plugin_kafka] publish hook error on topic ~s: ~p:~p",
                                [Topic, Class, Reason])
                    end;
                false ->
                    ok
            end,
            {ok, Message}
    end.

%%--------------------------------------------------------------------
%% Internal Helpers
%%--------------------------------------------------------------------

is_sink_echo(Headers) when is_map(Headers) ->
    maps:get(?SINK_ORIGIN_HEADER, Headers, undefined) =:= sink;
is_sink_echo(_) ->
    false.

hook(HookPoint, MFA) ->
    case erlang:function_exported(emqx_hooks, add, 3) of
        true -> emqx_hooks:add(HookPoint, MFA, ?HP_HIGHEST);
        false -> emqx:hook(HookPoint, MFA)
    end.

unhook(HookPoint, MF) ->
    case erlang:function_exported(emqx_hooks, del, 2) of
        true -> emqx_hooks:del(HookPoint, MF);
        false -> emqx:unhook(HookPoint, MF)
    end.
