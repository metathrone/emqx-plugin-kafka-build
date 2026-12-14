%%--------------------------------------------------------------------
%% Copyright (c) Baosight xdata-store-stream
%%
%% OTP Application callback for EMQX 6.3.3 Kafka Bridge Plugin.
%%--------------------------------------------------------------------
-module(emqx_plugin_kafka_app).

-behaviour(application).

-include("emqx_plugin_kafka.hrl").

-export([
    start/2,
    stop/1
]).

start(_StartType, _StartArgs) ->
    ok = emqx_plugin_kafka_metrics:init(),
    _ = emqx_plugin_kafka_config:load(),
    {ok, Sup} = emqx_plugin_kafka_sup:start_link(),
    ok = emqx_plugin_kafka:load(application:get_all_env(?APP)),
    maybe_register_cli(),
    {ok, Sup}.

stop(_State) ->
    maybe_unregister_cli(),
    ok = emqx_plugin_kafka:unload(),
    ok.

maybe_register_cli() ->
    case erlang:function_exported(emqx_ctl, register_command, 2) of
        true -> emqx_ctl:register_command(emqx_plugin_kafka, {emqx_plugin_kafka_cli, cmd});
        false -> ok
    end.

maybe_unregister_cli() ->
    case erlang:function_exported(emqx_ctl, unregister_command, 1) of
        true -> emqx_ctl:unregister_command(emqx_plugin_kafka);
        false -> ok
    end.
