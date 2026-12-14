# Multi-stage builder targeting EMQX 6.3.3 (Erlang/OTP 27)
FROM erlang:27-alpine AS builder

RUN apk add --no-cache git make build-base

WORKDIR /plugin
COPY rebar.config Makefile ./
COPY include ./include
COPY priv ./priv
COPY src ./src
COPY test ./test

RUN rebar3 eunit && rebar3 emqx_plugrel tar

FROM scratch AS artifact
COPY --from=builder /plugin/_build/default/emqx_plugrel/emqx_plugin_kafka-*.tar.gz /
