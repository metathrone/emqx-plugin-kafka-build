# EMQX 6.3.3 High-Concurrency Kafka Bridge Plugin (`emqx_plugin_kafka`)

Native Erlang/OTP plugin for **EMQX 6.3.3** (`compatibility: emqx ~> 6.3`) that provides 100% functional parity with `kafka-connector-mqtt` (both MQTT v3.1.1 & v5.0 Source + Sink) while eliminating the external MQTT client hop and scaling across all BEAM scheduler threads.

## Architecture & High-Concurrency Design

```
MQTT Publishers (v3.1.1 / v5.0)
        │
        ▼ (in-process, zero-TCP-hop)
EMQX 6.3.3 `'message.publish'` Hook (`emqx_plugin_kafka`)
  ├─ Loop guard (`emqx_plugin_kafka_origin =/= sink`) & `$SYS/` skip
  ├─ O(1) lock-free `persistent_term` config & wildcard filter match
  └─ Stateless conversion (`emqx_plugin_kafka_converter`):
       • v5.0 `User-Property` (`kafka.partition.key` -> Kafka key, others -> headers)
       • v3.1.1 8-byte binary partition header (`byte[1] == 0x23` -> Base64 key + stripped payload)
       • Baosight topic normalization (`$share` / group / prefix / `avro` / `json` stripped -> `.` joined)
        │
        ▼ O(1) lock-free shard routing (`emqx_plugin_kafka_dispatcher`)
          ordering_mode: `topic` (per-topic FIFO) | `key` | `round_robin` (`atomics`)
          mailbox backpressure: `drop_newest` | `block_sync`
        │
  ┌─────┴─────────────────────┬─────────────────────┐
  ▼                           ▼                     ▼
Worker 1                   Worker 2   ...        Worker N  (default `max(4, schedulers_online * 2)`)
  └─ Per-topic micro-batch (`batch_size` / `batch_bytes` / `linger_ms`)
        │
        ▼ ETS `read_concurrency` lookup -> multi-connection `wolff` async producer pool
     Kafka Cluster
        │
        ▼ (Optional Sink: `brod_group_subscriber_v2`, 1 Erlang process per Kafka partition)
EMQX `emqx:publish/1` (`emqx_plugin_kafka_sink`)
```

## Build & Package (EMQX 6.3.3)

### Local Erlang/OTP 27 + `rebar3`
```bash
cd kafka/emqx-plugin-kafka
make test   # Run EUnit tests
make rel    # Produces _build/default/emqx_plugrel/emqx_plugin_kafka-1.0.0.tar.gz
```

### Reproducible Docker Build (Zero Local Erlang Required)
```bash
cd kafka/emqx-plugin-kafka
docker build --output type=local,dest=./dist .
# Outputs ./dist/emqx_plugin_kafka-1.0.0.tar.gz
```

## Install on EMQX 6.3.3

1. **Dashboard**: Upload `emqx_plugin_kafka-1.0.0.tar.gz` under **Management -> Plugins**, edit configuration (validated by `priv/config_schema.avsc`), and start.
2. **CLI**:
   ```bash
   emqx ctl plugins install emqx_plugin_kafka-1.0.0.tar.gz
   emqx ctl plugins start emqx_plugin_kafka-1.0.0
   emqx ctl emqx_plugin_kafka status
   emqx ctl emqx_plugin_kafka stats
   emqx ctl emqx_plugin_kafka reload
   ```
