# emqx-plugin-kafka-build

面向 **EMQX 6.3.3** 的自研 Erlang Kafka Bridge 插件（`emqx_plugin_kafka`）GitHub Actions 云编译工程。

## 触发与产物

- 仅支持手动触发（`workflow_dispatch`），每次发布新 Release 后自动清理旧版，仅保留最新一份产物。
- Release 制品：
  - `emqx_plugin_kafka-1.0.0.tar.gz`：经 `rebar3 eunit` 单测与 `rebar3 emqx_plugrel tar` 打包的 EMQX 6.3.3 原生插件包。
  - `SHA256SUMS`：完整性校验和。
