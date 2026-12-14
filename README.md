# emqx-plugin-kafka-build

面向 **EMQX 6.3.3（Erlang/OTP 27）** 的自研 Kafka Bridge 插件（`emqx_plugin_kafka`）与 **CentOS 7.9.2009（`GLIBC <= 2.17`）离线 Erlang/OTP 27 + `rebar3` 工具链** GitHub Actions 云编译工程。

## 产物说明

每次手动触发（`workflow_dispatch`）构建成功后，仅保留最新一份 GitHub Release，包含：

1. `emqx_plugin_kafka-1.0.0.tar.gz`：经 `rebar3 eunit` 与 `rebar3 emqx_plugrel tar` 构建的 EMQX 6.3.3 原生插件包，可直接安装至 EMQX `plugins/` 目录并启用。
2. `emqx-plugin-kafka-offline-deps-otp27.tar.gz`：预拉取的 Erlang 依赖（`emqx_plugin_helper`、`wolff`、`brod`、`hocon`、`emqx_plugrel`），用于内网离线节点无网二次编译。
3. `erlang-otp-27.x-el7-x86_64.tar.gz`：在 `centos:7.9.2009` + `devtoolset-11` 内编译并内置 `openssl11` 共享库与 `rebar3` 的完整工具链（强制校验 `GLIBC <= 2.17`）。
4. `rebar3` 与 `SHA256SUMS`。

## 在离线 CentOS 7.9（如 `bdt04`）上离线编译示例

```bash
tar -xzf erlang-otp-27.*-el7-x86_64.tar.gz -C /opt
export PATH="/opt/erlang-27/bin:$PATH"
export LD_LIBRARY_PATH="/opt/erlang-27/lib/openssl11:${LD_LIBRARY_PATH:-}"

cd /path/to/kafka/emqx-plugin-kafka
tar -xzf /path/to/emqx-plugin-kafka-offline-deps-otp27.tar.gz -C .
REBAR_OFFLINE=1 rebar3 eunit
REBAR_OFFLINE=1 rebar3 emqx_plugrel tar
```
