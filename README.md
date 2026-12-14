# emqx-plugin-kafka-build

面向 **EMQX 6.3.3** 的自研 Erlang Kafka Bridge 插件（`emqx_plugin_kafka`）GitHub Actions 云编译工程。

本仓库仅负责通过 GitHub Actions 编译、单测并打包 EMQX 原生插件发布包（`.tar.gz`），通过 `workflow_dispatch` 手动触发并在 GitHub Releases 中**仅保留最新一份产物**。

---

## 一、适配版本矩阵

| 组件 / 依赖 | 适配版本 / 约束 | 说明 |
| :--- | :--- | :--- |
| **EMQX Broker** | `6.3.3`（兼容范围 `~> 6.3`） | 面向 EMQX 6.3.x 插件体系（`emqx_plugrel` 格式，ERTS 16.3 / OTP 28 运行时向下兼容 OTP 27 BEAM） |
| **插件名称与版本** | `emqx_plugin_kafka` `1.0.0` | 支持 MQTT v3.1.1 / v5.0 Source 转发至 Kafka 与 Kafka Sink 回写 MQTT，支持分片并发批处理 |
| **Kafka 协议兼容** | Apache Kafka `2.x` / `3.x` / Confluent `7.x–8.x` | 底层通过 `wolff`（Producer）与 `brod`（Consumer）接入 |
| **目标系统架构** | `linux/amd64` (`x86_64`) | 注意：依赖 `crc32cer` 含 C/C++ NIF（`libcrc32cer_nif.so`），在 CentOS 7.9 (`glibc 2.17`) 节点运行建议在同代 GLIBC 环境编译或与目标节点 GLIBC 保持兼容 |
| **`emqx_plugin_helper`** | `v5.10.5` | EMQX 插件钩子与生命周期辅助库 |
| **`wolff`** | `4.0.7` | 高并发 Kafka Producer 客户端 |
| **`brod`** | `4.4.4` | Kafka Consumer / Client 客户端 |
| **`hocon`** | `0.46.9` | HOCON 配置文件解析（已适配 OTP 27 `maybe` 关键字） |
| **`emqx_plugrel`** | `0.6.4` | `rebar3` 插件打包器，用于生成 EMQX 插件安装压缩包 |

---

## 二、编译工具链要求

| 工具 / 依赖 | 云编译环境（GitHub Actions） | 离线/内网节点编译要求（如 CentOS 7.9） | 必需原因 |
| :--- | :--- | :--- | :--- |
| **Erlang / OTP** | `erlang:27` 官方容器镜像（支持入参切换 `27` / `28`） | Erlang/OTP `27.x`（或 `28.x`） | 编译 Erlang 源码及全部依赖；`rebar.config` 已移除传递依赖 `warnings_as_errors` 兼容 OTP 27 |
| **rebar3** | 随 `erlang:27` 镜像内置（`3.27.x`） | `rebar3 >= 3.24`（离线需预置依赖缓存） | 执行 `rebar3 eunit` 单元测试与 `rebar3 emqx_plugrel tar` 打包 |
| **C / C++ 编译器** | `build-essential`（GCC / G++） | GCC / G++（CentOS 7.9 自带 `gcc/g++ 4.8.5` 或更高版本） | 编译 `crc32cer`（含 `google-crc32c` C++11 源码）与 `snappyer` NIF 共享库 |
| **CMake** | `cmake`（>= 3.16） | `cmake3`（CentOS 7.9 EPEL `3.17.5`，需提供 `cmake` 软链） | `crc32cer` 的 `Makefile` 在构建 C NIF 时强制调用 `cmake` |
| **Make / Git** | `make`、`git`、`ca-certificates` | `make`、`git`（离线构建可设置 `REBAR_OFFLINE=1`） | 拉取 Git 依赖及驱动 NIF 编译钩子 |
| **OpenSSL 运行库** | 容器内置 | `openssl11-libs`（`1.1.1k`） | Erlang `crypto` 应用与 TLS 通信依赖 |

---

## 三、云编译触发方式与输入参数

进入仓库 **Actions -> Build EMQX 6.3.3 Kafka Bridge Plugin (Erlang) -> Run workflow** 手动触发：

| 参数名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `otp_major` | `27` | 构建容器使用的 Erlang/OTP 主版本（可选 `27` 或 `28`） |
| `plugin_version` | `1.0.0` | 插件发布版本号（对应产出 `emqx_plugin_kafka-<version>.tar.gz`） |
| `publish_release` | `true` | 是否自动发布至 GitHub Releases（开启后自动删除历史旧 Release 及 Tag，仅保留最新一版） |

---

## 四、Release 产物清单与安装步骤

每次成功构建后，GitHub Releases 仅包含以下两份产物：

- `emqx_plugin_kafka-<version>.tar.gz`：通过 `rebar3 eunit` 与 `rebar3 emqx_plugrel tar` 产出的 EMQX 插件安装包。
- `SHA256SUMS`：产物 SHA-256 校验和文件。

### 安装与启用示例（EMQX 6.3.3）

```bash
# 1. 校验安装包完整性
sha256sum -c SHA256SUMS

# 2. 通过 EMQX CLI 安装并启动插件
emqx ctl plugins install emqx_plugin_kafka-1.0.0.tar.gz
emqx ctl plugins start emqx_plugin_kafka-1.0.0

# 3. 检查插件运行状态
emqx ctl plugins list
```
