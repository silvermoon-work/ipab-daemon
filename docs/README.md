# `ipab-daemon` 文档总索引

本目录存放 `ipab-daemon`（全 Rust 单二进制 L0 + L1 运行时 `ipabd`）的总体架构与分层接口设计规范。

---

## 1. 规范状态总表

| 模块 / 文档 | 路径 | 当前状态 | 说明 |
|---|---|---|---|
| 总体架构设计 | [architecture.md](./architecture.md) | 草案（v0.1 Draft） | 顶层定位、Workspace 分层蓝图、L0/L1 边界、Signed Bundle 与双链 Trust、存储隔离 |
| **L0 `core` 规范总览** | [core/README.md](./core/README.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | Crate 依赖拓扑、设计总则、6 条架构红线、命名与错误规范速查、子文档导航 |
| `ipab-core-types` | [core/types.md](./core/types.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | 零 I/O 纯领域原语、`.bundle.yaml` Manifest、寻址/变更原语、受管实例原语 |
| `ipab-core-store` | [core/store.md](./core/store.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | 对等多实例内容存储、对等多根（0..N）、`Captured`/`CapturedReader`、GC 写屏障协议、`StoreError` |
| `ipab-core-instance` | [core/instance.md](./core/instance.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | 3 个边界 Trait、内部 8 态槽位机、可撤销惰性绑定 `InstanceIo`、`InstanceManager`、`InstanceError` |
| L0 不变量与 L1 装配范例 | [core/invariants.md](./core/invariants.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | 跨库并发锁序、清理顺序、威胁模型边界、物理隔离与 L1 (`ipab-host`) 概念装配代码 |
| L0 并发与多根验收矩阵 | [core/acceptance-matrix.md](./core/acceptance-matrix.md) | **已冻结（v0.1 Frozen，已通过架构 Sign-off）** | 19 项基础并发/恢复/`InstanceIo`/P1 验收项 + 14 项对等多根验收项（MR-01 ~ MR-14） |
| **L1 需求与方案思路（第一阶段）** | [l1/requirements-and-approach.md](./l1/requirements-and-approach.md) | **已冻结（v2.0 Frozen，已通过 `gpt-6.3-astra` 架构 Sign-off）** | Boundary A 单人多设备互信、单 Store 三 Root（`shared`/`local`/`applications`）、统一控制面 Socket + `stdin` 引导 + `stdout/stderr` 日志、零高阶包语义 |
| **L1 统一 JSON-RPC 2.0 API（第二阶段）** | [l1/api.md](./l1/api.md) | **已冻结（v6.1 Frozen，已通过 `gpt-6.3-astra` 终审）** | 7 命名空间（`system`/`fs`/`app`/`registry`/`service`/`instance`/`events`）34 正交调用方法 + 3 服务端方法、全裸流零 Base64、单一 `cursor`、零公开 `Principal` |
| **L1 OpenRPC 1.3.2 机器契约** | [l1/openrpc.json](./l1/openrpc.json) | **已生成并校验（API v1.0.0）** | 符合 OpenRPC 1.3.2 行业标准的 JSON Schema 契约（34+3 方法、35 Schemas、31 Errors） |
| **L1 离线交互式 HTML API 文档** | [l1/api-spec.html](./l1/api-spec.html) | **已生成（单文件离线版）** | 由 `openrpc.json` 驱动生成，零外部依赖，浏览器直接打开即可检索方法、展开 Schema 与复制 JSON-RPC 示例 |
| **L2 `ipab gateway` 协议设计规范** | [l2/gateway-protocol.md](./l2/gateway-protocol.md) | **已冻结（v1.1 Frozen，已通过 `gpt-6.3-astra` 终审 Sign-off）** | 双 Listener（Local HTTP + Remote Owner CA mTLS）、私有 Bootstrap IPC、三类正交端点（L1 IPC 桥 / App 静态前端 / Streamable HTTP `/mcp`）、`ipab-policy` 白名单裁剪与 17 项验收矩阵 |
| 历史预留 `host/` · `trust/` | — | **已由 `l1/` 与 `l2/` 取代** | 原重型 PKI 双链 Trust 已取消，L2 协议（Web Host / Gateway / MCP）已收口至 `l2/` |

---

## 2. 推荐阅读路线

1. **先看全局**：阅读 [architecture.md](./architecture.md)，建立 L0 纯库层（`core`）与 L1 宿主层（`host` / `trust` / `ipc`）的职责切分认知。
2. **再看 L0 总则**：阅读 [core/README.md](./core/README.md)，掌握三个 L0 Crate 的依赖拓扑、6 条架构红线与接口命名规范。
3. **深入 L0 各 Crate 规范**（均已冻结为 v0.1，可直接指导建仓与实现）：
   - [core/types.md](./core/types.md) — 先看纯领域类型与原语；
   - [core/store.md](./core/store.md) — 再看对等多根存储面与 GC 写屏障协议；
   - [core/instance.md](./core/instance.md) — 再看受管实例监督面、`RuntimeAdapter`/`ProcessSpawner` 控制反转与 `InstanceIo`；
   - [core/invariants.md](./core/invariants.md) — 串联跨库锁序红线、威胁模型边界与 L1 装配范例；
   - [core/acceptance-matrix.md](./core/acceptance-matrix.md) — 以 33 项必测并发与多根不变量作为建仓实现的验收卡口。

---

## 3. 目录结构导览

```text
docs/
├── README.md                    # 本文档：文档总索引、阅读路线与规范状态表
├── architecture.md              # 总体架构设计（草案 v0.1）
├── core/                        # L0 Core 规范（v0.1 已冻结，已通过架构 Sign-off）
│   ├── README.md                # L0 依赖拓扑、设计总则、6 条架构红线、命名规范速查
│   ├── types.md                 # ipab-core-types 完整接口规范
│   ├── store.md                 # ipab-core-store 完整接口规范
│   ├── instance.md              # ipab-core-instance 完整接口规范
│   ├── invariants.md            # 跨库并发锁序、威胁模型与 L1 装配范例
│   └── acceptance-matrix.md     # 并发/恢复/InstanceIo 与 MR-01~MR-14 验收矩阵
├── l1/                          # L1 核心服务层规范（两阶段均已冻结并通过 gpt-6.3-astra 架构 Sign-off）
│   ├── requirements-and-approach.md # 第一阶段：用户侧需求、Boundary A 极简方案与并发/恢复契约（v2.0）
│   ├── api.md                   # 第二阶段：7 命名空间无连接极简 API 与裸流数据面规范（v6.1）
│   ├── openrpc.json             # 标准 OpenRPC 1.3.2 机器可读契约（34+3 方法、35 Schemas、31 Errors）
│   └── api-spec.html            # 单文件离线交互式中文 HTML API 文档（双击即可浏览）
└── l2/                          # L2 接入层协议规范
    └── gateway-protocol.md      # ipab gateway 协议设计规范（v1.1 Frozen，已通过 gpt-6.3-astra 终审）
```
