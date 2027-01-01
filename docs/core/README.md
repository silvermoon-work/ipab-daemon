# `ipab-daemon` L0 `core` 接口设计规范（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**（配合 [architecture.md](../architecture.md) 第 3 节使用；返回 [文档总索引](../README.md)）
> **范围**：L0 纯 Rust 库层三个 Crate——`ipab-core-types`、`ipab-core-store`、`ipab-core-instance`
> **适用原则**：零网络/IPC、零 HTTP 语义、零 Trust 依赖、零高阶包语义、零全局单例、零隐式后台守护线程；全新项目单一模型，不做旧 ABI 或历史元数据向前兼容。

---

## 1. Crate 依赖拓扑与设计总则

```text
                ┌─────────────────────┐
                │   ipab-core-types   │  纯值类型 / Manifest / 纯领域错误（零 I/O、零 async）
                └──────────┬──────────┘
                           │
            ┌──────────────┴──────────────┐
            ▼                             ▼
┌───────────────────────┐     ┌───────────────────────┐
│    ipab-core-store    │     │  ipab-core-instance   │
│  对等多实例内容存储面    │     │  受管运行实例监督面     │
│  (同步 I/O + SQLite)  │     │  (Tokio 异步监督)     │
└───────────────────────┘     └───────────────────────┘
            ▲                             ▲
            └──────────────┬──────────────┘
                           │ 由 L1 (`ipab-host`) 同进程装配与桥接
```

**关键解耦约定**：
1. `ipab-core-store` 与 `ipab-core-instance` **互不直接依赖**；`ipab-core-instance` 通过极薄的 `BundleSource` trait 读取并 Pin 程序闭包，L1 可自由决定从哪一个 `ContentStore` 实例物化（或由薄适配层桥接）。
2. 所有面向 L1 的回调钩子（`RootEventHook`、`RuntimeAdapter`、`InstanceEventSink`）均为调用方显式注入，L0 内部**不持有任何全局静态状态**，也不私自创建后台定时线程。
3. 所有公开方法均使用地道 Rust 强类型签名，不暴露 HTTP 状态码、HTTP Header、路由字符串或线协议 Request/Response DTO。

---

## 2. 六条架构红线（Non-Goals 与依赖卡口）

以下 6 条作为 `ipab-core-*` 的架构硬红线，建仓与代码评审直接照单卡口（与 [architecture.md](../architecture.md) 第 3.4 节保持一致）：

1. **零网络 / 零 IPC**：不引入 `axum`、`hyper`、`tower`、`rustls` 或任何 socket / named pipe 监听代码；
2. **零 Trust / 零密码学签验**：不引入 JWS、Ed25519 或任何信任策略/准入判定逻辑（内容寻址哈希 `sha2` 除外）；
3. **零高阶包语义**：不认识 Signed Bundle、Version Bundle 等任何上层封装格式；
4. **零应用通信协议与日志留存耦合**：不内置 NDJSON、JSON-RPC、MCP、日志缓冲/留存策略或任何应用层帧编解码与请求/响应路由，仅通过可撤销惰性绑定 `InstanceIo` 统一管理 `stdin`/`stdout`/`stderr` 管道；
5. **零全局可变单例**：所有状态随实例生灭，原生支持同进程多 `ContentStore` 与多 `InstanceManager`；
6. **零隐式后台守护线程**：`core` 不私自启动全局定时/守护线程，GC 等维护操作全部由调用方显式触发或按需调度。

---

## 3. 命名、后缀、动词与错误规范速查

| 维度 | 约定模式 | 本规范示例 |
|---|---|---|
| **配置 / 预算 / 超时后缀** | `*Config`（顶级构造配置）、`*Options`（单次调用选项）、`*Limits`（资源硬预算）、`*Timeouts`（阶段超时） | `StoreConfig`、`InstanceConfig`、`GcOptions`、`DirListOptions`、`MaterializationLimits`、`InstanceTimeouts` |
| **入参规格 / 请求后缀** | `*Spec`（声明式启动/命令规格）、`*Request`（单次原子操作入参） | `StartSpec`、`CommandSpec`、`CommitRequest` |
| **回执 / 结果 / 报告后缀** | `*Receipt`（写入或受管操作确认凭据）、`*Outcome`（状态转移结果，字段私有保不变量）、`*Report`（维护任务统计） | `FileUploadReceipt`、`CarImportReceipt`、`SpawnReceipt`、`CommitOutcome`、`GcReport` |
| **快照 / 记录 / 详情后缀** | `*Info`（对外只读快照）、`*Record`（持久化表行投影）、`*Details`（强类型枚举详情） | `NodeInfo`、`BundleInfo`、`InstanceInfo`、`RootRecord`、`NodeDetails` |
| **生命周期与存取动词** | `open`（打开持久化存储）、`new`（构造内存管理器或默认配置）、`create_*` / `get_*` / `list_*` / `delete_*`（集合 CRUD） | `ContentStore::open`、`InstanceManager::new`、`create_root` / `get_root` / `list_roots` / `delete_root` |
| **核心领域动词** | `capture` / `inspect` / `probe` / `commit` / `run_gc`（Store）；`start` / `stop` / `kill` / `shutdown_all` / `launch` / `spawn`（Instance） | 保持无双轨、无 HTTP 动词残留，方法名直接表达线性化语义 |
| **回调与扩展点后缀** | `*Hook`（锁内同步轻量钩子）、`*Adapter`（控制反转策略适配）、`*Sink`（单向事件接收器）、`*Source`（只读数据供给） | `RootEventHook`、`RuntimeAdapter`、`InstanceEventSink`、`BundleSource` |
| **错误建模规范** | 全部采用纯领域 `thiserror::Error` 枚举（`*Error`），严禁出现 HTTP 状态码、线协议错误码或字符串吞错；跨层映射须**无损保留变体** | `StoreError`（配 `MissingTarget`）、`InstanceError`、`StartupError`、`LaunchError` |

---

## 4. 子文档导航

| 子文档 | 对应范围 | 核心内容 |
|---|---|---|
| [types.md](./types.md) | `ipab-core-types` | 标识与路径原语、`.bundle.yaml` 五字段 `Manifest`、`Target`/`NodeInfo`/`Change`、受管实例状态与退出原语 |
| [store.md](./store.md) | `ipab-core-store` | `StoreConfig`/`Clock`/`RootEventHook`、对等多根 6 条不变量、`CommitRequest`/`CommitOutcome`、`ContentStore`/`Captured`/`CapturedReader`、GC 写屏障协议、`StoreError` |
| [instance.md](./instance.md) | `ipab-core-instance` | `BundleSource`/`RuntimeAdapter`+`ProcessSpawner`/`InstanceEventSink`、内部 8 态槽位机、可撤销惰性绑定 `InstanceIo`、`InstanceConfig`/`InstanceManager`、`InstanceError` |
| [invariants.md](./invariants.md) | 跨库不变量与 L1 装配 | 全局锁序红线、8 态机与确定性清理顺序、威胁模型边界、受控最小环境、物理隔离所有权链、L1 (`ipab-host`) 装配范例 |
| [acceptance-matrix.md](./acceptance-matrix.md) | 并发与多根验收矩阵 | 19 项基础并发/恢复/`InstanceIo`/P1 验收项 + 14 项对等多根与零根验收项（**MR-01** ~ **MR-14**） |
