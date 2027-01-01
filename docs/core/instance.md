# `ipab-core-instance` 接口规范（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**
> **导航**：[L0 Core 总览](./README.md) · [types.md](./types.md) · [store.md](./store.md) · [invariants.md](./invariants.md) · [acceptance-matrix.md](./acceptance-matrix.md) · [总体架构](../architecture.md) · [文档总索引](../README.md)

定位：与语言/运行时、应用通信协议及日志留存策略完全无关的受管运行实例引擎（流式只读物化 + 跨平台进程树监督 + `start()` 直接返回可撤销惰性绑定 `InstanceIo`）。

> **协议与日志缓冲上移至 L1 的架构依据**：
> 应用通信协议与 `stderr` 日志缓冲/留存策略与具体语言运行时一样，属于**应用运行时策略**，而非 OS 进程监督的固有能力（与 L0 不认识 Node.js / Python / Shebang 遵循同一分层原则）。将 NDJSON / `request` / `notify` 以及 `stderr` 日志缓冲（内存环形缓冲 / 磁盘日志 / SSE 流式推送 / 按需丢弃）全部上移至 L1 `ipab-host` 后，L1 无需修改 L0 即可原生承载 IPAB NDJSON 应用、标准 MCP JSON-RPC 2.0 stdio Server、普通 CLI 工具、纯后台守护进程或自定义二进制协议。L0 通过 `StartSpec.stdio: StdioConfig` 独立配置 `stdin`/`stdout`/`stderr` 的 `StreamMode`，并在 `start()` 返回的 `StartedInstance { info, io }` 中统一交付可撤销、惰性绑定的 `InstanceIo`。

---

## 1. 三个极薄的边界 Trait

### (1) `BundleSource`（流式程序闭包物化来源，防 OOM）

```rust
/// 不可变闭包 GC Pin 句柄（存活至物化 worker 彻底退出或实例进程树完全回收）。
pub type ClosureGuard = Box<dyn Send + Sync>;

/// 协作取消令牌（由 `ipab-core-instance` 在 `kill()` / `stop()` / `prepare_timeout` / `shutdown_all()` 时置位）。
#[derive(Debug, Clone)]
pub struct CancellationToken { /* Arc<AtomicBool> + 可选 tokio Notify */ }
impl CancellationToken {
    pub fn is_cancelled(&self) -> bool;
}

pub enum BundleEntryKind {
    /// 惰性流式文件读取器（必须自持底层 GC Pin，按块流式写入磁盘，禁止全量 `Vec<u8>` 驻留内存）。
    /// 物化器按**实际读取与写入字节**累计检查预算，并严格校验实际读取长度与声明 `declared_size_bytes` 一致。
    File { declared_size_bytes: u64, reader: Box<dyn Read + Send> },
    Directory,
    /// 符号链接或特殊节点（物化阶段一律 Fail-Closed 拒绝）
    Symlink(String),
}

pub struct BundleEntry {
    pub relative_path: BundleRelativePath,
    pub kind: BundleEntryKind,
}

/// 惰性流式闭包迭代器（目录遍历本身必须惰性受 `max_bundle_entries`/`max_bundle_depth` 约束，禁止先无界展开再校验）。
/// `StartSpec.app_cid` 为唯一事实来源，`BundleSource` 必须严格返回对应所请求 `app_cid` 的闭包（不再冗余携带 `app_cid`）。
pub struct PreparedBundle {
    pub manifest: Manifest,
    pub entries: Box<dyn Iterator<Item = Result<BundleEntry, InstanceError>> + Send>,
    pub closure_guard: ClosureGuard,
}

/// 由 L1 基于目标 `ContentStore::capture` 实现，为 `ipab-core-instance` 提供经校验且受 GC Pin 保护的流式闭包。
/// 实现应在关键阻塞点轮询 `cancellation.is_cancelled()`；L0 诚实声明不承诺强行中止任意不可中断的同步 Rust `Read` 阻塞。
pub trait BundleSource: Send + Sync {
    fn prepare_bundle<'a>(
        &'a self,
        app_cid: &'a Cid,
        cancellation: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<PreparedBundle, InstanceError>>;
}
```

### (2) `RuntimeAdapter` + `ProcessSpawner`（控制反转，进程所有权始终归 L0）

```rust
/// 传给 L1 `RuntimeAdapter` 的只读物化上下文。
#[derive(Debug, Clone)]
pub struct LaunchContext {
    pub instance_id: InstanceId,
    pub app_cid: Cid,
    pub manifest: Manifest,
    /// 私有的只读物化根目录（同时作为子进程 cwd）
    pub workspace_dir: PathBuf,
    /// 经规范化校验的入口文件绝对路径（必位于 `workspace_dir` 内）
    pub entry_path: PathBuf,
    /// 调用方传入的字面应用参数
    pub app_args: Vec<String>,
}

/// 单路标准流装配模式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMode {
    /// 建立受 L0 管理的可撤销惰性绑定管道，`start()` 同步返回 `Some(...)`，
    /// 在实例进入 `Running` 时自动绑定底层 OS 管道
    Piped,
    /// 重定向至空设备（`/dev/null` / `NUL`），`start()` 对应字段返回 `None`，
    /// 避免未读输出流引发子进程写阻塞
    Null,
}

/// 子进程三路标准流独立装配配置（例如无协议后台进程可将 `stdin`/`stdout` 设为 `Null`，
/// 同时将 `stderr` 设为 `Piped` 交由 L1 采集日志）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StdioConfig {
    pub stdin: StreamMode,
    pub stdout: StreamMode,
    pub stderr: StreamMode,
}

/// L1 `RuntimeAdapter` 解析出的可执行命令规格（`stdio` 已由 `StartSpec` 写入实例槽位，由 `ProcessSpawner` 自动装配）。
#[derive(Debug, Clone)]
pub struct CommandSpec {
    /// 可执行程序绝对路径（如已校验的 `node` / `python3` / 原生二进制）
    pub program: PathBuf,
    /// 传给 `program` 的完整参数列表（包含入口路径与应用参数）
    pub args: Vec<String>,
    /// 受控额外环境变量（追加在 L0 最小化清理后的基础环境之上）
    pub extra_env: BTreeMap<String, String>,
}

/// 私有不透明确认令牌（绑定 `instance_id` 与启动代次，不含任何 OS 进程或管道所有权）。
/// OS 进程句柄、JobObject/pgid、stdio 管道与清理责任在 `spawn()` 成功瞬间直接登记在 L0 内部，
/// `spawn()` 绝不在启动期间直接交出不可撤销的裸 `ChildStdin`/`ChildStdout`/`ChildStderr`。
#[derive(Debug)]
pub struct SpawnReceipt {
    instance_id: InstanceId,
    generation: u64,
}

/// L0 提供的可撤销、一次性受管拉起能力句柄：
/// - 唯一封装 Windows `CREATE_SUSPENDED` → 绑定无逃逸 `KILL_ON_JOB_CLOSE` JobObject → `ResumeThread`
///   （任一步失败立即终止并回收）、POSIX `setpgid(0, 0)`、最小化环境清理，以及按实例槽位 `StartSpec.stdio` 装配三路 stdio 管道；
/// - 绑定内部 8 态槽位状态机：
///   - 启动主路径：`Preparing → Spawnable → Spawned → Running`；
///   - 停止与终止路径：`Spawned` / `Running` —`stop`→ `Stopping` —`kill` / `deadline` / 自然退出→ `Terminating` → `Exited`
///     （`Spawned` / `Running` 遇 `kill` / 异常 / 超时 / `panic` / `shutdown` / 自然退出亦可直接进入 `Terminating` → `Exited`）；
///   - 未拉起撤销路径：`Preparing` / `Spawnable` —`cancel` / `error` / `timeout` / `panic` / `shutdown`→ `Revoked` → `Exited`；
/// - 所有 `kill()`、`stop()`、`launch_timeout`、错误、`launch()` panic 与 `shutdown_all()` 路径，
///   均在同一实例状态锁下立即将尚未消费的 `Spawnable` 置为 `Revoked`；
///   即使 Adapter 将 `ProcessSpawner` 移交给了外部任务，在启动窗口失效后延迟调用 `spawn()`
///   也会因校验 `(instance_id, generation, state == Spawnable)` 失败而返回 `Err(InstanceError::Cancelled)`；
/// - 一旦 `spawn()` 成功，槽位在同一锁内推进至 `Spawned` 并将 OS 进程树与管道所有权登记进 L0；
///   此后即便 `launch()` 尚未返回、返回 `Err` 或 panic，任何停止/取消/异常路径均在锁内推进至 `Stopping` 或 `Terminating` 并确定性回收。
pub struct ProcessSpawner { /* 内部持有实例槽位引用与 generation */ }

impl ProcessSpawner {
    /// 在受管进程树下原子拉起进程并将进程与管道所有权直接登记至 L0 活跃表（绝不直接交出裸 stdio 句柄）。
    /// 校验 `(instance_id, generation, state == Spawnable)`，仅在有效启动窗口内允许消费一次。
    pub fn spawn(self, spec: CommandSpec) -> Result<SpawnReceipt, InstanceError>;
}

/// 由 L1 实现的运行时适配器：
/// - 负责所有运行时策略（Shebang 解析、白名单注册表、Node >= 22 发现、未来扩展 Deno/Python/WASM/Native）；
/// - 可在内部持有 `TrustGate` 锁完成最终授权与 `TrustMonitor` 登记，并在锁内调回 `spawner.spawn(spec)`；
/// - **迟到 `SpawnReceipt` 门控**：`launch()` 返回 `Ok(receipt)` 时，L0 在同一实例状态锁内**仅当**
///   `receipt.instance_id` 匹配、`receipt.generation` 匹配、`state == Spawned` 且尚未受理任何停止/终止请求时，
///   方将槽位从 `Spawned` 推进至 `Running` 并自动将底层 OS 管道绑定到已交付的 `InstanceIo`；
///   若槽位已因并发 `stop()`/`kill()`/`launch_timeout`/`shutdown_all()` 进入 `Stopping`/`Terminating`/`Revoked`/`Exited`，
///   则**必须丢弃该迟到 `SpawnReceipt`，绝不发出 `Running` 状态变更，亦绝不绑定 `InstanceIo`**；
/// - 返回 `Err(launch_err)` 时，L0 按枚举变体**无损映射**：`LaunchError::Rejected(m) → StartupError::LaunchRejected(m)`、
///   `LaunchError::SpawnFailed(m) → StartupError::SpawnFailed(m)`、`LaunchError::Cancelled → ExitReason::Cancelled`
///   （严禁将 `SpawnFailed` / `Cancelled` 扁平化为 `Rejected`）；
/// - 故障安全：无论 `launch` 在调用 `spawn()` 后 panic、返回 `Err`、被取消/超时、还是未调用 `spawn()` 即返回，
///   L0 均独立根据内部槽位状态（`Revoked` 或 `Spawned`/`Stopping` → `Terminating`）确定性撤销 `InstanceIo`、回收进程树与物化目录并触发唯一 `on_exit`。
pub trait RuntimeAdapter: Send + Sync {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>>;
}

/// L1 透传的结构化启动错误（与 `ProcessSpawner::spawn()` 错误无损对齐，禁止将 `SpawnFailed` / `Cancelled` 扁平化为 `Rejected`）。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LaunchError {
    #[error("launch rejected: {0}")]
    Rejected(String),
    #[error("spawn failed: {0}")]
    SpawnFailed(String),
    #[error("launch cancelled")]
    Cancelled,
}
```

### (3) `InstanceEventSink`（非阻塞、零 `Cursor`、退出一次性移交）

```rust
/// 实例事件回调（仅保留 `on_state_changed` 与 `on_exit` 两个回调）。
///
/// **强制契约与必达终态**：
/// 1. 所有回调方法必须**非阻塞、不可重入、绝不 panic**（L0 内部绝不持活跃表锁/实例锁调用回调）。
/// 2. **必达终态预留**：L0 为每个 `start()` 成功的实例预留独立的终态交付槽位：
///    `on_exit` **绝不丢弃**，保证每个成功接受的实例**恰触发一次 `on_exit`**，且必为 L0 对该实例的最后一个事件。
/// 3. **跨层终态事件顺序归属 L1**：L1 协议驱动与日志采集器独立管理应用消息流与 `stderr` 日志流，
///    并必须保证在收到 `on_exit` 后不再对外发布该实例的应用协议消息。
pub trait InstanceEventSink: Send + Sync {
    /// 状态流转通知（`Starting` → `Running` → `Stopping`）。
    fn on_state_changed(&self, info: &InstanceInfo);

    /// 实例终态回调（移交最终 `ExitReason`；随后实例从 L0 活跃表移除，L0 不留墓碑）。
    fn on_exit(&self, instance_id: InstanceId, exit: ExitReason);
}
```

---

## 2. 可撤销惰性绑定 `InstanceIo` 与协议/日志分层边界

L0 不再内置 NDJSON、`WireFrame`、`request()`、`notify()`、`on_message()` 或 `stderr` 日志缓冲，亦不设独立的二次 stdio 领取阶段。调用 `InstanceManager::start(instance_id, spec)` 时，L0 按 `StartSpec.stdio` 为 `stdin`/`stdout`/`stderr` 各自独立装配 `StreamMode`，并直接在返回的 `StartedInstance { info, io }` 中交付可撤销、惰性绑定的 `InstanceIo`，供 L1 在启动瞬间即装配任意应用协议驱动（IPAB NDJSON、标准 MCP JSON-RPC 2.0 stdio、普通 CLI、纯后台守护或自定义二进制协议）与 `stderr` 日志采集/留存策略（内存环形缓冲、磁盘日志、SSE 流式推送或直接丢弃），彻底消除短命进程在 `Running` 与二次领取之间的竞态窗口。

```rust
/// 可撤销惰性绑定标准输入包装器（实现 `tokio::io::AsyncWrite + Unpin + Send`；
/// 绝不暴露可克隆的裸 OS 句柄或原始 FD/Handle）。
/// 调用 `AsyncWriteExt::shutdown()` 会立即关闭子进程 `stdin` 写端，使子进程观测到 EOF。
pub struct InstanceStdin { /* 内部持有实例槽位惰性绑定与撤销状态 */ }

/// 可撤销惰性绑定标准输出包装器（实现 `tokio::io::AsyncRead + Unpin + Send`；
/// 绝不暴露可克隆的裸 OS 句柄或原始 FD/Handle）。
pub struct InstanceStdout { /* 内部持有实例槽位惰性绑定与撤销状态 */ }

/// 可撤销惰性绑定标准错误包装器（实现 `tokio::io::AsyncRead + Unpin + Send`；
/// 与 `InstanceStdout` 共享完全一致的惰性绑定与即时撤销语义，绝不暴露可克隆的裸 OS 句柄或原始 FD/Handle）。
pub struct InstanceStderr { /* 内部持有实例槽位惰性绑定与撤销状态 */ }

/// 由 `InstanceManager::start()` 直接返回给 L1 的三路标准流句柄集合
/// （各字段按 `StartSpec.stdio` 独立为 `Some(...)` 或 `None`）。
pub struct InstanceIo {
    pub stdin: Option<InstanceStdin>,
    pub stdout: Option<InstanceStdout>,
    pub stderr: Option<InstanceStderr>,
}

/// `InstanceManager::start()` 的同步返回结果。
pub struct StartedInstance {
    pub info: InstanceInfo,
    pub io: InstanceIo,
}
```

**`InstanceIo` 惰性绑定、单路不可逆关闭、自然退出排空与撤销强制不变量**：
1. **槽位托管与零裸句柄暴露**：`InstanceStdin` / `InstanceStdout` / `InstanceStderr` 始终是由 L0 内部实例槽位托管的可撤销包装器，绝不暴露可克隆的裸 OS 句柄或原始 FD/Handle。
2. **`Starting` 阶段挂起（绝不提前泄露）**：在实例处于 `Starting`（内部 `Preparing` / `Spawnable` / `Spawned`）期间，三路流的 `poll_read` / `poll_write` 均挂起等待进入 `Running`，绝不在 OS 进程完成受管拉起与 `SpawnReceipt` 校验之前提前发送或泄露任何字节。
3. **绑定前 `shutdown()` / `Drop` 的不可逆单路关闭契约**：每路标准流（`stdin` / `stdout` / `stderr`）的关闭状态独立于实例槽位状态，且**不可逆**。调用方在绑定前执行 `InstanceStdin::shutdown()` 或 `Drop` 任意一路包装器时，槽位立即记录该路已关闭；待底层 OS 管道建立后，**绝不向已关闭/已丢弃的包装器复活绑定有效能力**：
   - `stdin` 在绑定前已 `shutdown()` 或 `Drop` → OS 管道建立后立即关闭子进程 `stdin` 写端，确保子进程观测到 EOF；
   - `stdout` / `stderr` 在绑定前已 `Drop` → 立即关闭对应宿主读端（或按 `Null` 策略不保留无人消费的开放管道），绝不遗留会写满阻塞子进程的孤儿读端。
4. **`Running` 自动绑定与短命进程待确认输出交接**：当 `launch()` 返回合法 `SpawnReceipt` 且槽位合法推进至 `Running` 时，底层 OS 管道（仅限尚未被单路关闭的流）自动绑定到已交付的 `InstanceIo` 并唤醒挂起读写；若已成功 `Spawned`、未被取消或停止的短命进程在 `launch()` 返回前即自然退出，L0 保留其待确认的启动结果与输出管道——当 `launch()` 在 `launch_timeout` 内返回合法匹配 `SpawnReceipt` 时，**仅授权未放弃的 `stdout`/`stderr` 绑定并进入上限为 `io_drain_timeout`（自绑定交接时刻起算）的有界排空，绝不推进至 `Running`、不发出 `Running` 状态事件、亦不恢复 `stdin`**；若 `launch()` 返回错误、panic、超过 `launch_timeout` 或期间收到强制撤销，则立即撤销并关闭全部管道。
5. **区分「强制撤销」与「自然退出有界排空」**：
   - **强制撤销路径**（启动失败、取消、`kill()`、`deadline` 超时、`launch()` panic、`shutdown_all()`）：进入 `Terminating` 后**立即**原子禁止新写入、撤销全部三路 `InstanceIo` 并唤醒所有挂起的异步读/写（分别返回 EOF / `BrokenPipe`），并在 L0 内部直接关闭底层 OS 管道句柄——**绝不依赖 L1 轮询或 `Drop` 包装器来释放 OS 句柄**；
   - **自然退出路径**（主进程正常或异常自行退出且未被强制撤销）：立即关闭 `stdin`；对尚未被 L1 放弃的 `stdout`/`stderr` 提供不超过 `InstanceTimeouts.io_drain_timeout`（硬截止时间，属于管道传输生命周期管理，非 L0 日志留存）的有界排空窗口，使 L1 可完整读出 OS 管道中已写入的缓冲字节；一旦读至 EOF 或到达 `io_drain_timeout` 硬截止时间（允许截断），立即强制撤销并关闭剩余底层管道，绝不依赖 L1 主动 `Drop` 或无限阻塞清理。
6. **优雅关闭 `stdin`**：`InstanceStdin::shutdown()` 不可逆地关闭子进程的 `stdin` 写端，使子进程观测到 EOF（供 L1 配合统一停止截止时间执行应用层优雅关闭）。
7. **统一 `Terminating` 清理顺序**：
   - 强制撤销：`进入 Terminating → 原子禁止新写入并立即撤销全部 InstanceIo（stdin/stdout/stderr）唤醒挂起读写 → 终止并回收残留进程树 → 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 ClosureGuard → 交付预留槽位的唯一 on_exit`；
   - 自然退出：`主进程退出进入 Terminating → 立即关闭 stdin → 终止/回收残留子进程树 → 对未放弃的 stdout/stderr 执行上限为 io_drain_timeout 的有界排空（到期硬截断并撤销剩余 InstanceIo）→ 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 ClosureGuard → 交付预留槽位的唯一 on_exit`。
8. **协议、日志留存与跨层排序归属 L1**：所有 NDJSON / JSON-RPC 帧完整性、单写者串行化、等待者取消与预算、写队列背压规则、`stderr` 日志缓冲/留存策略（内存环形缓冲 / 磁盘日志 / SSE 流式推送 / 丢弃），以及跨层终态事件顺序（确保 `on_exit` 之后不再对外发布应用协议消息），均归属 L1 `ipab-host`。

---

## 3. `InstanceConfig` 与 `InstanceManager` 方法面

```rust
/// 流式物化资源预算（防超大/恶意 Bundle 引发 OOM 或磁盘耗尽）。
#[derive(Debug, Clone)]
pub struct MaterializationLimits {
    pub max_bundle_total_bytes: u64,
    pub max_bundle_file_bytes: u64,
    pub max_bundle_entries: usize,
    pub max_bundle_depth: usize,
    pub max_concurrent_materializations: usize,
}

/// 实例各阶段超时配置。
/// 注：OS 级优雅停止截止时间通过 `InstanceManager::stop(instance_id, deadline)` 显式传入单调 `Instant`，
/// 以便与 L1 应用层优雅关闭共享同一把可执行统一截止时间，不在 `InstanceTimeouts` 中重复配置双轨宽限期。
#[derive(Debug, Clone)]
pub struct InstanceTimeouts {
    /// `BundleSource::prepare_bundle` + 流式物化阶段超时上限
    pub prepare_timeout: Duration,
    /// `RuntimeAdapter::launch` 超时上限（防止异常 Adapter 永久挂起 `Starting` 槽位）
    pub launch_timeout: Duration,
    /// 主进程自然退出后 `stdout`/`stderr` 的有界传输排空硬上限（默认 1s；超时硬截断并关闭管道，非 L0 日志留存）
    pub io_drain_timeout: Duration,
}

#[derive(Debug, Clone)]
pub struct InstanceConfig {
    /// 私有只读物化工作区的父目录
    pub workspace_root: PathBuf,
    /// 最大并发活跃实例数（`Starting` + `Running` + `Stopping`，默认 128）
    pub max_active_instances: usize,
    pub materialization: MaterializationLimits,
    pub timeouts: InstanceTimeouts,
}

#[derive(Debug, Clone)]
pub struct StartSpec {
    pub app_cid: Cid,
    pub app_args: Vec<String>,
    /// `stdin`/`stdout`/`stderr` 独立装配配置（无协议后台进程可将 `stdin`/`stdout` 设为 `Null` 同时保留 `stderr: Piped`）
    pub stdio: StdioConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceInfo {
    pub instance_id: InstanceId,
    pub app_cid: Cid,
    pub state: InstanceState,
    pub accepted_at: Time,
}

impl InstanceManager {
    /// 构造并严格校验 `InstanceConfig`：非法组合（如 `max_bundle_file_bytes > max_bundle_total_bytes`、
    /// 零并发/零容量上限等）在构造期即返回 `Err(InstanceError::InvalidConfig(_))`。
    pub fn new(
        config: InstanceConfig,
        bundles: Arc<dyn BundleSource>,
        runtime: Arc<dyn RuntimeAdapter>,
        events: Arc<dyn InstanceEventSink>,
    ) -> Result<Self, InstanceError>;

    /// 由调用方预分配并传入 `instance_id`（若重复报 `DuplicateInstanceId`），同步以 `Starting` 状态入表，
    /// 并直接返回 `StartedInstance { info, io }`（`io` 中各流按 `StartSpec.stdio` 返回惰性绑定的 `Some(...)` 或 `None`），
    /// 随后异步推进流式物化与 `RuntimeAdapter::launch`。
    /// 因调用方在调用前已获知 `instance_id` 并可先登记监控表，绝不会丢失提前到达的 `on_exit`。
    pub fn start(
        &self,
        instance_id: InstanceId,
        spec: StartSpec,
    ) -> Result<StartedInstance, InstanceError>;

    /// 查询活跃实例快照（已退出实例不在表中，返回 `InstanceError::NotFound`）。
    pub fn inspect(&self, instance_id: InstanceId) -> Result<InstanceInfo, InstanceError>;

    /// 列出所有当前活跃实例。
    pub fn list(&self) -> Vec<InstanceInfo>;

    /// OS 级有界停止（幂等，携带显式单调截止时间 `deadline: Instant`）：
    /// - `Starting`（`Preparing`/`Spawnable`）：原子撤销 `ProcessSpawner` 能力（`Revoked`）、撤销 `InstanceIo` 并取消；
    /// - `Spawned`/`Running`：推进至内部 `Stopping` 态；POSIX 发送 `SIGTERM`（Windows 进入有界宽限等待，不承诺应用层信号），
    ///   到期后自动升级为 `Terminating` 强杀整个受管进程树；
    /// - **可执行统一停止截止时间契约**：
    ///   1. L1 应用层优雅停止（发送协议关闭指令或调用 `InstanceStdin::shutdown()` 触发 EOF）与 L0 `stop(instance_id, deadline)`
    ///      共享同一把由调用方计算的统一单调 `deadline`（绝不叠加为 `5s + 5s = 10s`）；
    ///   2. **重复 `stop()` 绝不得延长既有更早的截止时间**（单调取 `min(existing_deadline, deadline)`）；
    ///   3. **已过期的截止时间**（`deadline <= Instant::now()`）立即升级为强杀整个受管进程树；
    ///   4. L1 应用协议写阻塞绝不得延误截止计时器的触发；
    ///   5. `deadline` 约束的是**升级至强杀进程树的时刻**（不要求在 `deadline` 前完成阻塞 worker join、工作区删除与 `on_exit` 交付）；
    ///   6. Trust 撤销等安全止损路径一律直接调用 `kill(instance_id)`，不等待宽限窗口。
    /// 返回 `Ok(())` 表示停止指令已受理并开始收敛；彻底回收以唯一 `on_exit` 为准。
    pub async fn stop(
        &self,
        instance_id: InstanceId,
        deadline: Instant,
    ) -> Result<(), InstanceError>;

    /// 立即止损（幂等）：
    /// - 若处于 `Starting`（`Preparing`/`Spawnable`）：原子置位取消、撤销 `ProcessSpawner` 能力（`Revoked`）并撤销 `InstanceIo`，绝不拉起 OS 进程；
    /// - 若处于 `Spawned` / `Running` / `Stopping`：立即升级为 `Terminating` 强杀整个受管进程树（不等待应用层协议或宽限期）。
    pub async fn kill(&self, instance_id: InstanceId) -> Result<(), InstanceError>;

    /// 守护进程关闭（幂等）：
    /// - 内部管理器状态机 `Open → Closing → Closed` 与 `start()` 共享准入线性化点：
    ///   进入 `Closing` 后一切并发 `start()` 立即返回 `InstanceError::ShuttingDown`；
    /// - 统一终止并回收所有活跃实例（含 `Starting`/`Running`/`Stopping`）、立即撤销所有 `InstanceIo`、
    ///   等待物化 worker 与进程树彻底退出、清理全部临时物化目录并交付唯一 `on_exit`；
    ///   即便调用方取消 `shutdown_all()` future，后台清理仍保证收敛。
    pub async fn shutdown_all(&self);
}
```

---

## 4. `InstanceError`（纯领域错误）

```rust
#[derive(Debug, thiserror::Error)]
pub enum InstanceError {
    InvalidConfig(String),
    ShuttingDown,
    DuplicateInstanceId(InstanceId),
    NotFound(InstanceId),
    InstanceLimitExceeded { max_active_instances: usize },
    InvalidAppArgs(String),
    Cancelled,
    Startup(#[from] StartupError),
}
```
