# `ipab-daemon` L0 `core` 接口设计规范（草案 v0.1）

> **状态**：接口设计草案（配合 [architecture.md](./architecture.md) 第 3 节使用）
> **范围**：L0 纯 Rust 库层三个 Crate——`ipab-core-types`、`ipab-core-store`、`ipab-core-instance`
> **适用原则**：零网络/IPC、零 HTTP 语义、零 Trust 依赖、零高阶包语义、零全局单例、零隐式后台守护线程；全新项目单一模型，不做旧 ABI 或历史元数据向前兼容。

---

## 1. Crate 依赖拓扑与总则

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

## 2. `ipab-core-types` 接口设计

定位：零 I/O、零异步运行时、零数据库、零签验的纯领域基础库。

### 2.1 标识与路径原语

```rust
/// 内容寻址标识符（CIDv1，仅接受规范化 raw / dag-pb / dag-cbor）。
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cid(/* ... */);

/// 根标识（由 `ContentStore::create_root` 自动生成的不透明 UUID；L0 不存在任何命名根或特殊业务根语义）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RootId(pub uuid::Uuid);

/// 受管实例标识（由调用方预分配并在 `InstanceManager::start(instance_id, spec)` 时传入；
/// L1 必须在宿主进程生命周期内保证永不复用同一 `InstanceId`，防止无墓碑表下的 ABA 错杀）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstanceId(pub uuid::Uuid);

/// UTC 毫秒时间戳（`YYYY-MM-DDTHH:mm:ss.sssZ` 规范格式）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time(/* ... */);

/// 树内规范绝对路径（以 `/` 开头，NFC 归一化，拒绝 `.` / `..` / NUL / 控制字符）。
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentPath(/* ... */);

/// Bundle 内相对路径（无前导 `/`，拒绝 `..` 与绝对路径，限制 UTF-16 长度）。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BundleRelativePath(/* ... */);

/// 文件随机区间读范围（闭区间或半开区间解析结果）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `[start, end_inclusive]`
    Inclusive { start: u64, end_inclusive: u64 },
    /// `[start, EOF)`
    From { start: u64 },
    /// 最后 `length` 字节
    Suffix { length: u64 },
}
```

### 2.2 基础 Bundle 原语（保持 `.bundle.yaml` 原格式不变）

```rust
/// `.bundle.yaml` 五字段最小 Manifest（严格 YAML 1.2 JSON 子集解析）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub entry: BundleRelativePath,
    pub r#type: BundleRelativePath,
    pub title: Option<String>,
    pub description: Option<String>,
    pub preview: Option<BundleRelativePath>,
}
```

> 说明：类型规范化与 DAG-CBOR 编码的中间类型（`NormalizedBundleType` / `EncodedBundleType`）保持为内部实现细节，不作为公开类型暴露（公开面仅保留 `Manifest` 与 `BundleInfo { manifest, tid }`，直至未来明确需要公开 TID 计算辅助接口）。

### 2.3 内容寻址、节点与变更原语

```rust
/// 统一寻址目标（彻底消除旧版 v1 默认根与 v2 显式根的双轨方法）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// 按可变根 + 树内路径寻址
    Root { root_id: RootId, path: ContentPath },
    /// 按不可变 CID + 子路径寻址
    Cid { cid: Cid, path: ContentPath },
}

impl Target {
    /// 便捷构造：直接指向不可变 `cid` 自身（`path = ContentPath::root()`）。
    pub fn from_cid(cid: Cid) -> Self {
        Self::Cid { cid, path: ContentPath::root() }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    File,
    Directory,
    /// 合法目录且包含有效 `.bundle.yaml` + 类型定义
    Bundle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleInfo {
    pub manifest: Manifest,
    pub tid: Cid,
}

/// 节点强类型详情（在类型层面杜绝 `File` 缺 `size_bytes` 或 `Bundle` 缺 `BundleInfo` 等非法组合）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeDetails {
    File { size_bytes: u64 },
    Directory,
    Bundle(BundleInfo),
}

impl NodeDetails {
    pub fn kind(&self) -> NodeKind {
        match self {
            Self::File { .. } => NodeKind::File,
            Self::Directory => NodeKind::Directory,
            Self::Bundle(_) => NodeKind::Bundle,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// 起始根 CID（由 `Target::Root` 解析时为快照瞬间 HEAD；由 `Target::Cid` 时为起始 CID）
    pub origin_cid: Cid,
    /// 目标节点自身 CID
    pub cid: Cid,
    /// 强类型节点详情（文件大小 / 目录 / Bundle 元信息）
    pub details: NodeDetails,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub cid: Cid,
    pub kind: NodeKind,
    pub size_bytes: Option<u64>,
}

/// 逐路径写入前提条件（用于防止并发覆盖丢失更新）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteCondition {
    /// 无条件覆盖（或新建）
    Overwrite,
    /// 目标路径必须尚不存在
    MustNotExist,
    /// 目标路径当前必须存在且节点 CID 精确匹配
    MustMatch(Cid),
}

/// 原子前缀树变更项（单次 `commit` 内按列表顺序串行求值，全部原子生效或全部回滚）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// 在 `path` 写入或替换已导入/存在的不可变节点 `cid`（自动补齐缺失父目录）
    Set {
        path: ContentPath,
        cid: Cid,
        condition: WriteCondition,
    },
    /// 在 `path` 确保空目录存在（已存在同路径目录则幂等；存在文件则冲突报错）
    Mkdir { path: ContentPath },
    /// 删除 `path`（`ignore_missing == false` 时若目标不存在则整批回滚报 `NotFound`）
    Delete {
        path: ContentPath,
        ignore_missing: bool,
    },
    /// 同根事务内原子复制（从当前批内可见快照取源节点写入目标路径）
    Copy {
        from: ContentPath,
        to: ContentPath,
        condition: WriteCondition,
    },
    /// 同根事务内原子移动（等价于校验源存在 + 写入 `to` + 删除 `from`；禁止移入自身子树）
    Move {
        from: ContentPath,
        to: ContentPath,
        condition: WriteCondition,
    },
}

/// 跨根与跨 Store 复制说明（不同 `RootId` 或不同 `ContentStore` 之间均不提供跨根原子事务）：
/// - **同 Store 跨根**：调用方先对源根执行 `capture(source)`（持源闭包 Pin）→ 向目标根执行 `commit(target, Change::Set { cid, .. })` → 释放 Pin；
/// - **跨 Store 内容转移**：`source.capture(...)` → `export_car(...)` → `target.import_car(...)` → `target.commit(Change::Set { cid, .. })`
///   （不同 `ContentStore` 之间不共享块库，源 Store 的 Pin 绝不对目标 Store 产生任何 GC 保护）。
```

### 2.4 受管实例原语

```rust
/// 活跃实例对外可见状态（终态退出仅通过 `InstanceEventSink::on_exit` 唯一交付，不在活跃状态中建模 `Exited`）。
/// 内部槽位仍维护完整的 8 态状态机：
/// `Preparing → Spawnable → Spawned → Running`，
/// `Spawned`/`Running` —`stop`→ `Stopping` —`kill`/`deadline`/自然退出→ `Terminating` → `Exited`，
/// 以及 `Preparing`/`Spawnable` —`cancel`/`error`/`timeout`/`panic`/`shutdown`→ `Revoked` → `Exited`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceState {
    /// 已同步入表，正在物化 Bundle 闭包或等待 RuntimeAdapter 拉起
    Starting,
    /// OS 进程树已存活（应用层协议就绪由 L1 判定）
    Running,
    /// 停止已受理、正在收敛（含 OS 级停止宽限窗口与进程树回收）
    Stopping,
}

/// 结构化异步启动失败原因（同时用于 `ExitReason::LaunchFailed` 与 `InstanceError::Startup`）。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StartupError {
    #[error("invalid bundle: {0}")]
    InvalidBundle(String),
    #[error("bundle budget exceeded: {0}")]
    BundleBudgetExceeded(String),
    #[error("materialize failed: {0}")]
    MaterializeFailed(String),
    #[error("prepare timeout")]
    PrepareTimeout,
    #[error("launch timeout")]
    LaunchTimeout,
    /// `RuntimeAdapter::launch` 返回 `LaunchError::Rejected(msg)` 的无损映射
    #[error("launch rejected: {0}")]
    LaunchRejected(String),
    /// `RuntimeAdapter::launch` 返回 `LaunchError::SpawnFailed(msg)` 的无损映射
    #[error("spawn failed: {0}")]
    SpawnFailed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    /// 在 `Starting` 阶段尚未完成 OS `spawn` 即被 `kill()` / `stop()` 取消，或 `LaunchError::Cancelled` 无损映射
    Cancelled,
    /// 进程正常返回退出码
    Code(i32),
    /// 被信号或强制终止（如 POSIX signal / Windows TerminateJobObject）
    Terminated { signal: Option<i32> },
    /// 物化或运行时拉起失败
    LaunchFailed(StartupError),
}
```

---

## 3. `ipab-core-store` 接口设计

定位：完全对等的多实例 UnixFS v1 / CARv1 内容寻址存储与多可变根引擎。`ContentStore` 与 `Captured` 均不使用泛型参数（采用 `Arc<dyn RootEventHook>`），避免 Hook 类型向 L1 结构体传染。

### 3.1 配置、时钟与根事件钩子

```rust
/// 单调时钟与 UTC 墙钟分离抽象（便于确定性测试与防系统校时跳变）。
pub trait Clock: Send + Sync {
    fn now_utc_millis(&self) -> i64;
    fn now_monotonic_millis(&self) -> u64;
}

/// 由上层钩子返回的轻量不透明顺序令牌（例如 L1 全局单调事件水位）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventToken(pub u64);

/// 根生命周期事件（覆盖全部可变根状态变化；no-op 提交不触发事件）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootEvent {
    Created { root_id: RootId, head_cid: Cid },
    HeadChanged { root_id: RootId, previous_head_cid: Cid, new_head_cid: Cid },
    Deleted { root_id: RootId, last_head_cid: Cid },
}

/// 发布门锁内同步触发的根事件钩子。
///
/// **强制契约（死锁与顺序边界）**：
/// 1. 实现必须**非阻塞、不可重入、绝不 panic**：只允许执行原子水位分配（如 `AtomicU64::fetch_add`）
///    与轻量有界入队；**严禁**在回调内回调 `ContentStore` 或等待任何 L1 业务锁。
/// 2. **顺序保证范围与满载溢出契约**：保证**单 Store 内落盘顺序与事件令牌分配严格一致**，以及**跨多 Store 的全局事件分配全序**；
///    因不同 Store 持有独立 DB 锁，不宣称跨独立 Store 的物理落盘全序。
///    L1 事件总线必须区分「已分配 `EventToken`」与「连续可见发布水位」，并保证每个已分配 Token 最终对应可发布事件
///    或显式的事件缺口/重同步边界（队列耗尽不得产生永久悬空 Token 导致水位停滞，也不得静默跳过；
///    发生无法保留的缺口时必须显式通知订阅方重新获取快照）。
pub trait RootEventHook: Send + Sync {
    fn on_root_event(&self, event: &RootEvent) -> EventToken;
}

/// 实现级硬上限，严格界定单 Store 可变根总数与 `list_roots() -> Vec<RootRecord>` 的返回规模。
pub const HARD_MAX_ROOTS: usize = 4096;

pub struct StoreConfig {
    /// 本实例独占的数据目录（内部含 `store.lock`、`store.sqlite3` 与独立 `blocks/` 目录）。
    /// `open()` 通过 OS 级文件独占锁（Windows 独占共享模式 / POSIX `flock`+inode，必要时可辅以显式注入的共享登记器，
    /// 不引入全局可变单例）拒绝同一规范化目录被重复打开；锁由 `Arc<StoreInner>` 持有，
    /// 持续到最后一个依赖该 Store 的活跃对象（`ContentStore`、`Captured`、内部 `ProtectionHandle`、`CapturedReader`）全部释放。
    pub data_dir: PathBuf,
    /// 块存储唯一显式硬字节预算：写入超出该预算时返回 `StoreError::StorageFull`，
    /// `is_under_storage_pressure()` 亦由此预算派生计算。
    pub block_budget_bytes: u64,
    /// Store 级统一可变根数量上限（覆盖全部 Root，无保留主根配额，受实现级硬上限 `HARD_MAX_ROOTS = 4096` 约束；
    /// 并发 `create_root()` 在同一持久化写线性化点内原子完成容量检查与根表插入，超限返回 `StoreError::RootLimitExceeded`）。
    /// 删除任意 Root 即释放配额；重启时调低此配置上限绝不自动删除已存在的 Root，仅在实际根数降至新上限以下后才允许继续新增。
    pub max_roots: usize,
    /// 被替换或被删除旧 HEAD 的 GC 保护宽限期
    pub old_head_grace: Duration,
    /// 内容保护窗口（模型 B）：`upload_file` / `import_car` / `put_raw_block` 返回 CID 及其完整闭包的独立临时保护期，
    /// 与任何 Root 的生命周期完全解耦（提交到 Root A 再删除 Root A 绝不消耗或缩短该 `staging_ttl`）。
    pub staging_ttl: Duration,
    /// 时钟实现（由 `StoreConfig::new(data_dir)` 默认注入 `SystemClock`）
    pub clock: Arc<dyn Clock>,
    /// 根事件同步回调钩子（由 `StoreConfig::new(data_dir)` 默认注入私有空实现钩子，无需公开 `NoopRootEventHook`）
    pub event_hook: Arc<dyn RootEventHook>,
}

impl StoreConfig {
    /// 以合理默认预算、默认 `SystemClock` 与私有无副作用 `RootEventHook` 构造配置。
    /// GC 单次批处理工作量统一由 `ContentStore::run_gc(opts: GcOptions)` 控制，不在 `StoreConfig` 重复配置。
    pub fn new(data_dir: PathBuf) -> Self { /* ... */ }
}
```

### 3.2 对等多根模型（零 L0 有效期语义）

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootRecord {
    pub root_id: RootId,
    pub head_cid: Cid,
}
```

**对等多根与零根规则（6 条核心不变量）**：
1. **`roots(root_id, head_cid)` 唯一性约束**：`root_id` 唯一，`head_cid` **不唯一**——任意多个 Root 可指向相同 HEAD CID 或共享任意子闭包，各自独立执行 HEAD CAS 提交。
2. **零根 Store 是正常且持久化的合法状态**：`ContentStore::open()` 永不自动创建 Root；删除最后一个 Root 绝不自动补建替代根，且进程重启后仍持久化保持零根状态；`list_roots()` 返回空 `Vec`。
3. **零根状态下全部内容与维护能力一致可用**：`capture(&Target::from_cid(...))` 等全部 `Target::Cid` 读取、`upload_file`、`import_car`、`put_raw_block`、`probe` 与 `run_gc` 在 0 根状态下行为与非零根完全一致。
4. **`RootId` 作用域严格归属单 Store**：`RootId` 仅在其所属 `ContentStore` 内有意义；L1 的持久化映射、临时根租约、未知根隔离记录与事件总线一律以 `(store_identity, root_id)` 为复合键。
5. **并发 `delete_root(A)` 与 `commit(A)` / `capture(Target::Root { root_id: A, .. })` 线性化**：有且仅有两条合法线性化结果；若 `delete_root(A)` 先线性化，并发的 `commit(A)` / `capture(Target::Root { root_id: A, .. })` 必返回 `StoreError::NotFound(MissingTarget::Root(A))`，且 `commit(A)` **绝不允许隐式复活已删除的 Root**（SQLite 严禁使用 `INSERT OR REPLACE`）。
6. **`max_roots` 原子准入、硬上限与零豁免**：`StoreConfig::max_roots` 对全部 Root 统一计数（不存在任何主根/默认根配额豁免），且受实现级硬上限 `HARD_MAX_ROOTS = 4096` 约束以界定 `list_roots() -> Vec<RootRecord>` 的返回上界；并发 `create_root()` 必须在同一持久化写线性化点（同一 SQLite 写事务与发布门锁）内原子执行当前根数检查与 `roots` 表插入，彻底杜绝并发竞争最后槽位时的超发；重启调低 `max_roots` 绝不自动删除已有 Root，仅在实际根数降至新上限以下后才重新允许新增 Root。

**职责划分与崩溃恢复边界**：
- L0 内所有根完全对等，**无永久根与租约根之分，无 `renew_root` / `expire_roots`**，`store.sqlite3` 的 `roots` 表仅存 `(root_id, head_cid)`；
- 临时根（Temporary Roots）的 TTL、续租与到期删除**全部归属 L1 `ipab-host`**（临时根续租与过期删除在 L1 侧必须通过版本 CAS 或统一状态锁串行化）；
- **禁止凭集合差自动删未知根（防永久数据丢失）**：若 `host.sqlite3` 恢复旧备份或丢失映射，`store.list_roots() − host.sqlite3` 中可能包含正式业务永久根。L1 启动恢复对未知根必须**默认隔离（quarantine）**，绝不凭集合差直接 `delete_root`；仅可依据持久化创建意图/恢复代次等明确证据安全回收未完成的临时根创建，且对账期间与并发根创建串行化。
- **GC 保护窗口（`staging_ttl` / `old_head_grace`）重启语义**：运行期一律使用 `Clock::now_monotonic_millis()`（免疫系统校时）；持久化保护元数据记录 UTC 时间戳，进程重启 `open()` 恢复时基于持久化时间戳计算剩余时间并夹紧到 `[0, configured_window]`（或保守重新授予一次保护窗口），严禁跨启动周期直接比较单调时钟值。

### 3.3 `CommitRequest` 与 `CommitOutcome`

```rust
pub struct CommitRequest<'a> {
    pub root_id: RootId,
    /// 可选根级 HEAD CAS：`Some(cid)` 要求当前 HEAD 精确匹配，否则返回 `StoreError::CasConflict`；
    /// `None` 表示不校验根级 HEAD（仅受批内逐路径 `WriteCondition` 约束）。
    pub expected_head_cid: Option<&'a Cid>,
    pub changes: &'a [Change],
}

/// 原子提交结果（字段私有，仅由 `ipab-core-store` 内部构造并提供只读访问器，
/// 从类型系统上严格保证 `outcome.changed() == outcome.event_token().is_some()`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    root_id: RootId,
    previous_head_cid: Cid,
    head_cid: Cid,
    event_token: Option<EventToken>,
}

impl CommitOutcome {
    pub fn root_id(&self) -> RootId {
        self.root_id
    }

    pub fn previous_head_cid(&self) -> &Cid {
        &self.previous_head_cid
    }

    pub fn head_cid(&self) -> &Cid {
        &self.head_cid
    }

    /// 仅当 `self.changed() == true` 时返回 `Some(EventToken)`；no-op 为 `None`
    pub fn event_token(&self) -> Option<EventToken> {
        self.event_token
    }

    /// `false` 表示结果树与原 HEAD 相同（no-op），不触发 `RootEvent::HeadChanged`
    pub fn changed(&self) -> bool {
        self.previous_head_cid != self.head_cid
    }
}
```

### 3.4 `ContentStore` 公开方法面

```rust
impl ContentStore {
    // --- 生命周期（带规范化路径跨进程 + 同进程独占锁） ---
    pub fn open(config: StoreConfig) -> Result<Self, StoreError>;

    // --- 多可变根管理（完全对等，ID 一律由 Store 自动生成，无有效期概念） ---
    /// 创建新根并自动生成不透明 `RootId`（`initial_head_cid` 为 `None` 时初始化为空 UnixFS 目录）。
    /// 逻辑名称与临时根 TTL 策略均由 L1 自行维护。
    pub fn create_root(
        &self,
        initial_head_cid: Option<&Cid>,
    ) -> Result<(RootRecord, EventToken), StoreError>;

    pub fn get_root(&self, root_id: RootId) -> Result<RootRecord, StoreError>;
    pub fn list_roots(&self) -> Result<Vec<RootRecord>, StoreError>;

    /// 显式删除根（旧 HEAD 进入 `old_head_grace` 宽限期）。
    pub fn delete_root(&self, root_id: RootId) -> Result<EventToken, StoreError>;

    // --- 统一读取与 Pin 捕获 ---
    /// 相对于 GC sweep 原子解析目标并持有闭包 Pin；在 `Captured` 及其派生的子视图存活期间目标闭包免疫 GC。
    /// - 所有节点读取（`inspect` / `list` / 文件读取 / CAR 导出）均收口在 `Captured` 上；
    /// - 单次查询直接写成 `store.capture(&target)?.inspect()?`，确保可变根在每次快照内仅解析一次；
    /// - 纯 Pin 调用方直接持有 `store.capture(&Target::from_cid(cid))?` 即可（如 `BundleSource::ClosureGuard` 可直接持有 `Captured`），无需额外公开 `pin_closure()`。
    pub fn capture(&self, target: &Target) -> Result<Captured, StoreError>;

    pub fn probe(&self, cids: &[Cid]) -> Result<Vec<CidPresence>, StoreError>;

    // --- 写入与原子 CAS 提交 ---
    /// 流式导入单个文件，返回受 `staging_ttl` 保护的 `FileUploadReceipt { cid, size_bytes }`。
    pub fn upload_file<R: Read>(&self, reader: R) -> Result<FileUploadReceipt, StoreError>;

    /// 流式导入 CARv1 归档并严格校验 DAG 完整性，返回根 CID 与暂存保护。
    pub fn import_car<R: Read>(&self, reader: R) -> Result<CarImportReceipt, StoreError>;

    /// 写入单个原始 `raw` 块（严格校验大小上限；写入及去重命中期间持活跃 Pin，返回前原子建立或刷新 `staging_ttl` 保护）。
    pub fn put_raw_block(&self, bytes: &[u8]) -> Result<Cid, StoreError>;

    /// 对指定根执行原子前缀树合并与 CAS HEAD 切换。
    pub fn commit(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError>;

    // --- 可控 GC 与预算观测 ---
    /// 显式执行一轮写屏障分代 GC（不自动起后台线程；批处理与工作量上限统一由 `GcOptions` 控制）。
    pub fn run_gc(&self, opts: GcOptions) -> Result<GcReport, StoreError>;

    /// 查询当前存储是否触及由 `block_budget_bytes` 派生的预算压力线。
    pub fn is_under_storage_pressure(&self) -> Result<bool, StoreError>;
}

/// 持有内部 `Arc<ProtectionHandle>`（`pub(crate)`）的不可变捕获视图。
/// 所有节点查询、底层图遍历与高阶包解壳读取均收口在此类型上，从类型系统上杜绝解壳期间的 GC 竞态。
impl Captured {
    pub fn origin_cid(&self) -> &Cid;
    pub fn cid(&self) -> &Cid;

    /// 在已捕获的不可变快照上检查节点元信息（文件大小 / 目录 / 基础 Bundle）。
    pub fn inspect(&self) -> Result<NodeInfo, StoreError>;

    /// 在已捕获的不可变快照上分页列举目录项。
    pub fn list(&self, opts: DirListOptions) -> Result<DirPage, StoreError>;

    /// 返回当前目录节点的原始 UnixFS link 惰性迭代器（不做高阶业务语义解释）。
    /// 迭代器自持内部 Pin，避免大目录在预算校验前一次性全量分配 `Vec`。
    pub fn raw_dir_links(
        &self,
    ) -> Result<Box<dyn Iterator<Item = Result<RawLink, StoreError>> + Send>, StoreError>;

    /// 按精确名称导航到直接子 link，返回共享同一内部 GC Pin 的子 `Captured` 视图。
    pub fn child(&self, name: &str) -> Result<Option<Captured>, StoreError>;

    /// 在 Pin 保护下读取有界小文件内容（如 `signatures.json`、`type.yaml`），超限报 `SizeLimitExceeded`。
    pub fn read_file_bounded(&self, max_bytes: usize) -> Result<Vec<u8>, StoreError>;

    /// 打开统一流式只读句柄（兼顾全文件物化与随机区间下载，不再另设 `download_to_writer`）：
    /// - 若传入 `Some(range)`，在打开时立即校验区间合法性（非法返回 `StoreError::InvalidByteRange`）并直接定位至对应 UnixFS 分块；
    /// - 返回的 `CapturedReader` 内部持有 `Arc<ProtectionHandle>`（进而持有 `Arc<StoreInner>` 与目录独占锁），
    ///   即使调用方提前 `Drop` 了 `Captured`，只要 `CapturedReader` 存活，其底层闭包仍 100% 免疫 GC。
    pub fn open_file_reader(&self, range: Option<ByteRange>) -> Result<CapturedReader, StoreError>;

    pub fn export_car<W: Write>(&self, writer: W) -> Result<CarExportMeta, StoreError>;
}

/// 自持内部 `Arc<ProtectionHandle>` 的流式文件只读句柄（实现 `std::io::Read + Send`）。
pub struct CapturedReader { /* 内部持有 Arc<ProtectionHandle> + FileReadMeta + 块流状态 */ }
impl CapturedReader {
    /// 返回本次打开的文件与已解析字节区间元信息（供流式物化与 HTTP Range 响应复用）。
    pub fn metadata(&self) -> &FileReadMeta;
}
impl std::io::Read for CapturedReader { /* ... */ }
```

**GC 写屏障与保护窗口协议（核心正确性规范）**：
任一时刻 `t` 下，单 Store 的 GC 存活闭包集合定义为以下 6 个保护集合的并集（约定空集可达闭包 `Reach(∅) = ∅`）：

$$\text{Live}(\text{store}, t) = \text{Reach}(\text{all existing Root HEADs}) \cup \text{Reach}(\text{active Pins}) \cup \text{Reach}(\text{active staging protections}) \cup \text{Reach}(\text{active old-head protections}) \cup \text{current GC cycle write-barrier set} \cup \text{active write-operation pins}$$

为彻底杜绝并发写入/复用旧块与 GC sweep 之间的破坏性竞态，`ipab-core-store` 强制执行以下 6 条协议：
1. **导入全程活跃 Pin 与 `staging_ttl`（模型 B）**：`upload_file`、`import_car` 与 `put_raw_block` 在整个写入及去重命中期间持有活跃操作 Pin，并在成功返回之前于发布门锁内原子建立或刷新目标 CID 及其完整闭包的 `staging_ttl` 独立保护窗口；该窗口与任何 Root 的生命周期完全解耦（提交到 Root A 再删除 Root A 绝不消耗或缩短 `staging_ttl`）；
2. **数据先于引用落盘**：所有新块必须完成磁盘持久化与摘要校验后，方可在 SQLite 中执行根创建或 HEAD 切换；
3. **写屏障无豁免覆盖全部新增与重新发布的可达引用**：任何新增或重新发布可达引用的操作——包括 `create_root(None)` 复用空目录 CID、`create_root(Some(initial_head_cid))`、`commit` 中的全部 `Change` 变体（含 `Set`/`Copy`/`Move` 以及 `Mkdir`/`Delete` 回退并重新发布历史 HEAD CID）与 `capture()`，以及对已存在旧块的去重复用——**不按 `Change` 变体做任何豁免**，一律必须在写屏障/发布门锁下刷新目标闭包的保护代次，与 GC sweep 校验互斥；
4. **闭包完整性**：写屏障、活跃 Pin、`staging_ttl` 与 `old_head_grace` 一律覆盖完整可达 DAG 闭包（而非仅根节点）；
5. **Sweep 删前复核**：GC sweep 阶段在发布门锁内对每个待删候选块执行最终复核，确认其不在 `Live(store, t)` 的任一组成集合内，方可执行逻辑删除与物理回收；
6. **重叠 `old_head_grace` 单调合并与原子建立**：当同一 CID 存在重叠的 `old_head_grace` 保护义务时，截止时间必须单调合并为 `max(existing_deadline, new_deadline)`（绝不被较短的新窗口缩短），且保护义务必须在 HEAD 替换或 `delete_root` 的同一持久化发布事务中原子建立。

### 3.5 `StoreError`（纯领域错误，无 HTTP 状态码）

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingTarget {
    Root(RootId),
    Node(Target),
    Block(Cid),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    AlreadyOpen(PathBuf),
    NotFound(MissingTarget),
    CasConflict { root_id: RootId, expected_head_cid: Cid, actual_head_cid: Cid },
    ConditionFailed { path: ContentPath, reason: String },
    PathConflict { path: ContentPath, reason: String },
    IncompleteGraph { missing_cids: Vec<Cid> },
    InvalidGraph(String),
    DigestMismatch { expected_cid: Cid, actual_cid: Cid },
    InvalidBundle(String),
    SizeLimitExceeded { max_bytes: usize },
    InvalidByteRange,
    RootLimitExceeded { max_roots: usize },
    StorageFull,
    StorageFailure(String),
}
```

---

## 4. `ipab-core-instance` 接口设计

定位：与语言/运行时、应用通信协议及日志留存策略完全无关的受管运行实例引擎（流式只读物化 + 跨平台进程树监督 + `start()` 直接返回可撤销惰性绑定 `InstanceIo`）。

> **协议与日志缓冲上移至 L1 的架构依据**：
> 应用通信协议与 `stderr` 日志缓冲/留存策略与具体语言运行时一样，属于**应用运行时策略**，而非 OS 进程监督的固有能力（与 L0 不认识 Node.js / Python / Shebang 遵循同一分层原则）。将 NDJSON / `request` / `notify` 以及 `stderr` 日志缓冲（内存环形缓冲 / 磁盘日志 / SSE 流式推送 / 按需丢弃）全部上移至 L1 `ipab-host` 后，L1 无需修改 L0 即可原生承载 IPAB NDJSON 应用、标准 MCP JSON-RPC 2.0 stdio Server、普通 CLI 工具、纯后台守护进程或自定义二进制协议。L0 通过 `StartSpec.stdio: StdioConfig` 独立配置 `stdin`/`stdout`/`stderr` 的 `StreamMode`，并在 `start()` 返回的 `StartedInstance { info, io }` 中统一交付可撤销、惰性绑定的 `InstanceIo`。

### 4.1 三个极薄的边界 Trait

#### (1) `BundleSource`（流式程序闭包物化来源，防 OOM）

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

#### (2) `RuntimeAdapter` + `ProcessSpawner`（控制反转，进程所有权始终归 L0）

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

#### (3) `InstanceEventSink`（非阻塞、零 `Cursor`、退出一次性移交）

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

### 4.2 可撤销惰性绑定 `InstanceIo` 与协议/日志分层边界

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

### 4.3 `InstanceConfig` 与 `InstanceManager` 方法面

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

### 4.4 `InstanceError`（纯领域错误）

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

---

## 5. 核心并发、锁序与威胁模型不变量

1. **全局锁序红线（杜绝死锁）**：
   - `ipab-core-instance` **绝不**在持有活跃表锁或实例状态锁的情况下调用任何 L1 回调（`BundleSource`、`RuntimeAdapter`、`InstanceEventSink`）；
   - `ipab-core-store` 的 `RootEventHook` 必须非阻塞、不可重入（严禁在回调内重入 `ContentStore` 或等待业务锁）；
   - L1 `TrustMonitor` 在持有 `TrustGate` 锁期间只做状态核验与标定待杀集合，**必须释放 `TrustGate` 锁后再 `await kill(instance_id)` / `stop(instance_id, deadline)`**。
2. **启动能力可撤销、内部 8 态机与确定性清理顺序不变量**：
   - 实例内部槽位严格维护 8 态状态机：`Preparing → Spawnable → Spawned → Running`，`Spawned`/`Running` —`stop`→ `Stopping` —`kill`/`deadline`/自然退出→ `Terminating` → `Exited`，以及 `Preparing`/`Spawnable` —`cancel`/`error`/`timeout`/`panic`/`shutdown`→ `Revoked` → `Exited`；所有取消、超时、错误、panic、`shutdown_all` 路径均在同一锁内撤销未消费的 `Spawnable` 能力；`spawn()` 成功即把 OS 进程树与管道所有权留存在 L0 内部；
   - `launch()` 完成后仅当 `instance_id` 匹配、`generation` 匹配、`state == Spawned` 且无已受理停止/终止请求时，方推进至 `Running` 并绑定 `InstanceIo`；若在 `Spawned` 态未被取消/停止即自然退出，合法 `SpawnReceipt` 仅用于授权未放弃的 `stdout`/`stderr` 进入 `io_drain_timeout`（自交接时刻起算，仍受 `launch_timeout` 制约）有界排空而不推进至 `Running`；其余一切已停止/已取消/已强制撤销场景下的迟到 `SpawnReceipt` 一律丢弃；
   - **退出路径进入 `Terminating` 后的确定性清理顺序**：
     - **强制撤销**（取消/失败/`kill`/`deadline`/`shutdown_all`）：**进入 `Terminating` → 原子禁止新写入并立即撤销全部 `InstanceIo`（`stdin`/`stdout`/`stderr`）唤醒挂起读写 → 终止并回收残留进程树 → 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 `ClosureGuard` → 交付预留槽位的唯一 `on_exit`**；
     - **自然退出**：**进入 `Terminating` → 立即关闭 `stdin` → 终止并回收残留子进程树 → 对未放弃的 `stdout`/`stderr` 执行上限为 `io_drain_timeout` 的有界传输排空（到期硬截断并撤销剩余 `InstanceIo`）→ 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 `ClosureGuard` → 交付预留槽位的唯一 `on_exit`**；
   - 每路流绑定前的 `shutdown()` / `Drop` 均不可逆记录，绝不在绑定时复活；L1 未读取 `stdout`/`stderr` 或长期持有 `InstanceIo` 绝不阻塞上述清理步骤或延长实例生命周期；
   - `InstanceManager` 通过 `Open → Closing → Closed` 线性化阻断关闭期间的并发 `start()`。
3. **威胁模型边界（诚实界定 OS 能力）**：
   - L0 的进程树监督（Windows `CREATE_SUSPENDED` → 无逃逸 `KILL_ON_JOB_CLOSE` JobObject → `ResumeThread`；Unix `setpgid(0, 0)` + `killpg(..., SIGKILL)`）与只读物化（拒绝符号链接、`..` 与绝对路径，文件/目录设只读）旨在提供**面向合作受管应用的进程树清理与防意外写入保护**；
   - 在单用户同 UID 桌面下，Unix 子进程理论上可通过 `setsid()` 脱离 `pgid`，同 UID 进程亦可修改自身拥有文件的权限，且 **Unix 宿主自身异常崩溃（`SIGKILL`）时 `setpgid` 不会自动回收子进程**（需由外层 service manager 如 `systemd` cgroup 或下次启动兜底）；因此 L0 **不宣称**上述机制构成对抗恶意本地代码的 OS 容器级沙箱。
4. **受控最小环境不变量**：`ProcessSpawner` 默认清空父进程环境变量，仅保留运行所需最小系统基线（如 Windows 的 `SYSTEMROOT`/`COMSPEC`、POSIX 的最小 `LANG` 等）及 `CommandSpec.extra_env`，**绝不注入 `IPAB_KERNEL_ENDPOINT` 或任何隐蔽控制面凭证**。
5. **所有权链与 Store 物理隔离不变量**：
   - **通用 L0 不变量**：任意两个独立的 `ContentStore` 实例之间零共享块库、根表、缓存、保护集合（Pin / `staging_ttl` / `old_head_grace` / 写屏障）与 GC 队列，与实例数量和上层业务角色无关；完整内部所有权链为 `CapturedReader → Arc<ProtectionHandle>（内部）→ Arc<StoreInner> → 目录独占文件锁`，确保锁与 Pin 持续到最后一个依赖对象释放。
   - **L1 部署约束**：Host 将 Shared Store 与 Private Store 分别作为独立的 `ContentStore` 实例挂载并施加各自访问边界。

---

## 6. L1 (`ipab-host`) 装配示例（概念代码）

```rust
// 1. 装配两个完全对等的 ContentStore（非泛型），共享同一个 L1 有序事件总线
//    注意：ContentStore::open() 永不隐式创建任何 Root（新建目录打开后为 0 根）。
let shared_store = ContentStore::open(StoreConfig {
    clock: clock.clone(),
    event_hook: Arc::new(HostRootEventHook::new(StoreSlot::Shared, event_bus.clone())),
    ..StoreConfig::new(state_dir.join("content/shared"))
})?;

let private_store = ContentStore::open(StoreConfig {
    clock: clock.clone(),
    event_hook: Arc::new(HostRootEventHook::new(StoreSlot::Private, event_bus.clone())),
    ..StoreConfig::new(state_dir.join("content/private"))
})?;
// L1 按需显式调用 create_root(None) 创建完全对等的普通 Root，
// 并在 host.sqlite3 中将逻辑挂载点（如 "workbench.shared"、"workbench.private"）
// 映射到 (store_identity, root_id)，同时独立维护临时根 TTL 租约与创建意图。
// 启动恢复时对未知根默认隔离，绝不凭集合差自动删除。

// 2. 启动实例（L1 生成宿主生命周期内永不复用的 InstanceId，先以 Pending 态预登记到 TrustMonitor）
let instance_id = InstanceId(uuid::Uuid::new_v4());
trust_monitor.register_pending(instance_id, grant.clone());
let started = match instance_manager.start(
    instance_id,
    StartSpec { app_cid, app_args, stdio },
) {
    Ok(started) => started,
    Err(err) => {
        trust_monitor.unregister(instance_id);
        return Err(err.into());
    }
};
// started.io 中的 stdin/stdout/stderr 已按 StdioConfig 独立装配，可立即挂载至 L1 协议驱动
// （NDJSON / MCP JSON-RPC）与 L1 日志采集器（内存环形缓冲 / 磁盘日志 / SSE 推送），
// 在 Starting 期间挂起读写、进入 Running 自动绑定底层管道，零短命进程竞态；
// 若在 register_pending 与 start() 之间刚好收到 Revoke（TrustMonitor 将其标为 Cancelled），
// 立即补发 kill(instance_id) 兑现提前取消语义：
if trust_monitor.is_cancelled(instance_id) {
    let _ = instance_manager.kill(instance_id).await;
}

// 3. 在 L1 侧组合「TrustGate + TrustMonitor + 运行时白名单注册表」实现 RuntimeAdapter
impl RuntimeAdapter for HostRuntimeAdapter {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>> {
        Box::pin(async move {
            // (a) L1 解析入口运行时可执行命令（例如 Shebang / .mjs 默认回落 Node >= 22）
            let spec = self.registry.resolve_command(&ctx)
                .map_err(|e| LaunchError::Rejected(e.to_string()))?;
            // (b) 持有 TrustGate 锁同时核验「当前授权有效」与「该 instance_id 预登记仍处于有效未取消状态」
            //     （缺失、已取消或已终结的预登记一律拒绝；Cancelled 对同一 InstanceId 不可逆，即使后续重新授权也不得复活）；
            //     校验通过后在锁内调回 L0 统一受管拉起，进程与管道所有权直接留在 L0，返回不透明 SpawnReceipt
            let _trust_guard = self.trust_gate
                .authorize_and_bind(ctx.instance_id, &ctx.app_cid)
                .map_err(|e| LaunchError::Rejected(e.to_string()))?;
            // 无损映射 ProcessSpawner::spawn() 错误（绝不将 SpawnFailed / Cancelled 扁平化为 Rejected）
            spawner.spawn(spec).map_err(|err| match err {
                InstanceError::Cancelled => LaunchError::Cancelled,
                other => LaunchError::SpawnFailed(other.to_string()),
            })
            // 函数返回即自动释锁；若进入 Running，L0 自动将管道绑定到 start() 返回的 StartedInstance.io；
            // 优雅停止时 L1 计算统一单调 deadline 并同时驱动协议关闭/`stdin.shutdown()` 与 `stop(instance_id, deadline)`；
            // Revoke 时 TrustMonitor 在锁内标定待杀列表，释锁后直接调用 kill(instance_id)（不等待应用协议）。
        })
    }
}
```

---

## 7. 实现阶段并发验收门槛（必测矩阵）

以下 18 项基础并发/恢复、`InstanceIo` 惰性绑定与 P1 生命周期边界场景，以及 14 项对等多根验收测试（**MR-01** ~ **MR-14**）共同构成 L0 `core` 建仓实现后的核心验收测试门槛：

| 场景 | 必须满足的不变量 |
|---|---|
| 恢复旧版 `host.sqlite3` 备份 | 未知永久根保持存在并进入 L1 隔离，绝不自动删除 |
| GC Sweep 与旧块去重复用并发 | 新增可达闭包完整无缺块 |
| `put_raw_block()` 返回后立即触发 GC | `staging_ttl` 内仍可成功 `commit` |
| Drop `ContentStore` 与 `Captured`、仅保留 `CapturedReader` 时重开目录 | 仍持有目录独占锁，重开返回 `AlreadyOpen` |
| Adapter 转移 `ProcessSpawner` 后遭遇 `launch_timeout` | 撤销后外部任务延迟 `spawn()` 返回 `Cancelled`，不创建 OS 进程 |
| `spawn()` 成功后 Adapter panic | L0 独立撤销 `InstanceIo`、强杀回收进程树与工作区，交付唯一 `on_exit` |
| `Pending` 态被撤销后又重新授权 | 原已取消的 `InstanceId` 在 `authorize_and_bind` 必被拒绝，不得复活 |
| `start()` 与 `shutdown_all()` 并发 | 不存在未纳入回收范围的成功启动 |
| 根事件有界队列满载 | 全局发布水位不永久停滞，不静默漏事件（触发显式重同步边界） |
| 实例事件队列满载后退出 | 预留终态槽位保证 `on_exit` 恰好一次且为最后事件 |
| `StartedInstance.io` 惰性绑定与独立 `StdioConfig` | `stdin`/`stdout`/`stderr` 按 `StreamMode` 独立返回 `Some(...)` 或 `None`（支持无协议后台进程 `stdin`/`stdout` 为 `Null`、`stderr` 为 `Piped`）；`Starting` 期间三路流 `poll_read`/`poll_write` 挂起且绝不提前泄露字节，进入 `Running` 自动绑定底层管道 |
| 短命进程写完 `stdout`/`stderr` 立即自然退出（含 `Spawned` 态退出） | 在 `io_drain_timeout` 有界传输排空窗口内，L1 可完整读出已缓冲的 `stdout`/`stderr` 后观测到 EOF 与唯一 `on_exit`；若 L1 拒读，排空超时硬截断并释放底层管道，绝不阻塞清理 |
| `Starting` 阶段绑定前单路 `shutdown()` 或 `Drop` 三路流 | 绑定前对 `stdin` 调用 `shutdown()`/`Drop` 或对 `stdout`/`stderr` 执行 `Drop` 均不可逆记录；OS 管道建立后绝不复活已关闭流，`stdin` 立即向子进程兑现 EOF，已放弃的输出流不遗留开放读端、无句柄泄漏 |
| 启动失败/取消/超时/panic 时 `InstanceIo` 撤销 | L0 立即撤销 `InstanceIo`（`stdin`/`stdout`/`stderr`）并唤醒挂起读写（EOF / `BrokenPipe`），直接关闭底层 OS 管道句柄，不依赖 L1 轮询或 Drop |
| `StreamMode::Null` 或未读 `stdout`/`stderr` 时发起 `stop()`/`kill()`/`shutdown_all()` | 即使子进程忽略 `SIGTERM` 或持续写满未读 `stdout`/`stderr`，`deadline` 到期、`kill()` 与 `shutdown_all()` 仍在有界时间内可靠强杀回收，绝不阻塞 |
| 主进程自然退出但后代仍持有管道 | 残留进程树与临时工作区最终被完整回收 |
| **P1-1**：重复 `stop(instance_id, deadline)` 与已过期 `deadline` | 重复调用绝不延长既有更早的 `deadline`；已过期的 `deadline` 立即升级强杀；L1 协议写阻塞不延误截止计时器 |
| **P1-2**：`Terminating` 强制撤销 vs 自然退出排空清理顺序 | 强制撤销立即撤销三路 `InstanceIo` 唤醒挂起读写；自然退出立即关 `stdin` 并按 `io_drain_timeout` 有界排空未放弃输出流后硬截断，两路径均按序回收进程树、释放剩余管道、join worker、删工作区、释 `ClosureGuard`、交付唯一 `on_exit` |
| **P1-3**：`Spawned` 态并发 `stop()`/`kill()`/`launch_timeout` 后 `launch()` 迟到返回 `SpawnReceipt` | 槽位已转入内部 `Stopping` 或 `Terminating` 时，迟到 `SpawnReceipt` 必被丢弃，绝不发出 `Running` 状态变更，亦绝不绑定 `InstanceIo` |

### 7.1 对等多根与零根验收测试（MR-01 ~ MR-14）

| 编号 | 场景 | 必须满足的不变量 |
|---|---|---|
| **MR-01** | 全新目录 `ContentStore::open()` 与重启 | 打开后为 0 根（`list_roots()` 返回空 `Vec`），重启后仍为 0 根，永不隐式创建任何 Root |
| **MR-02** | 零根 Store 全能力操作 | 0 根状态下 `upload_file` / `import_car` / `put_raw_block` / `capture(&Target::from_cid(...))` / `probe` / `run_gc` 全部正常工作且 `staging_ttl` 生效 |
| **MR-03** | 删除首个与最后一个 Root | 任意 Root（含最早创建的和仅存的最后一个）均可 `delete_root`；删除最后一个 Root 不自动补建，重启后持久为零根 |
| **MR-04** | 多 Root 共享同一 HEAD CID 或重叠子闭包 | 各 Root 独立 HEAD CAS 互不干扰；删除或更新其中一个 Root 后，其余 Root 共享闭包在 `run_gc` 后完整可读 |
| **MR-05** | `delete_root(A)` 与 `commit(A)` 并发 | 仅允许两种线性化结果；若 `delete_root(A)` 先线性化，`commit(A)` 必返回 `NotFound(MissingTarget::Root(A))` 且绝不复活 `A` |
| **MR-06** | `delete_root(A)` 与 `capture(Target::Root { root_id: A, .. })` 并发 | 若 `capture` 先线性化，持有的 `Captured` 在删根与 GC 后仍完整可读；若 `delete_root` 先线性化，`capture` 返回 `NotFound(MissingTarget::Root(A))` |
| **MR-07** | `staging_ttl` 模型 B 独立于 Root 生命周期 | 上传/导入/写原始块后提交到 Root A 再立即删除 Root A（即使 `old_head_grace = 0`），`staging_ttl` 窗口内执行 `run_gc` 闭包仍存活且可提交到 Root B |
| **MR-08** | 重叠 `old_head_grace` 单调合并与原子建立 | 同一 CID 多次进入 `old_head_grace` 时截止时间取 `max(existing_deadline, new_deadline)`，且与 HEAD 替换/`delete_root` 在同一事务原子落盘 |
| **MR-09** | `create_root(None)` 及 `Mkdir`/`Delete` 回退历史 HEAD 并发 GC | 写屏障无豁免保护空目录 CID 与重新发布的历史 HEAD 完整闭包，不被并发 sweep 误删 |
| **MR-10** | `max_roots` 原子准入、并发竞态与降配不删根 | 多线程并发 `create_root()` 竞争最后一个配额槽位时，受持久化写线性化约束恰有一个成功、其余返回 `RootLimitExceeded { max_roots }`，绝不超发；`max_roots` 受 `HARD_MAX_ROOTS = 4096` 硬上限约束；删除任意 Root 释放配额；调低 `max_roots` 重启绝不自动删除已有 Root，仅在实际根数降至新上限以下后才允许继续新增 |
| **MR-11** | 跨 Store 物理隔离与 CAR 转移 | 两独立 `ContentStore` 零共享块库/保护集，源 Store 的 `Captured` Pin 不保护目标 Store；经 `export_car` → `import_car` → `commit` 转移后各自独立 GC 互不影响 |
| **MR-12** | `(store_identity, root_id)` 跨 Store 作用域隔离 | L1 持久化映射、租约、隔离记录与事件均以 `(store_identity, root_id)` 区分，不同 Store 间绝不串根或误删 |
| **MR-13** | 重启后零根/多根与保护窗口持久化一致性 | 重启 `open()` 正确恢复零根/多根状态，并将持久化 UTC 保护窗口剩余时间夹紧至 `[0, configured_window]`，不跨启动比较单调时钟 |
| **MR-14** | **属性测试**：Root 身份与 L1 标签双射置换等价性 | 在相同配置、相同逻辑时间、相同依赖关系及可比较调度下，对 Root 身份和 L1 标签做双射置换；归一化生成的 UUID、EventToken 及合法独立并发事件排序后，比较操作结果、各根 HEAD 与可达内容保护语义等价 |
