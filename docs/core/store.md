# `ipab-core-store` 接口规范（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**
> **导航**：[L0 Core 总览](./README.md) · [types.md](./types.md) · [instance.md](./instance.md) · [invariants.md](./invariants.md) · [acceptance-matrix.md](./acceptance-matrix.md) · [总体架构](../architecture.md) · [文档总索引](../README.md)

定位：完全对等的多实例 UnixFS v1 / CARv1 内容寻址存储与多可变根引擎。`ContentStore` 与 `Captured` 均不使用泛型参数（采用 `Arc<dyn RootEventHook>`），避免 Hook 类型向 L1 结构体传染。

---

## 1. 配置、时钟与根事件钩子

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

---

## 2. 对等多根模型（零 L0 有效期语义）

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

---

## 3. `CommitRequest` 与 `CommitOutcome`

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

---

## 4. `ContentStore`、`Captured` 与 `CapturedReader` 公开方法面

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

### GC 写屏障与保护窗口协议（核心正确性规范）

任一时刻 `t` 下，单 Store 的 GC 存活闭包集合定义为以下 6 个保护集合的并集（约定空集可达闭包 `Reach(∅) = ∅`）：

$$\text{Live}(\text{store}, t) = \text{Reach}(\text{all existing Root HEADs}) \cup \text{Reach}(\text{active Pins}) \cup \text{Reach}(\text{active staging protections}) \cup \text{Reach}(\text{active old-head protections}) \cup \text{current GC cycle write-barrier set} \cup \text{active write-operation pins}$$

为彻底杜绝并发写入/复用旧块与 GC sweep 之间的破坏性竞态，`ipab-core-store` 强制执行以下 6 条协议：
1. **导入全程活跃 Pin 与 `staging_ttl`（模型 B）**：`upload_file`、`import_car` 与 `put_raw_block` 在整个写入及去重命中期间持有活跃操作 Pin，并在成功返回之前于发布门锁内原子建立或刷新目标 CID 及其完整闭包的 `staging_ttl` 独立保护窗口；该窗口与任何 Root 的生命周期完全解耦（提交到 Root A 再删除 Root A 绝不消耗或缩短 `staging_ttl`）；
2. **数据先于引用落盘**：所有新块必须完成磁盘持久化与摘要校验后，方可在 SQLite 中执行根创建或 HEAD 切换；
3. **写屏障无豁免覆盖全部新增与重新发布的可达引用**：任何新增或重新发布可达引用的操作——包括 `create_root(None)` 复用空目录 CID、`create_root(Some(initial_head_cid))`、`commit` 中的全部 `Change` 变体（含 `Set`/`Copy`/`Move` 以及 `Mkdir`/`Delete` 回退并重新发布历史 HEAD CID）与 `capture()`，以及对已存在旧块的去重复用——**不按 `Change` 变体做任何豁免**，一律必须在写屏障/发布门锁下刷新目标闭包的保护代次，与 GC sweep 校验互斥；
4. **闭包完整性**：写屏障、活跃 Pin、`staging_ttl` 与 `old_head_grace` 一律覆盖完整可达 DAG 闭包（而非仅根节点）；
5. **Sweep 删前复核**：GC sweep 阶段在发布门锁内对每个待删候选块执行最终复核，确认其不在 `Live(store, t)` 的任一组成集合内，方可执行逻辑删除与物理回收；
6. **重叠 `old_head_grace` 单调合并与原子建立**：当同一 CID 存在重叠的 `old_head_grace` 保护义务时，截止时间必须单调合并为 `max(existing_deadline, new_deadline)`（绝不被较短的新窗口缩短），且保护义务必须在 HEAD 替换或 `delete_root` 的同一持久化发布事务中原子建立。

---

## 5. `StoreError`（纯领域错误，无 HTTP 状态码）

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
