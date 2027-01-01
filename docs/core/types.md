# `ipab-core-types` 接口规范（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**
> **导航**：[L0 Core 总览](./README.md) · [store.md](./store.md) · [instance.md](./instance.md) · [invariants.md](./invariants.md) · [acceptance-matrix.md](./acceptance-matrix.md) · [总体架构](../architecture.md) · [文档总索引](../README.md)

定位：零 I/O、零异步运行时、零数据库、零签验的纯领域基础库。

---

## 1. 标识与路径原语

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

---

## 2. 基础 Bundle 原语（保持 `.bundle.yaml` 原格式不变）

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

---

## 3. 内容寻址、节点与变更原语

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

---

## 4. 受管实例原语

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
