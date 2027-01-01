# `ipab-daemon` 架构设计文档（草案 v0.1）

> **状态**：架构草案（供审视与逐项打磨）
> **目标仓库**：`ipab-daemon`（新建，全 Rust 单二进制 L0+L1 运行时）
> **语言与交付**：Rust Workspace → 单二进制 `ipabd`（以及独立可选的原生签名器 `ipab-signer`）

---

## 1. 设计背景与顶层定位

IPAB（InterPlanetary Artifact Bench）已跑过早期验证阶段，当前目标是打磨一套**结构纯净、边界清晰、可长期稳定交付**的内核与运行时服务。

在 0.3.x 的探索中，系统被拆为两层常驻进程：
- **L0 `ipab-kernel`**（Rust Daemon）：提供 Content、Session、Trust，通过 UDS / Named Pipe 暴露 HTTP/1.1 ABI；
- **L1 `ipab/packages/host`**（Node.js / TS Daemon）：连接 L0，承担 Workbench 编排、Service/Activity 生命周期、Web Host、mTLS Gateway 与本地控制面。

随着高阶包（如签名包）与双链 Trust 的演进，以及实践验证，这种双进程切分暴露出三个本质矛盾：
1. **职责错位**：一个 App 能否被拉起成 Session、如何识别高阶签名包、如何管理外部发行者信任与 Service 授权，本质上是 **Host 层的运行时策略**，放进 L0 只会不断倒逼 L0 认识上层业务格式。
2. **双进程内耗**：当 Host 独占 Kernel 成为唯一对外控制面时，L1 ↔ L0 之间的本地 HTTP/UDS 序列化、连接池、SSE 断连重连、Watchdog 与 Reconciler 全部退化为纯复杂度与故障源。
3. **跨平台胶水繁重**：Node.js Host 为了实现 Windows ACL、命名管道身份校验和后台守护，不得不混用 `koffi`、PowerShell 脚本与 C# supervisor，而 Rust 侧原本就能原生干净解决。

因此，`ipab-daemon` 确立新的顶层定位：
- **L0 退化为纯 Rust 库层 `core`**：不再是独立进程，彻底剥离 Trust 与 HTTP/IPC 语义，只专注两件事——**内容寻址存储（Content）**与**受管运行实例（Instance）**（解除原 L0 `Session` 与上层交互语义的命名冲突）。
- **L1 升级为 Rust Host 层**：与 `core` 编译进同一个单二进制 `ipabd`，独占 `core`，统一执掌 **Trust（含双信任链与高阶签名包）**、Workbench/Service/Activity 编排、本地控制面 IPC、回环 Web Host 与可选 mTLS Gateway。
- **外围生态保持轻薄**：CLI、stdio MCP Server、App SDK、Web UI 与 Tray 保留在 TS/JS 生态，通过唯一的本地 IPC 协议与 `ipabd` 通信。

---

## 2. 总体分层与 Rust Workspace 蓝图

```text
┌──────────────────────────────────────────────────────────────────────┐
│ 外围生态（TS/JS，独立于 ipab-daemon 仓库）                              │
│  @ipab/host-client (IPC SDK) │ @ipab/cli + stdio MCP Server          │
│  @ipab/bundle-builder        │ App / MCP-Apps / Open SDKs │ Tray UI  │
└──────────────────────────────────┬───────────────────────────────────┘
                                   │ 唯一本地控制面：UDS / Named Pipe (HTTP/1.1 + SSE)
┌──────────────────────────────────▼───────────────────────────────────┐
│ ipab-daemon 单二进制 Runtime (`ipabd`)                                │
│                                                                      │
│  ┌────────────────────────── L1: Host 层 ─────────────────────────┐  │
│  │ ipab-ipc          本地控制面路由、统一错误映射、SSE 事件分发        │  │
│  │ ipab-host         Workbench(Shared+Private)/Service/Activity/  │  │
│  │                   HandoffNote/TemporaryRoots/SignedBundle解壳/ │  │
│  │                   App 协议驱动(NDJSON / MCP JSON-RPC 等)        │  │
│  │ ipab-trust        物理隔离双链 Trust 权威 + TrustGate + 外部Root │  │
│  │ ipab-web-host     按需回环 HTTP+SSE+CSP 沙箱（MCP Apps UI 桥）   │  │
│  │ ipab-gateway      可选私有 mTLS 远端访问（rustls，默认关闭）      │  │
│  │ ipab-os-service   原生 Win32/systemd/launchd 守护与 ACL/锁      │  │
│  └───────────────────────────────┬────────────────────────────────┘  │
│                                  │ 同进程 Rust 函数调用（零 IPC 开销）  │
│  ┌────────────────────────── L0: Core 库层 ───────────────────────┐  │
│  │ ipab-core-types    纯领域原语（Cid/RootId/InstanceId/           │  │
│  │                    ContentPath/Manifest/Error；原生 u64/usize） │  │
│  │ ipab-core-store    对等多实例 ContentStore / UnixFS v1 / CAR / │  │
│  │                    Root CAS / GC / .bundle.yaml 与 TID         │  │
│  │ ipab-core-instance 受管实例生命周期 / 只读物化 / RuntimeAdapter │  │
│  │                    + ProcessSpawner / 进程树监督 / 可撤销惰性绑定│  │
│  │                    InstanceIo(stdin/stdout/stderr)              │  │
│  └────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

> **关于原生签名器（可选独立二进制 `ipab-signer`）**：
> Runtime 进程 `ipabd` 永远只验签、**绝不持有任何冷根或热钥私钥**。未来可将本机密钥托管（Windows CNG/DPAPI、macOS Keychain、Linux Secret Service）与签发动作收敛进同 Workspace 产出的独立原生工具 `ipab-signer`，供 CLI / Tray 调用。

---

## 3. L0 `core` 边界设计（纯库、零网络、零 Trust）

> **L0 `core` 规范状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**。
> 详细 Rust Trait、类型、并发不变量与验收门槛见 [L0 `core` 接口设计规范](./core/README.md)：
> [ipab-core-types](./core/types.md) · [ipab-core-store](./core/store.md) · [ipab-core-instance](./core/instance.md) · [并发不变量与 L1 装配](./core/invariants.md) · [验收矩阵](./core/acceptance-matrix.md)（返回 [文档总索引](./README.md)）。

L0 改名为 `core` 后，必须像 `silvermoon-core` 一样保持极致的纯粹与可嵌入性：**不监听端口、不启隐式后台线程、不感知 HTTP/IPC 线协议、不感知 Trust 策略、不认识高阶业务包**。`ipab-daemon` 作为全新项目，L0 所有接口与存储模型收敛为单一干净版本，不做历史元数据或旧 ABI 双轨向前兼容。

### 3.1 `ipab-core-types`（纯领域原语）
- **职责**：提供 `Cid`、`RootId`、`InstanceId`、`Time`、`ContentPath`、`BundleRelativePath`、`Manifest`、`ByteRange` 等核心值类型与纯领域错误枚举（计数与字节大小原生使用 Rust `u64` / `usize`）。
- **彻底去 HTTP / 去 Trust**：不包含任何 HTTP 状态码、Header、路由常量、线协议 Request/Response DTO（全部上移至 L1 `ipab-ipc`），也不包含 JWS/Roster/Decision 等 Trust 类型（全部归属 L1 `ipab-trust`）。

### 3.2 `ipab-core-store`（内容面）
- **Store 与 Root 双层对等不变量**：
  - **`ContentStore` 层对等**：每个 `ContentStore` 都是独立的内容存储、保护与 GC 权威；所有实例能力完全同构，业务归属纯属 L1 编排。
  - **`Root` 层完全对等（`0..N` 零特权）**：每个 Store 可持有 `0..N` 个完全对等的可变 Root；不存在默认根、主根、保留根、命名根、不可删根或创建顺序特权；打开、恢复或维护 Store **永不隐式创建任何 Root**。
  - **全生命周期对等与闭包共享**：所有 Root（包括第一个与最后一个）均可显式创建、读取、提交与删除；多个 Root 可指向同一 HEAD CID 或共享任意子闭包。
  - **业务语义纯属 L1**：Shared、Private、Workbench 挂载点与临时根租约完全由 L1 编排，L0 不感知任何上层业务角色。
- **物理隔离与独占锁**：
  - `ContentStore::open(config)` 对规范化数据目录取得 OS 级跨进程/同进程独占文件锁（随最后一个引用该 Store 的活跃对象释放），创建独立存储实例，各自拥有独立的目录、SQLite 数据库、块库、块预算、根表与 GC 队列，**绝不跨实例共享块库，也不允许同一目录被重复打开**。
  - `create_root` 一律由 Store 自动生成不透明 `RootId`（UUID）；哪一个实例充当 `Shared Store`、哪一个充当 `Private Store`、哪些逻辑挂载点映射到哪个 `(store_identity, root_id)`，**完全由 L1 Host 编排与持久化**。
- **核心能力**：
  - 严格校验的 `raw` + UnixFS v1 `dag-pb` 块库、CARv1 流式导入导出、文件随机区间读、活跃操作 Pin（对外经由 `Captured` / `CapturedReader` 持有，内部由活跃操作 Pin 托管）与完整写屏障分代 GC（导入全程 Pin 并原子转交 `staging_ttl`、新增可达引用含复用旧块走写屏障、sweep 删除前复核）；
  - 极简对等多可变根模型：所有根完全对等、无 L0 有效期概念（仅 `create_root` / `get_root` / `list_roots` / `delete_root` / 原子 CAS `commit`）；临时根的 TTL 与续租全部上移 L1 `ipab-host`（启动恢复对未知根默认隔离，绝不凭集合差自动删除）；
  - **提交顺序钩子**：L0 不耦合 L1 事件总线实现，只在发布门锁内同步触发**非阻塞、不可重入**的 `RootEventHook`（返回轻量不透明 `EventToken`），保证**单 Store 落盘有序 + 全局事件分配全序**；
  - **基础 Bundle 与 `TID`**：因 `core` 需要识别内容路径上的 Bundle 并据此拉起 App Bundle，保留 `.bundle.yaml` 原格式（五字段最小 Manifest）的严格解析与 canonical DAG-CBOR `TID` 派生；同时在受 GC Pin 保护的 `Captured` 视图上暴露底层只读图元（原始 link 列表、子视图导航、有界小文件读取），供 L1 无缝、无 GC 竞态地实现高阶包解壳。
- **明确不做**：不识别签名包、版本包等任何高阶 Bundle 语义；内容导入永远没有授信副作用。

### 3.3 `ipab-core-instance`（受管运行实例面）
> 将原 L0 `session` 正式更名为 `instance`（`InstanceManager` / 领域概念 `Instance` / 公开快照 `InstanceInfo`），彻底解除与上层交互 `Session` 及裸 OS `Process` 的命名冲突；L1 在 `Instance` 之上编排 `Service` 与 `Activity`。

- **完整生命周期状态机与可撤销启动能力**：
  - 活跃状态对外流转：`Starting`（内部细分为 `Preparing → Spawnable → Spawned`）→ `Running` → `Stopping`（终态退出仅通过 `on_exit` 唯一交付，内部槽位完整维护 8 态状态机：`Preparing → Spawnable → Spawned → Running`，`Spawned`/`Running` —`stop`→ `Stopping` —`kill`/`deadline`/自然退出→ `Terminating` → `Exited`，以及 `Preparing`/`Spawnable` —`cancel`/`error`/`timeout`/`panic`/`shutdown`→ `Revoked` → `Exited`）。
  - `start(instance_id, spec)` 由调用方预分配并传入宿主机生命周期内永不复用的 `InstanceId`，调用即同步以 `Starting` 状态注册进活跃表并返回 `StartedInstance { info, io }`，**不拆分物化与拉起职责，也不在 L0 引入 `LaunchAuthorizer` 准入钩子**；每个成功接受的实例预留独立终态槽位，保证**恰有一次 `on_exit`**。
  - `kill(instance_id)` 覆盖 `Starting`、`Running` 与 `Stopping`：若仍处于 `Preparing`/`Spawnable`（尚未完成 OS `spawn`），在同一状态锁下立即撤销 `ProcessSpawner` 能力（置为 `Revoked`）并撤销 `InstanceIo`、协作中止物化并清理后转入 `Exited`（即使外部任务延迟调用 `spawn()` 也会被拒绝）；若已进入 `Spawned`/`Running`/`Stopping`，则立即进入 `Terminating` 撤销 `InstanceIo`、终止受管进程树（Windows `CREATE_SUSPENDED` + `KILL_ON_JOB_CLOSE` JobObject / POSIX `setpgid` 进程组）并清理目录后转入 `Exited`。
  - `InstanceManager` 具备 `Open → Closing → Closed` 关闭线性化状态机，`shutdown_all()` 切入 `Closing` 后原子拒绝新 `start()` 并统一回收全部活跃实例。
- **零具体运行时知识 + 协议与日志缓冲上移至 L1**：
  - **分层依据**：应用通信协议与 `stderr` 日志缓冲/留存策略与具体语言运行时一样，属于**应用运行时策略**，而非 OS 进程监督的固有能力（与 L0 不认识 Node.js / Python / Shebang 遵循同一原则）。将 NDJSON / `request` / `notify` 以及 `stderr` 日志缓冲/留存上移至 L1 `ipab-host` 后，L1 无需修改 L0 即可原生承载 IPAB NDJSON 应用、标准 MCP JSON-RPC 2.0 stdio Server、普通 CLI 工具、纯后台守护进程或自定义二进制协议，并按业务场景自由选择内存环形缓冲、磁盘日志、SSE 流式推送或直接丢弃。
  - **控制反转 `RuntimeAdapter::launch(ctx, spawner)`**：`ipab-core-instance` 不内置任何具体运行时，物化完成后将 `(instance_id, workspace_dir, entry_path, app_cid, app_args)` 与一次性受管拉起句柄 `ProcessSpawner` 交给 L1 注入的 `RuntimeAdapter`：
    - **运行时策略全归 L1**：Shebang 解析、白名单注册表、Node.js >= 22 确定性发现、未来扩展 Deno / Python / WASM / 原生二进制等，全部在 L1 侧装配，**无需修改 `core`**；
    - **进程所有权始终留在 L0**：`spawner.spawn(spec)` 成功瞬间，OS 进程树句柄、stdio 管道与回收责任直接登记到 L0 活跃表，仅返回不透明确认令牌 `SpawnReceipt`（**绝不在 `spawn()` 期间交出裸 `ChildStdin`/`ChildStdout`/`ChildStderr`**）；`launch()` 完成时仅在 `instance_id`、`generation`、`state == Spawned` 且无已受理停止/终止请求时推进至 `Running` 并自动绑定 `InstanceIo`（若在 `Spawned` 态未取消/未停止即自然退出，合法 `SpawnReceipt` 仅授权输出流进入有界排空而不推进至 `Running`；其余已停止/已取消/已强杀场景下的迟到 `SpawnReceipt` 一律丢弃）——无论 `launch()` 随后 panic、返回 `Err` 或丢弃 `spawner`，L0 都能 100% 确定性回收；
    - **绝对零 TOCTOU**：L1 在 `launch()` 中持有 `TrustGate` 锁完成最终授权并同步登记进 `TrustMonitor`（覆盖 `Starting`/`Running`），锁内调回 `spawner.spawn(spec)`，函数返回自动释锁；撤销时 `TrustMonitor` 在 `TrustGate` 内标定待杀集合、释锁后直接调用 `kill(instance_id)`。
- **可撤销惰性绑定 `InstanceIo`（统一托管 `stdin`/`stdout`/`stderr`）与可执行统一停止截止时间**：
  - `StartSpec` 携带 `stdio: StdioConfig`（按 `stdin`/`stdout`/`stderr` 各自独立配置 `StreamMode::Piped` 或 `StreamMode::Null`，例如无协议后台进程可将 `stdin`/`stdout` 设为 `Null` 同时保留 `stderr: Piped` 交由 L1 采集日志）。
  - `start(instance_id, spec)` 直接返回 `StartedInstance { info, io }`，`InstanceIo { stdin, stdout, stderr }` 为槽位托管的可撤销惰性绑定包装器（各字段按 `StdioConfig` 为 `Option<...>`，不暴露可克隆的裸 OS 句柄）：`Starting` 期间挂起三路流读写（绝不提前泄露字节），且每路绑定前的 `shutdown()`/`Drop` 均不可逆记录（绝不在绑定后复活或遗留孤儿读端）；进入 `Running`（仅代表 OS 进程已存活，应用协议就绪由 L1 判定）自动绑定未关闭的底层 OS 管道；强制撤销路径（失败/取消/`kill`/`deadline`/`shutdown_all`）立即撤销全部三路 `InstanceIo` 并释放 OS 句柄，自然退出路径立即关闭 `stdin` 并对未放弃的 `stdout`/`stderr` 提供受 `io_drain_timeout` 约束的有界传输排空（超时硬截断，绝不依赖 L1 主动 Drop 或阻塞清理）。
  - L0 `stop(instance_id, deadline)` 回归 OS 级有界停止并接受调用方传入的显式单调截止时间 `deadline: Instant`（`Starting` 撤销启动；`Spawned`/`Running` 进入内部 `Stopping`，POSIX 发送 `SIGTERM`，Windows 进入有界宽限等待，`deadline` 到期升级至 `Terminating` 强杀进程树）。L1 应用层优雅停止（协议关闭 / `InstanceStdin::shutdown()` 触发 EOF）与 L0 `stop(instance_id, deadline)` **共享同一可执行统一截止时间**（重复 `stop()` 不延长既有更早 `deadline`，已过期 `deadline` 立即强杀，L1 协议写阻塞不延误计时器）；Trust 撤销等安全止损始终直接调用 `kill(instance_id)`，不等待应用协议。
- **威胁模型与资源边界**：
  - 明确界定：L0 的进程树监督与只读物化面向**合作受管应用的进程树清理与防意外写入保护**（不宣称构成对抗同 UID 恶意 `setsid()` / `chmod` 的 OS 容器沙箱）。
  - 彻底删除原 L0 硬编码的 `IPAB_KERNEL_ENDPOINT` / `instance_endpoint` 子进程环境注入；子进程默认在最小化清理后的受控环境中运行。
  - L0 配有最大活跃实例数与物化字节/文件数预算；所有应用协议编解码、帧完整性、等待者预算、写队列背压、`stderr` 日志缓冲/留存策略及跨层终态事件排序（不在 `on_exit` 后继续发布协议消息）均归属 L1 `ipab-host`。若子进程需要访问 IPAB，与任何其他外部进程一样通过 L1 控制面与权限边界接入。
- **轻量状态边界（去墓碑表、去 `Cursor`）**：
  - L0 仅维护当前活跃实例表，不再保留 60 秒 `tombstones` 墓碑表或内部事件 `Cursor`。
  - 实例退出时通过非阻塞 `on_exit` 回调一次性将最终 `ExitReason` 交还给 L1，退出历史、日志留存策略与全局事件水位完全由 L1 `ipab-host` 掌管。

### 3.4 L0 `core` 绝对不做清单（Non-Goals 与依赖红线）
以下 6 条作为 `ipab-core-*` 的架构硬红线，建仓与代码评审直接照单卡口：
1. **零网络 / 零 IPC**：不引入 `axum`、`hyper`、`tower`、`rustls` 或任何 socket / named pipe 监听代码；
2. **零 Trust / 零密码学签验**：不引入 JWS、Ed25519 或任何信任策略/准入判定逻辑（内容寻址哈希 `sha2` 除外）；
3. **零高阶包语义**：不认识 Signed Bundle、Version Bundle 等任何上层封装格式；
4. **零应用通信协议与日志留存耦合**：不内置 NDJSON、JSON-RPC、MCP、日志缓冲/留存策略或任何应用层帧编解码与请求/响应路由，仅通过可撤销惰性绑定 `InstanceIo` 统一管理 `stdin`/`stdout`/`stderr` 管道；
5. **零全局可变单例**：所有状态随实例生灭，原生支持同进程多 `ContentStore` 与多 `InstanceManager`；
6. **零隐式后台守护线程**：`core` 不私自启动全局定时/守护线程，GC 等维护操作全部由调用方显式触发或按需调度。

---

## 4. L1 `host` 职责全景与旧 Host 清理清单

旧 TS Host 是快速演进出来的，混杂了大量临时桥接与历史债务。在 `ipab-daemon` 中，我们**只保留 6 项本质职责**，并明确清理 4 类历史包袱。

### 4.1 保留并重新打磨的 6 大核心职责

#### 职责 1：Workbench 与双内容面编排（`ipab-host::workbench`）
- **双 Store 物理隔离与纯 L1 挂载编排**：
  - L1 默认装配两个物理隔离且完全同构的 `ContentStore` 实例——**Shared Store** 与 **Private Store**——各自均可持有 `0..N` 个完全对等的普通 Root；
  - Workbench 挂载点（`Shared Workbench Root` / `Private Workbench Root`）、访问策略与临时根租约纯属 L1 编排：Shared Workbench 挂载 `/ipab/apps/*`、`/ipab/bindings/*`、用户 Artifact 等，可被本地 IPC 和（开启时的）远端 Gateway 访问；Private Store 仅限本机高信任 IPC 访问，**绝不经由 Gateway 暴露任何内容或根**。
- **临时根（Temporary Roots）**：为上传暂存、多步构建、CAR 导入提供带 TTL 租约的隔离根，到期自动回收引用。
- **高阶包解析层（Higher-Order Bundles）**：
  - 在 `ipab-core-store` 之上统一认识标准高阶包（当前首推 **Signed Bundle 签名包**，未来可扩展 Version Bundle 等）；
  - 对上层提供统一的「逻辑视图」：inspect / open / launch 遇到高阶签名包时自动解壳校验并透传内层元数据。

#### 职责 2：双链 Trust 权威与即时止损（`ipab-trust` + `ipab-host::trust_monitor`）
- 详见第 5 节。核心是维护**物理独立于 Host 业务库的 `trust.sqlite3`**，通过同一把 `TrustGate` 串行锁协调 `install / apply / authorize_launch` 及 `TrustMonitor` 实例登记（覆盖 `Starting` 与 `Running` 实例）；任何信任状态变更时，在 `TrustGate` 内标定不再满足信任条件的受管实例并在释锁后立即调用 `kill(instance_id)` 触发 Kill-Switch。

#### 职责 3：受管应用编排与协议驱动——Service、Activity 与 Handoff Note（`ipab-host::runtime`）
旧 Host 的核心业务抽象，需在 Rust 中用清晰的状态机重新打磨：
- **App 协议驱动与 `stderr` 日志留存（NDJSON / MCP JSON-RPC / 日志采集）**：
  - 在 L0 `start()` 返回的 `StartedInstance.io`（可撤销惰性绑定 `InstanceIo { stdin, stdout, stderr }`）之上，统一托管 IPAB NDJSON（`request`/`notify`）、标准 MCP JSON-RPC 2.0 stdio、普通 CLI、纯后台守护进程或自定义二进制协议，并全权负责 `stderr` 日志采集、缓冲与留存（内存环形缓冲、磁盘日志、SSE 流式推送或按需丢弃）；
  - 独立承担帧完整性、单写者串行化、等待者取消与预算、写队列背压及跨层终态事件排序（保证 `on_exit` 之后不再对外发布协议消息），并与 L0 `stop(instance_id, deadline)` 共享同一停止截止时间。
- **Service（常驻后台服务）**：
  - 面向“长期后台运行、按需路由调用”的 App；
  - 具备显式 `LaunchGrant`（记录 `TrustAnchor`、参数、能力边界与启用状态）、单实例约束、异常崩溃熔断（Circuit Breaker）与自动/手动启停。
- **Activity（交互式会话活动）**：
  - 面向“打开某份 Artifact 进行审视/编辑”的有界交互会话；
  - 支持多端附着（CLI / MCP Agent / 浏览器 UI 共享同一运行态）、有界事件日志流、优雅挂起窗口（应用层关闭与 L0 `stop(instance_id, deadline)` 共享 5 秒统一停止截止时间，Host 不代管应用内部草稿）。
- **Handoff Note（交接笔记）**：
  - 围绕 Activity 的轻量结构化交接记录（带版本 CAS 与幂等保护），供人与多个 Agent 之间接续上下文。

#### 职责 4：唯一本地控制面（`ipab-ipc`）
- 通过本机 UDS（Linux/macOS）或 Named Pipe（Windows，严格 SID DACL + `PIPE_REJECT_REMOTE_CLIENTS`）提供单一 HTTP/1.1 + SSE 控制面。
- **彻底统一错误模型**：所有错误一律收口为单一闭合的 `domain.camelCase` 错误码 + 结构化 `detail`（告别旧 Host 中 `note_conflict` / `SERVICE_NOT_FOUND` / `protocol.invalidRequest` 三套命名混用的历史伤疤）。
- **统一单进程事件总线**：Content 根生命周期（根创建、HEAD 变更、根删除）、Instance 生命周期、Activity 事件、Trust 变更共用同一套严格递增的事件水位（Cursor），不再需要跨进程对账。

#### 职责 5：本地沙箱 UI 桥（`ipab-web-host`）
- 默认按需启停的仅回环（`127.0.0.1`）HTTP + SSE 服务器；
- 负责承载 MCP Apps 的 `ui://` View 静态资源与严格 CSP/opaque iframe 隔离，将浏览器视图桥接到对应 Activity 在 L1 `ipab-host` 托管的 NDJSON / JSON-RPC 协议通道；
- 定位清晰：只做 UI 渲染桥，不是另一套控制面，也不隔离 App 自身的 OS 进程。

#### 职责 6：可选私有远端访问（`ipab-gateway`）
- 默认**完全关闭（零 TCP 监听）**；
- 显式启用时基于 `rustls` 提供双向认证（mTLS）的私有远端工作台访问，复用设备身份证书与成员名单校验；
- 严格遵循安全边界：只暴露授权的 Shared 内容与受控调用，绝不暴露 Private Store 的任何内容或根、本地 GC 或裸 Trust 修改，也不做隐式跨设备树同步。

### 4.2 明确砍掉的 4 类旧 Host 历史包袱

| 旧模块 / 模式 | 处置方式 | 理由 |
|---|---|---|
| `kernel-abi.ts`、`kernel-event-source.ts`、`kernel-host.ts`、`l1-watchdog.ts`、`l1-reconciler.ts`、`local-start-gate.ts` | **直接删除** | 双进程同步、断连重连、裂脑恢复逻辑在单进程化后完全失去存在意义 |
| `internal/h5/*`（~2.9k 行） | **不迁入，归档为独立一次性工具** | 历史格式离线迁移，不应污染长期稳定交付的 Daemon |
| `koffi` + PowerShell ACL 脚本 + `windows-host-supervisor.cs` | **用原生 Rust `windows-sys` 替代** | 消除多语言运行时胶水与安装环境脆弱性 |
| `managed-home-*`（9 个文件）的过度复杂升级/租约壳 | **大幅简化重写** | 单二进制静态文件替换 + 简单实例独占锁即可解决，重新评估哪些多进程租约机制是真需求 |

---

## 5. 高阶签名包与双链 Trust 架构

### 5.1 高阶签名包（Signed Bundle）规范

为了在不修改 `.bundle.yaml`、不引入“自指 CID 悖论”和第二套内容哈希的前提下实现“随包自包含签名”，定义标准高阶包 **Signed Bundle**：

```text
<signedCid>/ (UnixFS Directory — 严格 4 项白名单，禁止出现任何其他文件或目录)
├── .bundle.yaml      # entry: "signatures.json", type: "type.yaml", title/description 仅作语法占位
├── type.yaml         # 固定标准纯类型 -> canonical DAG-CBOR 得出全局常量 SIGNED_BUNDLE_TID
├── signatures.json   # 平铺多签集合（支持多设备 / 多发行者联署）
└── payload           # UnixFS Directory Link -> 零拷贝指向纯净内层包 <innerCid>
```

**五条强制不变量**：
1. **固定 `TID` 识别**：`type.yaml` 固化 `contentType: "application/vnd.ipab.signed-bundle+json"` 与闭合 JSON Schema，派生出全网唯一的常量 `SIGNED_BUNDLE_TID`，识别复杂度 $O(1)$。
2. **禁止套娃递归**：解壳时强制校验 `payload` 是合法 Bundle 且 `payload.tid != SIGNED_BUNDLE_TID`，否则以 `content.invalidGraph` 拒绝。多方背书一律在 `signatures.json` 中平铺。
3. **顶层白名单防偷渡**：外层目录若出现上述 4 项以外的任何文件/目录，直接判为非法，防止在签名覆盖范围（`innerCid`）外夹带未签名数据。
4. **签名域分离与防掉包**：
   - JWS Protected Header 强制使用独立类型 `"typ": "ipab-bundle-sig-v1+jws"`（与 Roster/Decision 严格隔离，防跨协议重放）；
   - Payload 为严格 UTF-8 JSON：`{ "v": 1, "cid": "<innerCid>", "root": "<publisherRootKeyId>", "epoch": "<U64>" }`；
   - 验签时强制核对 `jws.payload.cid === link("payload").cid`。
5. **防钓鱼展示**：所有 inspect / list / UI 展示遇到签名包时，**一律忽略外层 `.bundle.yaml` 的标题、描述与预览图**，完全透传内层 `payload` 的元数据，外层只附加经密码学验签通过的 `signer / publisherRoot` 身份徽章。

### 5.2 双信任链与撤销优先级

两条信任链统一锚定在纯净的 **`innerCid`** 上：
- **链 1（显式票据链，现有模型）**：`owner_root → owner_roster_device_key → Decision(innerCid, approve|revoke, counter, barrier)`
- **链 2（来源签名链，新增模型）**：`trusted_publisher_root → publisher_roster_device_key → SignedBundle.signature(innerCid)`
  - 本机 `owner_root` 默认隐式在 `trusted_publisher_root` 集合中（默认信任自己生产的 Bundle）。

**求值顺序（绝对保持「批准必须看见撤销」不变量）**：
1. 先按现有因果屏障规则，在 `owner_root` 当前 `epoch` 下计算本机对该 `innerCid` 的撤销集合 `(G, L(d))` 与屏障 `B(G, L(d))`：
   - 若存在有效链 1 `Approve` 且其 `barrier == B(G, L(d))` → **`trusted: true`**（锚点：`OwnerDecision { epoch, barrier }`）；
   - 若 `G` 或 `L(d)` 非空（说明该 `innerCid` 已被显式撤销，且尚未被覆盖新屏障的显式 `Approve` 恢复）→ **直接返回 `trusted: false`，绝不回退到链 2**。
2. 仅当 `G` 与 `L(d)` 均为空（即处于 `EMPTY_BARRIER`，无任何有效撤销）且调用携带了来自签名包的 `signatures[]` 时，遍历校验链 2：
   - 找到任一签名满足：① `jws.payload.cid == innerCid`；② `root` 属于已启用的受信任 `publisher_root`（含本机 `owner_root`）；③ 签发 `kid` 在该 `publisher_root` 当前已安装的 `Roster` 中有效且具备 `publish` 角色；④ 签发 `epoch >= roster.minValidSignatureEpoch` → **`trusted: true`**（锚点：`PublisherSignature { publisherRoot, publisherEpoch, ownerBarrier: EMPTY_BARRIER }`）。
3. 其余一律 **`trusted: false`**。

### 5.3 外部 `publisher_root` 管理与 `Epoch Reset` 策略
- **物理存储**：在独立 `trust.sqlite3` 中新增 `trusted_publishers` 与 `publisher_rosters` 表，按 `publisher_root` 隔离存储各自的 `(generation, epoch, roster_jws)`，复用同一套 `validate_roster_transition` 单调状态机。
- **授权门槛**：添加或移除外部 `publisher_root` 必须由本机 **`owner_root`（冷根或明确高权授权）签发**，禁止普通 `device_hot_key` 静默添加外部 Root，防止单台设备热钥泄露后被攻击者引入恶意发行者扩大信任面。
- **外部 Root 发生 `Epoch Reset` 时的历史签名包策略**：
  - **默认 Fail-Closed**：`Epoch Reset` 通常意味着设备移除或密钥疑似泄露，默认旧 `epoch` 签名全部失效（重签高阶签名包是零拷贝的，仅生成几百字节新外壳，`innerCid` 不变；本机如需豁免某个历史版本，可用链 1 显式 `Approve(innerCid)`）。
  - **可选下界 `minValidSignatureEpoch`**：在 `Roster` 中支持可选字段 `minValidSignatureEpoch`（默认等于 `epoch`，约束 `<= epoch` 且单调不减）。发行者例行淘汰旧构建机（非泄露）时可保持该值不变以平滑兼容历史签名包；一旦发生泄露，直接抬升至新 `epoch` 全量止损。

### 5.4 多源 `TrustAnchor` 与即时 Kill-Switch
- 运行中的 Service / Activity 所持有的 `LaunchGrant` 记录其生效时的 `TrustAnchor`（链 1 的 `OwnerDecision` 或链 2 的 `PublisherSignature`）。
- 链 1 Decision 写入、Owner Roster 更新、外部 Publisher 授权/撤权、外部 Publisher Roster 更新，**全部统一递增 `trust.sqlite3` 的全局 `revision`**，并在同一把 `TrustGate` 锁内发布同进程 `TrustChanged` 事件。
- `TrustMonitor` 收到事件后，对所有运行中进程重新求值；凡是不再满足信任条件的进程立即触发停止/强杀，无跨进程事件丢失风险。

### 5.5 本机热钥安全边界（防同 UID Agent 自我签名闭环）
在单用户桌面下，Agent、构建脚本与用户同属一个 OS UID。若“默认自信任 + 热钥明文裸放磁盘”，Agent 可自行打包、自签并直接执行，击穿整个 Trust 隔离。必须建立三道防线：
1. **Roster 角色拆分**：`Roster.members[]` 支持 `roles: ["decision", "publish"]`（缺省兼容仅 `["decision"]`），避免把构建机密钥与审批密钥混为一谈。
2. **构建与签名解耦 + OS 密钥保护**：`bundle build` 只产出未签名裸包；`bundle sign` 必须由独立的签名器（`ipab-signer` / Tray 确认弹窗）通过 OS 密钥库（Windows CNG/DPAPI、macOS Keychain、Linux Secret Service）在人工交互解锁后签发；`ipabd` 进程本身绝不持有任何私钥。
3. **链 2 不绕过 Host `LaunchGrant`**：签名包通过链 2 只等价于“程序来源可信”，不自动跳过 Service 的显式启用确认、参数边界与能力授予。

---

## 6. 存储隔离与运行态不变量

`ipab-daemon` 单进程运行，但磁盘状态必须严格分区隔离：

```text
<state-dir>/
├── daemon.lock            # 实例独占锁（规范化路径哈希推导唯一 IPC 端点）
├── content/
│   ├── shared/            # Shared Store（同构 ContentStore：独立块库、根表、GC 元数据）
│   └── private/           # Private Store（同构 ContentStore：独立块库、根表、GC 元数据，Gateway 不可见）
├── host/
│   └── host.sqlite3       # Store/Root 业务映射、临时根租约、创建意图、未知根隔离记录、Service / Activity / LaunchGrant / HandoffNote / Gateway 配置
└── trust/                 # 物理独立目录与独立 ACL
    ├── root.jwk.json      # 只读外部冷根公钥（或由外部 --trust-root 指定）
    └── trust.sqlite3      # WAL + synchronous=FULL，损坏时仅 Trust/Launch 503 Fail-Closed
```

---

## 7. 下一步需要逐项打磨的 Host 细节议题

在进入正式规范冻结和建仓编码前，以下 5 个 Host 层的具体设计点建议逐一拍板，避免写到一半反复调整：

1. **Managed Home / 守护与升级模型瘦身**：旧 Host 里 `managed-home-*`（9 个文件）的租约与自升级机制，在全 Rust 单二进制 `ipabd` 下哪些是必须保留的（如多客户端按需拉起、闲置退出、平滑重启升级），哪些可以直接砍掉？
2. **Service 与 Activity 的生命周期模型精简**：两者是否继续保持明确区分（常驻服务 vs 交互文档会话），还是统一为更简洁的「受管会话 + 运行模式（`service` / `activity`）」模型？`HandoffNote` 是继续内建在 Host SQLite 中，还是收敛成普通的 Private Artifact Bundle？
3. **IPC 线协议策略**：`ipabd` 对外本地 IPC 是**完全兼容现有 `@ipab/host-client` 路由**，还是趁此机会做一版干净的 **v1 统一契约**（统一错误码、清理历史冗余字段、原生支持 Signed Bundle 视图）并同步更新 `@ipab/host-client`？
4. **Web Host 与 Gateway 的形态**：`ipab-web-host` 和 `ipab-gateway` 是默认静态编译进 `ipabd`（运行时按配置开关），还是拆成可选插件/子命令？
5. **跨仓关系与迁移范围**：新建 `silvermoon-work/ipab-daemon` 仓库后，现有 `ipab-kernel` 的 `ipab-store` / `ipab-trust` / `ipab-session` 是直接迁入 `ipab-daemon` 作为其 Workspace Crates（`ipab-kernel` 归档），还是继续作为外部依赖引用？
