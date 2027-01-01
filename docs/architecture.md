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
- **L0 退化为纯 Rust 库层 `core`**：不再是独立进程，彻底剥离 Trust，只专注两件事——**内容寻址存储（Content）**与**受管进程执行（Session）**。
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
│  │                   HandoffNote/TemporaryRoots/SignedBundle解壳  │  │
│  │ ipab-trust        物理隔离双链 Trust 权威 + TrustGate + 外部Root │  │
│  │ ipab-web-host     按需回环 HTTP+SSE+CSP 沙箱（MCP Apps UI 桥）   │  │
│  │ ipab-gateway      可选私有 mTLS 远端访问（rustls，默认关闭）      │  │
│  │ ipab-os-service   原生 Win32/systemd/launchd 守护与 ACL/锁      │  │
│  └───────────────────────────────┬────────────────────────────────┘  │
│                                  │ 同进程 Rust 函数调用（零 IPC 开销）  │
│  ┌────────────────────────── L0: Core 库层 ───────────────────────┐  │
│  │ ipab-core-types   公共原语（Cid/Id/U64/Path/Manifest/Error）     │  │
│  │ ipab-core-store   UnixFS v1 / CAR / Blockstore / Root CAS / GC │  │
│  │                   .bundle.yaml 解析与 canonical DAG-CBOR TID    │  │
│  │ ipab-core-session 受管进程树监督 / 只读物化 / NDJSON通道 / 日志   │  │
│  │                   (零 Trust 依赖，仅保留原子准入钩子 Trait)       │  │
│  └────────────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

> **关于原生签名器（可选独立二进制 `ipab-signer`）**：
> Runtime 进程 `ipabd` 永远只验签、**绝不持有任何冷根或热钥私钥**。未来可将本机密钥托管（Windows CNG/DPAPI、macOS Keychain、Linux Secret Service）与签发动作收敛进同 Workspace 产出的独立原生工具 `ipab-signer`，供 CLI / Tray 调用。

---

## 3. L0 `core` 边界设计（纯库、零网络、零 Trust）

L0 改名为 `core` 后，必须像 `silvermoon-core` 一样保持极致的纯粹与可嵌入性：**不监听端口、不启线程守护、不感知 Trust 策略、不认识高阶业务包**。

### 3.1 `ipab-core-store`（内容面）
- **职责**：
  - 严格校验的 `raw` + UnixFS v1 `dag-pb` 块库（支持多实例装配，**禁止全局单例**，以便 Host 同时挂载 Shared 与 Private 两棵独立内容树）；
  - CARv1 流式导入导出、文件随机区间读、受保护暂存与可控 GC；
  - 多可变根管理（`main` 永久根 + 带单调时钟租约的临时根 + 原子 CAS 提交）；
  - 基础 `.bundle.yaml` 解析（五字段最小 Manifest 视图）与纯类型 canonical DAG-CBOR `TID` 派生。
- **明确不做**：不识别签名包、版本包等任何高阶 Bundle 语义；内容导入永远没有授信副作用。

### 3.2 `ipab-core-session`（进程面）
- **职责**：
  - 从 `ipab-core-store` 只读物化目标程序 Bundle（`innerCid`）；
  - 跨平台受管进程树监督（Windows JobObject / POSIX 进程组）、NDJSON stdin/stdout 双向通道、有界二进制日志环与强杀清理；
  - 进程生命周期事件回调（给同进程 Host 总线消费）。
- **关键不变量——保留 `LaunchAuthorizer` 原子钩子**：
  - `ipab-core-session` **不依赖 `ipab-trust`**，但保留一个极薄的 `LaunchAuthorizer` trait（返回 RAII Guard，在 OS `spawn` 瞬间持锁）。
  - 目的：消除「Host 先查 Trust 通过、OS 真正 `spawn` 前刚好收到 `Revoke`」的 **TOCTOU 竞态窗口**。L1 Host 只需用 `TrustGate` 实现该 trait，既彻底解耦依赖，又守住原子并发安全。

---

## 4. L1 `host` 职责全景与旧 Host 清理清单

旧 TS Host 是快速演进出来的，混杂了大量临时桥接与历史债务。在 `ipab-daemon` 中，我们**只保留 6 项本质职责**，并明确清理 4 类历史包袱。

### 4.1 保留并重新打磨的 6 大核心职责

#### 职责 1：Workbench 与双内容面编排（`ipab-host::workbench`）
- **双树隔离**：
  - **Shared Workbench**：常规共享内容树（挂载 `/ipab/apps/*`、`/ipab/bindings/*`、用户 Artifact 等），可被本地 IPC 和（开启时的）远端 Gateway 访问；
  - **Private Root**：仅限本机高信任 IPC 访问的私有内容面，**物理隔离于独立 `ContentStore` 实例，绝不经由 Gateway 暴露**。
- **临时根（Temporary Roots）**：为上传暂存、多步构建、CAR 导入提供带 TTL 租约的隔离根，到期自动回收引用。
- **高阶包解析层（Higher-Order Bundles）**：
  - 在 `ipab-core-store` 之上统一认识标准高阶包（当前首推 **Signed Bundle 签名包**，未来可扩展 Version Bundle 等）；
  - 对上层提供统一的「逻辑视图」：inspect / open / launch 遇到高阶签名包时自动解壳校验并透传内层元数据。

#### 职责 2：双链 Trust 权威与即时止损（`ipab-trust` + `ipab-host::trust_monitor`）
- 详见第 5 节。核心是维护**物理独立于 Host 业务库的 `trust.sqlite3`**，通过同一把 `TrustGate` 串行锁协调 `install / apply / authorize_launch`，并在任何信任状态变更时由同进程 `TrustMonitor` 立即核对所有运行中的 Service/Activity，触发 Kill-Switch。

#### 职责 3：受管应用编排——Service、Activity 与 Handoff Note（`ipab-host::runtime`）
旧 Host 的核心业务抽象，需在 Rust 中用清晰的状态机重新打磨：
- **Service（常驻后台服务）**：
  - 面向“长期后台运行、按需路由调用”的 App；
  - 具备显式 `LaunchGrant`（记录 `TrustAnchor`、参数、能力边界与启用状态）、单实例约束、异常崩溃熔断（Circuit Breaker）与自动/手动启停。
- **Activity（交互式会话活动）**：
  - 面向“打开某份 Artifact 进行审视/编辑”的有界交互会话；
  - 支持多端附着（CLI / MCP Agent / 浏览器 UI 共享同一运行态）、有界事件日志流、优雅挂起窗口（5 秒停止窗口，Host 不代管应用内部草稿）。
- **Handoff Note（交接笔记）**：
  - 围绕 Activity 的轻量结构化交接记录（带版本 CAS 与幂等保护），供人与多个 Agent 之间接续上下文。

#### 职责 4：唯一本地控制面（`ipab-ipc`）
- 通过本机 UDS（Linux/macOS）或 Named Pipe（Windows，严格 SID DACL + `PIPE_REJECT_REMOTE_CLIENTS`）提供单一 HTTP/1.1 + SSE 控制面。
- **彻底统一错误模型**：所有错误一律收口为单一闭合的 `domain.camelCase` 错误码 + 结构化 `detail`（告别旧 Host 中 `note_conflict` / `SERVICE_NOT_FOUND` / `protocol.invalidRequest` 三套命名混用的历史伤疤）。
- **统一单进程事件总线**：Content 换根、Session 生命周期、Activity 事件、Trust 变更共用同一套严格递增的事件水位（Cursor），不再需要跨进程对账。

#### 职责 5：本地沙箱 UI 桥（`ipab-web-host`）
- 默认按需启停的仅回环（`127.0.0.1`）HTTP + SSE 服务器；
- 负责承载 MCP Apps 的 `ui://` View 静态资源与严格 CSP/opaque iframe 隔离，将浏览器视图桥接到对应 Activity 的 NDJSON 通道；
- 定位清晰：只做 UI 渲染桥，不是另一套控制面，也不隔离 App 自身的 OS 进程。

#### 职责 6：可选私有远端访问（`ipab-gateway`）
- 默认**完全关闭（零 TCP 监听）**；
- 显式启用时基于 `rustls` 提供双向认证（mTLS）的私有远端工作台访问，复用设备身份证书与成员名单校验；
- 严格遵循安全边界：只暴露授权的 Shared 内容与受控调用，绝不透传 Private Root、本地 GC 或裸 Trust 修改，也不做隐式跨设备树同步。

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
│   ├── shared/            # Shared Workbench ContentStore（块库 + 根表）
│   └── private/           # Private Root ContentStore（物理隔离，Gateway 不可见）
├── host/
│   └── host.sqlite3       # Service / Activity / LaunchGrant / HandoffNote / Gateway 配置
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
