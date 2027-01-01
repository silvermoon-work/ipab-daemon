# `ipab-daemon` L1 用户侧需求与方案思路（第一阶段 · 粗粒度设计）

> **状态**：**已冻结（v2.0 Frozen，已通过 `gpt-6.3-astra` 架构师终审 Sign-off，0 P0 / 0 P1）**
> **范围**：`ipab-daemon`（单二进制 `ipabd`）的 **L1 核心服务层** 需求定义、安全边界、核心概念与整体方案思路；**不包含**细粒度 JSON-RPC 方法签名与错误码（留待第二阶段 [api.md](./api.md) 展开）。
> **前置基线**：已冻结的 L0 `core` 规范（[core/README.md](../core/README.md) · [types.md](../core/types.md) · [store.md](../core/store.md) · [instance.md](../core/instance.md) · [invariants.md](../core/invariants.md)）。

---

## 1. 顶层定位、安全边界与三方对称模型

### 1.1 产品前提与真实安全边界（Boundary A：单人多设备互信集群）
IPAB 是一个面向 **单一 Owner 及其多台受信任设备 + 本地协作 Agent** 的内容寻址工作台。所有远端连入的前提均是已认证为同一 Owner 账号（如 mTLS 设备证书）。

因此，L1 的**真实安全边界画在「Owner 的意志」与「自动化程序（Agent / App）」之间**，而不是「多租户/陌生协作者之间」：
- **不防 Owner 访问自己**：Owner 在设备 B 连到设备 A 读取 `local` 内容、历史版本、或 Clone 已安装的 App 到设备 B，是**核心预期场景**，不是数据泄露；
- **真正要防的两件事**：
  1. **防执行未经 Review 的不可信三方程序**：Owner 通过 App Folder（`applications` Root）显式控制允许运行的 App——前置 Review 通过后再加入，后续发现风险随时删除并立即强杀运行中实例；
  2. **清晰的 L1 / L2 权限分工（单一通道，权限基于信任）**：
     - **L1 层取消公开 `Principal` 分级，统一控制面 Socket**：同 UID 下本机 App 本身即为原生可执行程序，安装 App 即授予本机完整管理信任（System Console 等管理工具亦可直接打包为 App Bundle），且 App 是确定性程序而非 Agent，不做多余防呆限制。受管 `Instance` 与外部 L2 Client 接入**同一条控制面 Socket**，享有完全同构的控制面方法（仅 `events.publish` 要求该连接已通过 `instance.hello` 绑定受管实例身份）；
     - **L2 接入层负责外部角色裁剪**：L2 mTLS Gateway（面对 Owner 其他设备）与 L2 stdio MCP Server（面对 Agent）作为普通客户端接入 L1，由各自入口策略决定不对远端/Agent 暴露 `local` 裸写、`app.install`/`uninstall`、Registry/Service 管理写与本机路径直通。

> **诚实 OS 威胁模型**：沿用 [L0 威胁模型](../core/invariants.md)。安装一个 App 即代表 Owner 信任其代码；L0 的只读物化与 L1 的 Root 级写边界用于防范协议层越权与合作程序误操作，**不宣称构成对抗同 UID 恶意进程的 OS 安全沙箱**。如需隔离具备任意 shell 能力的 Agent，须由宿主使用独立低权 OS 身份或容器隔离。

### 1.2 三层架构与三方对称双工关系

```text
  Instance (按需启动 / 常驻 Service，与 L0 统一命名)
        ▲
        │ 1. 启动瞬间经 stdin 接收单行引导 JSON { endpoint, ticket } 后立即关闭 stdin
        │ 2. stdout / stderr 持续异步排空进有界环形缓冲（统一作为排障 logs）
        │ 3. 主动连入唯一控制面 Socket 并首包调用 instance.hello({ ticket }) 绑定身份
        ▼
┌──────────────────────────────────────────────────────────────────────┐
│ L1：核心服务层（与 L0 同进程编译为单二进制 ipabd，零高阶包语义）        │
│  1. 单一 ContentStore + 3 个独立 L0 Root（shared/local/applications）       │
│  2. App Folder 准入（applications Root 唯一权威 + 卸载 Kill-Switch）   │
│  3. Instance 启动配置（Registry 按需映射 + Service 类 systemd 开关）   │
│  4. 统一控制面 Socket（下行无连接 RPC + 上行 Events）与独立裸流数据面   │
└──────────────────────────────────┬───────────────────────────────────┘
                                   │ 同一控制面：本机 UDS / Named Pipe（JSON-RPC 2.0）
                                   ▼
  Client（L2 接入层：CLI / Web Viewer / stdio MCP Server / mTLS Gateway / Tray）
```

**设计总原则（反 Overdesign 与 DRY 守则）**：
- **开发者体验由 SDK 解决，IPC 协议在性能不退化的前提下保持最简**：底层 IPC 只保留最小正交原语（JSON-RPC 管控制，Binary 裸流管字节，全协议零 Base64），所有糖衣与便利组合由上层 SDK 封装；
- **L1 只管底层通道与内容权限，绝不吞并上层业务与高阶包语义**：Version Chain（版本链构造与历史策略）、Viewer 渲染、上下文评论（Review Threads）、MCP 动态工具注入（防工具爆炸）、App 内部编辑逻辑，全部交由 **App SDK 与 L2 Client** 跑在 `Instance ↔ L1 ↔ Client` 双工通道与 `fs.*` 之上；
- **概念极简零冗余**：L0 叫 `Instance`，L1 也叫 `Instance`，彻底取消 `Activity` 概念；彻底取消密码学 PKI；彻底取消双 Store；彻底取消高阶包解壳、`object_id` 与跨库恢复状态机。

---

## 2. 用户侧核心需求（5 个 L1 承载的基础场景）

1. **人机协作编辑 Artifact（主场景）**：人通过 L2 Viewer 查看 Artifact，Agent 通过 L2 MCP Server 附着到同一个运行中的 App `Instance`，双方经由 L1 的双工通道与 App 通讯协作，并通过 L1 `fs.*`（含路径级 CAS）读写内容（是否采用版本链由上层 App/SDK 自主决定）。
2. **跨设备零障碍 Clone App 与内容**：Owner 在设备 A 的 `local` 区开发或 `applications` 安装了一个 App，在设备 B 通过 L2 Gateway 连入即可直接只读查看并 Clone 该 App（到设备 B 后仍须由设备 B 的 Owner 显式安装才允许执行）。
3. **按类型指定打开方式（Registry）**：按 L0 canonical DAG-CBOR `TID` 绑定打开该类型 Artifact 的默认已安装 App。
4. **极简可控的执行准入（App Folder）**：Owner 前置 Review 后将 App 加入 `applications` 即信任可执行；发现风险随时移除并立即停掉所有运行中实例，无需任何证书、冷根或密钥托管。
5. **常驻后台监控（Service）**：面向系统日常持久监控与自动化任务，以类 `systemd` 注册项声明自启动、单实例约束、异常保活重启与崩溃熔断，拉起后同样作为标准 `Instance` 运行与观测。

---

## 3. L1 五大核心模块方案思路

---

### 模块 1：单一 `ContentStore` 与三 Root 布局（零高阶包语义）

#### 1.1 单一 `ContentStore` + 3 个独立 L0 Root（同库零拷贝）
利用 L0 原生对等多 Root 与底层块库共享能力，全 Daemon 仅装配 **1 个 `ContentStore`**，内部划分 **3 个职责清晰、写边界独立的 L0 Root**（另可按需创建带 TTL 租约的临时 Root 用于大导入/构建暂存）：

| L0 Root | 定位 | `client` / `instance`（L1 侧权限完全同构；L2 Gateway / MCP 按外部角色裁剪） |
|---|---|---|
| `shared` | 共享协作工作区 | 读 + 写 |
| `local` | 本机状态与应用数据区（L2 对远端/Agent 裁剪为只读，由本机 App 门面保障完整性） | 读 + 写 |
| `applications` | 受保护 App Folder（逻辑视图 `/ipab/apps`） | 仅经 `app.install`/`uninstall` 写（L2 对远端/Agent 只读） |

**核心约束**：
- **同库零拷贝，但不宣称跨 Root 原子 Move**：同一 `ContentStore` 内跨 Root 复制（如把 `local` 开发好的 App 安装进 `applications`，或把成品发布到 `shared`）通过 `capture(source) → 目标 Root commit(Change::Set)` 零拷贝完成；跨 Root 只提供 Copy + 显式 Delete，不引入跨 Root 原子 Move 状态机；
- **启动对账**：严格遵守 L0 冻结规则，重启发现未登记的未知 Root 一律隔离（quarantine），绝不凭集合差自动 `delete_root`；
- **GC 保护**：长操作（导入、CAS 重试、下载导出）全程持 L0 `Captured` 或受管临时 Root 保护闭包，直至目标提交或明确终止；
- **拆开 `shared` 与 `local` 的真实动机与有意识妥协**：
  - 两者同属单 Owner 互信集群，拆开的核心目的是**防止其他设备或 Agent 用裸内容写接口直接篡改本机应用的状态数据（例如本机 Silvermoon Runtime App Bundle 维护的状态数据）而破坏完整性**；
  - 远端设备与 Agent 经由附着到本机已安装受信任 `Instance`、调用其业务接口间接修改 `local` 是**预期且推荐的正向协作路径**（由本机 App 自己校验并保障其数据完整性）；
  - 本机不同已安装 App 之间不做更细粒度的分进程/子目录隔离——这是为了避免权限系统过度复杂而明确接受的妥协；`local` 亦不作为加密保密保险箱，宿主密钥/凭据绝不存入 ContentStore。

#### 1.2 纯粹内容树与路径级 CAS（高阶包语义归属上层 SDK）
- L1 对所有普通文件、目录和基础 Bundle（L0 `.bundle.yaml` + `TID`）一视同仁，**不认识任何高阶包格式（无 Signed Bundle、无 Version Chain 解壳或子树扫描）**；
- 所有工作区写操作在对应 Root 的串行化边界 `RootGate` 内直接借助 L0 原生 `CommitRequest`（`expected_head_cid` + 逐路径 `WriteCondition::MustMatch` / `MustNotExist`）原子提交；
- 若上层应用需要版本历史，由 **App SDK** 自行在不可变 UnixFS DAG 上构造带真实前驱 Link 的版本节点并以 `MustMatch` 推进路径，天然享受 L0 GC 保护与 CAR 导出，无需 L1 介入；
- 目标路径移动或删除按纯粹路径语义处理，不维护持久 `object_id` 或跨库追踪状态机。

---

### 模块 2：App Folder 执行准入（`applications` Root 唯一权威）

彻底取消密码学 PKI，以受保护的 `applications` Root 作为已安装 App 的**唯一事实来源**：

- **权威元数据与持久化高水位（永不复用）**：`applications` Root 根目录维护权威元数据 `/meta.json`（含单调递增 `next_generation` 以及每个当前已安装 App 的完整权威映射 `apps: { "<appId>": { "install_generation", "app_cid", "installed_at" } }`）。每次安装/卸载都在单次 L0 原子 `commit` 内同步更新 `/meta.json` 与 `/apps/<appId>`（`next_generation` 触达安全整数上限时 Fail-Closed 拒绝增长，卸载绝不重置 `next_generation`）。`host.sqlite3` 中相关表仅作可随时从 `applications` Root 重建的派生索引。
- **禁止原地覆盖**：安装已存在的 `appId` 一律拒绝（升级/替换必须先显式卸载完成旧代次全量止损，再安装新代次）。
- **组合锁序、卸载三类终态与在途写拦截**（严格遵守 [L0 全局锁序](../core/invariants.md)）：
  - 明确统一全局组合锁序：**`AppGate → RootGate → L0 commit`**（绝不反向持锁；耗时物化/导入准备放锁外；**严禁在持锁期间等待 App 回复、`kill`、`stop` 或 `on_exit`**）；
  - `AppGate` 串行化所有 `install`、`uninstall`、启动预登记（区分 `PreRegistered` / `Started`）与 `RuntimeAdapter::launch` 锁内最终 `spawner.spawn()` 复核；
  - `Instance` 通过 stdio 发起的任意内容写提交，必须在进入 `AppGate → RootGate` 后复核 `(instance_id, install_generation)` 与权限有效，并在 L0 `commit` 完成前不释放对应授权保护，确保卸载线性化点之后旧实例绝不能再成功提交变更；
  - 卸载时先持久化 `uninstalling(app_id, install_generation, expected_entry_cid)` 意图（阻断新启动、同名重装与在途写提交）→ 锁外 `kill` 所有关联实例并等待全部登记项收敛至三类终态之一（未调 `start` 取消 / `start` 返 `Err` / 收到 `on_exit`，含 `on_exit` 先于 `start` 返回竞态）→ 再次持 `AppGate` 用 L0 单批 `[Change::Set(MustMatch), Change::Delete]` 原子删除 `/apps/<appId>` 并更新 `/meta.json` → 清理 SQLite 中旧 `(app_id, install_generation)` 关联的 Registry/Service 配置与意图；
  - **跨平台硬崩溃恢复与旧进程收敛前置条件**：Windows 由 L0 `KILL_ON_JOB_CLOSE` JobObject 在 Daemon 崩溃时由 OS 确定性回收进程树；Unix 上因 `setpgid` 不自动回收宿主硬崩溃残留子进程，须由外层进程管理器（如 `systemd` cgroup / `launchd`）或宿主启动恢复机制负责确认旧进程树已收敛。**重启恢复时，在未确认旧进程树已收敛前，禁止宣称残留 `uninstalling` 意图已完成，亦禁止自动拉起任何 Service**；确认收敛后优先幂等补完残留 `uninstalling`（目标已不存在视作已删并清理旧配置与意图）及孤儿 `(app_id, install_generation)` 派生配置，完成后再开放外部请求与 Service 自启。

---

### 模块 3：`Registry` 与 `Service`（两类 `Instance` 启动配置）

两者同属「声明如何拉起一个 `Instance`」的持久化配置（存 `host.sqlite3`，均绑定 `(app_id, install_generation)`，外部角色写权限由 L2 裁剪）：

1. **`Registry`（按需启动规则）**：
   - 以 L0 `TID` 为主键，映射到一个或多个已安装 `app_id` 及至多 1 个默认 `default_app_id`；
   - 打开目标时若未显式指定 `app_id`，直接按目标的 L0 `tid` 查 `Registry` 解析默认 App（L1 不做任何高阶包解壳）。
2. **`Service`（常驻开关规则，类 `systemd` unit）**：
   - 持久化声明 `(service_id, title?, description?, app_id, install_generation, app_args, enabled)`；
   - **`enabled: boolean` 统一表达持续运行意愿**（`service.enable` 开启后立即运行、异常退避保活、Daemon 重启自启；`service.disable` 停止并禁自启；熔断态 `circuitOpen` 与单次 `instance.stop` 均不改变 `enabled` 开关）；
   - 同一 `service_id` 单实例约束；拉起之后在运行态就是标准的受管 `Instance`。

---

### 模块 4：统一运行态 `Instance`（下行无连接 RPC + 上行统一 Events）

彻底取消 `Activity` 与 `Attachment` 概念，L0 与 L1 运行态统一为 **`Instance`**。

#### 4.1 通信模型：stdin 引导、stdout/stderr 日志、Socket 通讯（三者正交）
- **零 stdio JSON-RPC，彻底释放标准流**：
  - `stdin` 仅用于启动瞬间写入单行引导 JSON `{ "endpoint": "...", "ticket": "..." }\n` 并立即关闭（严格遵守 L0 最小环境红线，绝不通过环境变量或命令行参数泄露票据）；`stdin` EOF 仅表示引导结束；
  - `stdout` 与 `stderr` 不承载任何协议帧，由 L1 持续异步排空并统一收入有界环形缓冲（结构化 `logs`），专兜启动前与崩溃瞬间的黑盒排障（正常运行后的结构化业务日志可由 App 自行通过 `events.publish` 广播）；
  - App 连入唯一控制面 Socket 并以首包调用 `instance.hello({ ticket })` 完成身份绑定与就绪上报（超时未完成直接终止并计入启动失败；连接断开即视为宿主/实例断连，不支持重连，App 主动退出且 L1 兜底回收）；
- **下行调用（任意客户端 → Instance，纯无连接）**：直接传 `instanceId` 调用 `instance.request` / `instance.notify`，L1 不解释应用 payload，仅做目标连接唯一请求 ID 映射、定向回包与有界背压（等待 App 回复期间绝不持有 `AppGate` 或 `RootGate` 锁；收到 L0 `on_exit` 后立即撤销在途请求并禁止继续发布该实例应用消息）；
- **上行广播（Instance → 订阅方，统一走 `events`）**：Instance 无需向特定 Client 定向反向提问，统一调用 `events.publish` 发布轻量应用事件，由订阅了 `application` 主题（可按 `instanceId` 过滤）的订阅方接收；
- **应用门面与特权边界**：任意客户端（含经 L2 Gateway / MCP Server 转发的请求）均可向本机已安装的受信任 `Instance` 发起下行调用并经由其应用接口间接操作 `local`（由 App 自身保障数据完整性）；但 L2 不得将来自 App 的事件自动转译为本机管理写操作。

#### 4.2 按需复用与独立生命周期
- **按需复用键**：`instance.start` 按 `(app_id, install_generation, canonical_target, app_args, idle_timeout_ms)` 匹配已有按需 `Instance`（支持 `reuse: "prefer" | "never"`，同一复用键并发启动合并防双开）；
- **生命周期策略（无引用计数、无隐式会话）**：
  - `onDemand`（按需实例）：支持可选 `idleTimeoutMs`（默认 5 分钟，`0` 表示禁用自动空闲退出）；从 `running` 开始计时，Client 的 `request`/`notify` 刷新活动时间、在途请求阻止空闲退出，Instance 自身发事件不续命；亦可随时通过 `instance.stop` 显式停止（与 L0 `stop(deadline)` 共享统一截止时间）；
  - `service`（常驻实例）：由 Service 的 `enabled` 开关与熔断器监督，不受空闲超时策略影响。

---

### 模块 5：统一 JSON-RPC 2.0 控制面、独立裸流数据面与事件总线

#### 5.1 唯一控制面与独立裸字节流数据面（全协议零 Base64）
- **控制面**：Linux/macOS 使用单一 UDS（`ipabd.sock`，`0600`），Windows 使用单一 Named Pipe（当前用户 SID DACL + `PIPE_REJECT_REMOTE_CLIENTS`）；统一 **NDJSON JSON-RPC 2.0** 单连接全双工。
- **数据面（彻底 DRY，零 Base64）**：
  - 所有流式字节上传与下载（含文件、Range 区间读与 CAR）均通过控制面 `fs.openStream` 签发一次性短时票据，经由独立裸字节流数据端点（`ipabd-data.sock` / Windows Named Pipe 字节模式）以长度前缀帧直通 L0 原生 `Read`/`Write`（默认单流 `8 GiB`、流式背压、零落临时盘、零队头阻塞）；
  - `client` 与 `instance` 均允许使用 `fs.importPath` / `fs.exportPath` 本机路径直通（拒绝符号链接/重解析点、默认禁覆盖，用于本机目录导入与免 IPC 搬运）；需要流式上传或读取文件内容时通过 `fs.openStream` 获取 `dataEndpoint` 与一次性票据接入数据端点（正式将「可访问宿主数据端点」作为需要流式传输的本机 App 运行环境前提）。

#### 5.2 统一接入身份（零公开 `Principal` 分级，L2 管外部角色裁剪）
L1 不在本地拆分多套 Socket，也不在公开协议中维护 `Principal` 权限分级：所有 L2 接入层（CLI / Tray / Web Viewer / stdio MCP Server / mTLS Gateway）与本机已安装受信任 `Instance` 均接入**同一本地控制面端点**，享有完全同构的控制面方法（L1 内部仅记录经 `instance.hello` 绑定的连接→`instanceId` 映射，用于 `events.publish` 来源归属、下行 `instance.message` 路由与断连回收）。外部角色（远端设备 / Agent）的暴露面裁剪全部由 L2 Gateway / MCP Server 自行实施。

#### 5.3 统一入口、分离交付语义的事件总线
- **权威失效事件**（`fs` / `app` / `registry` / `service` / `instance`）：严格落实 L0 `RootEventHook` 非阻塞契约，区分已分配 `EventToken` 与连续发布水位；使用**单一全局递增安全整数 `cursor`**（通过 `host.sqlite3` 按块预分配持久化号段、提前异步续领绝不阻塞 L0 Hook，每次重启严格跳过旧号段上限自动令重启前旧 `cursor` 失效，前提为禁止在线热回滚 `host.sqlite3`）；客户端在读快照前采样 `cursor` 无漏窗口重订阅，收到工作区通知须单飞重拉 + dirty 标记，缓冲溢出或缺口明确下发 `events.resyncRequired`；
- **应用广播事件**（`application` 主题，由 `instance` 经 `events.publish` 发布）：**不占全局 `cursor`、不进权威环形缓冲、不触发 `resyncRequired`**，单事件载荷上限 `64 KiB`，走每实例独立限流与独立有界出站队列（权威事件优先调度，过载时限流或丢弃），彻底杜绝 App 高频发事件冲爆权威失效缓冲。

---

## 4. L1 Workspace Crate 切分与磁盘布局

```text
<state-dir>/
├── daemon.lock            # 单实例独占锁
├── content/               # 单一 L0 ContentStore（含 shared / local / applications 及临时 Root）
└── host/
    └── host.sqlite3       # Root 角色映射、临时根租约、App 可重建索引、Registry、Service 注册项
```

| Crate | 定位 | 职责 |
|---|---|---|
| `ipab-host` | L1 核心领域编排（纯库，无网络/IPC） | 单 Store 三 Root 编排、`RootGate`、`AppGate` 与 Kill-Switch、`Registry`、`Service` 开关保活与熔断、统一 `Instance` 管理（无连接下行调用 + 日志缓冲）、双交付语义事件总线 |
| `ipab-rpc` | L1 统一 JSON-RPC 2.0 协议层 | NDJSON 编解码、物理通道主体绑定、控制面分发与应用透传、流式分片、统一错误映射 |
| `ipab-os-service` | 跨平台宿主适配 | UDS / Windows Named Pipe（SID DACL）、实例独占锁 `daemon.lock`、系统守护集成 |
| `ipabd`（bin） | 单二进制入口 | 装配 L0 + L1，启动单一本地控制面端点与优雅关闭 |

---

## 5. 明确不做清单（反 Overdesign 护栏）

1. **零密码学信任体系**：无 Owner 冷根、热钥、Roster、Signed Bundle、`ipab-signer`；
2. **零多租户/陌生协作者 ACL**：按 Boundary A 单人多设备互信定调，不做裸 CID 闭包 ACL、不做第三方细粒度路径 IAM、不做跨异步委托溯源；
3. **零 L1 高阶包与上层业务耦合**：不在 L1 内置 Version Chain（版本链构造与保护）、评论线程、`object_id` 追踪、跨库意图状态机、Viewer `ui://` 渲染桥、MCP 工具缓存/注入或写回拦截（全部归属 App SDK 与 L2 Client）；
4. **零 L2 协议侵入**：不在 L1 内置 HTTP/SSE Web Host、mTLS 网关或对外 stdio MCP Server（全部作为 L2 Client 接入）；
5. **零跨 Root 原子 Move**：跨 Root 只做零拷贝 Copy + 显式 Delete。
