# `ipab-daemon` L1 统一 JSON-RPC 2.0 与裸流数据面 API 规范（第二阶段 · 无连接极简版）

> **状态**：**已冻结（v6.1 Frozen，已通过 `gpt-6.3-astra` 架构师交叉终审 Sign-off，0 P0 / 0 P1）**
> **前置基线**：
> - L0 `core` 已冻结规范（[core/README.md](../core/README.md) · [types.md](../core/types.md) · [store.md](../core/store.md) · [instance.md](../core/instance.md) · [invariants.md](../core/invariants.md)）
> - L1 第一阶段已冻结规范（[requirements-and-approach.md](./requirements-and-approach.md)，v2.0 Frozen）
> - 配套机器可读契约：[openrpc.json](./openrpc.json)（OpenRPC 1.3.2）· 离线交互文档：[api-spec.html](./api-spec.html)
>
> **核心铁律**：**开发者体验由 SDK 解决，IPC 协议在性能不退化的前提下保持最简。** 统一控制面 Socket、Binary 裸流管字节、零 stdio RPC、零公开 `Principal`、零 Attachment、零 Base64（7 命名空间 · 34 正交调用方法 · 3 服务端协议方法）。

---

## 1. 传输与端点（唯一控制面 + 独立裸流数据面）

### 1.1 双端点与零公开 `Principal`
L1 不在本地拆分多套角色 Socket，亦取消 stdio JSON-RPC 与公开 `Principal` 分级——所有 L2 接入层（CLI / Tray / Web Viewer / stdio MCP Server / mTLS Gateway）与本机已安装受信任 `Instance` 均接入**同一条本地控制面端点**；外部角色（远端设备 / Agent）的暴露面裁剪全部由 L2 接入层负责：

| 端点 | Linux / macOS UDS（`0600`） | Windows Named Pipe（当前用户 SID DACL + `PIPE_REJECT_REMOTE_CLIENTS`） | 职责 |
|---|---|---|---|
| **控制面端点** | `<runtime-dir>/ipabd.sock` | `\\.\pipe\ipabd-<hash>` | 唯一 NDJSON JSON-RPC 2.0 控制面（供全部 L2 Client 与受管 Instance 统一接入） |
| **数据面端点** | `<runtime-dir>/ipabd-data.sock` | `\\.\pipe\ipabd-data-<hash>`（字节流模式） | 唯一裸字节流通道，仅凭 `fs.openStream` 签发的一次性 32B 票据接入，不暴露任何管理 RPC |

### 1.2 控制面线协议、兼容性与全局帧预算硬约束
- **协议与极简公开子集**：严格 **JSON-RPC 2.0**（单连接全双工，同一连接承载 Request/Response 与 Server→Client Notification）。公开协议采用极简子集：**不支持 JSON-RPC Batch**（数组帧直接返 `-32600`）；所有方法参数统一使用命名对象（`paramStructure: "by-name"`，无参数方法传 `{}`）；全部 34 个调用方法均要求使用带 `id` 的 Request，收到格式合法但无 `id` 的调用方 Notification 时，L1 不执行业务操作且不返回任何 Response（不符合 JSON-RPC Request 基本结构的非法对象仍按 `-32600 Invalid Request` 处理），仅 §3.2 明确列出的服务端发起方法允许使用 Notification；可选字段须通过**省略键**表示未提供，除非 Schema 显式允许，否则不接受 `null`（传非预期 `null` 返 `-32602`）。
- **分帧与整帧硬上限**：**NDJSON**（单行完整 JSON + `\n`，严格 UTF-8）。**`4 MiB` 是所有方向最终编码后完整 NDJSON 帧的硬上限**（含 JSON 包装、转义与尾部 `\n`）。
- **请求全局前置硬约束**：任意类型 JSON-RPC 请求 `id`（字符串或 JSON 安全整数 `-9007199254740991 ..= 9007199254740991`，禁小数/超大数字）序列化后 `<= 128 B`；工作区路径 `<= 4 KiB`。超限在执行任何业务副作用前直接以标准 `-32600 Invalid Request` 拒绝，其中 `id` 超限的错误响应固定使用 **`id: null`**，绝不回显非法超限 `id`。
- **分页、日志与中继预算（执行规则）**：
  - **`3.5 MiB` 完整编码帧预算**同时约束：① 全协议所有分页列表响应的动态截页；② `instance.request` / `instance.notify` 的入站转发帧（`instance.message`）与最终包装回包帧（若应用返回源帧经外层包装后超 `3.5 MiB`，L1 拒绝包装并返 `common.limitExceeded`）；
  - 若某条分页记录自身编码即超过 `3.5 MiB`（无法装入预算），服务端**明确返回 `common.limitExceeded`**，绝不为了“至少一条”突破硬上限；
  - `logs`（`instance.get`，底层持续异步排空并采集受管进程的 `stdout` 与 `stderr`）统一硬限最近 `200` 行、单行 UTF-8 截断至 `2 KiB`、完整 JSON 数组编码 `<= 64 KiB`（超限淘汰最旧行；启动失败时尾日志随 `instance.startupFailed.details` 透出）。
- **协议兼容性承诺**：新增可选响应字段属于向后兼容，客户端须忽略未知响应字段；删除字段、修改既有枚举值或改变默认行为属于破坏性变更（提升 `apiVersion` 主版本号）。

---

## 2. 公共原语、命名规范、全局不变量与错误模型

### 2.1 统一公开命名规范（全协议零混用）
| 对象 | 统一风格 | 示例 |
|---|---|---|
| RPC 方法 | `domain.lowerCamelCase` | `fs.stat`、`service.enable`、`instance.start`、`events.publish` |
| JSON 字段 | `lowerCamelCase` | `installGeneration`、`nextPageCursor`、`idleTimeoutMs` |
| JSON 枚举值与 `details.kind` | `lowerCamelCase` | `onDemand`、`bufferOverflow`、`revisionMismatch` |
| 领域错误码 | `domain.lowerCamelCase` | `common.conflict`、`common.limitExceeded`、`app.alreadyInstalled` |
| Schema 类型 | `UpperCamelCase` | `Target`、`NodeDetails`、`ServiceInfo`、`InstanceInfo` |

- **闭合动词表**：`info / stat / list / get / write / openStream / finishStream / abortStream / importPath / exportPath / install / uninstall / resolve / set / delete / enable / disable / start / stop / hello / request / notify / subscribe / unsubscribe / publish / gc`。
- **数值与分页游标严格区分**：
  - 事件水位 `cursor` 及所有非负整数计数/代次/字节数/修订号（`rev`、`installGeneration`、`sizeBytes`、`totalSizeBytes`、`writtenBytes`）统一为 JSON 安全非负整数 **`0 ..= 9007199254740991`（`2^53 - 1`）**；服务端单调计数器触达上限时一律 Fail-Closed 拒绝增长（如 `app.generationExhausted`）；
  - 分页游标统一命名为 **`pageCursor` / `nextPageCursor`**（不透明字符串）。所有分页接口统一遵守：`limit` 范围 `1..500`（默认 `100`）；无下一页时省略 `nextPageCursor`；空结果返回 `[]` 而非 `null`；游标绑定原始查询条件，列表变动导致游标失效时返 `common.invalidPageCursor`。
- **时间格式**：统一 L0 `Time`（UTC 毫秒 ISO-8601：`YYYY-MM-DDTHH:mm:ss.sssZ`）。

### 2.2 核心共享类型（强判别联合 Schema）

```ts
type RootName = "shared" | "local" | "applications"; // 单一 ContentStore 内的 3 个独立 L0 Root
type NodeKind = "file" | "directory" | "bundle";     // 与 L0 NodeKind 1:1

interface LogEntry {
  stream: "stdout" | "stderr";
  text: string;
}

// 统一寻址目标（零双轨、零高阶包解壳；Boundary A 单 Owner 互信）
type Target =
  | { kind: "root"; root: RootName; path: string }
  | { kind: "cid"; cid: string; path?: string };

// 单一全局递增权威事件水位（采样于读取 Store/SQLite 状态之前，仅采样已连续发布水位，绝不采样未发布 Token；
// 通过 host.sqlite3 按块预分配持久化号段、提前异步续领绝不阻塞 L0 Hook，每次重启严格跳过旧号段上限自动令旧 cursor 失效）
type EventCursor = number; // 安全非负整数 0 ..= 9007199254740991（不含 application 事件）

interface Manifest {
  entry: string;
  type: string;
  title?: string;
  description?: string;
  preview?: string;
}

interface BundleInfo {
  manifest: Manifest;
  tid: string; // canonical DAG-CBOR CID
}

// 与 L0 NodeDetails 1:1 的强判别联合，类型层面杜绝非法字段组合
type NodeDetails =
  | { kind: "file"; sizeBytes: number }
  | { kind: "directory" }
  | { kind: "bundle"; bundle: BundleInfo };

type DirEntry =
  | { name: string; cid: string; kind: "file"; sizeBytes: number }
  | { name: string; cid: string; kind: "directory" | "bundle" };

type OpenStreamSpec =
  | { direction: "upload"; car?: boolean; declaredSizeBytes?: number }
  | { direction: "download"; target: Target; car?: false; range?: ByteRange }
  | { direction: "download"; target: Target; car: true };

type LaunchTarget =
  | { kind: "app"; appId: string; target?: Target }
  | { kind: "target"; target: Target };

type ServiceRuntime =
  | { state: "stopped" }
  | { state: "failed" }
  | { state: "starting" | "running" | "stopping"; activeInstanceId: string };

type AuthorityTopicFilter =
  | { topic: "fs"; roots?: RootName[] }
  | { topic: "app" }
  | { topic: "registry" }
  | { topic: "service" }
  | { topic: "instance"; instanceId?: string };

type EventSubscription =
  | { kind: "authority"; after?: number; topics?: AuthorityTopicFilter[] }
  | { kind: "application"; instanceId?: string };

type StopMode =
  | { kind: "graceful"; timeoutMs?: number } // 默认 5000 ms，范围 1..=300000 ms，与 L0 stop(deadline) 共享截止时间
  | { kind: "force" };                       // 直调 L0 kill，类型上不允许携带 timeoutMs

type AuthorityEventPayload =
  | { topic: "fs"; root: RootName; path?: string }
  | { topic: "app"; appId: string }
  | { topic: "registry"; artifactTid: string; rev: number }
  | { topic: "service"; serviceId: string; rev: number }
  | { topic: "instance"; instanceId: string };

type EventNotification =
  | ({
      kind: "authority";
      subscriptionId: string;
      cursor: number;
    } & AuthorityEventPayload)
  | {
      kind: "application";
      subscriptionId: string;
      instanceId: string;
      name: string;
      payload?: unknown;
    };

interface ByteRange {
  start: number;
  endInclusive?: number;
}

interface ApplicationError {
  code: number;
  message: string;
  data?: unknown;
}
```

### 2.3 全局并发、授权与恢复强制不变量（全方法统一遵守）
1. **统一启动准入与同临界区 Spawn**：所有启动来源——包括 `instance.start`、`service.enable`、Daemon 自启动与 Service 异常退避重启——必须共用同一 `AppGate` 预登记（`PreRegistered` / `Started`）、取消与最终启动授权流程；在 L0 `RuntimeAdapter::launch` 内，**代次/卸载复核与 `spawner.spawn()` 必须在同一次 `AppGate` 临界区内完成**。
2. **统一组合锁序（`AppGate → RootGate → L0 commit`）**：所有 `instance` 发起的业务 Root 写提交（`fs.write`），必须按 `AppGate → RootGate → L0 commit` 顺序复核有效 `instanceId`、`installGeneration`、非 `uninstalling` 状态，且授权保护持续至 L0 `commit` 完成前不释放（耗时准备放锁外；严禁持锁等待 App、`kill`、`stop` 或 `on_exit`）。
3. **配置绑定与卸载串行化**：`registry.set` 与 `service.set` 对 `(appId, installGeneration)` 的校验与绑定，必须与 `app.uninstall` 通过同一 `AppGate` 串行化，防止旧代次残留配置。
4. **重启恢复前置条件**：Daemon 启动时，必须先完成残留进程树收敛确认（Windows 由 L0 JobObject 保证；Unix 由外层进程管理器或宿主恢复机制确认）、残留 `uninstalling` 意图幂等补删与孤儿派生配置清理；**全部恢复完成后，方才开放本地控制面与数据面监听端点并拉起所有 `enabled == true` 的 Service**。
5. **暂存与 GC 保护提示**：`fs.importPath` 与 `fs.finishStream`（上传）返回的 `cid` 处于 L0 `staging_ttl` 临时保护窗口内（返回 `stagingExpiresAt`），**须在窗口到期前经 `fs.write` 挂入业务 Root（或由 `app.install` 装入 `applications`）**，否则可能被后续 `system.gc` 回收。

### 2.4 统一错误模型（JSON-RPC 2.0 + `common.*` 公共域 + 领域错误码）

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "error": {
    "code": -32003,
    "message": "Revision conflict",
    "data": {
      "code": "common.conflict",
      "retryable": false,
      "details": { "kind": "revisionMismatch", "expectedRev": 7, "actualRev": 8 }
    }
  }
}
```

> `retryable: true` 仅用于可原样重试的瞬态错误；CAS / 修订号冲突统一标记 `retryable: false`（调用方须先重读最新状态再决定是否重试）。

| 领域错误码 (`data.code`) | JSON-RPC `code` | 含义与 `details.kind` 细分（全 `lowerCamelCase`） |
|---|---|---|
| `auth.forbidden` | `-32001` | 无权调用该方法或写入目标 Root（如普通未握手连接调 `events.publish`、非首包或无效票据调 `instance.hello`、或 `fs.write` 指定 `applications`） |
| `common.notFound` | `-32002` | 通用配置记录不存在（如对不存在的 Registry/Service 记录传 `expectedRev`） |
| `common.conflict` | `-32003` | 并发乐观锁冲突（`details.kind`: `headMismatch` / `conditionFailed` / `revisionMismatch`，`retryable: false`） |
| `common.invalidPageCursor` | `-32004` | 分页 `pageCursor` 非法、不匹配原始查询条件或因数据变更已失效 |
| `common.limitExceeded` | `-32005` | 超过 `4 MiB` 硬帧、`3.5 MiB` 中继/分页预算、单流默认 `8 GiB`、应用事件 `64 KiB`、并发流或持久化字段硬限 |
| `fs.notFound` | `-32010` | 内容路径、Root 或 CID 不存在（映射 L0 `StoreError::NotFound`） |
| `fs.pathConflict` | `-32012` | 路径类型冲突（映射 L0 `PathConflict`，如在文件路径下 `mkdir` 或移入自身子树） |
| `fs.invalidPath` | `-32013` | 路径不规范、含 `..`/NUL 或涉及符号链接/重解析点 |
| `fs.invalidRange` | `-32014` | `fs.openStream` 非 CAR 单文件下载区间语义非法（如 `start > endInclusive` 或超出文件长度；`car: true` 携带 `range` 属 Schema 违规，返 `-32602`） |
| `fs.invalidGraph` | `-32015` | 非法 UnixFS / CAR / `.bundle.yaml` 图结构 |
| `fs.storageFull` | `-32016` | 超出 L0 `block_budget_bytes`（映射 L0 `StoreError::StorageFull`） |
| `fs.targetExists` | `-32021` | `exportPath` 目标文件已存在且 `overwrite == false` |
| `fs.streamNotFound` | `-32023` | `streamId` 不存在、已结束/中止或不属于当前连接 |
| `fs.streamIncomplete` | `-32024` | 数据面尚未完成握手/结束帧确认、提前 EOF 或上传累计字节与 `declaredSizeBytes` 不符 |
| `app.notInstalled` | `-32030` | 指定 `appId` 未安装在 `applications` Root 中 |
| `app.uninstalling` | `-32031` | 目标 `appId` 正在卸载中，拒绝新启动、同名安装或在途写提交 |
| `app.generationExhausted` | `-32032` | `next_generation` 达到 `2^53 - 1` 安全上限，禁止回绕复用 |
| `app.alreadyInstalled` | `-32033` | `app.install` 目标 `appId` 已存在（禁止原地覆盖，须先 `app.uninstall`） |
| `registry.unmapped` | `-32040` | 该 `artifactTid` 未配置默认打开 App 且调用方未显式指定 `appId` |
| `instance.notFound` | `-32050` | 指定 `instanceId` 不存在或已退出 |
| `instance.notReady` | `-32051` | 目标实例尚在 `starting`（未完成 `instance.hello` 握手），拒绝 `instance.request`/`notify` |
| `instance.stopped` | `-32052` | 目标实例已进入停止/终态，拒绝下行调用 |
| `instance.startupFailed` | `-32053` | 实例启动失败（`details.kind`: `instanceLimitExceeded` / `launchRejected` / `spawnFailed` / `invalidAppArgs` / `helloTimeout`；附截断尾日志 `details.logs?`） |
| `instance.relayTimeout` | `-32054` | `instance.request` 等待实例响应超时或实例退出 |
| `instance.backpressure` | `-32055` | 该连接或目标实例在途并发数或出站队列达到预算上限 |
| `service.notFound` | `-32060` | 指定 `serviceId` 不存在 |
| `service.failed` | `-32061` | Service 因连续异常退出处于熔断态（须在 `service.enable` 传 `resetFailure: true` 恢复） |
| `service.invalidState` | `-32062` | 非法 Service 状态转换（如 `deleting` 期间操作或存在未收敛实例时跨 App 重绑定） |
| `events.resyncRequired` | `-32070` | 权威事件订阅游标已过期/重启失效、游标超前、存在缓冲缺口或慢消费者触发背压 |
| `events.rateLimited` | `-32071` | `events.publish` 触发每实例独立限流（`retryable: true`） |
| `internal.io` | `-32603` | 底层存储/系统未预期错误（脱敏后返回） |

---

## 3. 方法总览（7 命名空间 · 34 调用方法 · 3 服务端方法）

### 3.1 统一控制面调用方法（**34 个正交方法**，零公开 `Principal` 分级）

| 命名空间 | 方法（数量） | 说明 |
|---|---|---|
| `system` (2) | `system.info` / `system.gc` | Daemon 状态与显式 GC |
| `fs` (8) | `fs.stat` / `list` / `write` / `importPath` / `exportPath` / `openStream` / `finishStream` / `abortStream` | 三 Root 内容树、本机路径直通与独立裸流数据面 |
| `app` (3) | `app.list` / `app.install` / `app.uninstall` | App Folder（`applications`）安装准入与卸载 Kill-Switch |
| `registry` (5) | `registry.list` / `get` / `set` / `delete` / `resolve` | 按需打开方式映射（`artifactTid → appId`） |
| `service` (6) | `service.list` / `get` / `set` / `delete` / `enable` / `disable` | 持久常驻服务开关（类 `systemd` unit） |
| `instance` (7) | `instance.start` / `stop` / `list` / `get` / `hello` / `request` / `notify` | 统一运行态、首包身份握手与无连接下行调用 |
| `events` (3) | `events.subscribe` / `unsubscribe` / `publish` | 权威失效通知订阅与实例应用事件广播（`publish` 须已通过 `instance.hello` 绑定） |

> 注：对 `applications` 的写入仅走 `app.install` / `app.uninstall`（`fs.write` 指定 `root: "applications"` 一律返 `auth.forbidden`）；外部角色（远端设备 / Agent）的暴露面裁剪全部由 L2 Gateway / MCP Server 负责。

### 3.2 服务端发起协议方法（3 个）

| 方法 | 方向 | 报文类型 | 说明 |
|---|---|---|---|
| `instance.message` | L1 → Instance 连接 | Request 或 Notification | 下行透传应用消息（Request 须以标准 JSON-RPC Response 回包） |
| `events.notify` | L1 → 订阅方 | Notification | 权威失效通知（带 `cursor`）或 `application` 广播事件（无 `cursor`） |
| `events.resyncRequired` | L1 → 订阅方 | Notification | 权威事件缓冲缺口或慢消费者重同步信号 |

---

## 4. 分模块精细方法契约

---

### 4.1 `system.*`

- **`system.info`**：入参 `{}` → 返回
  ```ts
  {
    serverVersion: string; // ipabd 二进制版本（SemVer，如 "0.1.0"）
    apiVersion: string;    // L1 协议版本（SemVer，如 "1.0.0"）
    cursor: number;
    store: { available: boolean; underPressure: boolean };
    limits: {
      maxFrameBytes: number;
      maxRelayFrameBytes: number;
      maxStreamBytes: number;        // 默认 8 GiB（可配置）
      maxStreamFrameBytes: number;   // 数据面单帧上限 1 MiB
      maxConcurrentStreams: number;  // 单连接默认 4
      maxAppEventBytes: number;        // 应用事件单条上限 64 KiB
    };
  }
  ```
- **`system.gc`**：入参 `{ maxBlocks?: number }`（省略表示完整扫描）→ 返回 `{ deletedBlocks: number, reclaimedBytes: number, completed: boolean }`

---

### 4.2 `fs.*`（单一 ContentStore 三 Root 内容树 + 路径直通 + 独立裸字节流数据面）

- **`fs.stat`**：
  - 入参：`{ target: Target }`
  - 返回：`{ cursor: number, originCid: string, cid: string, details: NodeDetails }`（`originCid` 对齐 L0 `NodeInfo.origin_cid`：`Target::root` 时为采样瞬间 Root HEAD，`Target::cid` 时为起始 CID；`details` 为强判别联合，L1 不做高阶包解壳）
- **`fs.list`**：
  - 入参：`{ target: Target, pageCursor?: string, limit?: number }`（`limit` 默认 `100`，上限 `500`，按 `3.5 MiB` 动态截页）
  - 返回：`{ cursor: number, originCid: string, entries: DirEntry[], nextPageCursor?: string }`
- **`fs.write`**：
  - 入参：
    ```ts
    {
      root: "shared" | "local";
      expectedHeadCid?: string; // 省略则不校验根级 HEAD CAS
      changes: Array<
        | { op: "set"; path: string; cid: string; condition?: { kind: "overwrite" | "mustNotExist" } | { kind: "mustMatch"; cid: string } }
        | { op: "mkdir"; path: string }
        | { op: "copy"; from: string; to: string; condition?: { kind: "overwrite" | "mustNotExist" } | { kind: "mustMatch"; cid: string } }
        | { op: "move"; from: string; to: string; condition?: { kind: "overwrite" | "mustNotExist" } | { kind: "mustMatch"; cid: string } }
        | { op: "delete"; path: string; ignoreMissing?: boolean }
      >;
    }
    ```
    - **默认值**：`condition` 默认 `{ kind: "overwrite" }`；`ignoreMissing` 默认 `false`；
    - **语义**：单 Root 原子提交（跨 Root 仅通过读源 CID + 目标 Root `set` 零拷贝实现，不做跨 Root 原子 Move）；按 §2.3 规则 2 在 `RootGate`（`instance` 调用时按 `AppGate → RootGate → L0 commit`）内执行 L0 `CommitRequest`。
  - 返回：`{ changed: boolean, previousHeadCid: string, headCid: string, cursor: number }`

#### 本机路径直通与独立裸字节流数据面（全协议零 Base64）

- **`fs.importPath`**：
  - 入参：`{ localPath: string, car?: boolean }`（`car` 默认 `false`：`false` 自动按本机路径是文件还是目录导入，`true` 仅接受合法单根 CARv1 文件；目录句柄遍历，拒绝符号链接、重解析点与特殊文件；受导入字节/文件数预算约束）
  - 返回：`{ cid: string, kind: NodeKind, sizeBytes: number, stagingExpiresAt: string }`
- **`fs.exportPath`**：
  - 入参：`{ target: Target, localPath: string, car?: boolean, overwrite?: boolean }`（`car` 默认 `false`：`false` 自动按目标节点是文件还是目录/Bundle 导出，`true` 导出为 CARv1 单文件；`overwrite` 默认 `false`，单文件时控制是否覆盖，**目录导出始终禁止覆盖已有目录**，拒绝符号链接、重解析点与非法路径；全程持 L0 `Captured` Pin）
  - 返回：`{ cid: string, kind: NodeKind, writtenBytes: number }`
- **`fs.openStream` / `fs.finishStream` / `fs.abortStream`**（全协议唯一流式字节通道，零 Base64）：
  - **`fs.openStream`**：
    - 入参：`{ spec: OpenStreamSpec }`（强判别联合：`upload` / 非 CAR 单文件 `download`（可选 `range`，拒绝目录与 Bundle）/ CAR `download`（无 `range`）；下载全程持 L0 `Captured` Pin）
    - 返回（显式三变体判别联合，彻底消除 `totalSizeBytes?`）：
      - `{ direction: "upload", streamId, dataEndpoint, ticket, ticketExpiresAt, maxTotalBytes }`
      - `{ direction: "download", car: false, streamId, dataEndpoint, ticket, ticketExpiresAt, maxTotalBytes, totalSizeBytes }`（单文件下载必填 `totalSizeBytes`）
      - `{ direction: "download", car: true, streamId, dataEndpoint, ticket, ticketExpiresAt, maxTotalBytes }`（CAR 流无预知总长）
      - `ticket` 为 32 字节密码学随机值的 Base64URL 编码，**30 秒有效、单次消费、强绑定当前控制连接、Transfer 与方向**。
  - **独立裸字节流数据面契约（一连接一 Transfer，纯流式背压禁止全量缓存）**：
    1. **握手（37 字节）**：发起方连上 `dataEndpoint`（UDS / Windows Named Pipe 字节模式）后，发送 4 字节 ASCII `IPAB` + 1 字节版本 `0x01` + 32 字节原始票据字节；服务端校验通过回复 `0x00`，否则直接关闭连接；
    2. **数据帧**：采用 `u32 BE length` + 原始字节负载（单帧最大 `1 MiB`）；**零长度帧（`0x00000000`）显式表示正常结束**；任意提前 EOF 一律判失败并中止（不依赖半关闭，天然兼容 Windows Named Pipe）；
    3. **流式收尾**：上传或下载均由发送方发零长度结束帧，接收方确认完整后回复 `0x00` 并关闭数据连接；随后客户端在控制面调用 `fs.finishStream` 获取权威结果；
    4. **预算与自动清理**：默认单流上限 **`8 GiB`**（可配置），单连接并发流上限 `4`，空闲超时 `60s`；控制连接断开、超时或数据面异常时自动中止 Transfer 并立即释放暂存资源与 L0 `Captured` Pin。
  - **`fs.finishStream`**：
    - 入参：`{ streamId: string }`（不可重入；仅当数据面已完成结束帧确认且上传字节满足 `declaredSizeBytes` 时成功，否则返 `fs.streamIncomplete` / `common.limitExceeded`）
    - 返回（显式判别联合）：
      `{ direction: "upload", cid: string, kind: NodeKind, sizeBytes: number, stagingExpiresAt: string } | { direction: "download", completed: true }`
  - **`fs.abortStream`**：
    - 入参：`{ streamId: string }` → 中止流、关闭数据连接并释放暂存与 Pin，返回 `{}`。

---

### 4.3 `app.*`（App Folder `applications` 唯一权威）

- **`app.list`**：
  - 入参：`{ pageCursor?: string, limit?: number }`
  - 返回：`{ cursor: number, apps: Array<{ appId: string, appCid: string, installGeneration: number, manifest: Manifest, tid: string, installedAt: string }>, nextPageCursor?: string }`（`installedAt` 与 `installGeneration`、`appCid` 一同持久化在权威 `/meta.json` 中，SQLite 丢失后可 100% 重建）
- **`app.install`**：
  - 入参：`{ appId: string, appCid: string }`（本机目录/CAR 先经 `fs.importPath` 或 `fs.openStream` 导入获得 `appCid`）
  - 语义：`appId` 匹配 `^[a-z0-9][a-z0-9._-]{0,63}$`；**禁止原地覆盖**（已存在返 `app.alreadyInstalled`）；卸载中返 `app.uninstalling`；高水位触达 `2^53 - 1` 返 `app.generationExhausted`；在同一 `AppGate` 锁与单次 L0 `commit` 内原子更新 `/meta.json`（含 `next_generation` 与 `apps[appId] = { install_generation, app_cid, installed_at }`）及 `/apps/<appId>`。
  - 返回：`{ appId: string, appCid: string, installGeneration: number, manifest: Manifest, installedAt: string, cursor: number }`
- **`app.uninstall`**：
  - 入参：`{ appId: string }`
  - 语义：遵循第一阶段与 §2.3 卸载协议（`AppGate` 持久化 `uninstalling` 意图阻断新启动/同名安装/在途写 → 锁外 `kill` 并等待全部 `PreRegistered`/`Started` 登记项收敛至三类终态之一，含 `on_exit` 早于 `start()` 返回竞态 → 再次持 `AppGate` 以单批 `[Change::Set(MustMatch), Change::Delete]` 原子删除 `/apps/<appId>` 并更新 `/meta.json` → 清理旧代次 Registry/Service 配置与意图）。
  - 返回：`{ appId: string, uninstalledGeneration: number, killedInstances: number, cursor: number }`

---

### 4.4 `registry.*`（按需启动规则：`artifactTid → appId`）

- **`registry.list`**：入参 `{ pageCursor?: string, limit?: number }` → `{ cursor: number, bindings: Array<{ artifactTid: string, title?: string, description?: string, appIds: string[], defaultAppId?: string, rev: number }>, nextPageCursor?: string }`
- **`registry.get`**：入参 `{ artifactTid: string }` → `{ cursor: number, binding: { artifactTid: string, title?: string, description?: string, appIds: string[], defaultAppId?: string, rev: number } }`（不存在返 `common.notFound`）
- **`registry.set`**（**完整替换 PUT 语义**）：
  - 入参：`{ artifactTid: string, title?: string, description?: string, appIds: string[], defaultAppId?: string, expectedRev?: number }`
  - 规则：**`appIds` 必填且非空（`1..=64` 项，禁止用空数组隐式删除，删除请调 `registry.delete`）**，超限返 `common.limitExceeded`，写入前保序去重且持久化与返回均为去重后数组，单条绑定（含 `title`/`description`）完整 JSON 编码 `<= 8 KiB`；**省略 `defaultAppId`、`title` 或 `description` 表示清除对应字段**，`defaultAppId` 提供时须属于 `appIds`；通过 `AppGate` 串行校验所有 `appIds` 当前已安装并绑定 `(appId, installGeneration)`；`expectedRev` 省略时不校验，提供时若记录不存在返 `common.notFound`、不匹配返 `common.conflict`。
  - 返回：`{ binding: RegistryBinding, cursor: number }`
- **`registry.delete`**：
  - 入参：`{ artifactTid: string, expectedRev?: number }`（不存在返 `common.notFound`，`expectedRev` 不匹配返 `common.conflict`）
  - 返回：`{ cursor: number }`
- **`registry.resolve`**：
  - 入参：`{ query: { kind: "target", target: Target } | { kind: "tid", artifactTid: string }, preferredAppId?: string }`（按目标自身 L0 `tid` 解析，无高阶包解壳）
  - 返回：`{ cursor: number, artifactTid: string, appId: string, appCid: string, installGeneration: number }`

---

### 4.5 `service.*`（持久常驻开关：类 `systemd` unit）

```ts
// 统一 Service 视图（配置部分含 title/description/appArgs <= 48 KiB，lastExitReason 全生命周期截断 <= 2 KiB，完整对象恒 <= 64 KiB；
// 公开启动参数 appArgs 按非敏感配置处理，严禁通过 appArgs 传递宿主凭据）
interface ServiceInfo {
  serviceId: string;
  title?: string;                             // 展示名称（与 Manifest.title 命名一致）
  description?: string;                       // 展示描述（与 Manifest.description 命名一致）
  appId: string;
  installGeneration: number;
  appArgs: string[];
  enabled: boolean;                           // 统一开关（true=立即运行+保活+重启自启；false=停止并禁自启；首次创建默认 false）
  runtime: ServiceRuntime;                    // 强判别运行态：stopped / failed 绝不带 activeInstanceId，活跃态必带 activeInstanceId
  consecutiveFailures: number;
  lastExitReason?: string;
  rev: number;
}
```

**Service 开关状态机与单实例契约**：
1. 单实例约束覆盖 `starting` / `running` / `stopping` 全阶段：**旧实例尚未交付唯一 `on_exit` 前，绝不启动替代实例**；
2. **`enabled` 单一开关语义**：`service.enable` 将 `enabled` 置为 `true`（立即拉起或在旧实例 `stopping` 收敛后拉起，后续异常退避保活，Daemon 重启后自动拉起）；`service.disable` 将 `enabled` 置为 `false` 并受理停止运行中实例；进入 `failed` 熔断态或调用单次 `instance.stop` 均**不改变 `enabled`**；
3. **`service.set` 统一完整替换（PUT）与跨 App 约束**：
   - **与 `registry.set` 完全一致的 PUT 省略语义**：提供即设置，省略即清空或使用声明默认值（`title`/`description` 省略即清除，`appArgs` 省略即 `[]`，`enabled` 省略即 `false`），**全协议不存在“省略保原值”的隐晦 PATCH 行为**；`expectedRev` 省略时不校验，提供时记录不存在返 `common.notFound`、不匹配返 `common.conflict`；
   - **禁止运行期跨 App 重绑定**：当 Service 存在尚未收敛的实例登记项时，禁止修改 `(appId, installGeneration)`（违者返 `service.invalidState`，须先 `service.disable` 并等待实例完全收敛后再换绑）；`title` / `description` / `appArgs` 允许在线修改（启动参数在下次重启生效）；
4. 失败计数与退避重启：异常退出递增 `consecutiveFailures` 并按退避调度重启（超阈值进入 `failed`）；`service.disable` / `instance.stop` 主动触发的停止不计入异常失败；自然零退出按 `enabled == true` 重启；退避重启前均重验未处于 `deleting`、当前 `rev`、`enabled == true`、`(appId, installGeneration)` 有效且非 `failed`；
5. **`service.delete` 不可逆删除契约**：在线性化点置不可逆内部 `deleting` 标记（优先于普通 `stopping` 重启规则）、取消在途退避任务并置 `enabled = false`；清理收敛前拒绝一切 `enable`、`set` 与同名重建（返 `service.invalidState`）；等待登记项收敛至三类终态之一后删除配置。

- **`service.list`**：入参 `{ pageCursor?: string, limit?: number }` → `{ cursor: number, services: ServiceInfo[], nextPageCursor?: string }`
- **`service.get`**：入参 `{ serviceId: string }` → `{ cursor: number, service: ServiceInfo }`（日志统一经 `instance.get(activeInstanceId, { includeLogs: true })` 查询）
- **`service.set`**：入参 `{ serviceId: string, title?: string, description?: string, appId: string, appArgs?: string[], enabled?: boolean, expectedRev?: number }` → 配置部分 JSON 编码 `<= 48 KiB`，经 `AppGate` 校验绑定 `(appId, installGeneration)`，返 `{ service: ServiceInfo, cursor: number }`
- **`service.delete`**：入参 `{ serviceId: string }` → 返 `{ cursor: number }`
- **`service.enable`**：入参 `{ serviceId: string, resetFailure?: boolean }`（`resetFailure` 默认 `false`）→ 置 `enabled = true` 并拉起，返 `{ service: ServiceInfo, cursor: number }`
- **`service.disable`**：入参 `{ serviceId: string, mode?: StopMode }`（`mode` 默认 `{ kind: "graceful", timeoutMs: 5000 }`）→ 置 `enabled = false` 并受理停止，返 `{ service: ServiceInfo, cursor: number }`

---

### 4.6 `instance.*`（统一运行态 · 无连接调用 · 独立生命周期）

```ts
// 按需启动配置（target + appArgs）JSON 编码硬上限 <= 48 KiB，
// 完整 InstanceInfo 恒 <= 64 KiB（所有可预知派生帧预算在预登记及调用 L0 start() 前完成校验，超限返 common.limitExceeded）
type InstanceInfo = (
  | { kind: "onDemand"; target?: Target; idleTimeoutMs: number }
  | { kind: "service"; serviceId: string }
) & {
  instanceId: string;
  appId: string;
  appCid: string;
  installGeneration: number;
  appArgs: string[];                      // 非敏感公开参数，严禁携带宿主凭据
  state: "starting" | "running" | "stopping";
  createdAt: string;
};
```

- **`instance.start`**（拉起或复用按需 Instance）：
  - 入参：`{ launch: LaunchTarget, appArgs?: string[], reuse?: "prefer" | "never", idleTimeoutMs?: number }`
    - `launch` 为强判别联合：`{ kind: "app", appId, target? }` 或 `{ kind: "target", target }`（经 `registry.resolve` 解析），类型层面杜绝 `appId` 与 `target` 同时为空；`appArgs` 默认 `[]`；`reuse` 默认 `"prefer"`；`idleTimeoutMs` 默认 `300000`（5 分钟，`0` 表示禁用自动空闲退出）；
    - 复用键：`(appId, installGeneration, canonicalTarget, appArgs, idleTimeoutMs)`（使用规范化后的 `idleTimeoutMs`，`starting`/`running` 态可复用，并发同键合并启动）；
    - **等待应用就绪返回**：新启动以及并发复用处于 `starting` 态的实例，均等待 `instance.hello` 握手成功后方才返回（保证返回即可投递 `instance.request`/`notify`）；若握手超时或进程提前退出，统一返回 `instance.startupFailed` 并在 `details.logs` 中附带截断尾日志；
    - **按需空闲退出规则**：自进入 `running` 开始计时；任何 `instance.request`/`notify` 刷新活动时间，在途请求阻止空闲退出，Instance 自身调用 `events.publish` 不续命；`service` 实例不受空闲超时影响。
  - 返回：`{ instance: InstanceInfo, reused: boolean, cursor: number }`
- **`instance.stop`**：
  - 入参：`{ instanceId: string, mode?: StopMode }`（`mode` 默认 `{ kind: "graceful", timeoutMs: 5000 }`）
  - 返回：`{ instanceId: string, accepted: true, cursor: number }`
- **`instance.list`**：入参 `{ kind?: "onDemand" | "service", appId?: string, pageCursor?: string, limit?: number }` → `{ cursor: number, instances: InstanceInfo[], nextPageCursor?: string }`
- **`instance.get`**：入参 `{ instanceId: string, includeLogs?: boolean }` → 返回强判别联合：`{ kind: "snapshot", cursor: number, instance: InstanceInfo }`（`includeLogs != true`）\| `{ kind: "withLogs", cursor: number, instance: InstanceInfo, logs: LogEntry[] }`（`includeLogs == true`，无日志返回 `[]`；`logs` 为底层持续异步排空采集的 `stdout` + `stderr` 有界环形缓冲，最近 200 行 / 单行 2 KiB / 数组 64 KiB）
- **`instance.hello`**（受管实例控制连接首包身份握手，替代原 `instance.ready`）：
  - 入参：`{ ticket: string }`（从 `stdin` 单行引导 JSON 获得的 32 字节 Base64URL 一次性票据，绑定 `(instanceId, installGeneration)`、30 秒有效、仅允许在新控制连接首包调用且单次消费；无效/过期/非首包返 `auth.forbidden`）
  - 语义：校验通过后将当前控制连接唯一绑定为该 `instanceId` 的主连接，并将实例推进至应用就绪态（允许接收 `instance.message` 与调用 `events.publish`）；超过启动握手窗口未完成 `instance.hello` 时，L1 直接终止实例并计入 `instance.startupFailed { kind: "helloTimeout", logs }`；该连接断开后不支持重连（App 须主动退出，L1 同步兜底回收）。
  - 返回：`{ instance: InstanceInfo, cursor: number }`
- **下行调用公共契约（`instance.request` / `instance.notify`，任意控制连接均可调用，无需预先附着）**：`instanceId` 须指向活跃实例，不存在返 `instance.notFound`，尚在 `starting`（未完成 `instance.hello`）返 `instance.notReady`，已停止返 `instance.stopped`；应用方法名 `method` 不得使用 L1 保留控制面命名空间前缀（`system.` / `fs.` / `app.` / `registry.` / `service.` / `instance.` / `events.`）。并发在途数或出站队列达预算返 `instance.backpressure`。两者均遵守 `3.5 MiB` 完整转发/回包帧预算、无锁等待（绝不持 `AppGate`/`RootGate`）与 `on_exit` 终态隔离规则。
- **`instance.request`**：
  - 入参：`{ instanceId: string, method: string, params?: unknown, timeoutMs?: number }`（`timeoutMs` 默认 `30000`，上限 `300000`）
  - 路由不变量：L1 为目标实例连接分配单调不复用的 `internalRequestId`，以 **`(instanceId, internalRequestId)`** 为唯一查找键登记 `PendingRelay { instanceId, internalRequestId, sourceConnectionId, originalRequestId, deadline }`，向该实例发送标准 JSON-RPC Request **`instance.message`**（`id = internalRequestId`，参数 `{ method, params }`）；**仅接受该实例返回的标准 JSON-RPC Response**；超时、发起连接断开或收到 L0 `on_exit` 时分作用域原子撤销并丢弃 `on_exit` 后排队消息。
  - 返回（唯一互斥联合，应用错误与 L1 路由错误清晰分离）：
    - 实例应用成功：`{ ok: true, result: unknown }`
    - 实例应用错误：`{ ok: false, error: ApplicationError }`
    - L1 路由/超时/背压/超帧错误走外层标准 JSON-RPC `error`。
- **`instance.notify`**（单向通知）：
  - 入参：`{ instanceId: string, method: string, params?: unknown }`
  - 语义：`instance.notify` 本身为带 `id` 的标准 JSON-RPC Request，仅转发至实例的 `instance.message` 为 Notification；返回 `{ accepted: true }` 仅表示进入实例出站队列，不保证应用已消费。

---

### 4.7 `events.*`（统一入口、分离交付语义的事件总线）

- **`events.subscribe`**：
  - 入参：`{ subscription: EventSubscription }`（强判别联合：彻底杜绝向 `application` 传 `after`/`roots`，或向 `app`/`registry`/`service` 传 `roots`/`instanceId`）
  - **两类订阅严格分离交付语义**：
    1. **`kind: "authority"`（权威失效事件）**：携带单一全局递增整数 `cursor` 与有界环形缓冲（号段先持久化再使用、提前异步续领，严禁在 L0 `RootEventHook` 内等待 SQLite，预支耗尽则标记显式缺口；重启时新起始水位严格大于旧号段上限，前提为禁止在线热回滚 `host.sqlite3`）。`topics` 省略表示订阅全部权威主题；订阅注册与重放截止水位原子衔接；仅连续已发布水位可作 `cursor`；`after` 省略从当前 `currentCursor` 起实时推送；`after > currentCursor` 返 `events.resyncRequired`；`after == currentCursor` 直接衔接实时流；`after < currentCursor` 当且仅当缓冲非空、`after + 1 >= oldestRetainedCursor` 且区间无显式缺口时重放，否则返 `events.resyncRequired`；
    2. **`kind: "application"`（应用广播事件）**：可选按 `instanceId` 过滤；**不占全局 `cursor`、不进权威环形缓冲、不支持历史重放、不触发 `events.resyncRequired`**，走独立有界出站队列（权威事件优先调度，过载时限流或丢弃，不保证必达）。
  - 返回：`{ subscriptionId: string, cursor: number }`
- **`events.unsubscribe`**：入参 `{ subscriptionId: string }` → 返回 `{}`
- **`events.publish`**（仅 `instance`，上行应用广播）：
  - 入参：`{ name: string, payload?: unknown }`（单条事件完整 JSON 编码硬上限 **`64 KiB`**，超限返 `common.limitExceeded`；每实例独立限流，超限返 `events.rateLimited`；L1 自动注入真实 `instanceId`，绝不信任自报）
  - 返回：`{ accepted: true }`
- **Server → Client 通知**：
  1. **`events.notify`**：入参 `{ event: EventNotification }`（强判别联合：`kind: "authority"` 按 `topic` 精确绑定各自字段——`fs(root, path?)` / `app(appId)` / `registry(artifactTid, rev)` / `service(serviceId, rev)` / `instance(instanceId)`，收到 `fs` 通知须单飞重拉 + dirty 标记；`kind: "application"` 携带 `instanceId`/`name`/`payload?`，无 `cursor`）；
  2. **`events.resyncRequired`**（仅权威事件缓冲缺口或慢消费者背压触发）：`{ subscriptionId, reason: "bufferOverflow" | "gapDetected" | "slowConsumer", currentCursor: number }`（推送后订阅自动失效；慢消费者无法写入时直接断开连接）。

---

## 5. 受管 `Instance` 引导、日志与接入最小约定

1. **三路 stdio 正交职责（零 stdio JSON-RPC）**：
   - **`stdin`（仅一次性引导）**：L1 在实例进程进入 `Running` 后向 `stdin` 写入单行 UTF-8 JSON `{ "endpoint": "<controlEndpoint>", "ticket": "<32B-base64url>" }\n` 并**立即关闭 `stdin`**（绝不通过环境变量或命令行参数泄露票据，严格遵守 L0 最小环境红线）；`stdin` EOF 仅表示引导结束；
   - **`stdout` 与 `stderr`（纯日志）**：由 L1 持续异步排空并统一收集进有界环形缓冲（`LogEntry { stream: "stdout" | "stderr", text }`，超限淘汰最旧行），通过 `instance.get({ includeLogs: true })` 查询并在启动失败时附带尾日志排障；App 正常运行后的结构化业务日志亦可自行通过 `events.publish` 广播。
2. **统一控制面 Socket 握手与断连回收**：
   - App 读取引导 JSON 后主动连接 `endpoint`（同一 `ipabd.sock` / Windows Named Pipe），首包调用 `instance.hello({ ticket })` 完成身份绑定与就绪上报（获取 `{ instance, cursor }`）；
   - 控制连接断开（Socket EOF）即表示宿主断连，**不支持原实例重连**——合作 App 监测到控制连接 EOF 时必须自行清理并退出，L1 同步触发兜底回收（Unix 硬崩溃仍保留启动收敛前置条件）。
3. **应用自描述标准约定（L1 透明转发，零服务端实现耦合）**：为防止不同 L2 / SDK 各自发明能力发现协议，所有受管 App 统一遵循以下标准常量与契约（L1 不解析、不缓存、不额外豁免 `3.5 MiB` 中继帧预算）：
   - **发现方法名常量**：`APP_DISCOVER_METHOD = "rpc.discover"`（通过 `instance.request({ instanceId, method: "rpc.discover", params: {} })` 调用，返回标准 **OpenRPC 1.3.2** 文档）；
   - **方法调用类型扩展键常量**：`APP_MESSAGE_TYPE_EXT = "x-messageType"`，取值为枚举 `"request" | "notification" | "both"`，在 OpenRPC `methods[]` 每项中声明该应用方法支持的调用方式；
   - **事件声明扩展键常量**：`APP_EVENTS_EXT = "x-events"`，置于 OpenRPC 文档顶层，格式为 `{ "<eventName>": { "summary"?: string, "description"?: string, "payload"?: <JSONSchema> } }`，声明该实例可能通过 `events.publish` 发出的全部事件；
   - **动态能力变更事件名常量**：`APP_CAPABILITIES_CHANGED_EVENT = "capabilitiesChanged"`，实例运行期动态增删方法或事件时通过 `events.publish({ name: "capabilitiesChanged" })` 通知订阅方重新调用 `rpc.discover`。
4. **零内置高阶包与应用协议**：除上述标准自描述约定外，L1 不定义任何 Version Chain、MCP `tools/list`、`ui://`、评论或临时写回目录协议；一切高阶语义均由 App SDK 与 L2 Client 在统一控制面 + 独立裸流数据面之上自由实现。
