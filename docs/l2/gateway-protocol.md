# IPAB L2 · `ipab gateway` 协议设计规范（v1.1 Frozen）

> **状态**：**已冻结（v1.1 Frozen，已通过 `gpt-6.3-astra` 架构师交叉终审 Sign-off，0 P0 / 0 P1）**
> **前置冻结基线**：
> - L1 需求与方案思路：[../l1/requirements-and-approach.md](../l1/requirements-and-approach.md)（v2.0 Frozen）
> - L1 统一 JSON-RPC 2.0 与裸流 API 规范：[../l1/api.md](../l1/api.md)（v6.1 Frozen）
> - L1 OpenRPC 机器契约：[../l1/openrpc.json](../l1/openrpc.json)（OpenRPC 1.3.2）
>
> **设计前提**：无需为了 Gateway 修改任何 L1 冻结契约；Gateway 不引入持久化数据库、不新增业务端点、不要求 App 后端自建 HTTP 端口。

---

## 1. 顶层定位、四层边界与状态归属

### 1.1 顶层定位与四层架构位置
- **四层架构**：L0 Core → L1 Daemon (`ipabd`) → L2 接入层（L2a SDK：`ipab-protocol`/`ipab-client` + TS SDK；L2b 接入二进制：`ipab` Rust，覆盖 `cli` / `mcp` / `gateway` 与共享策略库 `ipab-policy`）→ L3 应用层（Tray + App Bundles）。
- **`ipab gateway` 定位**：单台 `ipabd` 节点面向**浏览器**与**远端网络**的唯一协议桥与安全边界门面（HTTP/Network Boundary Adapter）。
- **明确反职责（绝不做）**：不持久化业务状态、不复制 L1 权威状态、不解释高阶包语义（版本链/评论/渲染全归 L3 App 与 SDK）、不做多租户公网账号体系、不做 P2P 同步引擎、不管理 App 进程生命周期。

### 1.2 运行时传输状态边界（明确区分业务状态与传输状态）
Gateway **无持久业务状态**，但允许维护**进程内、可丢弃、有界、具备明确释放条件**的传输层运行时状态；Gateway 重启后，所有连接、未消费引导码、本机登录凭据及传输会话一律失效，客户端须重新引导、重新订阅或重建传输。

| 状态类别 | 权威归属 | Gateway 职责 |
|---|---|---|
| Root、App、Registry、Service、Instance | L1 (`ipabd`) | 查询、转发，绝不本地持久化 |
| Transfer、L0 `Captured` Pin | L1 (`ipabd`) | 持有控制连接租约、执行收尾或中止 |
| WS 连接、订阅映射、在途 RPC | Gateway + 对应 L1 连接 | 有界维护与双向断连回收 |
| 本机 Bootstrap Code、Session Cookie | Gateway 进程内存 | 签发、单次消费、校验、超时/重启失效 |
| 外部角色与方法裁剪 | `ipab-policy` | 每次请求按当前认证主体重新判定 |
| MCP 旧版 Session（仅 `2025-11-25` 兼容 Profile） | Gateway 进程内存 | 有界维护、TTL 过期、显式释放 |

---

## 2. 物理双 Listener、Owner 鉴权与私有引导 IPC

### 2.1 双 Listener 物理分离（绝不混端口）

```text
                       ipab gateway
                            │
             ┌──────────────┴──────────────┐
             │                             │
      Local Listener                Remote Listener
   127.0.0.1 HTTP + IPC         TLS 1.3 + Owner CA mTLS
             │                             │
             └──────────────┬──────────────┘
                            │
                       ipab-policy
                            │
             ┌──────────────┼──────────────┐
             │              │              │
       1. L1 IPC 桥    2. App 静态前端   3. HTTP MCP
      RPC / WS / 裸流   CID 快照托管      /mcp Profile
             │              │              │
             └──────────────┴──────────────┘
                            │
                       ipab-client
                            │
                  L1 Control + Data Plane
```

| Listener | 默认监听 | 传输与 Owner 鉴权 | 默认挂载 `ipab-policy` |
|---|---|---|---|
| **Local Web Host** | `127.0.0.1:<localPort>`（仅回环） | 纯 HTTP + 回环 `Host` 白名单 + 精确 `Origin` 校验 + 一次性引导码换 `HttpOnly; SameSite=Strict` Cookie（原生客户端支持 `Authorization: Bearer`） | `LocalOwner`（若显式开启本机 `/mcp`，`/mcp` 单独使用 `Agent` 策略） |
| **Remote mTLS Gateway** | 默认关闭；显式配置指定网卡/Tailnet | 强制 **TLS 1.3 + mTLS**（Owner CA 根证书签发各设备客户端证书，支持本地撤销名单/序列号黑名单留口）+ 配置的公开 Authority/`Host`/`:authority` 与精确 `Origin` 校验 | `RemoteOwner` |

**全局鉴权红线**：全部 3 类公开端点（含静态前端与裸流媒体）**强制 Owner 鉴权，零匿名访问**；`Sec-Fetch-Site` 仅作为辅助信号，不作为 Owner 身份证明。

### 2.2 本机私有引导管理 IPC（解决 Tray/CLI 引导闭环）
Gateway 启动时在内存生成 32B 随机 `sessionSecret`，并通过**仅当前 OS 用户可访问的私有本机管理 IPC**（Linux/macOS UDS `0600` / Windows Named Pipe 当前用户 SID DACL，不作为公开 HTTP 端点）提供引导码签发能力：

```text
Tray / CLI → Gateway 私有管理 IPC：issueBootstrap({ next }) → { url, expiresAt } → 打开系统浏览器
```

- `url` 形如 `http://127.0.0.1:<port>/auth/bootstrap?code=<oneTimeCode>`（`next` 在签发时规范化并绑定在服务端引导记录内，消费时不可被 URL 篡改为任意目标，防 Open Redirect）；
- 引导码须满足：**短 TTL（如 60s）、原子单次消费（并发消费恰好一次成功）、总量有界**；该引导码本身即 Owner 认证凭据，不构成匿名业务端点；
- `/auth/bootstrap` 响应必须携带 `Cache-Control: no-store`、`Referrer-Policy: no-referrer`，日志严禁记录引导码与 Cookie/Bearer 明文。

### 2.3 本机 Cookie 与双 Listener 浏览器请求矩阵
- **本机 Cookie 约束**（明确浏览器 Cookie 不按端口隔离的边界）：
  - 必须是 Host-only Cookie（**不设 `Domain`**）；
  - 使用**每 Gateway 实例独立 Cookie 名称**（如 `ipab_session_<instanceTag>`），附带 `HttpOnly; SameSite=Strict; Path=/` 与明确 TTL，进程重启自动失效；
  - 绝不将长效 `Bearer` Token 放入浏览器 URL 或持久化 Web Storage；
  - 诚实边界：纯 HTTP 回环方案依赖 Boundary A 下的本机同 UID 信任，不宣称构成对抗同机其他本机服务的强端口隔离。
- **双 Listener 请求认证矩阵**：

| 请求类型 | Local Listener | Remote mTLS Listener |
|---|---|---|
| 顶层页面导航 | Cookie 或一次性引导码 | mTLS |
| 静态资源（`/apps*`） | Cookie | mTLS |
| 浏览器 RPC / 上传 | Cookie + 精确 `Origin` | mTLS + 精确 `Origin` |
| WebSocket（`/ws`） | Cookie + 精确 `Origin` | mTLS + 精确 `Origin` |
| 原生 SDK / CLI | `Authorization: Bearer` | mTLS |
| `/mcp` | 显式开启 + 独立 `Agent` 策略 | mTLS + `RemoteOwner`/`Agent` 策略 |

---

## 3. 三类正交端点协议契约

### 3.1 端点 1：L1 IPC 桥（控制面 + 裸流数据面）
*Instance Actor 协作体验（`instance.request`/`notify` + `application` 事件）由 L2a SDK 在 `/rpc` + `/ws` 上直接封装，Gateway 不另造重复的 `/instances/<id>/rpc` 协议面。*

#### 3.1.1 控制面（`POST /rpc` + `GET /ws`）与 L1 连接模型
- **三类 L1 连接模型（v1 冻结，不做跨 WS 多路复用）**：
  - `POST /rpc`：单请求独占连接，或从连接池独占租用连接；**仅当收到并完整消费对应 L1 Response 且确认连接无未决请求后方可归池**；若 HTTP 提前断开、超时、解析失败或连接状态不确定，必须**直接废弃并关闭该 L1 控制连接，绝不归池**；已提交的有副作用操作绝不自动重试。
  - `GET /ws`：每个 WS 连接独占一条长期 L1 控制连接（确保 L1 订阅与 `PendingRelay` 的连接归属清晰隔离）。
  - HTTP 裸流：走独立有界控制连接池，每条控制连接承载并发 Transfer 不超过 `system.info.limits.maxConcurrentStreams`（默认 4）；单个 HTTP 客户端断开仅中止对应 Transfer，不得无条件关闭仍承载其他 Transfer 的共享控制连接。
- **完整继承 L1 冻结 JSON-RPC 2.0 子集**：
  - 仅单条对象帧，不支持 Batch（数组直接返 `-32600`）；`params` 统一命名对象（`by-name`，无参传 `{}`）；
  - `id` 为字符串或 JSON 安全整数（`-2^53+1 ..= 2^53-1`），序列化后 `<= 128 B`（超限拒返 `-32600` 且响应 `id: null`）；
  - 合法但无 `id` 的调用方 Notification 不执行业务操作：`POST /rpc` 返回 `204 No Content`，`GET /ws` 不回包（`instance.notify` 本身仍是带 `id` 的标准 Request）；
  - 未声明可为 `null` 的可选字段必须省略；
  - `4 MiB` 硬帧上限按最终完整 NDJSON 帧（含尾部 `\n`）计算；WS 按**重组、解压后的完整应用消息**限制，而非单个 WS Frame；
  - `instance.request` 返回的 `{ ok: false, error }` 属于应用业务结果，原样放入 JSON-RPC `result`，不得提升为外层 JSON-RPC `error`；
  - 业务、L1 与策略错误原样返回标准 JSON-RPC `error`（保留 `data.code`/`retryable`/`details`）；HTTP 4xx 仅用于传输、鉴权与路由层失败。
- **全监听统一屏蔽的方法**：
  - 客户端一律禁止调用 `instance.hello`、`events.publish`（防冒充受管实例）；
  - 客户端一律禁止直接调用 `fs.openStream`、`fs.finishStream`、`fs.abortStream`（不暴露本机 UDS/Named Pipe `dataEndpoint` 与票据）；
  - 客户端一律禁止伪造服务端发起方法（`instance.message`、`events.notify`、`events.resyncRequired`）；
  - `POST /rpc` 额外拒绝 `events.subscribe` / `events.unsubscribe`（仅限 `GET /ws`）。
- **WS 背压与生命周期不变量**：
  - 每个 WS 维护有界在途 RPC 数与**双重有界出站队列**（同时限制消息数与字节数）；
  - `authority` 事件严格优先于 `application` 广播；**绝不静默丢弃权威事件**——无法保证交付时主动断开 WS 要求客户端重同步；
  - WS 与对应 L1 连接任一端断开，另一端同步关闭并释放订阅与 `PendingRelay`；禁止 L1 重连后透明续接原 WS 订阅。

#### 3.1.2 裸流数据面（文件直出、CAR 导出、流式上传，全协议零 Base64）

##### A. 统一快照读取与表示分流（先固定 `resolvedCid`，再按表示类型分流）
所有下载请求一律先执行 `鉴权 → 路由与路径规范化 → fs.stat(originalTarget)` 固定目标节点的 `resolvedCid`，随后按表示类型分流（杜绝并发写入导致 ETag/Range/响应字节来自不同版本）：

1. **普通文件表示（`GET /content/root/<root>/<path...>`、`GET /content/cid/<cid>`、`/content/cid/<cid>/<path...>`）**：
   - 要求 `details.kind == "file"`（目录/Bundle 返 `409`）；以固定 `resolvedCid` 作为强 `ETag: "<resolvedCid>"`，以 `details.sizeBytes`（设为 `N`）作为完整实体长度处理条件请求、`HEAD`、`Range` 与 `Content-Length`；
   - `HEAD`、`304`、`416` 不开启 L1 Transfer；零字节普通文件（`N == 0`）可直接依据 `fs.stat` 返回空 `200`（带有效 Range 时返 `416`）；
   - 开启 L1 `fs.openStream({ direction: "download", target: { kind: "cid", cid: resolvedCid }, range? })`；若 `stat` 与 `openStream` 间遇 GC 导致 `fs.notFound`，须在提交 HTTP 响应头前有限重试**整个解析流程**，绝不沿用旧元数据；
   - **同源防 XSS 安全头**：一律附带 `X-Content-Type-Options: nosniff` + `Content-Security-Policy: sandbox`；仅明确白名单内的被动媒体（图片如 png/jpeg/webp/gif/avif、音视频如 mp4/webm/mp3/ogg、PDF）允许 `inline`，其余（尤其是 `text/html`、`image/svg+xml`、`application/xhtml+xml` 等）一律强制 `Content-Disposition: attachment`（文件名按 RFC 5987 规范编码）。
2. **CAR 表示（`GET /car/root/<root>/<path...>`、`GET /car/cid/<cid>`）**：
   - 允许 `file`、`directory`、`bundle` 全部三类节点；按固定 `resolvedCid` 开启 `fs.openStream({ direction: "download", target: { kind: "cid", cid: resolvedCid }, car: true })`；
   - 不要求 `sizeBytes`、忽略 `Range`（绝不向 L1 传递 `range`）、不预声明 `Content-Length`、默认不提供强 ETag，响应头 `Content-Type: application/vnd.ipld.car`、`Cache-Control: no-store`（HTTP/1.1 使用 chunked，HTTP/2 不发送 `Transfer-Encoding: chunked`）；
   - 零字节文件的 CAR 导出仍必须生成合法 CAR 流。
3. **App 静态表示（见 §3.2）**：先固定已准入 Bundle CID，再在该 Bundle CID 下解析 `ipab.ui.json` 与目标文件，最终进入上述普通文件表示流程。

##### B. HTTP Range、`HEAD` 与条件请求判定矩阵（设文件长度 `N`）
| 请求场景 | 响应行为 |
|---|---|
| 普通 `GET`（`N >= 0`） | `200 OK`，`Content-Length: N`，`Accept-Ranges: bytes` |
| `HEAD` | 与普通 `GET` 一致的实体元数据，无 Body，忽略 `Range`，不开 Transfer |
| `If-None-Match` 命中（支持列表、`*`、弱比较） | `304 Not Modified`，无 Body，不开 Transfer（必须先完成鉴权与准入检查） |
| `bytes=0-0`（`N > 0`） | `206 Partial Content`，`Content-Length: 1`，`Content-Range: bytes 0-0/N` |
| `bytes=a-b`（`a < N`） | `endInclusive = min(b, N - 1)`，`206`，`Content-Length = endInclusive - a + 1` |
| `bytes=a-`（`a < N`） | `[a, N - 1]`，`206` |
| `bytes=-k`（`k > 0, N > 0`） | `[max(0, N - k), N - 1]`，`206` |
| `a >= N` 或空文件（`N == 0`）带有效 Range | `416 Range Not Satisfiable`，`Content-Range: bytes */N`，不开 Transfer |
| 多区间 Range / 未知 Range 单位 / `If-Range` 强比较不匹配 | 忽略 `Range`，返回完整 `200 OK` |
| 响应压缩约束 | Range 响应禁止透明压缩改变字节偏移 |

##### C. 裸流上传（`POST /streams/upload`）
- `Content-Type: application/octet-stream` 表示单文件上传；`Content-Type: application/vnd.ipld.car` 表示 CAR 上传；若同时携带 `?car=true`/`?car=false` 且与 `Content-Type` 冲突，明确返 `400`/`415` 拒绝，不做隐式猜测；
- 存在 `Content-Length` 时映射为 L1 `declaredSizeBytes`，不存在时执行累计字节硬上限检查；v1 禁止透明请求体解压；
- 零长度普通文件合法；空 CAR 或非法 CAR 返 `422`；普通上传仅生成单文件，目录/Bundle 走 CAR；
- 完成后返回 `200 OK` JSON `{ cid, kind, sizeBytes, stagingExpiresAt }`（响应 `Cache-Control: no-store`），**不自动写入任何 Root**（由调用方随后经 `/rpc` 调 `fs.write` 挂入允许的 Root）。

##### D. 双向 Transfer 完整状态机与 HTTP 中途失败契约
严格遵守 L1 [api.md §4.2](../l1/api.md) 37B 握手帧与双向 `0x00` ACK 协议：

```text
Allocated → Opened → DataConnected → Handshaken → Transferring → EndFrameConfirmed → Finishing → Completed
  (任意未完成态异常/断连 → Aborting → Aborted；L1 控制连接丢失 → ReleasedByL1)
```

- `openStream`、`finishStream`、`abortStream` 始终在同一条 L1 控制连接上执行；每条 Transfer 独占一条数据连接；数据帧最大 `1 MiB`（HTTP chunk 不等同 L1 数据帧）；
- **双向收尾**：下载由 Gateway 收到 L1 零长度结束帧并回复 `0x00` ACK 后调 `finishStream`；上传由 Gateway 发零长度结束帧、收到 L1 `0x00` ACK 后调 `finishStream`；任意提前 EOF 一律判失败；
- **并发终态互斥**：客户端断开与 `finishStream` 竞态由唯一终结者互斥串行；若 `finishStream` 已提交但结果丢失，记为结果未知，不得宣称上传一定未完成；
- **HTTP 中途失败**：响应头提交前返回明确 HTTP 错误码；**响应头提交后绝不改写状态码、绝不将 JSON 错误拼接到二进制流末尾**（HTTP/1.1 断开不完整响应 / HTTP/2 重置 Stream）。文件下载建议保留最后一个有界数据块，待 L1 `finishStream` 确认成功后再刷出，防止客户端提前按 `Content-Length` 误判传输完整。

##### E. 非 RPC 端点统一 HTTP 状态码映射
| 场景 / 错误 | HTTP 状态码 |
|---|---|
| 凭据缺失或无效 | `401 Unauthorized` |
| `Origin` 校验或 `ipab-policy` 拒绝 | `403 Forbidden` |
| `fs.notFound` / App 未安装 / `ipab.ui.json` 缺失 | `404 Not Found` |
| 无效路径、参数、格式冲突 | `400 Bad Request` |
| 非文件目标（普通 `/content/*` 命中目录/Bundle）或类型冲突 | `409 Conflict` |
| 上传超限（`common.limitExceeded`） | `413 Payload Too Large` |
| 不支持的媒体类型 | `415 Unsupported Media Type` |
| 不可满足的 Range（`fs.invalidRange`） | `416 Range Not Satisfiable` |
| 非法或空 CAR 上传（`fs.invalidGraph`） | `422 Unprocessable Entity` |
| 调用方配额耗尽 | `429 Too Many Requests` |
| L1 不可用或全局资源耗尽 | `503 Service Unavailable` |
| L1 上游超时 | `504 Gateway Timeout` |
| 存储空间不足（`fs.storageFull`） | `507 Insufficient Storage` |

---

### 3.2 端点 2：受信任 App 静态前端托管（同源执行边界）
*Local 与 Remote mTLS 监听均默认开放（Remote 仍受 `RemoteOwner` 策略裁剪）。*

- **双路由与版本锁定重定向**：
  - **`GET /apps/<appId>`** → `308 Permanent Redirect` 至 `/apps/<appId>/`；
  - **`GET /apps/<appId>/`**（稳定发现入口）：完整翻页查询 L1 `app.list` 解析当前已安装 `appCid`，返回 **`307 Temporary Redirect`**（`Cache-Control: no-store`）重定向至 **`/apps-cid/<appCid>/?appId=<appId>`**（合并保留原查询参数；`appId` 仅作为非敏感启动上下文，不作为授权依据；彻底杜绝页面加载期间因 App 重装导致新旧版本 JS chunk 混用）；
  - **`GET /apps-cid/<appCid>`** → `308` 至 `/apps-cid/<appCid>/`；
  - **`GET /apps-cid/<appCid>/<assetPath...>`**：先完整翻页查询 `app.list` 校验 `appCid` 属于当前至少一个已安装 App（v1 仅放行当前已安装 App 的 CID），固定该 Bundle CID 解析 `ipab.ui.json` 与子资源。SDK 不得从 `appCid` 反推唯一 `appId`（同一 CID 可安装于多个 `appId` 下，涉及实例时以 L1 `InstanceInfo` 为权威）。
- **缓存与动态准入一致（禁止长效 `immutable` 绕过准入）**：
  - `/apps/*` 与 `/apps-cid/*` 一律使用 **`Cache-Control: private, no-cache`** + 强 `ETag: "<fileCid>"`；每次 `304` 复核前均须重新执行 Owner 鉴权与当前安装准入；
  - 诚实边界：App 卸载后拒绝后续静态请求，不等于撤销已在浏览器内存中运行的旧 JS。
- **Bundle 内前端清单 `ipab.ui.json`（不改动 L0/L1 `.bundle.yaml` 五字段）**：
  ```ts
  interface AppUiManifest {
    schemaVersion: 1;
    dir: string;           // 规范化相对路径，禁止绝对路径、\、.、..、空段、NUL
    index?: string;        // 默认 "index.html"，解析后不得离开 dir
    spaFallback?: boolean; // 默认 false；仅对导航请求且无静态扩展名路径回退至 index
  }
  ```
  - 位于 Bundle 根目录，UTF-8 JSON，硬上限 `64 KiB`；缺失返 `404`（Fail-Closed，绝不暴露纯后端 App 源码），存在但非法返明确配置错误；
  - URL 路径先按 `/` 分段再严格 `percent-decode` 一次，解码后含分隔符或非法段直接拒绝；`appId` 继承 L1 正则 `^[a-z0-9][a-z0-9._-]{0,63}$`；开启 `spaFallback` 时由 SDK/构建工具约定 App mount base。
- **CSP 与同源信任边界**：
  - 默认 CSP：`default-src 'self'; connect-src 'self' <gateway-ws-origin>; img-src 'self' blob: data:; media-src 'self' blob:; style-src 'self' 'unsafe-inline'; object-src 'none'; worker-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'self'`（`connect-src` 锁定当前 Gateway 精确 WS/WSS Origin，禁用通配 `ws: wss:`；默认禁用 Service Worker 防超生命周期驻留）；
  - 同源存储：全 App 属同一浏览器信任域（契合 Boundary A），L2a Web SDK 约定键前缀 `ipab:app:<appId>:*`（防撞键约定，非安全 ACL）。
- **MCP Apps 双运行环境、单资产来源**：
  - Gateway Web（`/apps-cid/*` + Cookie/mTLS + Gateway SDK）与 MCP Apps（`ui://` Resource + `text/html;profile=mcp-app` + 宿主 sandbox iframe + `postMessage` Bridge）**共享同一份 Bundle 前端构建产物，不共享浏览器认证上下文**；
  - 绝不将 Local Cookie 降级为 `SameSite=None`，绝不向外部 iframe 透传 Owner Bearer，默认不放开 `/apps-cid/*` 的外部 `frame-ancestors`。

---

### 3.3 端点 3：HTTP MCP（Streamable HTTP）
- **端点**：`/mcp`，直接复用 `ipab-mcp-core` 与 `ipab-policy`；默认挂在 Remote mTLS 监听（本机监听可按显式配置开启，策略强制走 `Agent` 而非 `LocalOwner`）。
- **协议版本显式冻结（禁止两代语义混写或静默降级）**：
  - **主契约（默认）：MCP `2026-07-28` 无状态 Streamable HTTP**
    - 完整规范性继承 MCP `2026-07-28` Streamable HTTP 线协议（`POST /mcp`、`GET`/`DELETE` 返 `405`、无协议级 Session 与 `initialize` 握手、`MCP-Protocol-Version` / `Mcp-Method` / `Mcp-Name` 请求头与 `_meta` 一致性校验、`subscriptions/listen` 变更通知、请求级 SSE 与断连取消语义）；本文仅叠加 IPAB 的认证、策略、预算与 L1 映射。
  - **可选兼容 Profile（显式配置开关）：MCP `2025-11-25` Streamable HTTP**
    - 仅用于兼容尚未升级至 `2026-07-28` 的既有宿主/SDK；完整实现 `Uninitialized → Initializing → Initialized → Active → Expired / Deleted / GatewayRestarted` 状态机：Session ID 仅在初始化成功后签发、强绑定认证主体且不替代 Owner 鉴权、数量与空闲 TTL/并发 SSE 有界、缺必要 Session ID 返 `400`、失效返 `404`、单向消息返 `202`、未开独立 SSE 时 `GET` 返 `405`、`DELETE` 释放关联订阅与 SSE。

---

## 4. `ipab-policy` 单一权威裁剪矩阵（默认拒绝白名单）

全部 3 类端点统一经过 `ipab-policy::authorize(profile, action)`：

| L1 方法 / 能力 | `LocalOwner` | `RemoteOwner` / `Agent` |
|---|---|---|
| `system.info` | 允许 | 允许 |
| `system.gc` | 允许 | **拒绝**（`auth.forbidden`） |
| `fs.stat` / `fs.list` / `/content/*` / `/car/*` | 允许（三 Root） | 允许（三 Root 只读） |
| `fs.write` | `shared`、`local`（`applications` 恒拒） | **仅 `shared`**（写 `local`/`applications` 返 `auth.forbidden`） |
| `/streams/upload` | 允许 | 允许（写暂存区，附远端配额；挂入 Root 仍受 `fs.write` 限制） |
| `fs.importPath` / `fs.exportPath` | 允许 | **拒绝** |
| `app.list` | 允许 | 允许 |
| `app.install` / `app.uninstall` | 允许 | **拒绝** |
| `registry.list` / `get` / `resolve` | 允许 | 允许 |
| `registry.set` / `delete` | 允许 | **拒绝** |
| `service.list` / `get` | 允许 | 允许 |
| `service.set` / `delete` / `enable` / `disable` | 允许 | **拒绝** |
| `instance.start` / `list` / `get` / `request` / `notify` | 允许 | 允许（Remote `instance.start` 受频率与存活实例预算约束） |
| `instance.stop` | 允许 | **仅 `onDemand`**（同 L1 连接语境先调 `instance.get` 核验 `result.instance.kind == "onDemand"`；`service` 返 `auth.forbidden`） |
| `events.subscribe` / `unsubscribe` | 允许（仅 `/ws`） | 允许（仅 `/ws`） |
| `instance.hello` / `events.publish` / `fs.*Stream` | **禁止** | **禁止** |

---

## 5. Gateway 生命周期、L1 能力协商与分层资源预算

### 5.1 启动协商与状态机
```text
Starting → Ready ⇄ Degraded
              ↘ Draining → Stopped
```
- 启动及重建 L1 连接上下文时必调 `system.info`：校验运行时 SemVer `apiVersion` 兼容性，并读取 L1 动态上限（`maxFrameBytes`、`maxRelayFrameBytes`、`maxStreamBytes`、`maxStreamFrameBytes`、`maxConcurrentStreams`）；Gateway 本地预算只能更严格，绝不超过 L1；L1 未就绪时进入 `Degraded` / 返 `503`，不伪装就绪。
- L1 断开时：中止关联 Transfer、关闭关联 WS、废弃受影响连接、不缓存旧 `instance.get` 判定、不自动重试未确定结果的写操作；Gateway 自身重启绝不主动停止 L1 内的 App Instance 或 Service。

### 5.2 分层预算与资源隔离
```text
global
  ├─ listener (local / remote)
  │   ├─ principal (authenticatedDevice / localSession)
  │   │   ├─ concurrentRpc / concurrentWs / concurrentTransfers
  │   │   ├─ transferBytesPerSecond / pendingOutputBytes
  │   │   └─ remoteInstanceStartRate (RemoteOwner)
  └─ l1ConnectionPool
      ├─ maxConnections (控制面与裸流池隔离，防长 CAR 阻塞交互 RPC)
      └─ streamsPerConnection <= system.info.limits.maxConcurrentStreams
```
所有等待队列均有界且带超时。

---

## 6. 冻结验收矩阵（17 项核心契约门禁）

| 级别 | 验收场景 | 必达结果 |
|---|---|---|
| P0 | `fs.stat` 后 Root 被并发覆盖 | 普通文件 ETag、`Content-Range` 与响应体恒同 CID；CAR 导出支持 file/directory/bundle |
| P0 | 下载最后一帧后 L1 `finishStream` 失败 | HTTP 不被判定为完整成功，响应体末尾不拼 JSON 错误 |
| P0 | 上传客户端断连与 `finishStream` 并发 | 唯一终结者互斥，无重复收尾 |
| P0 | 单 L1 控制连接已有 4 个 Transfer | 第 5 个不突破 L1 预算，按池调度或拒绝 |
| P0 | `POST /rpc` HTTP 提前断开 | 对应 L1 控制连接立即废弃关闭，绝不归池污染后续请求 |
| P0 | 两个 WS 使用相同 JSON-RPC `id` | 响应与订阅完全隔离 |
| P0 | WS 慢消费者导致权威事件积压 | 触发重同步或断开，绝不静默丢弃权威事件 |
| P0 | L1 重启后以旧 `cursor` 重订阅 | 按 L1 规则返回 `events.resyncRequired` |
| P0 | App 卸载后携带旧 ETag 请求 `/apps-cid/*` | 先复核鉴权与安装准入返回 `404`，不直接 `304` |
| P0 | 并发两次消费同一 Bootstrap Code | 恰好一次成功，且 `next` 不可被篡改 |
| P0 | Remote 浏览器 mTLS 导航与 WS | mTLS、公开 Authority 与精确 `Origin` 校验全生效 |
| P0 | MCP Apps 宿主禁用第三方 Cookie | 通过 `ui://` + 宿主桥正常运行，不依赖 Gateway Cookie |
| P0 | MCP 官方 SDK 互操作 | 与选定协议版本 Profile（`2026-07-28` / `2025-11-25`）完全一致 |
| P1 | 空文件、首尾字节、后缀 Range、`HEAD`、`If-None-Match` | `200`/`206`/`304`/`416` 及字节长度准确；空文件 CAR 合法 |
| P1 | `/apps/<appId>/` 页面加载期间 App 重装 | `307 → /apps-cid/<appCid>/?appId=<appId>` 锁定资产且保留 `appId` |
| P1 | Remote 调用 `instance.stop` 停止 `service` 实例 | 返回 `auth.forbidden`（`-32001`） |
| P1 | 上传成功但未调 `fs.write` 挂入 Root | 透传 `stagingExpiresAt`，不自动写入任何 Root |
