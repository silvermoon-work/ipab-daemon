# ipab-daemon

`ipab-daemon` 是 IPAB（InterPlanetary Artifact Bench）的全 Rust 单二进制 L0+L1 运行时（`ipabd`）。

## 项目定位

`ipab-daemon` 将原双进程架构收敛为单一 Rust 运行时，采用清晰的同进程分层设计：

- **L0 `core`（纯库层）**：零网络、零守护、零 Trust 感知的可嵌入 Rust 库，专注于内容寻址存储（`Content`）与受管进程执行（`Session`）。
- **L1 `host`（运行时层）**：与 `core` 编译进同一二进制 `ipabd`，独占 `core` 并统一负责**双链 Trust 权威**、**高阶签名包解壳与校验**、Workbench / Service / Activity 编排、本地控制面 IPC（UDS / Named Pipe）、按需回环 Web Host 与可选 mTLS Gateway。

外围生态（CLI、stdio MCP Server、App SDK、Web UI 与 Tray）保持独立轻薄，通过唯一的本地 IPC 控制面与 `ipabd` 交互。

## 运行 `ipabd`

```text
cargo build --release --bin ipabd
ipabd --state-dir <绝对路径> [--node <Node.js 可执行文件的绝对路径>]
```

状态目录须位于本机磁盘、父目录已存在且不经过符号链接或重解析点。建议给出一个尚不存在的短路径，由 `ipabd` 创建私有目录；已有目录必须限制为当前用户访问。`daemon.lock` 文件会保留，独占锁本身随进程释放。`content/` 持有 `shared`、`local`、`applications` 三棵树，`host/host.sqlite3` 保存宿主配置，`instances/` 保存实例工作区。

| 平台 | 控制面 | 数据面 | 优雅关停 |
| --- | --- | --- | --- |
| Linux / macOS | `<state-dir>/run/ipabd.sock` | `<state-dir>/run/ipabd-data.sock` | `SIGINT` / `SIGTERM` |
| Windows | `\\.\pipe\ipabd-<hash>` | `\\.\pipe\ipabd-data-<hash>` | `Ctrl+C` / `Ctrl+Break` |

Unix 的 `run/` 为 `0700`，两个 socket 为 `0600`。Windows 管道只授权当前用户 SID、拒绝远程客户端，使用字节模式；`<hash>` 是 `u32 LE SID长度 || 二进制SID || u64 LE 卷序列号 || 16字节 FILE_ID_INFO.FileId` 的 SHA-256 小写十六进制。控制端点运行 NDJSON JSON-RPC；数据端点由 `fs.openStream` 返回，按[裸流协议](./docs/l1/api.md#42-fs单一-contentstore-三-root-内容树--路径直通--独立裸字节流数据面)使用一次性票据。

受管 App 使用 Node.js 22+：优先使用 `--node`，否则启动时从绝对 `PATH` 条目解析本机可执行文件；支持 `.mjs` 入口及固定 Node shebang，不经 shell。无法解析解释器时内容和配置功能仍可用，相关 App 启动会返回错误。进程通过 stdin 单行 `{endpoint,ticket}` 启动，在控制端点完成 `instance.hello` 后就绪。

异常退出后，守护进程先查证旧进程树已收敛，再补完卸载并清理失效配置，最后才绑定两个端点并恢复启用的 Service。`supervision/` 是恢复证据，不是缓存；不可删除后强行重启。Unix 的 `epoch.json` 记录应有的实例登记集合；单条登记缺失时也会拒绝启动，需还原有效登记后再重试。若无法查证旧 Unix 进程组，请先在外层确认残留进程已完全清理，再保留原记录重试。旧候选的 Unix v1 监督格式不能证明集合完整，不会自动接受。迁移或回退须先关停、确认进程树为空并备份整个状态目录。此机制管理同用户的合作式 App，不是恶意程序沙箱。

协议以 [L1 API](./docs/l1/api.md) 和 [OpenRPC](./docs/l1/openrpc.json) 为准。集成测试使用真实二进制、系统端点及 Node 进程；运行 `cargo test -p ipabd --features test-checkpoints --test e2e` 可同时执行故障恢复场景。发布构建不启用该测试 feature。

## 许可证

本项目采用 [MIT License](./LICENSE)。
