# ipab-daemon

`ipab-daemon` 是 IPAB（InterPlanetary Artifact Bench）的全 Rust 单二进制 L0+L1 运行时（`ipabd`）。

## 项目定位

`ipab-daemon` 将原双进程架构收敛为单一 Rust 运行时，采用清晰的同进程分层设计：

- **L0 `core`（纯库层）**：零网络、零守护、零 Trust 感知的可嵌入 Rust 库，专注于内容寻址存储（`Content`）与受管进程执行（`Session`）。
- **L1 `host`（运行时层）**：与 `core` 编译进同一二进制 `ipabd`，独占 `core` 并统一负责**双链 Trust 权威**、**高阶签名包解壳与校验**、Workbench / Service / Activity 编排、本地控制面 IPC（UDS / Named Pipe）、按需回环 Web Host 与可选 mTLS Gateway。

外围生态（CLI、stdio MCP Server、App SDK、Web UI 与 Tray）保持独立轻薄，通过唯一的本地 IPC 控制面与 `ipabd` 交互。

## 当前状态

仓库目前处于架构设计冻结阶段，尚未初始化 Rust Workspace 代码骨架。完整设计请参阅：

- [架构设计文档](./docs/architecture.md)

## 许可证

本项目采用 [MIT License](./LICENSE)。
