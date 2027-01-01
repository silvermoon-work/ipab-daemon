# L0 `core` 实现阶段并发与多根验收矩阵（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**
> **导航**：[L0 Core 总览](./README.md) · [types.md](./types.md) · [store.md](./store.md) · [instance.md](./instance.md) · [invariants.md](./invariants.md) · [总体架构](../architecture.md) · [文档总索引](../README.md)

以下 19 项基础并发/恢复、`InstanceIo` 惰性绑定与 P1 生命周期边界场景，以及 14 项对等多根验收测试（**MR-01** ~ **MR-14**，共计 33 项）共同构成 L0 `core` 建仓实现后的核心验收测试门槛。

---

## 1. 基础并发、恢复、`InstanceIo` 与 P1 生命周期边界验收测试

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

---

## 2. 对等多根与零根验收测试（MR-01 ~ MR-14）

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
