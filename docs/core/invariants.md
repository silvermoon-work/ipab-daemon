# L0 `core` 跨库并发不变量与 L1 装配范例（v0.1）

> **状态**：**已冻结（v0.1 Frozen，已通过架构 Sign-off）**
> **导航**：[L0 Core 总览](./README.md) · [types.md](./types.md) · [store.md](./store.md) · [instance.md](./instance.md) · [acceptance-matrix.md](./acceptance-matrix.md) · [总体架构](../architecture.md) · [文档总索引](../README.md)

---

## 1. 核心并发、锁序与威胁模型不变量

1. **全局锁序红线（杜绝死锁）**：
   - `ipab-core-instance` **绝不**在持有活跃表锁或实例状态锁的情况下调用任何 L1 回调（`BundleSource`、`RuntimeAdapter`、`InstanceEventSink`）；
   - `ipab-core-store` 的 `RootEventHook` 必须非阻塞、不可重入（严禁在回调内重入 `ContentStore` 或等待业务锁）；
   - L1 `TrustMonitor` 在持有 `TrustGate` 锁期间只做状态核验与标定待杀集合，**必须释放 `TrustGate` 锁后再 `await kill(instance_id)` / `stop(instance_id, deadline)`**。
2. **启动能力可撤销、内部 8 态机与确定性清理顺序不变量**：
   - 实例内部槽位严格维护 8 态状态机：`Preparing → Spawnable → Spawned → Running`，`Spawned`/`Running` —`stop`→ `Stopping` —`kill`/`deadline`/自然退出→ `Terminating` → `Exited`，以及 `Preparing`/`Spawnable` —`cancel`/`error`/`timeout`/`panic`/`shutdown`→ `Revoked` → `Exited`；所有取消、超时、错误、panic、`shutdown_all` 路径均在同一锁内撤销未消费的 `Spawnable` 能力；`spawn()` 成功即把 OS 进程树与管道所有权留存在 L0 内部；
   - `launch()` 完成后仅当 `instance_id` 匹配、`generation` 匹配、`state == Spawned` 且无已受理停止/终止请求时，方推进至 `Running` 并绑定 `InstanceIo`；若在 `Spawned` 态未被取消/停止即自然退出，合法 `SpawnReceipt` 仅用于授权未放弃的 `stdout`/`stderr` 进入 `io_drain_timeout`（自交接时刻起算，仍受 `launch_timeout` 制约）有界排空而不推进至 `Running`；其余一切已停止/已取消/已强制撤销场景下的迟到 `SpawnReceipt` 一律丢弃；
   - **退出路径进入 `Terminating` 后的确定性清理顺序**：
     - **强制撤销**（取消/失败/`kill`/`deadline`/`shutdown_all`）：**进入 `Terminating` → 原子禁止新写入并立即撤销全部 `InstanceIo`（`stdin`/`stdout`/`stderr`）唤醒挂起读写 → 终止并回收残留进程树 → 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 `ClosureGuard` → 交付预留槽位的唯一 `on_exit`**；
     - **自然退出**：**进入 `Terminating` → 立即关闭 `stdin` → 终止并回收残留子进程树 → 对未放弃的 `stdout`/`stderr` 执行上限为 `io_drain_timeout` 的有界传输排空（到期硬截断并撤销剩余 `InstanceIo`）→ 释放剩余底层管道资源 → join worker → 删除工作区 → 释放 `ClosureGuard` → 交付预留槽位的唯一 `on_exit`**；
   - 每路流绑定前的 `shutdown()` / `Drop` 均不可逆记录，绝不在绑定时复活；L1 未读取 `stdout`/`stderr` 或长期持有 `InstanceIo` 绝不阻塞上述清理步骤或延长实例生命周期；
   - `InstanceManager` 通过 `Open → Closing → Closed` 线性化阻断关闭期间的并发 `start()`。
3. **威胁模型边界（诚实界定 OS 能力）**：
   - L0 的进程树监督（Windows `CREATE_SUSPENDED` → 无逃逸 `KILL_ON_JOB_CLOSE` JobObject → `ResumeThread`；Unix `setpgid(0, 0)` + `killpg(..., SIGKILL)`）与只读物化（拒绝符号链接、`..` 与绝对路径，文件/目录设只读）旨在提供**面向合作受管应用的进程树清理与防意外写入保护**；
   - 在单用户同 UID 桌面下，Unix 子进程理论上可通过 `setsid()` 脱离 `pgid`，同 UID 进程亦可修改自身拥有文件的权限，且 **Unix 宿主自身异常崩溃（`SIGKILL`）时 `setpgid` 不会自动回收子进程**（需由外层 service manager 如 `systemd` cgroup 或下次启动兜底）；因此 L0 **不宣称**上述机制构成对抗恶意本地代码的 OS 容器级沙箱。
4. **受控最小环境不变量**：`ProcessSpawner` 默认清空父进程环境变量，仅保留运行所需最小系统基线（如 Windows 的 `SYSTEMROOT`/`COMSPEC`、POSIX 的最小 `LANG` 等）及 `CommandSpec.extra_env`，**绝不注入 `IPAB_KERNEL_ENDPOINT` 或任何隐蔽控制面凭证**。
5. **所有权链与 Store 物理隔离不变量**：
   - **通用 L0 不变量**：任意两个独立的 `ContentStore` 实例之间零共享块库、根表、缓存、保护集合（Pin / `staging_ttl` / `old_head_grace` / 写屏障）与 GC 队列，与实例数量和上层业务角色无关；完整内部所有权链为 `CapturedReader → Arc<ProtectionHandle>（内部）→ Arc<StoreInner> → 目录独占文件锁`，确保锁与 Pin 持续到最后一个依赖对象释放。
   - **L1 部署说明**：L0 原生支持多 `ContentStore` 物理隔离，亦可由 L1 在单一 `ContentStore` 内通过多对等 Root 组织不同写权限区域（当前 L1 采用单一 `ContentStore` + `shared` / `local` / `applications` 三独立 Root 方案，见 [L1 需求与方案思路](../l1/requirements-and-approach.md)）。

---

## 2. L1 (`ipab-host`) 装配示例（概念代码）

```rust
// 1. 装配两个完全对等的 ContentStore（非泛型），共享同一个 L1 有序事件总线
//    注意：ContentStore::open() 永不隐式创建任何 Root（新建目录打开后为 0 根）。
let shared_store = ContentStore::open(StoreConfig {
    clock: clock.clone(),
    event_hook: Arc::new(HostRootEventHook::new(StoreSlot::Shared, event_bus.clone())),
    ..StoreConfig::new(state_dir.join("content/shared"))
})?;

let private_store = ContentStore::open(StoreConfig {
    clock: clock.clone(),
    event_hook: Arc::new(HostRootEventHook::new(StoreSlot::Private, event_bus.clone())),
    ..StoreConfig::new(state_dir.join("content/private"))
})?;
// L1 按需显式调用 create_root(None) 创建完全对等的普通 Root，
// 并在 host.sqlite3 中将逻辑挂载点（如 "workbench.shared"、"workbench.private"）
// 映射到 (store_identity, root_id)，同时独立维护临时根 TTL 租约与创建意图。
// 启动恢复时对未知根默认隔离，绝不凭集合差自动删除。

// 2. 启动实例（L1 生成宿主生命周期内永不复用的 InstanceId，先以 Pending 态预登记到 TrustMonitor）
let instance_id = InstanceId(uuid::Uuid::new_v4());
trust_monitor.register_pending(instance_id, grant.clone());
let started = match instance_manager.start(
    instance_id,
    StartSpec { app_cid, app_args, stdio },
) {
    Ok(started) => started,
    Err(err) => {
        trust_monitor.unregister(instance_id);
        return Err(err.into());
    }
};
// started.io 中的 stdin/stdout/stderr 已按 StdioConfig 独立装配，可立即挂载至 L1 协议驱动
// （NDJSON / MCP JSON-RPC）与 L1 日志采集器（内存环形缓冲 / 磁盘日志 / SSE 推送），
// 在 Starting 期间挂起读写、进入 Running 自动绑定底层管道，零短命进程竞态；
// 若在 register_pending 与 start() 之间刚好收到 Revoke（TrustMonitor 将其标为 Cancelled），
// 立即补发 kill(instance_id) 兑现提前取消语义：
if trust_monitor.is_cancelled(instance_id) {
    let _ = instance_manager.kill(instance_id).await;
}

// 3. 在 L1 侧组合「TrustGate + TrustMonitor + 运行时白名单注册表」实现 RuntimeAdapter
impl RuntimeAdapter for HostRuntimeAdapter {
    fn launch<'a>(
        &'a self,
        ctx: LaunchContext,
        spawner: ProcessSpawner,
    ) -> BoxFuture<'a, Result<SpawnReceipt, LaunchError>> {
        Box::pin(async move {
            // (a) L1 解析入口运行时可执行命令（例如 Shebang / .mjs 默认回落 Node >= 22）
            let spec = self.registry.resolve_command(&ctx)
                .map_err(|e| LaunchError::Rejected(e.to_string()))?;
            // (b) 持有 TrustGate 锁同时核验「当前授权有效」与「该 instance_id 预登记仍处于有效未取消状态」
            //     （缺失、已取消或已终结的预登记一律拒绝；Cancelled 对同一 InstanceId 不可逆，即使后续重新授权也不得复活）；
            //     校验通过后在锁内调回 L0 统一受管拉起，进程与管道所有权直接留在 L0，返回不透明 SpawnReceipt
            let _trust_guard = self.trust_gate
                .authorize_and_bind(ctx.instance_id, &ctx.app_cid)
                .map_err(|e| LaunchError::Rejected(e.to_string()))?;
            // 无损映射 ProcessSpawner::spawn() 错误（绝不将 SpawnFailed / Cancelled 扁平化为 Rejected）
            spawner.spawn(spec).map_err(|err| match err {
                InstanceError::Cancelled => LaunchError::Cancelled,
                other => LaunchError::SpawnFailed(other.to_string()),
            })
            // 函数返回即自动释锁；若进入 Running，L0 自动将管道绑定到 start() 返回的 StartedInstance.io；
            // 优雅停止时 L1 计算统一单调 deadline 并同时驱动协议关闭/`stdin.shutdown()` 与 `stop(instance_id, deadline)`；
            // Revoke 时 TrustMonitor 在锁内标定待杀列表，释锁后直接调用 kill(instance_id)（不等待应用协议）。
        })
    }
}
```
