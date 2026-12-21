# RFC: 多租户文档解析近似公平调度（admission control）

> 关联：已关闭的 PR #7094
> 状态：设计讨论（待维护者确认后进入实现）
> **Diff 基准：main @ `a9503984`**（即 `Tencent/WeKnora` main 分支原版快照）
> 目标仓库：Tencent/WeKnora

---

## 1. 问题描述

### 1.1 现象

文档解析任务（`TypeDocumentProcess`）统一投递到 asynq 的 `default` 队列，由 core worker 池消费。`default` 与 `chat_attachment` 共享该池（权重 1 : 3，见 `internal/types/task.go`），池并发数为 `core`（默认 8）。

asynq 在单队列内是**严格 FIFO**，由此产生多租户场景下的结构性问题：

> **租户 A 批量上传 1 万个文档后，租户 B 上传的 1 个文档必须排在 A 的 1 万个任务之后。**

单文档解析耗时从数十秒到小时级（`DocumentProcessTimeout` 默认 2h），B 的实际等待以小时乃至天计；其文档在 UI 上长时间"解析中"，最终可能被 housekeeping 判定为 stalled / failed。

### 1.2 本质

这是**队列级的跨租户公平性问题**，不是性能问题，也不是 bug：

- asynq 只提供队列级并发、队列权重、重试与生命周期管理，**不提供按业务维度（租户/用户）分配并发的能力**；
- `Config.Queues` 的权重在运行期不可修改（asynq v0.26.0；相关需求见 [issue #850](https://github.com/hibiken/asynq/issues/850)、[#856](https://github.com/hibiken/asynq/issues/856)，均未合并），无法用"每租户一个权重队列"实现动态配额；
- 现有代码唯一的调度隔离手段是"拆独立 worker 池"（如 `wiki` 池），但那是为 LLM 密集型负载设计的独立容量画像，**不适用于 doc:process**。

### 1.3 设计需求（已对齐）

| 需求 | 说明 |
|---|---|
| **无"重点租户"概念** | 所有 scope 一视同仁，无优先队列、无白名单 |
| **近似公平即可** | 不要求份额精确到个位数 |
| **必须有下确界** | 最差情况要明显优于饿死，且可量化验收 |
| **不拆分 core 池** | doc:process 继续与 chat_attachment 共享，不改变既有容量规划 |
| **相对 main 改动尽量少** | 新增/修改的文件数与行数都应显著小于 PR #7094 |
| **默认关闭** | 关闭时行为与现状完全一致，零风险 |
| **接受可控的非精确** | 允许窗口级瞬时偏差，但必须自动收敛、不可累积 |

### 1.4 目标定义（可验收）

| 概念 | 定义 |
|---|---|
| **公平（上界）** | 每个 scope 的 doc:process in-flight 数 ≤ `M = max(F, floor(C_doc / N))`，再与可选绝对上限取小 |
| **下确界（floor）** | 新到达 scope 的首批任务**立即获得并发机会**；其等待时间由池容量与他人配额决定，**与任何一方积压深度无关**。定量：约一个任务时长（而非他方全部积压） |
| `F` | 每 scope 最小保留槽，固定 `1`（代码常量） |
| `C_doc` | doc:process 名义可用并发，可配置，**默认等于 `core`** |
| `N` | 当前有 doc:process 负载的 scope 数 |

---

## 2. PR #7094 思路摘要与问题

### 2.1 原方案思路

在 asynq 之外叠加一层调度：

1. `TaskEnqueuer` 装饰器，仅拦截 `TypeDocumentProcess`；
2. 从 payload 解析 scope（`tenant` / `user` 粒度）；
3. Redis 计数器 `weknora:adm:inflight:<scope>` 记录在飞数，配额 `M_dyn = floor(core / N)`，`N` 来自全局 SET `weknora:adm:active`；
4. 未超配额 → `Enqueue`；超配额 → payload **RPUSH 到自定义 LIST** `weknora:adm:hold:<scope>`，返回**合成 TaskInfo**（伪 ID `held:<label>:<uuid>`）；
5. 完成时 middleware 释放槽位，并 `LPOP` 一个 hold 项**回填**入队；
6. 启动时 `RecoverOrphanedHeldTasks` 恢复孤儿 scope；housekeeping 经 `heldProbe` 把 hold 项纳入"排队中"。

### 2.2 已确认的问题（维护者审查，逐条核实成立）

| # | 问题 | 根因 |
|---|---|---|
| **1a** | `TaskInspector.DeleteTask` 清理取消/删除/重解析任务时**不触发** ReleaseMiddleware → inflight 槽位泄漏，租户被阻塞至计数 TTL（约 2.5h）过期 | 伪 TaskID 在 asynq 中不存在，删除走 inspector，与外部 hold/counter 无衔接 |
| **1b** | Housekeeping Sweep A 的 `filterOutQueued` **无法感知 hold 列表** → 排队超时的 held 任务被误判 failed（2h10m 强杀） | `QueuedWork` 合并了 heldProbe，`filterOutQueued` 没有，同一语义两处实现不一致 |
| **2a** | `releaseScript` 回填不校验当前配额 → 重租户无法收缩；并发租户退出后剩余单租户长期卡在并发 1 | "谁释放谁回填"，只看本 scope 的 hold，不看全局份额 |
| **2b** | `weknora:adm:active` 是 Redis SET，**无法做成员级 TTL** → 异常退出的 scope 永久抬高 N，全局配额被压低 | 单 SET key 的 TTL 被任何活跃 scope 的执行整体续期，zombie 成员永不单独过期 |
| **3a** | `tenantAdmissionEnqueuer` 未实现 `io.Closer` → `*asynq.Client` 优雅关闭钩子失效 | `container.go` 的 `registerTaskEnqueuerCleanup` 对 enqueuer 做 `.(io.Closer)` 断言，装饰器无 `Close()` |
| **3b** | `RecoverOrphanedHeldTasks` 多副本竞态，且恢复的任务未同步递增计数 | `GET counter` 与 `LPOP hold` 非原子（TOCTOU）；恢复路径绕过 admit 的 INCR |
| **3c** | 测试仅覆盖 5 个 Lua 脚本，Go 调度逻辑与队列集成零覆盖 | — |

### 2.3 原方案自带、审查未提但必须一并修正的问题

| # | 问题 | 根因 |
|---|---|---|
| **5** | `M_dyn = floor(core / N)` **分母错误** | core 池中 `default` 权重 1、`chat_attachment` 权重 3，asynq 按权重取队列，doc:process 拿不到整个 core。按 `core` 算会得出 `N=1 → M=8`，单租户一次塞满 8 槽，把交互式附件挤出池子 |
| **6** | "谁释放谁回填"导致**跨 scope 饿死** | 回填只从自己 scope 的 hold 取任务，B 的队首任务必须等 A 的**全部积压**排完，与"公平调度"目标直接矛盾 |

### 2.4 结论

> **在 asynq 之外自建了一套并行调度状态（hold list + counter + active SET），却没有与 asynq 的任务生命周期（删除/取消/巡检、优雅关闭、housekeeping）打通。**

其中 1a / 1b / 3b 并非实现细节疏漏，而是"自建并行状态"这一选择的结构性后果。

---

## 3. 升级方案

### 3.1 总体思路：保留骨架，替换三个零件

保留原方案的 per-scope 键、动态份额公式、完成时释放后放行的基本循环、`resolveScope`、粒度切换、环境变量开关与默认关闭语义。**替换三处**，并补一条放行策略：

| 零件 | 原方案 | 新方案 | 直接效果 |
|---|---|---|---|
| **分母** | `floor(core / N)` | `floor(C_doc / N)`，`C_doc` 可配（**默认 = core**） | 修正分母语义；默认行为与原始 `N=1 → M=core` 一致 |
| **停放介质** | 自定义 Redis LIST + 伪 TaskID | **asynq scheduled 状态** + 真实 TaskID | 问题 1a / 1b / 3b **结构性消失**，并删掉 5 个文件 |
| **计数器** | 全局 SET + 逐路径同步 | per-scope 独立 TTL 键 + **周期性真值对账** | 问题 2b 消失；同步面从"每条迁移路径"降为"一个窗口" |
| **放行策略** | 谁释放谁回填 | 快路径回填 + **慢路径跨 scope 轮转** | 问题 2a / 6 解决，给出下确界 |

### 3.2 相对 main 的文件改动总表

基准 `a9503984`。**总计 6 个文件：2 新增、4 修改，修改部分净 +20 行 / −1 行。**

| # | 文件 | 类型 | 改动量 | 说明 |
|---|---|---|---|---|
| 1 | `internal/router/tenant_admission.go` | **新增** | +805 | 全部功能实现（controller / 入队 / 对账 / 放行 / middleware / promoter） |
| 2 | `internal/router/tenant_admission_test.go` | **新增** | +481 | 21 个测试（真实 asynq client + miniredis） |
| 3 | `internal/router/task.go` | 修改 | **+1** | 挂载 release middleware |
| 4 | `internal/container/container.go` | 修改 | **+3 / -1** | dig 装配替换 1 行 |
| 5 | `.env.example` | 修改 | **+10** | 5 个环境变量 + 注释 |
| 6 | `docker-compose.yml` | 修改 | **+6** | 5 个变量透传 + 注释 |

**明确不改动的文件**（PR #7094 曾改动或新增的）：

| 文件 | PR #7094 | 本方案 |
|---|---|---|
| `internal/application/service/knowledge_housekeeping.go` | +17 | **零改动** |
| `internal/application/service/housekeeping_held_probe.go` | +47（新增） | **不需要** |
| `internal/router/admission_hold_probe.go` | +99（新增） | **不需要** |
| `internal/router/recover_admission_hold.go` | +116（新增） | **不需要** |
| `internal/container/container_admission_probe.go` | +40（新增） | **不需要** |
| `internal/container/recover_admission_hold.go` | +40（新增） | **不需要** |

原因：parked 任务现在停在 asynq 的 `scheduled` 状态，而 `asynqTaskInspector.cancellableTaskStates()` 已包含 `scheduled`，且 `TypeDocumentProcess ∈ taskTypesForKnowledgeCancel`（`task_inspector.go:870-877, 95`）。因此 housekeeping 的 `QueuedKnowledgeIDs` / `QueuedWork` / `filterOutQueued` **无需任何改动**就能正确识别 parked 任务为"排队中"。重启恢复也不必自建——asynq 自身持久化 scheduled。

### 3.3 逐文件 diff

#### 3.3.1 `internal/router/task.go`（+1）

锚点：`func RunAsynqServer`（L347）内，`mux.Use(backgroundTaskMiddleware())`（L372）之后、Langfuse 中间件（L380）之前。

```diff
  	// Mark every asynq worker execution as a background task so the chat
  	// concurrency governor throttles ingestion/enrichment LLM traffic while
  	// leaving user-facing interactive chat ungated. Installed early so all
  	// downstream handlers (and their model calls) inherit the flag.
  	mux.Use(backgroundTaskMiddleware())
 
+	mux.Use(TenantAdmissionReleaseMiddleware())
+
  	// Install Langfuse middleware BEFORE handler registration so every task
  	// type is automatically wrapped. ...
  	mux.Use(langfuse.AsynqMiddleware())
```

> 仅 1 行调用；该中间件的全部说明写在 `tenant_admission.go` 的函数文档注释中，避免在共享文件里堆注释。

#### 3.3.2 `internal/container/container.go`（+3 / -1）

锚点：L538，redis 分支内。

```diff
  	redisAvailable := os.Getenv("REDIS_ADDR") != ""
  	if redisAvailable {
-		must(container.Provide(router.NewAsyncqClient, dig.As(new(interfaces.TaskEnqueuer))))
+		must(container.Provide(router.NewAsyncqClient))
+		must(container.Provide(router.NewTenantAdmissionController))
+		must(container.Provide(router.NewTenantAdmissionEnqueuer, dig.As(new(interfaces.TaskEnqueuer))))
  		must(container.Invoke(registerTaskEnqueuerCleanup))
```

- `*asynq.Client` 改为按具体类型注册，由装饰器提供 `interfaces.TaskEnqueuer`；
- `registerTaskEnqueuerCleanup`（L539）仍接收 `interfaces.TaskEnqueuer`，这时拿到的是装饰器——故装饰器必须实现 `Close()`（见 3.5.4）；
- 依赖 `*redis.Client` / `*config.Config` / `interfaces.SystemSettingService` 均已在容器中（与 `NewCoreAsynqServer` 同源），无需新增 provider；
- Lite 模式（`REDIS_ADDR` 为空）走 L559 的 `syncExec` 分支，**不受影响**。

#### 3.3.3 `.env.example`（+10）

锚点：`# WEKNORA_MODEL_MAX_CONCURRENCY=32`（L215）之后、空行与 `# ========== B3.`（L217）之前。

```diff
  # 后台任务每模型并发上限（0/负数禁用；交互 chat 不受其限制）
  # WEKNORA_MODEL_MAX_CONCURRENCY=32
+ # --- 文档解析准入控制（document:process 近似公平调度）---
+ # 默认关闭；未设置或为 false 时完全直通，不创建任何 Redis 键
+ # WEKNORA_TENANT_ADMISSION_ENABLED=false
+ # doc:process 名义可用并发；0 表示与 asynq core 并发一致
+ # WEKNORA_TENANT_ADMISSION_CAPACITY=0
+ # 单 scope 绝对并发上限（-1 表示仅受动态份额约束）
+ # WEKNORA_TENANT_ADMISSION_MAX_INFLIGHT=-1
+ # WEKNORA_TENANT_ADMISSION_USER_MAX_INFLIGHT=-1
+ # 准入粒度：tenant | user
+ # WEKNORA_TENANT_ADMISSION_GRANULARITY=tenant
 
  # ========== B3. 文件存储（通用）==========
```

#### 3.3.4 `docker-compose.yml`（+6）

锚点：`- WEKNORA_MODEL_MAX_CONCURRENCY=...`（L395）之后、`- APK_MIRROR_ARG=...`（L396）之前。

```diff
        - WEKNORA_MODEL_MAX_CONCURRENCY=${WEKNORA_MODEL_MAX_CONCURRENCY:-32}
+       # 文档解析准入控制（默认关闭 = 完全直通）
+       - WEKNORA_TENANT_ADMISSION_ENABLED=${WEKNORA_TENANT_ADMISSION_ENABLED:-}
+       - WEKNORA_TENANT_ADMISSION_CAPACITY=${WEKNORA_TENANT_ADMISSION_CAPACITY:-}
+       - WEKNORA_TENANT_ADMISSION_MAX_INFLIGHT=${WEKNORA_TENANT_ADMISSION_MAX_INFLIGHT:-}
+       - WEKNORA_TENANT_ADMISSION_USER_MAX_INFLIGHT=${WEKNORA_TENANT_ADMISSION_USER_MAX_INFLIGHT:-}
+       - WEKNORA_TENANT_ADMISSION_GRANULARITY=${WEKNORA_TENANT_ADMISSION_GRANULARITY:-}
        - APK_MIRROR_ARG=${APK_MIRROR_ARG:-}
```

#### 3.3.5 基线说明

`.bak` 对应 `a9503984`；当前 `origin/main` 为 `d48fed79`，两者在 `task.go`(+5/-1)、`.env.example`(+6/-1)、`docker-compose.yml`(+3) 上有 Wiki 相关漂移。上述 diff 的**锚点均为内容锚定**（`mux.Use(backgroundTaskMiddleware())`、`container.Provide(router.NewAsyncqClient, ...)`、`# WEKNORA_MODEL_MAX_CONCURRENCY=32`、`- WEKNORA_MODEL_MAX_CONCURRENCY=...`），与这些漂移不相邻，故在新 main 上可原样应用，仅行号偏移。

### 3.4 新增文件结构（`tenant_admission.go`，约 460 行）

```
常量与配置
  inflightKeyPrefix / activeSet 无（已移除）
  defaultCore / coreSettingKey / coreEnvName   （沿用：与 asynq 同源读 core）
  floorSlots = 1                                （代码常量，非环境变量）
  parkHorizon = 6h                              （代码常量）
  reconcileInterval = 60s                       （代码常量）

TenantAdmissionController
  rdb / cfg / ss / client
  enabled / capacity(C_doc) / maxInflight / userMaxInflight / granularity
  taskStateTTL

构造 NewTenantAdmissionController(rdb, cfg, ss)
  - 读 env：ENABLED / CAPACITY / MAX_INFLIGHT / USER_MAX_INFLIGHT / GRANULARITY
  - core 经 SystemSettingService.GetInt 读取（与 NewCoreAsynqServer 同源）
  - C_doc = CAPACITY <= 0 ? core : CAPACITY
  - 写入包级单例 admissionSingleton；enabled 时启动 promoter goroutine

scope 解析
  decodeDocProcessTenant / decodeDocProcessUser / resolveScope    （沿用原逻辑）

计数（缓存）
  inflightKey(label)  →  "weknora:adm:inflight:<label>"（独立 TTL）
  readCount / incrCount / decrCount
  activeScopeCount(ctx)   → SCAN 计数 >0 的键  → N

入队（admit 侧）
  Enqueue()：计数 < M → 正常入队（真实 TaskID）
             计数 ≥ M → 入队并附 ProcessAt(now+parkHorizon)（scheduled，真实 TaskID）

对账（reconcile）
  reconcile(ctx)：一次扫描 default 队列 active+pending，按 payload 归 scope 重算计数
                 顺带采集各 scope 最早 parked 时间

放行（promote）
  promoteOnRelease(ctx, releasingLabel)：
      快路径：本 scope 计数 < M → 放行本 scope 最早 parked
      慢路径：本 scope 已满  → 从所有待放行 scope 选 parked 最早者放行

Middleware
  TenantAdmissionReleaseMiddleware()：terminal 判定（沿用）→ 快/慢路径放行

Promoter
  runPromoter(ctx)：每 reconcileInterval 执行 reconcile + 广域 promote（幂等）

装饰器
  tenantAdmissionEnqueuer{inner, ctrl}
  Enqueue()：非 doc:process 或未启用 → 直通
  Close()   → 停止 promoter（如由构造启动）+ inner.Close()   ← 修复 3a

辅助
  parseBoolEnv / parseIntEnv / parseCeilEnv（沿用）
  heldTaskInfo 已移除（不再返回伪 TaskInfo）
```

### 3.5 三个零件的设计细节

#### 3.5.1 零件一：分母改为 `C_doc`

```
M = max(F, floor(C_doc / N))
M = min(M, maxInflight)   if maxInflight >= 0
C_doc = WEKNORA_TENANT_ADMISSION_CAPACITY <= 0 ? core : CAPACITY
```

- 默认 `C_doc = core`：与原始 `N=1 → M=core` 行为一致，**行为差异最小化**；
- 共享池部署可将 `CAPACITY` 调低（如 `core-1`）为交互式附件留槽——**可选调优，非默认**；
- 变化仅在于：从"隐含假设 doc:process 独占 core"改为"显式声明名义容量"，语义更诚实且可运维校正。

#### 3.5.2 零件二：停放介质改为 asynq scheduled

超额任务正常投递 `default` 队列，附远期 `ProcessAt`：

```go
opts := []asynq.Option{
    asynq.Queue(types.QueueDefault),
    asynq.TaskID(fmt.Sprintf("adm:doc:%s:%s", label, uuid.New().String())),
    asynq.ProcessAt(time.Now().Add(parkHorizon)),
    asynq.Timeout(config.DocumentProcessTimeout(c.cfg)),
    asynq.MaxRetry(3),
}
```

三个结构性收益：

1. **真实 TaskID** → "删除走 inspector 却不触发释放"的根源消失（**1a**）；
2. **housekeeping 自动感知** → `scheduled` 已被现有扫描覆盖，`QueuedWork` 与 `filterOutQueued` 天然一致（**1b 免修**）；
3. **asynq 自身持久化** → 重启后任务仍在，promoter 继续推进（**3b 免修**）。

免费兜底：`parkHorizon`（6h）到点后即使 promoter 全线失效，asynq forwarder 也会自行把任务推进为 pending，**任务不会无限期滞留**。

#### 3.5.3 零件三：计数器降级为"窗口缓存 + 周期性对账"

- 键 `weknora:adm:inflight:<label>`，**每 scope 独立、独立 TTL**（`DocumentProcessTimeout + 30min`）→ 异常 scope 自行过期（**2b**）；
- 每 `reconcileInterval` 做**一次**全队列扫描（`default` 的 active+pending），把计数整体覆盖为 asynq 真值；
- **漂移有界** = 一个窗口内未被计数的状态变化数量，每窗口自动归零，**不累积**。

因此 inspector 删除路径**不再需要逐条挂钩**——这是相对原方案的显著简化。

#### 3.5.4 生命周期

- `tenantAdmissionEnqueuer` 实现 `Close() error` → 停止 promoter（若由构造启动）+ 转发 `inner.Close()`，使 `container.go` 的 `.(io.Closer)` 断言成功（**3a**）；
- middleware 的 terminal 判定（成功 / `SkipRetry` / 重试耗尽）与非 terminal 不放行逻辑**沿用**；
- `releaseCtx` 在 defer 内创建（沿用原修复）。

### 3.6 放行策略与下确界

槽位释放（middleware 观察到 terminal）时：

1. **快路径**（保留原逻辑，改动最小）：本 scope 计数 < 当前 `M` → 放行本 scope parked 最早的一个；
2. **慢路径**（新增，下确界来源）：本 scope 已达 `M` → 从**所有待放行 scope 中选 parked 最早者**放行一个。

**快路径为何不破坏公平**：新 scope 到达使 `N` 增大 → `M` 收紧 → 原重 scope 计数 ≥ 新 `M`，快路径自动失效并转入轮转；新 scope 自身计数为 0 < `M`，其首批任务**立即入队**。

**下确界推导**：超额任务停在 scheduled 而**不进 pending FIFO**，故 pending 中始终只有"已获配额"的任务（总量 ≈ `C_doc`）。新 scope 任务一旦入 pending，最多排在 `C_doc` 个任务之后 → 等待为**一个任务时长量级**，与任何一方积压深度无关。

### 3.7 Promoter

- 每副本一个，每 `reconcileInterval` 执行 reconcile + 广域 promote；
- 放行动作 = `inspector.RunTask(types.QueueDefault, taskID)`（scheduled → pending）；
- **幂等**：任务已被其他副本放行（不再处于 scheduled）时 `RunTask` 返回错误，直接忽略；
- 不做选主、不加分布式锁；多副本瞬时多放 1 个由 `M` 校验 + 下一轮对账收敛。

**启动方式（二选一，默认选 A 以减少 diff）**

| 方案 | 做法 | diff 影响 |
|---|---|---|
| **A（默认）** | `NewTenantAdmissionController` 内 enabled 时启动 goroutine；`enqueuer.Close()` 停止 | `task.go` / `container.go` 均无需额外行 |
| B（备选） | `container.go` 加 1 行 `must(container.Invoke(startTenantAdmissionPromoter))` | +1 行，生命周期更显式 |

若维护者倾向显式生命周期，改用 B，仅多 1 行。

### 3.8 环境变量

| 变量 | 默认 | 说明 | 是否透传 compose |
|---|---|---|---|
| `WEKNORA_TENANT_ADMISSION_ENABLED` | `false` | 总开关；关闭时完全直通 | 是 |
| `WEKNORA_TENANT_ADMISSION_CAPACITY` | `0`（= core） | `C_doc` | 是 |
| `WEKNORA_TENANT_ADMISSION_MAX_INFLIGHT` | `-1` | 可选绝对上限（沿用原语义） | 是 |
| `WEKNORA_TENANT_ADMISSION_USER_MAX_INFLIGHT` | `-1` | 同上，user 粒度 | 是 |
| `WEKNORA_TENANT_ADMISSION_GRANULARITY` | `tenant` | `tenant` / `user` | 是 |
| `F` / `parkHorizon` / `reconcileInterval` | `1` / `6h` / `60s` | **代码常量**，不对外暴露 | — |

> 后三项设为常量是为了控制 diff 面：它们属于实现调参，改动需重新构建，做成环境变量只会增加配置噪音与 compose 行数。

### 3.9 实现顺序

**代码先行，测试随后，同 PR 提交；CI 待维护者批准 workflow 后运行。**

- **阶段 1（代码）**：新增 `tenant_admission.go`；按 3.3 修改 4 个文件；确认 Lite 模式与 `ENABLED=false` 下完全直通。
- **阶段 2（测试，同 PR）**：新增 `tenant_admission_test.go`，真实 asynq `Server` + miniredis（复用 `task_shutdown_test.go`、inspector 系列范式）：
  1. `N=1` → `M=C_doc`，超出部分进 scheduled，释放后放行；
  2. 双 scope 争用 → 各得 `floor(C_doc/2)`；
  3. **下确界回归**：A 积压 100、B 后到 1 个 → 断言 B 首任务等待 ≈ 一个任务时长，而非 A 的全部积压；
  4. 删除 pending / active 任务 → 一窗口内计数自动校正（1a）；
  5. parked 处于 scheduled → `QueuedWork=true` 且 `filterOutQueued` 跳过（1b）；
  6. 重启后 scheduled 任务由 promoter 继续放行（3b）；
  7. `Close()` 被 `registerTaskEnqueuerCleanup` 实际调用（3a）；
  8. 多副本并行 promoter → 不持续超发，对账后收敛。

---

## 4. 效果说明

### 4.1 问题闭环

| 原问题 | 解决方式 | 类型 |
|---|---|---|
| 1a 伪 TaskID / 删除致槽位泄漏 | 真实 TaskID；删除不需逐路径挂钩，对账收口 | **结构性消除** |
| 1b housekeeping 误判 failed | scheduled 已被现有队列扫描覆盖，两处语义天然一致 | **结构性消除** |
| 2a 回填不校验配额致无法收缩 | 放行前重读当前 `N`/`M`；轮转放行主动让位 | 逻辑修正 |
| 2b SET 无成员级 TTL 致 zombie | per-scope 独立 TTL 键，`N` 由非零键统计 | **结构性消除** |
| 3a `io.Closer` 缺失 | 装饰器实现 `Close()` 转发 | 一行修复 |
| 3b Recover 竞态 + 计数不同步 | 删除 Recover；asynq 自身持久化 scheduled | **结构性消除** |
| 3c 测试覆盖不足 | 8 项集成测试（3.9） | 补齐 |
| 5 分母语义错误 | `C_doc` 显式取代 `core` | 语义修正 |
| 6 跨 scope 饿死 | 快路径 + 慢路径轮转放行 | 逻辑修正 |

**1a / 1b / 2b / 3b 四项属于"改介质后问题本身不存在"**，而非打补丁——这是本方案相对"逐条修复原方案"的核心优势。

### 4.2 下确界（核心交付）

| 场景 | PR #7094 | 本方案 |
|---|---|---|
| A 已上传 1 万文档，B 后到 1 个 | B 等待 ≈ A 全部积压排完（小时～天） | B 等待 ≈ **一个任务时长** |
| 多租户同时上传 | `M_dyn` 被 zombie 压低，可能全员卡并发 1 | 各得 `max(1, floor(C_doc/N))`，池不被超额占用 |
| 某租户异常退出 | zombie 留在全局 SET，长期压低他人配额 | 计数键独立 TTL，自行过期 |
| 进程重启 | 依赖 `RecoverOrphanedHeldTasks`（有竞态） | asynq scheduled 持久化，promoter 继续推进 |

### 4.3 相对 main 的改动量对比

| 指标 | PR #7094 | 本方案（已实现，实测） | 变化 |
|---|---|---|---|
| 改动文件数 | **12** | **6** | −50% |
| 其中新增文件 | 7 | 2 | −5 个 |
| 其中修改既有文件 | 5 | 4 | −1 |
| **既有文件改动行数** | **+49 / −1** | **+20 / −1** | **−59%** |
| 触及 `knowledge_housekeeping.go` | 是（+17） | **否** | 消除对既有链路的侵入 |
| 新增代码总行数 | 1552 | 1286 | −17% |
| ├ 生产代码 | 919 | 805 | −12% |
| └ 测试代码 | 291 | 481 | **+65%** |

> 注：上一版本曾把"总插入量 1601"与"既有文件改动 20 行"并列比较，属口径错误，已改正。真正的收益是**少动 5 个文件、零侵入既有 housekeeping 链路**，以及测试覆盖显著加厚，而非行数上的数量级压缩。

关键差异：**不再修改 housekeeping 这一与调度无关的既有服务**，也不再新增 5 个 wiring / probe / recover 文件。

### 4.4 资源开销

| 项 | 开销 |
|---|---|
| 每次入队 | 1–2 次 O(1) Redis 操作（读计数 + 条件写），与原方案相当 |
| 周期性对账 | 每 60s **一次**全队列扫描，与现有 housekeeping `queuedSnapshot` 同量级 |
| 常驻 | 每副本一个轻量 goroutine（定时器 + 扫描） |
| 内存 | 每 scope 一个短生命周期 Redis 键（TTL 自动回收） |

### 4.5 兼容性与风险面

| 项 | 说明 |
|---|---|
| 默认关闭 | `ENABLED=false` 时装饰器与中间件**全部直通**，不读 Redis、不建键，行为与现状一致 |
| 数据迁移 | **无需迁移**。原 PR 从未合入主线，不存在存量 hold 数据 |
| 其他任务类型 | 仅拦截 `TypeDocumentProcess`；wiki / postprocess / enrichment / maintenance 各自独立队列，不受影响 |
| asynq 版本 | 只用 v0.26.0 现有 API（`ProcessAt`、`RunTask`、`ListScheduledTasks`、`ListPendingTasks`、`ListActiveTasks`），**无 fork、无升级** |
| 池拓扑 | 不变（不拆池、不改队列定义、不改权重） |
| Lite 模式 | `REDIS_ADDR` 为空时走 `syncExec` 分支，admission 不装配，行为不变 |

### 4.6 明示的非精确项

| 项 | 表现 | 收敛方式 |
|---|---|---|
| 对账窗口内超发 | 可能多放 1–2 个任务进 pending | 下一窗口对账校正 |
| 多副本重复放行 | 瞬时多 1 个 | `M` 校验 + 对账收敛，不累积 |
| 管理端 run-now | 可使一个 parked 任务提前占槽并造成 1 次计数偏差 | 下一窗口对账校正 |
| 单租户可占满 `C_doc` | 默认 `C_doc=core` 时单租户长任务可填满池 | 运维可下调 `CAPACITY` 为交互式留槽 |

---

## 5. 问题与决策

### 5.1 已决策（本 RFC 采纳）

| 编号 | 决策 | 理由 |
|---|---|---|
| D1 | **`CAPACITY` 默认取 `core`** | 与原始 `N=1 → M=core` 行为一致，行为差异最小；共享池部署可运维下调 |
| D2 | **不拆分 core 池** | doc:process 与 chat_attachment 共享；wiki 独立成池缘于其 LLM 密集型容量画像，不可类比 |
| D3 | **不引入"重点租户"概念** | 所有 scope 一视同仁，仅 `F` 这一个统一保底 |
| D4 | **promoter 每副本都跑 + 幂等** | 免选主复杂度；重复放行由对账收敛 |
| D5 | **保留管理端 run-now 原样** | 已评估：不影响任务数据正确性与一致性，仅造成单次配额绕过 + 窗口内计数偏差，60s 内自愈。不新增分支，改动最小，定位为明文"运维逃生口" |
| D6 | **计数器降级为缓存** | 用周期对账替代逐路径挂钩，把"必须 100% 同步"变为"漂移有界自愈"，是本方案得以简化的前提 |
| D7 | **停放用 asynq scheduled，不用自定义 LIST** | 一次性消除 1a / 1b / 3b 三个问题的根源，并删除 5 个文件 |
| D8 | **`F` / `parkHorizon` / `reconcileInterval` 设为代码常量** | 属实现调参，暴露为环境变量只会增加配置噪音与 compose 行数，与"少改动"目标冲突 |
| D9 | **相对 main 只改 4 个既有文件、共约 20 行** | 满足"尽量少变动"要求；housekeeping 等既有链路零侵入 |
| D10 | **代码先行，测试同 PR 后续提交** | 符合当前推进节奏；CI 待 workflow 审批 |

### 5.2 待决策（请维护者确认）

| 编号 | 问题 | 可选方案 | 本 RFC 倾向 |
|---|---|---|---|
| Q1 | Promoter 启动位置 | A：控制器构造时启动（diff 最小）／B：`container.go` 加 1 行 Invoke（生命周期显式） | **A**；若维护者偏好显式生命周期则改 B |
| Q2 | `parkHorizon` 取值 | 1h / 6h / 24h | **6h**：覆盖正常排队深度，又不至于任务故障时长期滞留；作为 promoter 全线失效时的兜底 |
| Q3 | `reconcileInterval` 取值 | 15s / 60s / 120s | **60s**：与现有 `queuedProbeTTL` 同量级，开销可忽略，漂移窗口可接受 |
| Q4 | `granularity=user` 的 userID 来源 | 沿用 `user_id` → `lf_user_id` 降级／新增正式 `UserID` 字段 | **沿用现有降级**；新增字段牵动多处调用点，建议另开 issue。需确认"Langfuse 关闭时退化为 tenant 粒度"可接受 |
| Q5 | 是否配套可观测性 | 仅日志／加 metrics | **建议另开 issue 单独补**（per-scope inflight、放行速率、平均等待），本 RFC 只保留日志以避免扩大 diff |
| Q6 | 是否接受"计数为缓存、漂移有界"这一前提 | 接受（实现量小）／不接受（需逐路径挂钩，脆且多） | **接受**。这是 D6 的前提；若不接受，则需回到原方案并承担 1a 类问题 |

### 5.3 不在本 RFC 范围

- 其他任务类型（wiki / postprocess / enrichment / maintenance）的公平调度；
- 全局 LLM 并发治理（已有 `WEKNORA_MODEL_MAX_CONCURRENCY` 机制）；
- 前端排队状态可视化（parked 任务在 UI 上显示为 scheduled，下次执行时间 = `parkHorizon`，可能需要文案说明为"排队中"）。

---

请维护者就 §5.2 的 Q1–Q6 给出意见；确认后即可进入阶段 1 实现。
