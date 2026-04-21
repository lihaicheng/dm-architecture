# Scheduler 技术设计

## 1. 目标

实现支持一次执行与周期执行的分布式调度器。

**术语**（贯穿全文）：

### 1.1 Ephemeral 任务

* 快速执行

* **不保证**成功执行

### 1.2 Promise Plan

* **at-least-once dispatch**：保证 Job 的准确、不漏，允许重试，业务需幂等

* Job 的**可见时间**由 Plan 调度规则 + offset 推算，scheduler 自行决定何时物化与投递

* 周期执行支持 **once / rrule / cron** 三种模式

* 支持 **多 offset**：单个 Plan 每次触发可按多个 offset 展开为多个 Job（多 Reminder + 多 Offset）

* 支持 Job 的**预热**，包括 Claim 预热和执行预热

* 实现高并发、高可用、高效率，支持峰值 **10w QPS** Job 同时触发执行

  * 实现无限水平扩展方案，极大降低对 Postgres 的写入压力

* 支持配置 Plan 的**超时**、**重试**策略

* 支持周期执行的**数据对账**能力，兜底因业务数据修改未通知 Scheduler 导致数据不一致的问题

***

## 2. 使用场景

***

## 3. 设计原则

1. **两类任务清晰分流**

   * Ephemeral：尽力而为，**不写 PG**，不重试，不对账

   * Promise：可靠、可重试、可对账，**PG 是权威状态**

2. **PG 为单一事实源（Promise 路径）**

   * Plan 与 Job 的定义、状态、版本均以 PG 为准

   * Redis 仅用于热路径加速（高频触发、Claim hint、预热数据），**任何 Redis 失效都不影响最终一致性**

3. **业务隔离贯穿全链路**

   * 按业务场景（aggregate\_type）独立扫描、独立 Claim、独立执行池、独立限流、独立熔断

   * 单一场景峰值不拖垮其它场景

4. **业务解耦**

   * 调度核心不依赖任何业务仓储与表

   * 业务通过注册 Handler 接入；调度只产出"何时执行什么"

5. **执行契约统一**

   * Handler 接口为 **Ready + Handle + MisfirePolicy 声明**

   * `MisfireSkip`：visible\_at 过了就跳过，不物化（Reminder 等时效性强的场景）

   * `MisfireExecute`：visible\_at 过了仍物化并执行（物化、同步等不怕晚的场景）

   * Ready：物化后批量调用，提前准备缓存数据 + 检查实体存活；失败不阻塞 Handle

   * Handle：执行业务逻辑，优先从缓存读数据，未命中自行查库兜底

   * Ephemeral 不调 Ready（立即执行，无提前量）

6. **At-least-once + 业务幂等**

   * 不追求数学意义的 exactly-once

   * Claim Lease + Reclaim 保证不漏

   * 同一 `(aggregate_type, aggregate_id)` 默认互斥执行：Claim 之后、Handle 之前做一次 Pre-Execute 检查，发现同 aggregate 已有 processing 则本 job 回退 pending 延后重试

   * Pre-Execute 检查存在极小并发窗口（双方几乎同时 Claim），由业务 Handler 幂等兜底

7. **同事务表达调度意图**

   * 业务在自己的事务内调用调度 API（创建/更新/取消 Job）

   * 业务数据与调度定义同生共死，不引入事件总线

8. **可配置而非硬编码**

   * 重试策略、超时均 per-aggregate\_type 可配；MisfirePolicy 由 Handler 声明

   * 顺序策略硬编码为 `(aggregate_type, aggregate_id)` 互斥，业务无需声明

9. **对账最小化**

   * 调度层不实现"反向问业务"的对账插件

   * Ready 或 Handle 返回 `ErrScheduleAggregateDeleted`，scheduler 自动取消对应 plan + 所有 pending jobs

   * Ready 阶段提前拦截（物化后立即检查），避免无效 job 浪费 Claim + Handle 资源

   * 业务方需要周期性全量对账时（如三方日历重同步），自己注册一条 cron Promise Plan

10. **可观测优先**

    * 所有关键路径（扫描、Claim、执行）暴露指标

      * 容量与延迟以指标为发布与扩容依据

***

## 4. 架构总览

### 4.1 分层

```plain&#x20;text
┌───────────────────────────────────────────────────────────┐
│ 业务扩展面  Handler（Ready + Handle）                      │
├───────────────────────────────────────────────────────────┤
│ 投递执行面  Claim → Handle → Ack / Reclaim                 │
├───────────────────────────────────────────────────────────┤
│ 调度控制面  Ticker（按 aggregate_type 隔离）+ Ready + CRUD  │
└───────────────────────────────────────────────────────────┘
```

* **调度控制面**：管理 Job 定义、推进下次触发时间、将到期 Job 物化为可投递任务。

* **投递执行面**：消费可投递任务，调用业务 Handler，管理租约、重试、顺序。

* **业务扩展面**：业务方通过实现 `Handler` 接入执行。对账由业务自己用周期 Promise Plan 驱动（§6.9）。

### 4.2 两条投递路径

**Promise** 是主模型。PG 的 `schedule_plan`（Plan 表）/ `schedule_job`（Job 表）是**唯一权威**；Redis 仅用于 **Claim 预热**：Ticker 物化出 Job 后，把即将到期的 `job_id` 放入 Redis ZSET，Worker 优先按 hint claim，削峰并降低索引扫描。

**Redis 不持久任何不可恢复的状态**：Redis 丢失后，Ticker 重新扫描 PG 即可恢复全部调度。

### 4.3 业务隔离

每个业务场景用一个 `aggregate_type`（如 `task.reminder` / `task.materialize` / `calendar.sync`）隔离：

* Ticker 独立 goroutine，SQL 带 `WHERE aggregate_type = :type`

* Claim 独立 lane

* Execute 独立 worker 池

* 限流 / 熔断独立

### 4.4 唯一入口：调度 API

业务方只感知一个统一入口 `SchedulerService`：

```plain&#x20;text
UpsertPlan(identity, spec)               // 创建或更新 Promise Plan（once / rrule / cron）
CancelPlan(identity)                     // 取消 Plan
CancelPlansByAggregate(aggregateRef)     // 批量按聚合取消 Plan
EnqueueEphemeral(identity, payload)      // 投递 Ephemeral
```

`identity = (family_id, aggregate_type, aggregate_id)`，三元组唯一标识一个 Plan。`aggregate_type` 已含模块前缀（如 `task.reminder`），无需单独的 `module` 字段。

`spec.offsets_seconds` 描述 Plan 每次触发按多少偏移展开为 Job（多 Reminder + 多 Offset 由此承载，见 §5.1 / §6.2）。

***

## 5. 数据模型

### 5.1 `schedule_plan`（Plan：调度计划）

一条 Plan 一行。CRUD 的对象。

```sql
CREATE TABLE schedule_plan (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- 身份（三元组）
    family_id             UUID NOT NULL,
    aggregate_type        TEXT NOT NULL,      -- task.reminder | task.materialize | calendar.sync | ...
    aggregate_id          UUID NOT NULL,

    -- 调度规则
    schedule_type         TEXT NOT NULL,      -- once | rrule | cron
    rrule_expr            TEXT,               -- schedule_type='rrule' 必填（含 DTSTART / UNTIL / COUNT）
    cron_expr             TEXT,               -- schedule_type='cron' 必填
    timezone              TEXT NOT NULL DEFAULT 'UTC',
    starts_at             TIMESTAMPTZ NOT NULL DEFAULT now(),  -- once: 触发时间; rrule/cron: 生效起点
    ends_at               TIMESTAMPTZ,                          -- 可选：仅作审阅 / 查询辅助

    -- 偏移定义：每次 fire_at 按 offsets 展开为多个 Job
    -- 每个 offset 产生一个 Job，visible_at = fire_at + offset
    -- 可负（提前触发），如 Reminder 提前 1h = -3600
    offsets_seconds       INT[] NOT NULL DEFAULT '{0}',

    -- 业务快照：Handler 可在 Ready 阶段直接从 payload 取数据，避免查库
    payload               JSONB NOT NULL,

    -- 运行时状态
    status                TEXT NOT NULL DEFAULT 'active',       -- active | inactive
    next_fire_at          TIMESTAMPTZ,                          -- 下一个未物化的 fire_at
    materialized_count    INT  NOT NULL DEFAULT 0,              -- 当前未来已物化但未消费的 fire_at 数量
    version               INT  NOT NULL DEFAULT 0,              -- 每次 Upsert 递增，用于版本门禁

    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_schedule_plan_identity UNIQUE (family_id, aggregate_type, aggregate_id),
    CONSTRAINT ck_schedule_expr CHECK (
        (schedule_type = 'once'  AND rrule_expr IS NULL AND cron_expr IS NULL) OR
        (schedule_type = 'rrule' AND rrule_expr IS NOT NULL AND cron_expr IS NULL) OR
        (schedule_type = 'cron'  AND cron_expr  IS NOT NULL AND rrule_expr IS NULL)
    )
);

-- Ticker 扫描：未来物化数 < 上限 的 plan
CREATE INDEX idx_schedule_plan_materialize
    ON schedule_plan (aggregate_type, next_fire_at ASC NULLS LAST, id ASC)
    WHERE status = 'active';
```

> **执行配置不在 Plan 表中**：`max_retries` / `retry_strategy` / `retry_interval_seconds` / `exec_timeout_seconds` / `MisfirePolicy` 全部按 `aggregate_type` 配置在全局配置文件中（每个场景一套）。Plan 内同 `aggregate_type` 共享一份，避免逐 Plan 冗余。未来真出现 per-Plan 覆盖需求再加字段。

**关键字段说明**：

* **身份三元组** `(family_id, aggregate_type, aggregate_id)`：唯一标识 Plan。`aggregate_type` 已含模块前缀（如 `task.reminder`），不再单独存 `module`。

* **调度规则三件套**：

  * `schedule_type='once'`：触发一次，时间 = `starts_at`

  * `schedule_type='rrule'`：递推规则在 `rrule_expr` 中（含 DTSTART / UNTIL / COUNT，rrule 自给自足），`starts_at` 作为生效起点门禁

  * `schedule_type='cron'`：cron 表达式在 `cron_expr` 中，从 `starts_at` 起按 cron 推进

  * `ends_at` 可选，**仅作审阅 / 查询辅助**：列出"预期会跑到 X 时间为止"的 Plan，便于运维。物化截断与 Plan 完结仍以 rrule UNTIL / cron 计算结果为准

  * rrule 解析参考 `internal/pkg/rrule2`

* `offsets_seconds`：INT 数组，每次 fire\_at 按数组长度展开为多个 Job。一个 Task 配两个 Reminder（提前 1h + 提前 10min）= `offsets_seconds = '{-3600, -600}'`。默认 `'{0}'` 表示不偏移（fire\_at = visible\_at）。

* `payload`：业务快照。Handler 在 Ready 或 Handle 中可直接读取，避免查业务库。

* `materialized_count`：物化推进的依据。Ticker 只扫 `materialized_count < 上限` 的 plan。

* `version`：Upsert 自增，作为版本门禁的单调序，用于级联取消与执行前作废。

### 5.2 `schedule_job`（Job：执行实例）

Plan 一次触发按每个 offset 各物化为一行。Worker Claim / Execute 的对象。

```sql
CREATE TABLE schedule_job (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- 来源
    schedule_id           UUID NOT NULL REFERENCES schedule_plan(id) ON DELETE CASCADE,
    schedule_version      INT  NOT NULL,           -- 物化时 schedule_plan.version 的快照
    fire_at               TIMESTAMPTZ NOT NULL,    -- 本次触发时刻（未加 offset）
    offset_seconds        INT NOT NULL DEFAULT 0,  -- 取自 plan.offsets_seconds[i]

    -- 路由（从 schedule_plan 拷贝，避免执行时回查）
    aggregate_type        TEXT NOT NULL,
    aggregate_id          UUID NOT NULL,
    payload               JSONB NOT NULL,

    -- 运行时状态
    visible_at            TIMESTAMPTZ NOT NULL,    -- = fire_at + offset_seconds
    status                TEXT NOT NULL DEFAULT 'pending',
                          -- pending | processing | processed | skipped | failed | cancelled
    retry_count           INT  NOT NULL DEFAULT 0,
    lease_until           TIMESTAMPTZ,             -- Claim 时设置；Reclaim 据此回收僵尸 Job
    lock_token            UUID,                    -- Worker 持有的 token；Ack 必须带 token 校验
    last_error            TEXT,
    dedupe_key            TEXT NOT NULL,           -- hash(schedule_id, fire_at, offset_seconds)

    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at          TIMESTAMPTZ
);

CREATE UNIQUE INDEX uq_schedule_job_dedupe ON schedule_job (dedupe_key);

-- Claim：按场景 + 到期时间
CREATE INDEX idx_schedule_job_claim
    ON schedule_job (aggregate_type, visible_at ASC, id ASC)
    WHERE status = 'pending';

-- Reclaim：租约超时
CREATE INDEX idx_schedule_job_reclaim
    ON schedule_job (lease_until ASC)
    WHERE status = 'processing';

-- 级联取消（按 plan）
CREATE INDEX idx_schedule_job_cascade
    ON schedule_job (schedule_id)
    WHERE status = 'pending';

-- Pre-Execute 互斥检查：同 (aggregate_type, aggregate_id) 是否有 processing
CREATE INDEX idx_schedule_job_ordering_check
    ON schedule_job (aggregate_type, aggregate_id)
    WHERE status = 'processing';
```

**关键字段说明**：

* `offset_seconds` vs `fire_at`：`fire_at` 是业务意义的触发时刻（如"周一 10:00"），`offset_seconds` 是该 Job 相对 fire\_at 的偏移（如 -3600 = 提前 1 小时）。同一次 fire\_at 可能产生多个 Job（每个 offset 一个），Handler 根据 `offset_seconds` 区分行为。

* `lease_until`：Claim 时设定的租约过期时间。Worker 必须在过期前完成并 Ack，否则 Reclaim 会把该 Job 视为"僵尸"打回 pending。**没有它崩溃的 Job 永远卡在 processing**。

* `lock_token`：防止"过期 worker 越权写入"。Worker A 因 GC 卡住超过 lease，Reclaim 已把 Job 打回 pending 并被 Worker B 重新 claim（新 token）。A 恢复后尝试 Ack 时，SQL 带 `WHERE lock_token = :my_token`，影响 0 行，不会污染 B 的执行。

* `dedupe_key`：唯一索引，防止 Ticker 重复物化同一个 `(schedule_id, fire_at, offset_seconds)`。

> **执行配置不在 Job 表中**：与 Plan 表同理，`exec_timeout_seconds` / `max_retries` / `retry_strategy` 等执行参数从 per-aggregate\_type 全局配置读，不冗余存储到每条 Job。

### 5.3 Redis 结构（仅热路径加速）

```plain&#x20;text
# Claim 预热（可选）
sched:claim_hint:{aggregate_type}   ZSET   score=visible_at_ms, member=job_id
```

> Redis 丢失不影响正确性：所有 Plan/Job 数据都可由 PG `schedule_plan` / `schedule_job` 重建。Ephemeral 路径不依赖 Redis。

***

## 6. 核心流程

### 6.1 创建 / 更新 Plan

业务在自己的事务内调用 `UpsertPlan(identity, spec)`：

```plain&#x20;text
1. 计算 next_fire_at（按新的 schedule_type / rrule_expr / cron_expr / starts_at）
2. UPSERT schedule_plan：按 identity 冲突
   - version++
   - 重置 materialized_count = 0
   - 写入新 next_fire_at / offsets_seconds / payload
3. 级联取消旧 pending jobs：
     UPDATE schedule_job
        SET status = 'cancelled', last_error = 'schedule_updated'
      WHERE schedule_id = :id
        AND status = 'pending'
        AND schedule_version < :new_version
4. **事务内决策"是否即时物化"**（注意：用 nowTx，不用 now()）
   - nowTx       = 事务内当前时刻（步骤 1 时取一次）
   - first_visible_at = next_fire_at + min(offsets_seconds)
   - 若 first_visible_at <= nowTx + ticker_safe_margin：
       a) 在事务内 INSERT schedule_job（和 Ticker 一次性物化逻辑一致）
          - 展开未来最多 N 个 fire_at × 每个 offset
          - 按 Handler 声明的 MisfirePolicy 过滤：
            - `MisfireSkip`：跳过 visible_at <= nowTx 的（过了就过了）
            - `MisfireExecute`：照常 INSERT（晚了也要跑）
          - 实际数量可能 < N（触发序列不足 / MisfireSkip 跳过部分）
       b) UPDATE plan：
          - `materialized_count = 实际物化数量`
          - `next_fire_at` 推进到下一个未物化的（无后续则 NULL）
          - `next_fire_at = NULL` → `status = 'inactive'`（序列终结）
       c) 注册 AfterCommit 仅做：写 Redis Claim hint
     否则：
       不做即时物化，等下一轮 Ticker 自然扫到
5. COMMIT
   - ROLLBACK 时一切自动回滚（plan / cancel / 即时物化的 job）
   - AfterCommit 仅在 COMMIT 成功后触发
```

**为什么一次性物化 N 个而不是只物化临近的那批**：

* 既然已经在事务里，一次性物化成本几乎相同

* UpsertPlan 结束时 `materialized_count = N`，后续 Ticker 只按消费节奏补齐

* 避免"物化了一小批 → Ticker 还要立刻再补"的二次动作

**once 类型的物化路径**：

* `starts_at` 近（落在 ticker\_safe\_margin 内）→ 事务内物化 1 条 Job + plan 置 inactive

* `starts_at` 远 → 不物化，等 Ticker 扫到

**为什么决策必须在事务内、用 nowTx 而非 now()**：

AfterCommit 回调的执行时刻 ≠ COMMIT 时刻。GC 暂停、调度延迟、慢回调等都可能导致 AfterCommit 实际执行时已经晚了几秒。如果在 AfterCommit 里用 `now()` 重新判断，可能漏判"已经临近的 Plan"。

case 演示：

```plain&#x20;text
T=58s  事务内 nowTx=58s，next_fire_at=60s
       决策：first_visible_at(60s) <= nowTx(58s) + safe_margin → 立即物化
       事务内 INSERT job(visible_at=60s)
T=58s  COMMIT
T=61s  AfterCommit 终于执行（卡了 3 秒）
       仅写 Redis hint，job 已在事务内落库
T=61s+ Worker claim job(visible_at=60s)
       MisfirePolicy 已在物化阶段处理，到达 Worker 的 job 直接执行
```

如果决策放到 AfterCommit 里用 `now()`：

```plain&#x20;text
T=58s  COMMIT
T=61s  AfterCommit 执行，now=61s
       判断：first_visible_at(60s) <= 61s + safe_margin → 是，物化
       但此时 job 才被 INSERT，visible_at=60s 已过去 1 秒
       Worker claim 还要再等下一轮
       极端情况下错过 grace → 丢失一次执行
```

**双保险**（针对高频修改）：

* 级联取消处理 99% 情况（pending 旧 job）

* 版本门禁处理剩余（已被 claim 但 plan.version 已变的 job，§6.4 检查时作废）

**取消精度**：cascade SQL 处理版本过期的 pending job。Plan 修改后的新 offsets 会在下一轮 Ticker 物化时按新规则展开。

#### 6.1.1 时序图：UpsertPlan 完整路径

**场景**：业务方在事务内创建 Task 同时调用 `UpsertPlan` 配置 Reminder。即时物化决策**全部在事务内完成**，AfterCommit 只负责写 Redis hint。

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant App as 业务 AppService
    participant TX as Transactor
    participant PG
    participant Sched as Scheduler
    participant Redis

    User->>App: 创建 Task + Reminder
    App->>TX: WithTx
    TX->>PG: BEGIN
    App->>PG: INSERT tasks
    App->>Sched: UpsertPlan(identity, spec)

    Note over Sched: nowTx = time.Now()  ← 事务内时刻
    Sched->>Sched: 解析 rrule，算 next_fire_at
    Sched->>PG: UPSERT schedule_plan<br/>(version++, materialized_count=0)
    Sched->>PG: 级联取消旧 pending jobs<br/>(schedule_version < new_version)

    Sched->>Sched: first_visible_at = next_fire_at + min(offsets)
    alt first_visible_at <= nowTx + ticker_safe_margin
        Note over Sched,PG: 临近触发：事务内物化（最多 N 个）
        Sched->>PG: INSERT schedule_job<br/>(实际数量 ≤ N)
        Sched->>PG: UPDATE plan<br/>(materialized_count=实际数, 推进 next_fire_at)
        Note right of PG: next_fire_at=NULL → inactive
        Sched->>TX: 注册 AfterCommit（仅写 Redis hint）
    else 远期触发
        Note over Sched: 不物化，等 Ticker
    end

    Sched-->>App: nil
    App->>TX: return nil
    TX->>PG: COMMIT
    Note over TX: ROLLBACK 时，事务内的 plan / cancel / job<br/>全部自动回滚；AfterCommit 不触发

    opt 临近触发的 plan
        TX->>Redis: ZADD claim_hint<br/>(visible_at_ms, job_id)
    end

    App-->>User: ok
```

```plain&#x20;text
```

**关键点**：

**对比错误做法**：把"是否物化 + INSERT job"放到 AfterCommit 里——如果回调延迟（GC / 慢调度），可能在 AfterCommit 执行时才发现"已经过了 visible\_at"，导致丢失次秒级触发。

#### 6.1.2 时序图：高频并发修改（最终一致 + 降低无效执行）

**场景**：用户连点修改 5 次。请求 4 的 Job 已被 Worker A claim，请求 5 紧随其后到达。

```mermaid
sequenceDiagram
    autonumber
    participant App1 as req#4
    participant App2 as req#5
    participant PG
    participant WrkA as Worker A
    participant WrkB as Worker B

    rect rgb(255, 245, 230)
        App1->>PG: TX: UPSERT plan v4 + cancel old + INSERT job_v4
    end

    WrkA->>PG: Claim job_v4 → processing

    rect rgb(230, 245, 255)
        App2->>PG: TX: UPSERT plan v5<br/>+ cancel pending(version<5)<br/>+ INSERT job_v5
        Note right of PG: job_v4 已是 processing<br/>cancel 不影响它
    end

    Note over WrkA: 版本门禁
    WrkA->>PG: SELECT plan.version → 5
    WrkA->>PG: job_v4.version(4) < 5 → skipped

    WrkB->>PG: Claim job_v5
    WrkB->>PG: 版本门禁：5 == 5 ✓
    WrkB->>WrkB: Ready → Handle ok
```

**双保险机制**：

两层保险**共同保证**：无论用户多频繁修改，最终只有最新版本的 Plan 会被执行。

#### 6.1.3 时序图：事务回滚（业务失败不影响调度）

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant PG
    participant Sched

    App->>PG: BEGIN
    App->>PG: INSERT tasks
    App->>Sched: UpsertPlan(...)
    Sched->>PG: UPSERT plan + INSERT job (临近)
    App->>App: 业务后续校验失败
    App->>PG: ROLLBACK
    Note over PG: plan / cancel / job 全部回滚<br/>AfterCommit 不触发
```

**保证**：业务失败 = 调度无痕迹。同事务 UPSERT/INSERT 整体回滚，不会留下幻影 Plan 或 Job。

#### 6.1.4 Claim 预热到执行之间，aggregate 数据被改

**场景**：Ticker 已物化 Job 并写入 Redis Claim hint，业务方在 Worker Claim 之前/之后修改了 aggregate（重新调 UpsertPlan）。

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant PG
    participant Redis
    participant Wrk as Worker

    Note over PG,Redis: T0: 已物化 job_v1<br/>已写 claim_hint
    PG-->>Redis: claim_hint 含 job_v1

    rect rgb(230, 245, 255)
        Note over App,PG: T1: 业务修改 Plan
        App->>PG: TX: UPSERT plan v2<br/>+ cancel pending(version<2)<br/>+ INSERT job_v2
    end

    alt Worker 在 T1 之前 Claim
        Wrk->>Redis: ZPOP claim_hint
        Redis-->>Wrk: job_v1
        Wrk->>PG: UPDATE job_v1 SET status=processing<br/>WHERE id=? AND status='pending'
        Note right of PG: 此刻 job_v1 还是 pending<br/>UPDATE 成功，进入 processing
        Wrk->>PG: 版本门禁：plan.version=2 > job.version=1<br/>→ skipped
        Note right of Wrk: 不调 Ready，不调 Handle
    else Worker 在 T1 之后 Claim
        Wrk->>Redis: ZPOP claim_hint
        Redis-->>Wrk: job_v1
        Wrk->>PG: UPDATE job_v1 SET status=processing<br/>WHERE id=? AND status='pending'
        Note right of PG: T1 事务已把 job_v1 cancel<br/>status 已是 'cancelled'<br/>UPDATE 影响 0 行
        Wrk->>Wrk: 跳过本 hint，处理下一条
    end

    Note over Wrk: 后续 Worker 取到 job_v2<br/>版本 2 == 2 ✓ → 正常 Ready/Handle
```

**三层保证不出错**：

**为什么 hint 不需要"删除旧 job 的 hint"**：

* T1 事务 cancel 旧 job 时**不需要**主动删除 Redis 里的 hint

* Worker 按 hint 去 PG claim 时，`WHERE status='pending'` 条件天然过滤掉已 cancel 的

* hint 残留是无害的（只是多一次 PG 点查），简化业务方心智

**为什么 Ready 阶段的缓存不会污染 Handle**：

* Ready 在 §6.2 Ticker 物化后立即调用，业务方写入缓存

* 业务修改 aggregate 时**业务方有责任更新或失效缓存**（§6.7）

* 即使缓存数据短暂过期，Handle 时业务方可对关键字段不走缓存、直接查从库（业务自己决定取舍）

### 6.2 Ticker 物化（按场景隔离 + 维持未来 N 个）

每个 `aggregate_type` 独立 goroutine。Ticker **不承担低延迟责任**——临近触发由 §6.1 AfterCommit 即时物化兜底，Ticker 只负责"维持每个 plan 在未来有 N 个已物化的 schedule\_job"，确保不漏。

**配置约定**：

* `ticker_interval`：默认 **5 分钟**（per aggregate\_type 可配）

* 走**读库**（PG 从库），不增加主库压力

* `N`（物化窗口）默认 **50 个 fire\_at**，需保证 `N × 平均触发间隔 >> ticker_interval`，避免来不及补

* `ticker_safe_margin`（§6.1 决策用）：覆盖 ticker\_interval + 主从延迟 + 安全余量，建议 = ticker\_interval × 1.5

```sql
-- 走从库
SELECT *
  FROM schedule_plan
 WHERE status = 'active'
   AND aggregate_type = :type
   AND materialized_count < :n
 ORDER BY next_fire_at ASC NULLS LAST, id ASC
 LIMIT :batch;
```

**选哪些 plan 物化？**

* **过滤条件 `materialized_count < N`**：未来已物化的 Job 数不足 N 的 plan 才需要补。被消费一个 Job 回扣一次计数，跌破 N 自然被扫到。

* **排序 `next_fire_at ASC NULLS LAST`**：越早要触发的 plan 越优先补齐。

* **不碰 `status='inactive'`**：once 完成 / rrule UNTIL / cron 超 ends\_at 的 plan 已终结。

**什么情况会漏？**

* **密集触发的 plan**（如 cron 每秒一次）：N=50 只覆盖 50 秒，5min Ticker 补不过来。解决：`N` per aggregate\_type 可配，密集场景调大。

* **刚创建 + 远期触发 + materialized\_count=0**：下一轮 Ticker 自然扫到（`0 < N`），无漏。

* **临近触发的 once / 临近的新 plan**：由 §6.1 事务内即时物化兜底，不靠 Ticker。

> Ticker 走从库，无需 `FOR UPDATE SKIP LOCKED`：物化是幂等的（`ON CONFLICT (dedupe_key) DO NOTHING`），多 Pod 同时物化同一 plan 不会产生重复 job，最多多扫几次。

对每条 plan：

1. 从 `next_fire_at` 起按调度规则（rrule\_expr / cron\_expr / once）展开 fire\_at

   * 受 `ends_at` 截断：超过 `ends_at` 的 fire\_at 不再产生

2. 对每个 fire\_at × 每个 offset（`plan.offsets_seconds`），按 Handler 声明的 MisfirePolicy 过滤：

   * `MisfireSkip`：跳过 `visible_at <= now` 的（过了就过了）

   * `MisfireExecute`：照常 INSERT（晚了也要跑）

   * INSERT `schedule_job`（幂等：`ON CONFLICT (dedupe_key) DO NOTHING`）

   * `visible_at = fire_at + offset`

   * `dedupe_key = hash(plan.id, fire_at, offset)`

   * 累计到 N 个未跳过的 Job 后停止展开

3. UPDATE plan：

   * `next_fire_at = 下一个未物化的 fire_at`（若再无后续 fire\_at 则置 NULL）

   * `materialized_count = 实际物化数量`（可能 < N，如触发序列不足 N 个）

   * `next_fire_at = NULL`（序列已终结）→ `status = 'inactive'`，Ticker 不再扫到

4. 批量调用 `handler.Ready(ctx, refs)`，返回需要特殊处理的 aggregate 列表：

```go
 type ReadyResult struct {
     AggregateID uuid.UUID
     Err         error  // 当前仅支持 ErrScheduleAggregateDeleted
 }

 // Ready 批量预热 + 检查存活。
 //
 // refs: 本轮 Ticker 物化出的一批 ref（通常对应不同 aggregate_id）。
 // 返回值: 只需包含需要特殊处理的 aggregate（通常是已删除的）。
 //         未出现在返回值里的 aggregate 视为"正常，已准备好缓存"。
 // error: 表示整批执行失败（如 DB 不可达），框架记录日志后不阻塞
 //        Handle——Handle 时业务方自行兜底查库。
 Ready(ctx context.Context, refs []ReadyRef) ([]ReadyResult, error)
```

1. &#x20;**为什么批量**：一轮 Ticker 天然批量物化，业务方可用单条 SQL `WHERE id IN (...)` 完成查库，避免 N 次并发单查打满连接池。

2. &#x20;**为什么用 error 而非枚举**：Ready 与 Handle 共享同一套 error 语义（`ErrScheduleAggregateDeleted` / 未来的其他特殊 error），框架用同一条路径处理，接口扩展无需改签。

3. &#x20;框架处理：

   * `ReadyResult.Err == ErrScheduleAggregateDeleted` → `UPDATE schedule_plan SET status='inactive'` + 级联取消该 plan 所有 pending jobs

   * 未返回的 aggregate → 正常等待 Claim → Handle

   * 外层 `error != nil` → 记录日志，全部视为正常（Handle 时自行兜底查库）

   * 业务方后续若修改数据，自行同步更新缓存

**消费回扣**：`schedule_job` 进入终态时（processed/skipped/failed/cancelled），同事务回扣：

```sql
UPDATE schedule_plan
   SET materialized_count = GREATEST(0, materialized_count - 1)
 WHERE id = :schedule_id
```

`materialized_count` 跌破 N → 下一轮 Ticker 自然扫到补齐。

#### 6.2.1 时序图：Ticker 一轮完整路径

```mermaid
sequenceDiagram
    autonumber
    participant T as Ticker(type=X)
    participant Slave as PG 从库
    participant Master as PG 主库
    participant Redis
    participant H as Handler.Ready

    loop 每 ticker_interval（默认 5min）
        T->>Slave: SELECT plans<br/>WHERE active AND type=X AND materialized_count<N<br/>ORDER BY next_fire_at LIMIT :batch
        Slave-->>T: plans[]

        loop for each plan
            T->>T: 按 rrule/cron 展开 fire_at × offset<br/>MisfireSkip: 跳过 visible_at<=now<br/>MisfireExecute: 照常
            T->>Master: INSERT schedule_job<br/>ON CONFLICT (dedupe_key) DO NOTHING
            T->>Master: UPDATE plan<br/>SET next_fire_at=..., materialized_count=实际数
            Note right of Master: next_fire_at=NULL → inactive
            T->>Redis: ZADD claim_hint (可选)
        end

        T->>H: Ready(ctx, refs[])
        H-->>T: []ReadyResult
        loop for each result
            alt Err == ErrScheduleAggregateDeleted
                T->>Master: UPDATE plan SET status='inactive'<br/>+ cancel all pending jobs
            end
        end
    end
```

**关键点**：

#### 6.2.2 时序图：多 Pod Ticker 并发（幂等保证）

**场景**：三个 Pod 同时跑 Ticker，各自都扫到了同一个 plan（从库没有 SKIP LOCKED，也不需要）。

```mermaid
sequenceDiagram
    autonumber
    participant T1 as Pod1 Ticker
    participant T2 as Pod2 Ticker
    participant T3 as Pod3 Ticker
    participant Master as PG 主库

    par 三个 Pod 同时扫描
        T1->>T1: 扫到 plan P1
    and
        T2->>T2: 扫到 plan P1
    and
        T3->>T3: 扫到 plan P1
    end

    par 三个 Pod 同时 INSERT
        T1->>Master: INSERT job (dedupe=k1)
        Master-->>T1: inserted
    and
        T2->>Master: INSERT job (dedupe=k1) ON CONFLICT DO NOTHING
        Master-->>T2: 0 rows (被 T1 抢先)
    and
        T3->>Master: INSERT job (dedupe=k1) ON CONFLICT DO NOTHING
        Master-->>T3: 0 rows
    end

    Note over Master: 最终只有 1 条 job<br/>dedupe_key 唯一索引保证幂等

    par UPDATE plan 推进 next_fire_at
        T1->>Master: UPDATE plan SET next_fire_at=...
        T2->>Master: UPDATE plan SET next_fire_at=...
        T3->>Master: UPDATE plan SET next_fire_at=...
    end
    Note over Master: 多次 UPDATE 是等价的<br/>（都写入相同的下一个 fire_at）
```

**为什么不需要 SKIP LOCKED**：

* `INSERT ... ON CONFLICT (dedupe_key) DO NOTHING` 天然幂等

* 同一 plan 多次 UPDATE 写入的值相同（基于 plan 当前状态计算）

* 代价是多做几次无用功，换来**无锁 + 可并行 + 从库扫描**

#### 6.2.3 时序图：Job 消费回扣

**场景**：Worker 处理完 Job 后，回扣 `materialized_count` 让 Ticker 及时补齐。

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant PG
    participant T as Ticker

    W->>PG: TX begin
    W->>PG: UPDATE schedule_job<br/>SET status='processed'
    W->>PG: UPDATE schedule_plan<br/>SET materialized_count = GREATEST(0, count-1)
    W->>PG: COMMIT

    Note over PG: materialized_count 可能已跌破 N

    loop 下一轮 Ticker（5min 后）
        T->>PG: SELECT plans WHERE materialized_count < N
        PG-->>T: 包含该 plan
        T->>PG: 展开 + INSERT 补齐到 N
    end
```

**关键点**：

* 回扣与 Job 终态**在同一事务内**，保证计数准确

* Ticker 按 5min 节奏补齐；临近触发的补齐由 §6.1 AfterCommit 即时物化兜底

* 高频触发的 plan（如 cron 每分钟）回扣速度可能快于 5min Ticker，靠 `N` 值设够大（默认 50）保证不会枯竭

### 6.3 Claim（批量抢占）

热路径，保持单 SQL：

```sql
WITH picked AS (
    SELECT id
      FROM schedule_job
     WHERE aggregate_type = :type
       AND status = 'pending'
       AND visible_at <= now()
     ORDER BY visible_at, id
       FOR UPDATE SKIP LOCKED
     LIMIT :n
)
UPDATE schedule_job j
   SET status      = 'processing',
       lease_until = now() + :lease,
       lock_token  = :token
  FROM picked
 WHERE j.id = picked.id
 RETURNING j.*;
```

* `SKIP LOCKED`：多 worker 互不阻塞

* `RETURNING`：本 worker 明确知道抢到了哪几条

* 有 Redis Claim hint 时，先按 hint 中的 `job_id` 点查，命中后再走上述 SQL（缩小 ORDER BY 扫描范围）

> Claim SQL **不带** ordering 互斥子句。互斥放到 §6.4 Pre-Execute 检查，避免热路径 SQL 复杂化。

### 6.4 执行：Pre-Execute → Handle

Claim 成功后：

```plain&#x20;text
1. 版本门禁
   SELECT status, version FROM schedule_plan WHERE id = :schedule_id
   - status = 'inactive'               → status = 'skipped'
   - version > schedule_version       → status = 'skipped'

2. Pre-Execute 互斥检查（同 aggregate 串行）
   SELECT 1 FROM schedule_job
    WHERE aggregate_type = :t AND aggregate_id = :id
      AND status = 'processing' AND id != :self
      AND lease_until > now()
    LIMIT 1
   命中 → 本 job 回退：
     UPDATE schedule_job SET status='pending', lease_until=NULL, lock_token=NULL,
            visible_at = now() + 5s WHERE id = :self
     不进 Handle，结束本轮

3. Handle
   err := handler.Handle(ctx, job)
   - 业务方优先从缓存读数据（Ready 阶段已准备），未命中自行查从库兜底
   - 特殊 error（详见 §6.5）：
     - ErrScheduleAggregateDeleted → plan 取消
     - ErrSchedulerJobSkip         → 本次跳过，不重试
     - ErrSchedulerHandlerRatelimit → 退避等待，不计入重试次数
   - 其他 error → 走 Ack 重试路径

4. 整体受 exec_timeout_seconds 包裹（取自 per-aggregate_type 配置）
```

> **Misfire 不在执行阶段检查**：MisfirePolicy 在物化阶段（§6.1 / §6.2）已处理——`MisfireSkip` 的 Job 不会被物化，`MisfireExecute` 的 Job 照常物化。到达 Worker 的 Job 一定是该执行的。

**关于互斥的 99% 语义**：Pre-Execute 检查存在极小窗口（A 与 B 几乎同时 Claim 同 aggregate 的两条 job，互查时都看不到对方）。此时两者都会执行，由业务 Handler 幂等兜底。日常运行下该窗口几乎不出现。

### 6.5 Ack

执行参数（`max_retries` / `retry_strategy` / `retry_interval_seconds` / `ratelimit_backoff_seconds`）按 `aggregate_type` 取自全局配置。

按返回结果判定（特殊 error 优先级高于普通失败重试）：

**优先级**：先匹配特殊 error（按表中顺序），未命中再走普通失败重试路径。

退避：

```go
switch retry_strategy {
case "exponential": min(base * 2^retry_count, cap)
case "fixed":       retry_interval_seconds
case "none":        直接 failed
}

// ratelimit 退避独立配置，不走 retry_strategy
ratelimit_backoff = ratelimit_backoff_seconds  // per-aggregate_type 可配，默认 5s
```

### 6.6 Reclaim（租约回收）

独立 goroutine 周期扫描：

```sql
UPDATE schedule_job
   SET status      = 'pending',
       lease_until = NULL,
       lock_token  = NULL,
       retry_count = retry_count + 1
 WHERE status = 'processing' AND lease_until < now()
```

进程崩溃、网络分区导致的"半执行"自动回退到 pending。**业务 Handler 必须幂等**。

### 6.7 预热

**Claim 预热**（调度侧）：Ticker / Upsert 物化出 `schedule_job` 后，AfterCommit 把 `(visible_at_ms, job_id)` 写进 `sched:claim_hint:{aggregate_type}`。Worker 优先按 hint 点查 claim，未命中走索引扫描。Hint 是非权威加速器，丢失只影响延迟。

**执行预热 Ready**（业务侧）：Ticker 物化后批量调用 `handler.Ready(ctx, refs)`（§6.2 步骤 4）。业务方在 Ready 中：

1. 批量查从库，将数据写入自己的缓存（Redis / 本地）

2. 检查实体是否存在，不存在则在返回的 `[]ReadyResult` 中附上 `Err = ErrScheduleAggregateDeleted`

3. 后续业务数据变更时，业务方自行同步更新或删除缓存

Handle 执行时优先从缓存读，未命中自行查从库兜底。**Ready 失败（非 AggregateGone）不阻塞 Handle**——最坏情况是 Handle 时多一次库查询。

不需要预热的 Handler（如物化）将 Ready 实现为空函数，Handle 直接查库。

### 6.8 Ephemeral 投递

```plain&#x20;text
EnqueueEphemeral(identity, payload):
  事务内  → 注册 AfterCommit 回调
  非事务  → 立即起 goroutine
  回调触发：go handler.Handle(ctx, payload)
           失败：记录指标，结束；不回队、不重试

优雅退出：
  HTTP / MQ 层先停止接受新请求（不再产生新 Ephemeral）
  Scheduler.Shutdown 用 sync.WaitGroup 等待所有 Ephemeral goroutine 完成
  超时未完成则丢弃，记录指标
```

**Ephemeral 不调 Ready，无提前量。**

**丢失窗口（均符合 §1.1 承诺）**：

* 事务提交后、AfterCommit 回调执行前进程崩溃（微秒级）

* 优雅退出超时

* 非优雅退出（SIGKILL / OOM）

**为什么不用 channel + worker pool**：当前 Ephemeral 用例（变更通知 / 缓存失效）单次业务操作产生 1\~N 个 goroutine，并发自然受业务 QPS 约束。无需限流编排。

#### 6.8.1 时序图：Ephemeral 完整路径

**场景**：用户改了 Task 的标题，业务在事务内调用 `EnqueueEphemeral` 触发"变更通知"给参与人。

```mermaid
sequenceDiagram
    autonumber
    actor User as 用户
    participant API as HTTP/MQ Layer
    participant App as 业务 AppService
    participant TX as Transactor
    participant PG as PostgreSQL
    participant Sched as SchedulerService
    participant Hook as AfterCommit Hooks
    participant WG as sync.WaitGroup
    participant Hdlr as Handler.Handle

    User->>API: PATCH /tasks/123 (title=...)
    API->>App: UpdateTask(taskID, patch)

    App->>TX: WithTx(ctx, fn)
    activate TX
    Note over TX,PG: 业务事务开始

    TX->>PG: BEGIN
    App->>PG: UPDATE tasks SET title=... WHERE id=123
    PG-->>App: ok

    App->>Sched: EnqueueEphemeral(identity, payload)
    Sched->>TX: 检测 ctx 中有 tx → 注册 AfterCommit 回调
    TX-->>Sched: 回调已登记
    Sched-->>App: nil (同步返回，未真正执行)
    Note over Sched: 此时 Handler 还没跑

    App->>TX: return nil (业务逻辑完成)
    TX->>PG: COMMIT
    PG-->>TX: commit ok
    Note over TX,Hook: 提交成功后才触发回调

    TX->>Hook: 执行所有已登记的 AfterCommit
    Hook->>WG: Add(1)
    Hook->>Hdlr: go Handle(ctx, payload)
    Note right of Hdlr: 新 goroutine，<br/>不阻塞业务返回
    Hook-->>TX: 回调登记完毕
    deactivate TX

    App-->>API: ok
    API-->>User: 200 OK
    Note over User,API: 业务请求已完成<br/>Handler 仍在异步执行中

    par 异步 Handler 执行
        Hdlr->>Hdlr: 推送通知 / 失效缓存 / ...
        alt Handle 成功
            Hdlr->>WG: Done()
            Note right of Hdlr: 记录成功指标
        else Handle 失败
            Hdlr->>WG: Done()
            Note right of Hdlr: 记录失败指标<br/>不重试、不回队
        end
    end
```

**关键时序点**：

**并发场景**：

```mermaid
sequenceDiagram
    autonumber
    participant App as AppService
    participant TX as Transactor
    participant PG as PG
    participant Hdlr1 as Handle (goroutine 1)
    participant Hdlr2 as Handle (goroutine 2)
    participant Hdlr3 as Handle (goroutine 3)

    Note over App,TX: 同事务内多次 EnqueueEphemeral
    App->>TX: WithTx(ctx, fn)
    App->>PG: UPDATE task ...
    App->>TX: EnqueueEphemeral(notify_member_A)
    App->>TX: EnqueueEphemeral(notify_member_B)
    App->>TX: EnqueueEphemeral(invalidate_cache)
    Note over TX: 已登记 3 个 AfterCommit 回调

    TX->>PG: COMMIT
    PG-->>TX: ok

    par 三个 Handler 并行执行
        TX->>Hdlr1: go Handle(notify A)
    and
        TX->>Hdlr2: go Handle(notify B)
    and
        TX->>Hdlr3: go Handle(invalidate cache)
    end

    Note over Hdlr1,Hdlr3: 三个 goroutine 完全并行<br/>互不感知，互不阻塞
```

**事务回滚场景**：

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant TX
    participant PG
    participant Hook as AfterCommit Hooks

    App->>TX: WithTx(ctx, fn)
    App->>PG: UPDATE task
    App->>TX: EnqueueEphemeral(...)
    Note over TX: 回调已登记

    App->>App: 业务逻辑出错<br/>return err
    TX->>PG: ROLLBACK
    PG-->>TX: rolled back

    Note over TX,Hook: ROLLBACK 不触发 AfterCommit
    Note over Hook: 回调被丢弃，Handler 永不执行
    TX-->>App: err
```

**优雅退出场景**：

```mermaid
sequenceDiagram
    autonumber
    participant K8s as K8s / SIGTERM
    participant API as HTTP/MQ Layer
    participant App as AppService
    participant Sched as Scheduler
    participant WG as WaitGroup
    participant Hdlr as 进行中的 Handler

    K8s->>API: SIGTERM
    API->>API: stop accepting new requests
    Note over API: 不再产生新 EnqueueEphemeral

    K8s->>Sched: Shutdown(ctx with timeout)
    Sched->>WG: Wait()
    activate WG
    Note over WG,Hdlr: 等待所有进行中 goroutine 完成

    Hdlr-->>WG: Done()
    Hdlr-->>WG: Done()
    Hdlr-->>WG: Done()

    alt 所有 Handler 在 timeout 内完成
        WG-->>Sched: 全部完成
        deactivate WG
        Sched-->>K8s: shutdown ok
    else timeout 触发
        Sched->>Sched: ctx.Done() 触发
        Note over Sched: 剩余 Handler 被强制丢弃<br/>记录指标 ephemeral_dropped_shutdown
        Sched-->>K8s: shutdown timeout
    end
```

### 6.9 对账

**自动取消（两个阶段均可触发）**：

* **Ready 阶段**：在返回的 `[]ReadyResult` 中附上 `Err = ErrScheduleAggregateDeleted` → scheduler 取消 plan + 级联取消所有 pending jobs。物化后立即拦截，避免无效 Claim + Handle。

* **Handle 阶段**：直接 `return ErrScheduleAggregateDeleted` → 同上（§6.5）。兜底 Ready 未覆盖的情况（如 Ready 时实体还在，Handle 前被删）。

两个阶段共享同一个 error，语义一致：**业务实体已删除，plan 不再有意义**。调度层不依赖业务表，只认这一个信号。

**周期性全量对账**：业务方自己注册一条 cron Promise Plan 触发自己的对账逻辑（如 Apple/Outlook/Google 全量重同步：cron 每 24h + Handler 执行全量同步）。

***

## 7. 包布局

遵循 `develop_principle.md` 的分层规则：Domain 定义契约接口，Infrastructure 实现，Application 编排，Interfaces 接入。

```plain&#x20;text
internal/
│
├── domain/common/scheduler/
│   ├── interface.go              # SchedulerService 接口（domain 层契约）
│   ├── types.go                  # Identity / Spec / MisfirePolicy / 特殊 error
│   └── handler.go                # Handler 接口（Ready + Handle + MisfirePolicy）
│
├── infrastructure/scheduler/
│   │
│   ├── interface.go              # 内部接口（PlanStore / JobStore / ClaimHintStore）
│   ├── config.go                 # per-aggregate_type 全局配置
│   │                             #   (max_retries / retry_strategy / exec_timeout / ...)
│   ├── facade.go                 # 顶层构造 + SchedulerService 实现入口
│   ├── zz_fx_module.go
│   ├── zz_fx_lifecycle.go        # 启动 Ticker / Worker / Reclaim；优雅退出
│   │
│   │── ─── 调度控制面 ──────────────────────────
│   │
│   ├── plan/
│   │   ├── service.go            # UpsertPlan / CancelPlan 实现
│   │   │                         #   (UPSERT + cascade cancel + 事务内即时物化决策)
│   │   ├── ticker.go             # Ticker（按 aggregate_type 独立 goroutine）
│   │   │                         #   走从库扫描 + 物化 + Ready 批量调用
│   │   ├── materializer.go       # plan → schedule_job 的展开逻辑
│   │   │                         #   (rrule/cron/once 展开 + offsets + MisfirePolicy 过滤)
│   │   ├── facade.go
│   │   └── repo/
│   │       ├── interface.go
│   │       ├── plan_po.go
│   │       └── plan_repo.go      # schedule_plan CRUD + materialized_count 回扣
│   │
│   │── ─── 投递执行面 ──────────────────────────
│   │
│   ├── dispatch/
│   │   ├── dispatcher.go         # Worker 主循环
│   │   ├── claim.go              # 批量 Claim（CTE + SKIP LOCKED + RETURNING）
│   │   ├── execute.go            # 版本门禁 + Pre-Execute 互斥 + Handle + 超时
│   │   ├── ack.go                # Ack（特殊 error 分流 + 重试退避）
│   │   ├── reclaim.go            # 租约回收（processing + lease_until < now）
│   │   ├── hint.go               # Redis Claim hint 读写
│   │   ├── facade.go
│   │   └── repo/
│   │       ├── interface.go
│   │       ├── job_po.go
│   │       └── job_repo.go       # schedule_job CRUD
│   │
│   │── ─── Ephemeral ──────────────────────────
│   │
│   ├── ephemeral/
│   │   ├── service.go            # EnqueueEphemeral 实现
│   │   │                         #   (AfterCommit + goroutine + WaitGroup)
│   │   └── facade.go
│   │
│   │── ─── Redis ──────────────────────────────
│   │
│   └── redis/
│       ├── claim_hint.go         # sched:claim_hint:{type} ZSET 操作
│       └── facade.go
│
├── application/
│   │   # 业务方在自己的 AppService 中调用 SchedulerService
│   │   # 不需要 scheduler 专属的 application 子包
│   └── ...
│
└── interfaces/
        # scheduler 无 HTTP 接口，不需要 handler
```



**关键约定**：

| 约定                               | 说明                                                                                       |
| -------------------------------- | ---------------------------------------------------------------------------------------- |
| Domain 层只定义接口                    | `SchedulerService` / `Handler` / `MisfirePolicy` / 特殊 error 在 `domain/common/scheduler/` |
| Infrastructure 层实现               | 所有实现代码在 `infrastructure/scheduler/` 下                                                    |
| 执行配置不在 Plan 表                    | `config.go` 按 `aggregate_type` 维护全局配置                                                    |
| 每个子包一个 `facade.go`               | 构造函数入口，遵循 `develop_principle.md` A.1.5                                                   |
| FX Module 在 `zz_fx_module.go`    | 遵循 `develop_principle.md` A.1                                                            |
| Mock 在 `domain/mocks/scheduler/` | 遵循 `develop_principle.md` A.2                                                            |
| 无 `timed/` 子包                    | 当前不引入 Redis ZSET 独立投递路径（TODO §8）                                                         |
| 无 `reconcile/` 子包                | 对账由业务自驱（§6.9），scheduler 不实现对账引擎                                                          |



## 8. TODO

* **领域层 Coordinator 模式**：当业务方在一个事务里需要触发多个 Promise Plan（如修改循环规则同时触发 reminder + materialize + notification）时，在领域层加一个薄包装协调器，避免业务调用点散落多次 `UpsertPlan`。基础设施层不引入事件总线 / multi-handler fanout。

* **Ephemeral 背压**：当前直接起 goroutine，依赖业务 QPS 自然限流。如未来出现 Ephemeral 并发量大的场景（如批量操作产生大量通知），加 channel + worker pool + 容量上限 + 满则丢弃 + 指标。

* **限流 / 熔断**：当前以"按 aggregate\_type 隔离 + Worker 池上限"实现粗粒度隔离。如出现尖刺场景，再补 per-aggregate\_type token bucket 与熔断器。

* **容量规划与压测**：10w QPS 触发场景的实际压测、Ticker batch / N 值的调优、Redis Claim hint 的有效性度量。
