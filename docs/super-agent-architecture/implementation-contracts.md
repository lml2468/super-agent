# 常驻闭环的接口、事务与数据实现

> 2026-12-08 · 工程实现合同。用于控制服务、DSH 宿主、SDK 驱动与受信出站组件的开发和集成。示例描述增量边界。现有工单、入站和动作表的合同与主要索引见 [主设计](../super-agent-technical-design.md#52-数据库关键约束)。

## 责任与调用契约

| 命令、读取或消费 | 调用方及关键输入 | 输出与关键事务 |
| --- | --- | --- |
| `POST /v1/delegations` 与委托更新命令 | 已验证用户或有权发布人。输入目标、责任人、允许的来源及用途、开关、期限和预算，更新带 `expectedRevision`。 | 提交委托版本、执行开关及审计。撤销类命令返回本地生效及跨回退保全进度。 |
| `POST /v1/schedules` 与计划命令 | 委托主体或当前 Worker 的受控工具提出。一次性计划带终止条件和作用域内目标，周期计划带时区和发生规则。 | 同业务槽位与同规范化内容返回原计划。不同内容走明确编辑。返回 `scheduleId`、修订、状态及下一次名义时间。 |
| 调度器提交发生 | 控制服务内部领取者。计划 ID、所见修订、准备处理的唯一名义发生及领取令牌。 | 提交唯一发生、计划状态及标准事件。已经关闭、超期、失权或条件先到时返回可诊断的抑制结果。主库不可用时不发事件，也不推进游标。 |
| `POST /v1/response-requests/{requestId}/reply` | 用户身份或权威渠道映射，带请求修订和来源消息幂等键。 | 同锚点提交回复、结清及唤醒。使用具名审批接口批准精确动作。 |
| `PUT /v1/preferences/{key}`／记忆处置命令 | 偏好主体或获授权管理者。指定作用域及版本，与模型提出的候选可关联。 | 当前版本、替代或失效记录、需要清理的相关派生，恢复保护进度可查询。系统源数据由来源权威维护。 |
| `GET /v1/inbox`／`GET /v1/schedules`／`GET /v1/tickets/{id}` | 当前获授权主体，以短时分页游标或受约束事件流读取。 | 可分别读取来源覆盖、简报、通知进度、计划及原因、工单验收证据和交付结果。撤权后重新校验。 |
| 受信出站组件兑付资格 | 经认证的出站身份。实例、运行代次、执行身份、操作摘要、能力版本和未消费资格。 | 只消费一次。过期、范围失效或恢复冻结拒绝。外部调用发生在数据库事务之后，操作观察独立接收。 |

网络重复使用稳定命令键，不用重试次数推导业务身份。API 成功受理返回 `202`、读取返回 `200`。权限不足和跨范围读取分别返回 `403` 或按不存在返回 `404`。当前状态与预期版本不同、同键异参返回 `409`。校验失败返回 `422`，运行依赖不可用时返回可安全重投的 `503`。响应正文包含受理对象、修订及状态。各状态在保护性读模型可查。

```typescript
type ScopeId = Readonly<{ tenantId: string; workspaceId: string }>;
type Command = Readonly<{ commandId: string; expectedRevision?: string }>;
type Target =
  | Readonly<{ kind: 'ticket'; ticketId: string }>
  | Readonly<{ kind: 'notice_rule'; ruleId: string }>;
type ScheduleSpec =
  | Readonly<{
      kind: 'follow_up'; dueAtUtc: string; expiresAtUtc: string;
      responseRequestId?: string; target: Target;
    }>
  | Readonly<{
      kind: 'recurring'; zoneId: string; localRecurrence: string;
      misfire: 'skip' | 'catch_up_latest'; target: Target;
    }>;
type RegisterSchedule = Command & Readonly<{
  delegationId: string; slotId: string; spec: ScheduleSpec;
}>;
type ReplyToRequest = Readonly<{
  commandId: string; requestId: string; expectedRevision: string; answer: string;
}>;
type ControlReceipt = Readonly<{
  id: string; revision: string;
  status: 'accepted' | 'suppressed' | 'stopped';
  recoveryEvidence?: 'pending' | 'protected';
}>;
```

作用域由宿主根据已认证身份与目标解析。外部请求中的作用域数据不能授权访问。请求聚合可保存窄数据投影，版本比较使用整数修订，外部 JSON 中可用字符串避免精度问题。所有控制命令的幂等记录保存请求散列、对象、版本及结果，读时校验当前权限。

## 事务提交与数据所有权

| 提交者 | 事务内提交的事实 | 事务外行为 |
| --- | --- | --- |
| 常驻委托命令 | 作用域控制行、委托及授权修订、限制或开放状态、审计与独立保全待办 | 限制记录发送至独立控制面。证据确认后更新保护进度。 |
| 定时计划执行 | 计划发生、预算预占、下次调度位置、入口事件、回执、两路义务。绑定等待截止时还提交超时结清及同一唤醒。 | 调度提示仅降低延迟，消费者从持久队列发现。 |
| 响应请求结清 | 带版本的请求、认证回复事实、等待结清、唯一唤醒待办 | Worker 按原工单领取新的尝试，重新加载当前授权。 |
| 简报冻结 | 简报窗口、冻结意图、用户预算、通知槽及派发待办 | 出站前复核模板、权限及正文摘要，按单一交付身份核实。 |
| 工单产物验收 | 不可变引用和验证决定、证据摘要、等待唤醒及时间线 | 检查器和人工复核在事务外进行。提交结果时复核对象版本。 |
| 动作派发 | 当前授权复核、稳定执行身份、一次性许可及审计 | 出站组件消费许可才调用，观察记录以独立事务幂等受理。 |

业务动作先取得需要的作用域或授权锁，再锁实体及轮次、计划行，然后锁条件锚点，最后追加工作项和时间线。多个同类行遵守稳定主键顺序。队列领取事务只锁自己的工作项，推进另开领域事务再次校验领取资格。死锁或超时使用原命令或发生键重试。模型、供应商、对象存储和独立控制面的网络调用不在业务事务中等待。

## MySQL 8.4 关键表样例

既有实体沿用 InnoDB、租户和工作空间组合约束、UTC 微秒时刻及固定身份。以下展示新计划表的主键和可执行的防重结构。引用的委托、事件及恢复范围键由对应迁移增加组合外键。对活跃计划无下一次到期、超过配额或缺失关联的记录，迁移验证必须失败。

```sql
CREATE TABLE schedules (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  delegation_id BINARY(16) NOT NULL,
  slot_id BINARY(16) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  next_occurrence_no BIGINT UNSIGNED NOT NULL,
  state ENUM('active', 'paused', 'closed') NOT NULL,
  kind ENUM('follow_up', 'recurring') NOT NULL,
  next_due_at DATETIME(6) NULL,
  expires_at DATETIME(6) NOT NULL,
  spec JSON NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY uq_schedule_slot (tenant_id, workspace_id, slot_id),
  KEY ix_schedule_due (state, next_due_at, tenant_id, workspace_id, id),
  CHECK (state <> 'active' OR next_due_at IS NOT NULL)
) ENGINE=InnoDB;

CREATE TABLE schedule_occurrences (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  schedule_id BINARY(16) NOT NULL,
  occurrence_no BIGINT UNSIGNED NOT NULL,
  schedule_revision BIGINT UNSIGNED NOT NULL,
  nominal_due_at DATETIME(6) NOT NULL,
  event_id BINARY(16) NULL,
  disposition ENUM('accepted', 'suppressed') NOT NULL,
  reason_code VARCHAR(64) NULL,
  PRIMARY KEY (tenant_id, workspace_id, schedule_id, occurrence_no),
  UNIQUE KEY uq_occurrence_event (tenant_id, workspace_id, event_id),
  FOREIGN KEY (tenant_id, workspace_id, schedule_id)
    REFERENCES schedules (tenant_id, workspace_id, id),
  CHECK (
    (disposition = 'accepted' AND event_id IS NOT NULL)
    OR (disposition = 'suppressed' AND event_id IS NULL AND reason_code IS NOT NULL)
  )
) ENGINE=InnoDB;
```

写入命令在必要的行锁下，比较 `revision` 与名义发生位置；若请求的发生已提交，先返回受理证明。每次选择处理一个已到期时刻时递增同一序号，状态推进与发生插入同一提交。跳过多个历史时刻通过同一发生记录的范围或配套审计反映。标准事件 ID 从稳定计划作用域和发生序号派生，独立的来源事件标识可保存用于对账。数据库回退可回到序号分配之前，历史发生的补跑仍须经覆盖证据推翻默认冻结。

```mermaid
flowchart LR
    Delegation[长期委托] --> Plan[持久计划]
    Plan --> Occ[计划发生]
    Occ --> Inbox[标准入站事件]
    Inbox --> Notice[注意力与通知决定]
    Inbox --> Ticket[工单与执行轮次]
    Ticket --> Wait[持久等待]
    Wait --> Reply[有权回复事实]
    Ticket --> Output[产物及验收记录]
    Notice --> Dispatch[派发与外部结果]
    Output --> Dispatch
    History[当前有权记忆] --> Ticket
    History --> Notice
```

[常驻闭环的数据关系图（SVG）](figures/implementation-contracts-1.svg)

## 实现分块及工程验证

- 先实现事务内调度、同锚点答复及跨回退限制原语，使用模拟时钟、确定性 Worker 和模拟外部服务验收。定时触发与用户回复测试注入提交前后退出，并核对稳定事件及外部结果。
- 再实现状态投影、版本化记忆加载、简报窗口和产物验收。通过清理前后的读权限测试和双来源对照回放确认跨运行记忆行为。
- 最后按来源部署受信出站，逐项核验凭据与网络、恢复回放、停止和在途对账后走真实外部试点。数据库 SQL、已选 DSH 版本、Connector 契约与故障演练的实测记录由实施阶段填写。 [验收与运行计划](operations-and-verification.md)
