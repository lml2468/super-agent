# 基于 DeepSeek Harness 的通用 Super Agent 架构设计与实现方案

**常驻运行修订版，2026-12-08。** Super Agent 可以持续观察有权访问的来源，在用户离线时准备工作，等到新的事实、定时计划或有权回复出现后继续。控制服务维持两条持久回路。注意力回路决定何时告知谁，工作回路推进 Ticket。外部动作由网关按确切目的授权，两条回路共享版本化授权、证据和审计。

**实现基线。** 使用 TypeScript、Cordis 插件、DeepSeek Harness（DSH）和 MySQL 8.4 LTS（InnoDB）。控制服务为模块化单体，独占业务状态写入。两类 DSH Host 按角色处理研判与工单执行，等待时可退出。Connector 使用通用接口接入。受限适配器和实际持凭据的受信出站组件各自部署。首轮模拟可同机，制品使用本地持久卷。跨节点部署用可验证的共享制品存储。恢复控制面及其独立持久证据跨越业务数据库回退。

旧设计、两次评审和证据行号保留在各自基线。本文定义工程设计与试点边界。对应实现、故障复现和本地验收结果见交付记录。 [修订实现方案](../IMPLEMENTATION.md) · [实测验收](../DEVELOPMENT.md) · [常驻专项评审](super-agent-always-on-architecture-review.md) · [12 月 7 日评审快照](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md) · [历史同行评审](super-agent-architecture-review.md)

| 需要作出的决定 | 权威范围 |
| --- | --- |
| 来源何时确认，什么时候出简报或关键通知 | [接入与注意力设计](super-agent-architecture/ingress-and-attention.md) |
| 人离线后谁唤醒工作，回复和停止怎样生效 | [常驻委托、定时和记忆](super-agent-architecture/always-on-lifecycle.md) |
| 定时、跨渠道答复、简报及授权采用什么 API 和事务 | [接口、事务与数据实现](super-agent-architecture/implementation-contracts.md) |
| 哪些进程能读写数据，Connector 凭据和授权如何约束 | [运行拓扑](super-agent-architecture/runtime-boundaries.md) · [授权连续性和驱动信任](super-agent-architecture/authorization-and-connector.md) |
| 重启时怎样恢复输入、等待、进展和制品 | [持久执行与数据设计](super-agent-architecture/state-and-execution.md) |
| 哪一刻起进入在途，何时可查证、补发或恢复出站 | [派发、外部效果与灾备](super-agent-architecture/dispatch-and-recovery.md) |
| 什么证据可以支持试点或扩大观察与写入 | [运行和验收](super-agent-architecture/operations-and-verification.md) |

## 1. 目标与参考依据

- 支持有单向事件、请求响应、有序队列或定时信号的接入。工单可以没有人类发送者、对话线程或原路回复地址。
- 支持持续跟进、并行任务、安全暂停、人工审批、异常接管和交付去重。外部效果不确定时，保留同一次操作并进入查证流程。
- DeepSeek 原型提供 Router／Worker、订阅直达、确定性准入和事务后分发的参考。AgentScope Durable 提供稳定任务身份、实例接管、持久等待和外部动作结果核实的参考。
- 本设计新增 Connector SDK、宿主侧工单协议与动作网关。所用 DSH 集成点在固定版本做契约验证。具体 API 名称以该版本为准。 [DeepSeek 原型架构](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/docs/007-architecture.md) · [AgentScope Durable 故障恢复](https://github.com/agentscope-ai/agentscope-java/blob/0b3739c6028ec88942ca9b22a55dd68819e4baa7/docs/dev/zh/docs/harness/durable-recovery.md)

### 1.1 参考证据与实现取舍

《Build Your Own Duet》（@choopyplug1，上传 PDF，2026 年 10 月）在第 1–2 页提出注意力和工作两条回路。第 3–7 页给出事件研判、低噪声交付、后台准备和逐动作审批。第 9–13 页讨论沉默的审计、团队归属、租户配额、回放和影子运行。第 13、15 页将这些机制明确归于作者的独立工程设计。本文用它分析主动行为，DeepSeek 提供跨来源续办的工单模型，AgentScope Durable 提供执行恢复边界。Anthropic 的《Building always-on agents》提供事件收件箱、定时、记忆、权限与出站队列的常驻周期。本文以数据库事务和分方向权限实现这一周期。 [Anthropic 常驻运行指南](https://claude.com/resources/articles/building-always-on-agents) · [Managed Agents 的职责分离](https://www.anthropic.com/research/managed-agents)

| 参考思路 | 在本项目的落地取舍 |
| --- | --- |
| Duet 文中的共享上下文与统一线程 | 持久化策略、带来源的证据和用户可见时间线。个人视图可呈现统一收件箱，团队按工作空间、收件人和 Ticket 授权读取。每个 Worker 保留独立上下文。 |
| Watch / Judge / Speak | 先保存来源事件，再按业务对象聚合。规则处理已知场景，DSH Router 批量判断语义候选。通知策略单独决定 `alert / digest / silent`。 |
| DeepSeek 的接单与订阅 | 接单独立于通知。验证过的追问或结果可按稳定关联送达同一 Ticket，既可安静准备，也可在尚未建立 Ticket 时先提醒。 |
| Prepare / Gate / Defend | Worker 在授权范围内准备可审阅的产物，每个受限外部动作绑定一个不可变审批版本。供应商凭据由受信出站组件注入。通知和交付按当前授权检查内容、收件人和目标。 |
| AgentScope 稳定 Turn、租约与外部查证 | 退避、等待和接管基于 MySQL。保留逻辑身份和已确认的外部结果。DSH 的恢复粒度由适配器验证。 |
| Learn / Replay | 保存编辑、跳过及补报的反馈，在影子流量和固定语料中检验规则修订。上线策略经授权发布，紧急底线由代码强制。 |
| 常驻定时与跨运行记忆 | 用持久计划、条件等待和授权回复重新唤醒。每次运行加载有范围的规则、来源、已告知事实和工作进展。用户可以更正、撤销或停用。 |

由此固定三个独立决定。**是否接单由工作策略决定，是否打扰由通知策略决定，是否提交外部效果由动作闸门决定。** 优先级描述时效和影响，执行授权描述可对哪些资源做什么。各自记录决定和原因。

## 2. 组件与职责

```mermaid
flowchart LR
    Ext[外部来源] --> Conn[连接器接入]
    Provider[外部提供方] <--> Outbound[受信出站组件]
    Recovery[独立恢复控制面] -.-> Outbound
    subgraph Control[控制服务]
        Wake[持久定时] --> Intake
        Api[公开接口] --> Reply[答复与执行控制]
        Reply -->|结清条件并追加待办| Work
        Api --> Intake
        Api --> Work
        Api --> Attention
        Intake[接入与游标] -->|持久注意力工作| Attention[注意力研判和通知决策]
        Intake -->|持久工单路由工作| Route[工单路由与准入]
        Attention -->|经规则准入的准备请求| Route
        Route --> Work[工单授权与持久执行]
        Work -->|待审批或已交付事件| Attention
        Attention -->|受策略约束的通知意图| Effects[动作闸门与执行账本]
        Work -->|动作提议| Effects
        Effects -->|结果与待唤醒工作| Work
        Context[策略、证据、审计] --- Attention
        Context --- Work
    end
    Conn -->|请求受理标准事件| Intake
    Attention <-->|语义研判| Router[路由研判宿主]
    Route <-->|归属判断| Router
    Work <-->|领取、续租、检查点| Worker[工单执行宿主]
    Effects -->|一次性资格或只读查询| Outbound
    Outbound -.->|独立的结果事件| Effects
    Recovery -.-> Api
    Context <--> DB[(MySQL 权威数据)]
    Client[用户与 API 客户端] <--> Api
```

[系统总览图（SVG）](super-agent-architecture/figures/super-agent-technical-design-1.svg)

| 组件 | 持有的职责和接口 |
| --- | --- |
| Connector 注册 | 管理实例、版本、启停、配置、能力及可信级别。相同协议驱动可配置多个独立实例。供应商凭据由受信出站边界取得。 |
| 委托与唤醒 | 管理长期授权、计划、澄清和当前权限的开关。到期或回复产生持久事实，经现有入口和等待机制继续。 |
| 记忆与验收 | 组装有权的跨运行上下文，保留偏好、事实及进展。产物验收与外部发布分别提交。 |
| Ingress | 校验接入凭据、签名与载荷，在同一事务写入事件、去重回执及两条回路的待办，提交后返回受理回执。轮询和队列采用各自的确认协议。 |
| 注意力模块 | 聚合业务信号、管理语义研判候选、执行紧急底线及通知规则，记录提醒、简报、沉默及其原因。 |
| 工单路由 | 代码做来源与身份检查、确定性关联。DSH Router 提议研判及语义归属，宿主按照对应的策略和版本分别提交两个决定。 |
| 策略与反馈 | 保存已发布的策略、来源与动作授权、通知偏好和反馈证据。规则修订按作用域审核和发布。 |
| 工单模块 | 管理 `Ticket`、`Mandate` 和业务关联。HTTP、Router 与 Worker 共用宿主的工单命令。 |
| 执行模块 | 管理 `Turn`、`Attempt`、输入和等待。调度器负责持久领取、配额、租约与接管。审批作为等待条件，由动作模块保存并结清。 |
| DSH Adapter | 创建角色会话，投递输入，观察会话事件，注册受控工具，支持取消及恢复。它是唯一直接依赖 DSH Agent API 的模块。 |
| 动作模块 | 管理单动作审批快照及 `Action`、`Delivery` 持久状态。网关复核权限、出站内容与审批，记录执行身份、回执和查证过程。通知和交付复用外部执行协议。 |
| Artifact Store | 保存大载荷和产物，提供内容摘要、保留期与访问检查。数据库记录对象引用和版本。 |

Router 在工作空间内通过内部 API 领取候选，按证据和可见范围装配批次。可以在一次模型调用中返回两类提议，研判和工单关联各自拥有持久决定和失败处理。Worker 默认每个工单有独立逻辑上下文，运行实例按 `Attempt` 绑定。轮询、研判、Turn、动作及通知分队列或分配额，共用控制进程和 MySQL；结果回调、审批与关键规则通知保留处理容量。Router 或 Worker 进程退出时，入口继续持久受理，规则能确定的通知继续由控制层调度。

## 3. Connector SDK

### 3.1 接口和版本

以下代码定义拟实现的 SDK 边界。示例省略传输编码和配置管理方法。所有引用由宿主解析，Connector 返回的外部标识始终带实例作用域。

```typescript
type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

type ResourceRef = {
  connectorInstanceId: string;
  kind: string;
  externalId: string;
  version?: string;
};

type EventDraft = {
  externalId: string;
  revision?: string;
  type: string;
  schemaVersion: number;
  occurredAt?: string;
  actor?: { kind: 'user' | 'service'; externalId: string };
  subject?: Omit<ResourceRef, 'connectorInstanceId'>;
  correlations?: { kind: string; key: string }[];
  destination?: string;
  payload: Json;
};

type ReadRequest = { resourceType: string; resourceId: string; version?: string };
type ReadResult = { version?: string; content: Json };

type Operation = {
  executionId: string;
  capability: string;
  capabilityVersion: number;
  providerKey: string;
  args: Json;
  expectedTargetVersion?: string;
  providerFence?: string;
};

type Observation =
  | { state: 'running'; remoteRef: string }
  | { state: 'succeeded'; remoteRef?: string; output: Json }
  | { state: 'failed'; code: string; effect: 'none' | 'partial' | 'applied' | 'unknown' }
  | { state: 'canceled'; remoteRef?: string; effect: 'none' | 'partial' | 'applied' | 'unknown' }
  | { state: 'unknown'; reason: string };

type LookupResult = Observation | { state: 'not_observed'; evidence: string };
type RetryProtection =
  | { kind: 'none' }
  | { kind: 'provider_idempotency'; keyScope: string; guarantee: string;
      minWindowSeconds: number; clockStart: string; lateRequestRule: string }
  | { kind: 'provider_fence'; scope: string; proofContractVersion: number };
type FenceProof = {
  priorDispatchAttemptId: string;
  newProviderFence: string;
  evidence: Json;
};
type OutcomeEvent = {
  observationId: string;
  executionId: string;
  providerKey: string;
  providerRevision?: string;
  observation: Observation;
  evidence: Json;
};
type CursorPosition = {
  generation: string;
  revision: string;
  cursor: string | null;
};
type PollGrant = { stream: string; position: CursorPosition; lease: string };

type TrustClass = 'restricted_adapter' | 'trusted_provider_executor';
type CapabilityRequest = Readonly<{
  capability: string;
  capabilityVersion: number;
  target: Omit<ResourceRef, 'connectorInstanceId'>;
  args: Json;
}>;

interface RestrictedAdapter {
  normalize(raw: Json): Promise<EventDraft[]>;
  describeRequest?(event: EventDraft): Promise<CapabilityRequest>;
}

interface TrustedProviderExecutor {
  read?(request: ReadRequest): Promise<ReadResult>;
  execute?(operation: Operation): Promise<Observation>;
  lookup?(operation: Operation, remoteRef?: string): Promise<LookupResult>;
  fencePriorDispatch?(operation: Operation, priorDispatchAttemptId: string): Promise<FenceProof>;
  cancel?(operation: Operation, remoteRef?: string): Promise<Observation>;
}

interface EventSink {
  accept(event: EventDraft): Promise<{ eventId: string }>;
  acquirePoll?(stream: string): Promise<PollGrant>;
  acceptBatch?(batch: {
    grant: PollGrant;
    batchId: string;
    nextCursor: string | null;
    events: EventDraft[];
  }): Promise<{ eventIds: string[]; committedPosition: CursorPosition }>;
}

interface TrustedOutcomeSink {
  acceptOutcome(event: OutcomeEvent): Promise<{ observationId: string }>;
}
```

`EventSink` 由宿主按照经过认证的 Connector 实例注入。Webhook、轮询、队列消费者都调用同一入口。宿主用该实例的 ID 补全事件 `subject`，生成外部对象的 `ResourceRef`。交付属于具名动作，例如 `mail.send` 或 `artifact.publish`，在业务上有独立的目的地选择、模板和发送状态，底层复用 `execute / lookup / cancel`。来源适配与实际执行可以使用同一 SDK 的不同角色契约。第三方适配器只有事件或能力请求接口。供应商凭据、真实写调用和受信回调注册只提供给执行角色。

Manifest 声明 `driverId`、`sdkVersion`、运行角色、配置 schema、事件类型及版本、读操作和动作清单。受信运行角色由实例管理与部署配置签发。驱动自报的角色不授予对应权限。每个动作声明参数和输出 schema、权限、资源作用域、同步或异步模式、`RetryProtection`、查证键、证据契约、条件写入和取消语义。查证未观测到原效果只返回观察证据。远端围栏凭证通过独立、经版本验证的能力契约取得，须覆盖尚在途的旧请求并证明原效果未发生。围栏申请若会改变远端状态，也须通过网关授权。异步回调先由受信入口按提供方协议认证，再经 `TrustedOutcomeSink` 以实例身份提交证据。动作版本固定在执行记录中。旧版动作保留查证所需的兼容接口，版本升级以契约测试为准。 [派发契约](super-agent-architecture/dispatch-and-recovery.md) · [接入交接](super-agent-architecture/ingress-and-attention.md)

### 3.2 日常接入与确认

| 接入形态 | 受理协议 |
| --- | --- |
| Webhook | 校验签名、有效期、请求大小和实例绑定。用外部稳定事件 ID 去重。事务提交后返回 `202` 和事件 ID；已受理的重复请求返回原回执。 |
| 轮询 | 轮询驱动先领取流租约及代次，再通过 `acceptBatch` 同事务提交事件和游标。按实例、流、代次及批次 ID 去重。同键异参拒绝。新批次校验租约、代次和单调提交修订，复用的外部游标值也不会让旧申请重新有效。 |
| 队列 | 消息入库和工作记录提交后确认消费。相同消息重投交给入口去重。支持顺序的来源可用分区和源序号，但接入仍应容忍延迟和重复。 |
| 定时器 | 有权计划生成稳定发生。计划状态、发生、就绪事件和两路待办同事务提交。停机和时区见[定时器合同](super-agent-architecture/always-on-lifecycle.md#定时器和持久计划)。 |
| REST／人工提交 | 认证后提供幂等键。相同键和相同规范化请求返回原回执。同键异参返回 `409`。 |

对于没有原生事件 ID 的来源，驱动得提供稳定业务键及修订规则，并在 Manifest 里记录其适用范围。载荷摘要只在来源明确允许把相同内容视为同一事件时用作身份，避免吞掉两次内容相同的独立请求。入口记录 `occurredAt` 和服务器生成的 `receivedAt`。大载荷先建立有期限的暂存记录，再写入并校验不可变对象。引用提交与清理抢占同一暂存行，避免清理正在提交的对象。详情见 [制品提交与清理](super-agent-architecture/state-and-execution.md#制品提交与清理)。

## 4. 路由、授权与工单模型

### 4.1 注意力回路

1. **观察与聚合。** 持久入口按来源身份去重，聚合器再按工作空间、信号类型、业务对象与作用域合并近似事件。以一次故障为例，40 个独立错误事件都可追溯，通知只引用同一信号及其变化。可靠重投和业务噪声聚合使用不同的键。每实例配置推送或轮询节奏、超时和调用预算。来源落后或不可用时，收件箱显示覆盖范围与缺口。
2. **研判。** 由代码判断来源权限、对象归属、已知规则、截止时间和最低关注级别。需要语义判断时，DSH Router 在相同可见范围内批量返回 `severity`、影响、截止时间、置信度、证据引用及可选准备建议。宿主验证证据与规则底线。周期性信号可按同类时间段建立基线，样本不足走首次出现路径。严重级别无法证实的事件标为待查，原文里的紧急措辞只作为内容。可客观验证的严重规则可以绕过模型队列。
3. **决定谁何时看到。** 依据业务归属与值班规则选收件人，再按时效、静默时段、个人配额和已知信息决定 `alert / digest / silent`。同一信号的重复证据更新收件箱条目；级别上升或预设升级条件满足时可新发一次。对授权策略明确标记的关键规则预留告警容量，并允许覆盖静默窗口。出站数据策略和收件人权限在这些路径上同样有效。
4. **发送与审计。** 即时告警和简报都通过动作网关。系统通知使用已授权的目的地和最小字段模板。对外业务内容进入第 7 节的审批流程。同一信号发生轮次内，收件人、通知槽位以及明确的升级代次决定稳定交付键。一般证据更新只改变收件箱。控制服务在同一事务锁定收件人的通知进度，必要时预占额度、保存通知意图和待办。重复排队复用原交付记录，确认未发才释放额度。审计保留观察范围、输入证据、决策和抑制原因。简报区分已覆盖、未观测、待核实投递及已告知进展，按有权收件人和固定窗口去重。 [简报与已告知记录](super-agent-architecture/ingress-and-attention.md#简报与已告知记录)

| 决策 | 输出 | 能独立成立的例子 |
| --- | --- | --- |
| 注意力 | `alert / digest / silent`，收件人、投递时机及理由 | 接入异常证据触发最小告警，可以暂时没有 Ticket。 |
| 工单路由 | `accept / attach / ignore / clarify / stop`，绑定原事件与授权 | 例行对账可以后台准备，用户在简报里看结果。 |
| 动作授权 | `allow / require_approval / deny`，策略版本、范围和限制 | 已有 Ticket 且紧急的发布动作，仍需符合对应授权和审批。 |

### 4.2 工作回路与工单身份

**`Ticket` 是贯穿接单、授权、执行和交付的内部工单聚合。** 它沿用 DeepSeek 原型的工单语义，具有稳定的 `ticketId`，可积累多轮执行与交付记录。GitHub Issue、客服单、审批单等外部工单通过 `ResourceRef` 关联到内部 `Ticket`，各自使用来源系统的编号和生命周期。定时器和业务事件也可直接创建 `Ticket`。 [DeepSeek Ticket 与 Assignment 的定义](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/docs/001-domain.md)

| 对象 | 语义 |
| --- | --- |
| `Event` | 已受理的外部事实，保留来源、原始身份引用、类型、载荷版本和处理决定。 |
| `Signal` / `AttentionDecision` | 聚合同一业务现象的事件引用与状态。按收件人记录通知处置、理由和已知信息，生命周期可独立于 Ticket。 |
| `ResourceRef` | 外部对象引用，由 Connector 实例、对象类型和原生 ID 标识，可附对象版本。 |
| `Correlation` | 来自 Connector 的业务关联键与工单之间的绑定。每条绑定声明 `instruction` 或 `context`，以及哪些来源可用。讨论 ID 是一种普通关联键。 |
| `Ticket` / `Mandate` | `Ticket` 保存目标、验收标准、产物、来源关联和阻塞处理。`Mandate` 记录资源范围、允许准备与执行的动作、资源预算、策略版本和授权依据。 |
| `Turn` / `Attempt` | 一次有独立身份的执行请求与一次实际运行。一个 Ticket 串行推进其 Turn，多个 Ticket 可并行。接管保留 `turnId`，更换 `attemptId`。 |
| `Input` / `Wait` | 发给工单的结构化输入与等待条件。等待可绑定动作、审批版本、业务键加版本或绝对时间。登记、结果先到和取消的合同见 [持久等待](super-agent-architecture/state-and-execution.md#持久等待)。 |
| `Action` / `Delivery` | Action 以 `actionId` 绑定稳定意图和不可变提议版本，进入已授权状态时分配 `executionId`。Delivery 保存交付目的地、内容摘要与同一动作的外部结果。 |
| `Delegation` | 约束长期工作中可观察、后台准备、提醒及写入的作用域、方向与累计预算。派发仍需相应工单或系统通知授权。 |
| `NoticeGrant` | 由有权策略发布人建立的系统通知授权。绑定发生规则、模板、渠道、收件资格、额度及撤回条件，可独立于工单。 |

**处理顺序。** 持久化事件 → 解释来源和发件人 → 检查来源策略 → 查找可信关联 → 投递上下文或排队研判。对来源受信且关联唯一的输入，代码可直接投递。归属含糊、需要发起新工作或涉及跨工单协调时，由 Router 输出有 schema 的 `accept / attach / ignore / clarify / stop` 提议。每项提议包含原事件、候选工单、依据以及版本。提交时重新检查权限和工单版本。候选可按工作空间、小批量排队，单条提议验证失败只影响本条。

**授权边界。** 来源连接权限、各类事件触发准备的权限、外部副作用权限分别授予。规则可以授权某一类系统事件开启准备工作。人工指令需要通过明确的入口、经验证的身份和范围校验。已验证的来源携带的文章、附件、消息正文和工具结果是证据。它们可被引用，也可触发已发布的规则，正文无法写入授权。Connector 原生身份经来源映射后使用，跨来源合并依赖可信目录或显式绑定。创建工单、扩大范围、关闭工单、改变授权属于独立操作。

**主动规则的发布模式。** `shadow` 只读并记录会否准备或通知，不启动实际执行或外发；影子与线上分别保存决策。进入 `prepare` 后，可使用获准的只读能力并在隔离环境准备产物，将待审项呈现在经授权的收件箱。会向外部提交作业或产生费用的能力另走外发授权和预算。外部告警或业务交付进入 `live` 后各按自己的授权逐项开放。明确提出的正常请求在当前用户授权内执行，独立于主动规则试运行。重放与影子模式的派发保护由宿主执行。

**幂等语义。** 同一事件、同一路由规则的默认接单意图只有一条受理结果。确实要拆分多个工单时，由策略显式声明独立接单槽位并分别生成确定性键。扇出固定为一个 `(eventId, ticketId, inputKind)` 一条投递。指令匹配多个候选工单时，默认交由 Router 澄清。上下文型事实可按规则广播。作为同一业务事项的跨来源事件可由已授权的业务键合并，控制服务在工单接单槽位上串行创建，保留每条来源的接单决定。

### 4.3 共享上下文与反馈

上下文分三类。已批准规则保存原文、编译后的可校验策略、版本和发布人，由宿主解释。跨运行装配另读取已确认偏好、已告知事实、来源指针及工单进展。每次应用当前权限，失权的来源及衍生状态禁止进入新的模型上下文。事实保存 Connector 实例、资源版本、权限和有效期，进入审批时通过相应事实来源核实。模型摘要只用于定位需要读取的记录。收件箱可以呈现一条时间线，同时投影事件、通知、工单和审批。DSH 会话按授权作用域装配上下文，持久记录和可见范围由控制层确定。

记录 `skip / edit / approve / seen / missed` 及作用域和原因。审批被拒、提醒太频繁、渠道不适合、草稿内容有误应分别标记，避免用业务审批结论替代通知质量反馈。系统可提出修改通知阈值、简报顺序和草稿偏好的规则修订。修订要有固定范围、历史数据对照和有权发布者确认。关键规则底线、资源授权、出站和审批政策通过独立的管理权限维护。首版支持记录与人工发布，待累积样本后再评估自动生成改进建议。 [记忆读写与失效](super-agent-architecture/always-on-lifecycle.md#跨运行记忆)

## 5. 状态机、调度与持久存储

### 5.1 状态与控制协议

工单关闭、执行轮次结束、外部操作结束、外部效果已经核实、发出交付分别更新。界面分别显示。动作取消时即使提供方报告「已停止」，也需继续记录原动作已经发生的全部或部分效果。每个对象允许的转换、证据归属和读模型见 [持久执行与数据设计](super-agent-architecture/state-and-execution.md)。

| 对象 | 主要过程 | 控制边界 |
| --- | --- | --- |
| 工单 | 开放、关闭、授权后续办 | 同范围续办保留原工单，新开执行轮次。人工停止撤回原授权，后续重新授权并创建关联工单。 |
| 执行轮次与尝试 | 排队、运行、等待、暂停或处理取消，再记录终态 | 轮次终态保持，实例接管保留原轮次并创建新尝试。暂停时结果可入库，恢复后重新判断未结清条件。 |
| 动作提议与执行 | 提议、等审／已授权、派发资格已提交、执行结果 | 修改生成新提议版本。撤权时的保证以 [派发授权生效点](super-agent-architecture/dispatch-and-recovery.md#派发授权生效点) 为准。 |
| 外部效果与交付 | 效果未知、确认未发生、部分发生、确认发生；交付独立记录 | 外部效果未知进入待核实，早到或冲突回执按证据契约处理。交付可能在轮次完成后继续，仍须通过出站与权限核查。 |

用户控制命令带请求身份和预期版本。系统确认收到控制命令后，客户端从持久状态判断暂停、取消或核实是否实际完成。前置条件未消除时，等待中的工作不会推进。普通追问与执行中的引导由已提交的输入进度分别核实。

### 5.2 数据库关键约束

业务表统一包含 `tenant_id`，UUID 以 `BINARY(16)` 存储。授权访问层从已验证身份提取租户，仓储接口要求显式租户范围，工作空间资源使用租户、工作空间和对象身份组合链接。跨外部实例或用户的读取由服务端再次授权，数据库约束用于保持引用范围一致。调度器等跨租户服务使用独立凭据与受控接口。外部事件键和幂等键采用二进制比较，修订缺省映射为保留的非空值，确保唯一约束按预期生效。业务时刻用 `DATETIME(6)` 保存 UTC，租约判断采用数据库 `UTC_TIMESTAMP(6)`。业务版本使用整数。

| 数据表 | 唯一性与查询入口 |
| --- | --- |
| `connector_instances`、`connector_cursors` | 实例与凭据引用分离。游标按租户、工作空间、实例、流或分区唯一。流代次、租约与游标修订在同一行校验。 |
| `ingress_events`、`routing_decisions` | 事件按租户、实例、外部 ID、非空修订标识唯一。决策按事件、路由规则和接单槽位保存唯一受理结果及审计历史。 |
| `signals`、`attention_decisions`、`notification_budgets` | 信号按工作空间内的业务键及发生轮次聚合。通知意图按信号发生轮次、收件人、通知槽位和升级代次去重。版本更新受同一收件人通知进度约束，额度按统计窗口预占。 |
| `policy_versions`、`feedback_events` | 保存版本、发布范围和反馈证据。重放固定策略版本并使用隔离标识。 |
| `tickets`、`mandates`、`correlations` | 工单包含当前版本与授权引用。关联按租户、实例、类型、关联键查询，允许匹配多个工单并区分上下文权限。 |
| `turns`、`attempts`、`ticket_inputs` | 同一 Ticket 内 `request_id` 唯一。工单内使用单调输入序号，外部事件投递唯一。Attempt 保存历史，当前推进权以 `ticket_leases` 为准。 |
| `ticket_leases` | 主键 `(tenant_id, ticket_id)`，关联所属工单。随 Ticket 创建且保留该行。领取或接管时锁定该行，更新持有者、到期时间和递增的 `epoch`。释放时清除持有者与到期时间，保留 `epoch`。 |
| `actions`、`action_proposals`、`approvals`、`deliveries` | 动作意图键按工单或系统通知的作用域去重。提议按 Action 和版本唯一，审批绑定提议版本与效果摘要。已授权的动作持有唯一执行 ID，派发资格及远端观察独立持久化，可按实例与远端引用查证。 |
| `waits` | 等待及结果锚点共享带作用域和条件版本的身份，来源包括动作、审批、业务事件、有权回复及绝对截止时间。 |
| 常驻与记忆 | 委托、作用域开关、计划及发生、回复回执、简报与覆盖记录、记忆及失效证据。持久标识、索引和 SQL 见[接口与数据实现](super-agent-architecture/implementation-contracts.md)。 |
| `work_items`、`ticket_events` | 工作项按租户、队列和业务动作键去重，用 `(queue, status, available_at, id)` 索引扫描到期行。优先流量使用独立队列和调度配额。公开工单事件按工单和序号回放，游标可续接。 |

业务行、公开事件和工作项通过同一 InnoDB 事务写入。调度事务使用 `READ COMMITTED`，在主库用 `FOR UPDATE SKIP LOCKED` 短批量领取到期工作项并提交领取令牌。推进轮次时另开事务，按业务锁序锁定工单与 `ticket_leases`，复核待办令牌后更新租约持有者、到期时间和 `epoch`。待办领取者在推进前退出时，令牌过期后重新领取。有冲突的工单延后处理，`SKIP LOCKED` 跳过的行由后续扫描领取。死锁或锁等待超时重试复用原业务幂等键。开启 binlog 时使用行级日志。领取、续租和状态提交均以主库为准。 [MySQL 锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html) · [InnoDB 隔离级别](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)

提交阶段在同一事务锁定租约并校验租户、工单 ID、持有者、`epoch` 和有效期，再写状态、事件和工作项。模型调用、网络调用与本地工具在事务之外。等待时持久化条件再释放执行槽。到期扫描负责重调度失联令牌，进程启动时也检查到期工作。通知只用于降低延迟，所有可恢复的工作均从持久记录发现。入站在同一事务写两条独立待办；调度不得绕开当前运行代次与恢复中的出站冻结。

**公平性与顺序。** 每租户限制积压、活跃工单和 Connector 并发。按 Ticket 串行消费有顺序要求的输入，按 Connector 实例限流。不同 Ticket 可以并行。上游没有序列保证时根据版本和动作身份匹配，按接收顺序保存，迟到事件不能使状态回退。对带版本的更新按前置条件处理。执行队列给人工输入和工具回调保留配额，避免大批新工单挤占已在推进的工单。

## 6. DSH 的具体集成方式

### 6.1 插件组成和角色

| 插件 | 运行在哪 | 提供的能力 |
| --- | --- | --- |
| `super-agent-router` | DSH Host 的 Router profile | 注册 Router preset 与研判卡片。用 `attention_assess` 和 `route_propose` 提交研判与工单提议，通过控制服务读取候选和授权范围内的证据。 |
| `super-agent-worker` | DSH Host 的 Worker profile | 注册 Worker preset、受控上下文读取、`action_propose`、`action_get`、`wait_for`、跟进和澄清提议、产物提交及 `handoff`。 |
| `dsh` 适配模块 | 两类 DSH Host 进程共用的应用代码 | 将创建会话、投递、观察、取消和历史读取转为锁定版本的 DSH 调用。记录 DSH 会话 ID、日志位置和适配器能力。 |

初始在固定包版本验证插件生命周期、preset 组合、会话创建和日志读取、inbox 投递、消息标识留存、停止与重启。原型的 `Sessions` 和 `AgentDelivery` 已演示如何从 live session events、持久历史和待收件箱按请求 ID 核对投递。适配器应复用这一语义并测试持久刷写的边界。内置的通用 shell、网络工具和插件管理能力在受管理 preset 中按角色裁减。需要执行任意构建代码的任务通过受限沙箱能力运行。 [原型会话实现](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/src/app/sessions.ts) · [原型投递实现](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/src/app/delivery.ts) · [DSH 权限 preset](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/permission-presets.md)

### 6.2 输入、工具与检查点

1. **输入先落库。** `ticket_inputs` 先保存稳定输入 ID 和工单内序号，再投递到 DSH。相同会话的重试先查已持久化历史和可见 inbox。收到请求与会话已读分别记账。宿主提交检查点时记录连续已应用前缀及已证实应用的离散输入。较新的引导提前应用时不越过缺号推进前缀。
2. **先验证会话写入归属，再决定恢复方法。** 若原会话只有一个可证实的写入者，可按适配器契约继续使用其持久历史。进程失联或持有者无法确认停止时，新 Attempt 使用新的物理 DSH 会话，从已提交的工单摘要、输入、产物和动作账本重建上下文。旧 Attempt 无权提交新状态或新动作。工作区写入也需隔离，可按 Attempt 使用独立工作区，从已发布的不可变快照重建。
3. **工具请求自带持久动作引用。** `action_propose` 在事务提交后返回 `actionId`、当前闸门决定及已分配的 `executionId`（适用时）。Worker 用 `action_get` 查询进度，用 `wait_for` 登记审批或结果条件并退出当前运行。条件结清后唤醒原执行轮次。释放执行槽后，其他工单可继续运行。
4. **检查点保存可验证的宿主事实。** 包含 `ticketRevision`、`turnId`、输入应用前缀与离散 ID、Worker 摘要、引用的 DSH 会话和日志位置、当前等待、已登记动作及产物验收进度。新尝试装配时读取当前有权的记忆与证据，失权时新建物理会话。输入、动作事实、产物仍来自各自权威记录。首版的恢复粒度是这些宿主边界。原生模型步骤的逐步恢复需要 DSH 提供相应持久事件、兼容状态格式和接管契约，作为后续适配能力。 [DSH 输入和接管](super-agent-architecture/state-and-execution.md#dsh-输入检查点与接管)

每次准备执行前都给 Worker 指定输入资源、完成条件、产物形式、禁止能力、执行预算和阻塞时的处理。活跃运行时间、模型调用和工具用量按 Ticket 或 Turn 持久记账，接管沿用余额。审批、回调与其他等待有自己的业务截止时间。超出执行预算时生成可审阅的已完成部分和继续条件。沙箱只持有本次 Attempt 的内部能力凭证，外部系统的凭据由受信执行组件在受限作用域中代理使用。

## 7. 动作闸门与恢复协议

对外请求沿五个阶段推进。**持久提议、批准、提交派发资格、外部生效、核实结果是不同的完成点。** 应用在途承诺以第三个阶段为边界，外部效果以第四、第五阶段的证据为准。完整状态和失败时序见 [派发、外部效果与灾备设计](super-agent-architecture/dispatch-and-recovery.md)。

| 对象与动作 | 目标合同 |
| --- | --- |
| 工单动作授权 | 读取工单当前授权及其修订，校验能力、资源和出站政策。需人工审批时，批准绑定冻结的目标、内容摘要、能力版本、前置条件和期限。 |
| 系统通知授权 | 按工作空间的规则、信号发生轮次、收件人、渠道和最小模板提交通知授权。派发前校验收件资格、版本及数据级别。按相应授权路径执行，可无工单。 |
| 持久业务动作意图 | 宿主在可产生副作用的业务步骤先登记稳定槽位。重复请求核对参数摘要，异参必须显式编辑提议或另行授权。工作会话可按槽位核对受理结果。 |
| 取消和撤权 | 提交派发资格前，取消、撤权和派发都由同一数据库授权行和动作行串行决定。派发先提交时，对在途请求记录暂停新派发、可能的取消及查证，向用户区分「已阻止」和「在途待核实」。 |
| 补发资格 | 只在远端幂等保证仍有效，或远端能证明原效果未发生且旧请求永久无法生效时自动补发。普通查证的「未观测到」只补充证据。 |
| 数据库恢复 | 切换独立运行代次，受影响方向默认关闭。分别证明当前权限、撤权与删除连续性和恢复点之外的外部效果，再按方向及范围开放。 |

业务外发默认逐动作审批。只读、沙箱内准备、授权范围明确的低风险能力和模板化系统提醒走各自显式规则。硬性禁止、目标越权、关键证据不足或出站不合规时拒绝。动作详情通过权限校验后展示确切批准内容，预览按数据级别裁剪。审批后改正文、收件人、产物或资源版本，需要新的提议版本和授权。

## 8. 应用 API、权限和可观测性

### 8.1 对外 API

| 路由 | 行为 |
| --- | --- |
| `POST /v1/ingress/{instance}` | 专用 Connector 身份提交事件。原始 webhook 格式由注册实例的入口处理。返回 `eventId` 和已受理状态。 |
| 常驻与用户控制 | 委托、计划、回复、偏好及停用按[接口、事务与数据实现](super-agent-architecture/implementation-contracts.md#责任与调用契约)受理。 |
| `POST /v1/tickets` | 明确发起工单，输入目标、资源限制和可选交付目的地，返回 `ticketId`、`turnId`。使用 `Idempotency-Key`。 |
| `POST /v1/tickets/{ticketId}/inputs` | 追加上下文、`steer` 或排队新 Turn。使用幂等键，附目标 Turn 或版本（适用时）。 |
| `POST /v1/turns/{turnId}/commands` | `pause / resume / cancel`，包含 `commandId` 和适用的 `expectedRevision`。 |
| `GET /v1/tickets/{ticketId}` | 当前状态、阶段、授权摘要、产物、待审批或待核实项。 |
| `GET /v1/tickets/{ticketId}/events` | 游标分页或 SSE，用最后事件 ID 续接。临时 token 流可作为预览；完整结果、状态和事件从持久记录读取。 |
| `GET /v1/inbox` | 分页读取当前收件人可见的提醒、简报、待办及来源覆盖状态，允许返回无 Ticket 的通知条目。 |
| `GET /v1/approvals/{approvalId}` | 在权限范围内读取不可变动作快照、预期效果和有效期。 |
| `POST /v1/approvals/{approvalId}/decision` | 提交 `approve / edit / skip`，校验身份、提议版本、效果摘要与有效期。编辑生成新版本并重新送审，响应表示已持久受理。 |
| `POST /v1/attention/{decisionId}/feedback` | 对明确的研判或通知决定追加有身份的反馈。策略发布由独立的管理权限处理。 |
| `GET /v1/actions/{actionId}` | 在当前授权范围内分别读取提议、派发、执行、外部效果及交付状态。 |
| `POST /v1/actions/{executionId}/reconcile` | 由授权人员提交外部结果和证据。审批操作与核实未知效果使用独立权限。 |
| `GET /v1/connectors/{instance}/health` | 连接状态、游标延迟、活动动作和最近失败。配置变更由管理员接口执行并审计。 |

命令成功受理返回 `202`，读取成功返回 `200`。未认证返回 `401`，权限不足返回 `403`，越域资源按不存在返回 `404`。`409` 表示幂等冲突或版本竞争，`422` 表示合同输入错误，`429` 表示流量配额，`503` 表示暂不可受理。入口 ACK 表示已持久存储。外部结果以状态 API 或持久事件为准。事件游标过期时返回重取快照的边界。请求体、工具结果和产物按 schema 与大小限制处理。

### 8.2 访问控制和隔离

- **凭据。** 受信出站组件按 Connector 实例取用短期或可轮换凭据。控制服务保存凭据引用。第三方适配器与供应商写通道隔离。模型和通用工作区中只传入必要业务字段或引用。按租户和实例验证目标地址、资源范围与凭据作用域。
- **内容与指令。** 外部邮件、文档、回调和工具输出是数据。宿主依据已验证身份、策略与授权发放执行权限。模型提议不能修改 Connector 注册、扩大 Mandate 或自行批准动作。对回调重放、同节点身份冒用和外发目标做服务端校验。
- **进程。** Worker Host 与 Connector 具备独立身份。工具沙箱限制文件、网络、进程资源和寿命。外部写入走网关。跨进程委派凭证绑定租户、工作空间、用途、运行代次和相应领取资格。过期、撤权或失去租约后拒绝后续请求。实例间密钥隔离、事件流与制品读时复核详见 [部署与信任边界](super-agent-architecture/runtime-boundaries.md#身份与信任边界)。
- **审计与交付。** 日志保留 `eventId / signalId / attentionDecisionId / ticketId / turnId / attemptId / actionId / executionId` 中适用的关联，以及策略版本、批准及核实证据引用。通知、简报、预览和对外交付都检查收件人及数据级别。策略为数据类别指定禁止外发、需显式许可和可发送。未知权限或分类下只显示合规通用提示或保留在受保护界面。敏感原文使用存储访问控制及保留期，监控和错误回执使用脱敏摘要。

### 8.3 监控、巡检与升级

- 注意力侧监控来源新鲜度、关键事件提醒的时效与召回率、误报率、每人即时通知数、静默原因和简报覆盖。工作侧监控 Turn 首次执行延迟、带预算完成率、租约失联率、审批耗时、待核实动作数量及年龄。模型和工具消耗与人工注意力分开计量。召回和误报使用审核标签，批准率只作为补充信号。
- 巡检进程扫描失效租约、无消费者的积压、卡住的等待、超期审批和长期 `UNKNOWN`。确定性巡检可安全补调度；需要判断执行偏离工单目标时生成人工待办或诊断摘要。权限和外部效果仍由控制层处理。
- MySQL 与制品共同恢复点覆盖宿主数据。恢复节点核对运行代次、当前权限、保留及删除证据和方向开关，外发另完成[灾备与外部对账](super-agent-architecture/dispatch-and-recovery.md#数据库回退与外部对账)。依赖版本、容量预算及升级边界见 [容量、运行与验证设计](super-agent-architecture/operations-and-verification.md)。

## 9. 连通性样例与实现布局

### 9.1 月末对账端到端样例

| 步骤 | 触发、持久事实及用户可见结果 |
| --- | --- |
| 限定委托 | 财务负责人授权按月在指定账户和月份准备差异报告，只读查询及工作区草稿可自动执行。创建外部计算作业需要单独的能力、目标与费用授权。 |
| 计划唤醒 | 计划到期时同事务生成发生与入站工作。路由按月份创建或命中唯一 Ticket。注意力记录安静准备，收件箱展示所用来源和覆盖。 |
| 休眠与跟进 | Worker 读取已获授权的账目并完成可见部分。缺少业务确认时，提交确切澄清、一次性截止和检查点，释放执行槽。 |
| 重新唤醒 | 有权回复或计划到期先提交时结清对应分支。新尝试复核当前权限和预算，重建同一工单的进度。没有有效委托、来源访问或合格数据时暂停并说明原因。 |
| 验收与批准 | 检查月份、账户覆盖和加总。修订报告使用新制品引用。有资格的人员批准确切发布动作，审批事项可进入有权简报。 |
| 外部交付 | 受信出站组件兑付派发资格，保留原执行身份。已确认发布、待核实或失败均有独立记录。简报记录已经告知的事项和后续进展。 |

另用受信监控源验证关键通知。在没有工单、两个 DSH 角色均不可用的情况下，仍可以按已授权模板进入及时提醒。 [跨天时序](super-agent-architecture/always-on-lifecycle.md#跨天工作时序) · [接入与注意力](super-agent-architecture/ingress-and-attention.md)

### 9.2 项目目录结构

采用 TypeScript + pnpm workspace。**控制服务是一个模块化单体，持久业务状态按模块指定写入方。** 三个应用目录承载多种部署角色。Connector Host 的适配和受信执行身份分别部署。只有内部通信协议和 Connector SDK 作为共享包，领域代码、MySQL 实现和 DSH 适配分别留在拥有它们的应用内。

```text
super-agent/
├── package.json                      # 构建、检查、迁移和测试入口
├── pnpm-workspace.yaml
├── pnpm-lock.yaml
├── tsconfig.base.json
├── eslint.config.mjs                # 导入边界检查
├── .env.example
├── README.md
├── apps/
│   ├── control/                     # 注意力、持久执行、动作闸门与 MySQL
│   ├── dsh-host/                    # 同一程序启动 Router 或 Worker 角色
│   └── connector-host/              # 来源适配与受信执行角色
├── packages/
│   ├── internal-protocol/           # 私有 API 的版本、schema 和客户端
│   └── connector-sdk/               # 驱动契约、Manifest、契约测试套件
├── connectors/
│   ├── webhook/                     # 参考事件入口
│   ├── event-fixture/               # 参考外部事件及回调
│   └── reconciliation-demo/        # 联调用数据、异步作业、审批和制品发布
├── deploy/
│   ├── compose.dev.yml              # 本地进程与 MySQL 8.4 服务
│   ├── config/
│   │   ├── connectors.example.yml   # 驱动版本、实例和凭据引用
│   │   └── reconciliation.example.yml
│   └── images/                      # 按应用打包；Router 和 Worker 用同一镜像
├── tests/
│   ├── fixtures/                    # 确定性模型、模拟外部系统和故障注入工具
│   └── acceptance/                  # 调用真实进程与 MySQL 的验收场景
└── docs/
    ├── super-agent-technical-design.md
    └── architecture/               # 边界、数据、派发及运行专题
```

#### 控制服务按业务模块组织

```text
apps/control/
├── migrations/                      # 单一 MySQL 迁移序列，由专用账户执行
├── src/
│   ├── main.ts                      # 启动、依赖装配与关闭
│   ├── http/
│   │   ├── public/                  # /v1 API、边界校验、公开 API schema
│   │   └── internal/                # Router、Worker、Connector 的私有端点
│   ├── commands/                   # 跨模块事务的入口与提交顺序
│   │   ├── accept-route.ts
│   │   ├── trigger-schedule.ts     # 到期发生、下一位置和入站
│   │   ├── accept-response.ts      # 权威答复与等待结清
│   │   ├── restrict-scope.ts       # 当地生效并排队保全证据
│   │   ├── plan-notification.ts
│   │   ├── authorize-action.ts
│   │   ├── commit-dispatch.ts      # 串行派发生效点与撤权
│   │   ├── register-wait.ts
│   │   └── record-action-outcome.ts
│   ├── modules/
│   │   ├── ingress/                 # 标准事件、去重、源游标与回执
│   │   ├── attention/               # 信号、通知、简报窗口与注意力预算
│   │   ├── delegations/             # 长期委托、启停和范围控制
│   │   ├── schedules/               # 计划、发生项与累计预算
│   │   ├── memory/                  # 版本化偏好、依赖及失效
│   │   ├── acceptance/              # 验收规则、产物版本与证据
│   │   ├── policy/                  # 规则版本、授权检查、通知偏好与反馈
│   │   ├── routing/                 # 准入评估、确定性关联、候选和决策
│   │   ├── tickets/                 # Ticket、Mandate、关联和续办规则
│   │   ├── execution/               # Turn、Attempt、输入、租约和持久等待
│   │   ├── effects/                 # 动作提议、审批、派发资格、回调和对账
│   │   └── connectors/              # 实例注册、驱动版本、能力和凭据引用
│   ├── platform/
│   │   ├── mysql/                   # 连接、单连接事务、迁移执行
│   │   ├── work-queue/              # 持久领取和重投、工作项去重
│   │   ├── ticket-stream/           # 事务内追加公开事件、游标读取
│   │   ├── artifacts/               # 保护性暂存、内容校验、引用和清理
│   │   └── recovery-control/        # 读取代次、开放与独立保全记录
│   └── background/                  # 按队列调用命令，支持影子与回放调度
└── test/
    └── mysql/                       # 真实 InnoDB 的事务、迁移和并发测试
```

各模块把状态转移、模块命令和对应的 SQL 访问放在一起，通过 `index.ts` 暴露调用入口。需要共同提交的变更由 `commands/` 用**同一 MySQL 连接和事务**协调。模块命令接收事务上下文，跨模块命令也可在拒绝时整体回滚。数据库表和事件记录的所有权如下。

| 模块 | 它拥有的持久事实 | 外部访问方式 |
| --- | --- | --- |
| `ingress` | `ingress_events`、`connector_cursors` 及入站受理回执 | Connector Host 提交事件或一页事件及游标。宿主提交后回执，轮询通过已提交游标恢复。 |
| `delegations`、`schedules` | 长期委托、范围投影、计划与发生项 | 控制 API 启停，内部调度消费。 |
| `memory`、`acceptance` | 记忆版本、失效关系、验收规则和验证决定 | 有权主体更正，宿主按当前授权装配及结清。 |
| `attention` | `signals`、`attention_decisions`、`notification_budgets`、简报窗口 | 宿主保存研判与通知处置及原因。收件箱按权限投影，外发调用动作模块。 |
| `policy` | `policy_versions`、`feedback_events`、发布范围及规则 | 接收授权反馈。已发布规则供接入、研判、路由和闸门调用。 |
| `routing` | `routing_decisions`，以及派发给 Router 的候选和处置记录 | Router 领取候选并提交结构化提议。采纳时宿主重新检查工作空间、候选身份、该次领取凭证和相关版本。 |
| `tickets` | `tickets`、`mandates`、`correlations` | 通过接单、附加、续办、停止命令修改。审批和执行只能使用当前有效授权。 |
| `execution` | `turns`、`attempts`、`ticket_inputs`、`ticket_leases`、`waits` | Worker 通过 API 领取、续租、登记等待、提交检查点。人工操作通过授权 API 提交控制命令。 |
| `effects` | `actions`、`action_proposals`、`approvals`、`deliveries`、回调和外部结果 | 网关冻结提议、保存审批与发放执行身份。Connector Host 执行或查证，回传同一次操作的事实。 |
| `connectors` | `connector_instances` 对应的配置、能力、版本和凭据引用 | 管理命令注册实例。驱动从 Connector Host 获得实例作用域内的运行配置。 |

`work_items` 和 `ticket_events` 是共享持久机制，由 `platform/` 统一实现追加、领取与读取。业务模块决定何时产生这些记录。公开读模型可跨表查询，业务命令由字段所属模块负责写入。

关键事务路径应能在目录结构中直接找到。

| 命令 | 同一事务内必须成立的事实 |
| --- | --- |
| 接收事件 | 事件、去重回执、注意力工作与路由工作一起提交。轮询同时推进当前代次中已确认的游标。 |
| `plan-notification` | 即时通知或简报窗口、预算预占、发送意图及闸门工作一起提交。静默仍记录原因。 |
| `trigger-schedule` | 发生、计划状态、标准事件及两路义务一起提交。 |
| `accept-response` | 复核答复关联及版本，一起提交事实、等待结清和唤醒。 |
| `restrict-scope` | 事务更新范围禁止、修订及独立保全待办。跨回退证据确认后单独更新保护进度。 |
| `accept-route` | 在校验候选与策略后，一起提交接单决定、Ticket、Mandate、首个 Turn 和待执行工作。同一接单意图有唯一键。 |
| `authorize-action` | 一起提交提议版本的通过依据、已授权状态、稳定执行身份及待派发工作。 |
| `commit-dispatch` | 锁定当前授权和动作，在同一事务写入一次派发资格及运行代次。提交后才可能发生外部调用。 |
| `register-wait` 与结清条件 | 登记方和结果提交方锁定该条件的同一锚点，分别提交等待或权威结果及唤醒项。绝对截止时间由持久扫描处理。 |

唤醒工作可重投，由执行模块根据当前的等待状态和版本幂等消费。人工暂停期间保留结果和剩余等待条件，恢复后继续检查。数据库里已有结果时，调度器只推进符合条件的 Turn。

#### DSH 与 Connector 运行边界

```text
apps/dsh-host/
├── profiles/
│   ├── router/cordis.patch.yml       # Router 工具、模型与权限
│   └── worker/cordis.patch.yml       # Worker 工具、模型与工作区权限
├── src/
│   ├── main.ts                       # 根据角色启动一个 DSH profile
│   ├── dsh/                         # 会话、消息投递、日志核对与版本检查
│   ├── router/
│   │   ├── plugin.ts
│   │   └── assess-candidate.ts      # 领取候选、让模型研判及提出路由建议
│   └── worker/
│       ├── plugin.ts
│       ├── run-attempt.ts           # 续租、会话绑定、停止与恢复
│       └── workspace.ts            # Attempt 工作区及不可变产物引用
└── test/
    └── dsh-contract/                 # 选定 DSH 版本上的投递与重启契约

apps/connector-host/
└── src/
    ├── main.ts                       # 由部署身份选择运行角色
    ├── adapter/                      # 受限来源适配，不持供应商凭据
    └── trusted-executor/             # 注册能力、凭据、资格兑付与回调认证

packages/
├── internal-protocol/src/
│   ├── router.ts                     # 候选领取、提议提交
│   ├── worker.ts                     # Attempt 领取、续租、输入、检查点与工具
│   └── connector.ts                  # 受理回执、动作调用及观察结果
└── connector-sdk/
    ├── src/                         # Manifest、驱动接口与能力声明
    └── test-kit/                    # 对外版本化的驱动契约测试辅助
```

`internal-protocol` 可以复用 SDK 的标准事件和动作 schema，SDK 只暴露外部接入所需类型。驱动依赖 SDK，Connector Host 依赖 SDK 和内部协议，DSH Host 依赖 DSH 和内部协议，控制服务负责协议到业务命令的转换。所有应用都禁止导入其他应用的源码。CI 检查工作区依赖和深层导入，领域状态转移只允许从相应模块公开入口使用。

Router 与 Worker 各用限定角色的内部身份。每个 Connector 运行实例固定在一个租户、工作空间和注册实例。第三方适配进程与受信执行身份分开部署，凭据和外部写能力只在受信边界注入。进程间调用按作用域、调用用途与运行代次校验。把数据库权限纳入部署验收，各镜像只获得运行角色所需的配置。同机部署仍采用独立运行身份及访问边界。

#### 按一条可验收链路创建目录

1. 首先落地控制服务最小闭环、DSH Host 两种角色和参考 Connector。同一组样例同时验证紧急告警可独立于工单，以及例行事项可安静准备、休眠并重新唤醒。输出收件箱记录、产物和待审批快照，在模拟目的地验证授权后的发布。
2. 追加异步执行与故障测试。分别在外部操作生效但宿主尚未存回执，以及结果已落库但 Worker 尚未领取时中止进程。断言恢复使用唯一的 `executionId`、原 `ticketId` 和原 `turnId`。
3. 在扩到真实来源前完成回放与影子比较。用新 Connector 验证变更范围限于驱动包、注册配置与策略。业务模块只有在出现第二个消费者且接口已经稳定时，再考虑拆成共享包。

## 10. 实施顺序和可验收交付物

发布与回退门槛、容量假设、故障注入和评审修订的逐项证据入口，见 [容量、运行与验证设计](super-agent-architecture/operations-and-verification.md)。

| 阶段 | 实现 | 验收 |
| --- | --- | --- |
| 0. 固定可验证边界 | 锁定 DSH 版本，验证会话、输入、停止与重建。定义标准事件、两类决定和动作审批快照。 | 用确定性模型验证重复投递和重启。Router、Worker 和 Connector 身份可分别约束。若同一物理会话无法安全接管，用新会话与宿主检查点恢复。 |
| 1. 可校准的端到端切片 | 用 MySQL、Webhook、持久计划、DSH Router／Worker 和模拟外部目的地贯通两条回路。实现简报、回复、休眠、验收、审批和外部动作账本。 | 同一种 Ticket 可由两类输入触发。受信异常可先告警，例行工单可安静准备。模拟目的地只执行已授权且版本一致的动作。DSH 停机时入口仍可受理。 |
| 2. 故障验收与影子试点 | 异步回调、等待、租约接管、暂停／取消、UNKNOWN 核实。接入范围明确的真实只读流量做影子比较。 | 通过并发和故障矩阵。对标签样本核对关键规则、误报和预算消耗。审核准备及通知资格后，逐项开启隔离准备、通知和目标明确的业务动作。 |
| 3. 扩容与运营 | 增加 Connector 实例、Worker 容量、长期反馈校准、备份恢复和滚动升级。 | 以队列延迟、回放结果、操作成本和接管时间决定是否进一步拆部署。版本升级保留旧授权证据和在途动作身份。 |

### 10.1 必测故障矩阵

| 场景 | 断言 |
| --- | --- |
| 入口在提交后、返回 ACK 前退出，上游重投 | 返回原 `eventId`。同一路由事务只建立一次受理结果。 |
| 轮询批次已提交游标但回执丢失，旧轮询者随后上报 | 同批重试取回原回执。游标比较阻止旧批次覆盖已提交进度。 |
| 同一现象收到大量近似事件，低置信原文反复写着紧急 | 保留去重后的来源事实，聚合信号与通知。级别由证据与已发布规则决定，文本无法提高权限。 |
| 关键事件与例行事项分别进入系统 | 预授权的关键通知无需等待 Worker；例行工单可以准备产物并进入简报。两种路径留下独立决定。 |
| Router 中止，随后重交同一候选的旧提议 | 入口持续入库，候选可重新领取。宿主校验候选与业务版本，旧提议无法覆盖已提交的决定。 |
| 接单决定写入后，创建首个 Turn 时注入数据库失败 | 整笔事务回滚。重试后恰好一条接单记录、一张 Ticket、首个 Turn 和一条待执行工作。 |
| Worker 读到指令后、提交检查点前退出 | 新 Attempt 恢复原工单和 Turn，未结清输入可重新进入上下文。相同已登记副作用继续使用原执行 ID。 |
| 已完成工单收到同范围追问，或原工单此前被人工停止 | 通过授权复核的续办保留原 `ticketId`、创建一个新 Turn。已撤权的工单保持关闭，新工作要重新授权。 |
| 执行者 A 租约过期，执行者 B 接手，A 迟到提交 | A 的状态提交和新动作申请都被拒绝。已发出的原动作仍按账本确认。 |
| 多个调度器同时领取、锁冲突或死锁重试 | 同一工单只有一个有效租约，同一工作不重复受理，跳过的到期记录可在后续扫描领取。 |
| 外部写入已生效，宿主未存远端回执 | 可查询事实用于认领原结果。自动补发仅在已验证的远端幂等窗口或绑定旧请求的有效围栏下进行。否则待核实，并检查外部写入计数。 |
| 审批重复、过期，或批准后收件人／正文／资源版本改变 | 旧批准不能授权新提议。相同批准重试只产生一个受理结果和执行身份。 |
| 两个相关动作同屏审批，或简报试图带出跨租户证据 | 批准作用域逐动作绑定。出站内容检查阻止越权证据，包括系统提醒和简报预览。 |
| 回调重复、乱序或在等待登记前到达 | 终态不回退，结果不丢，唤醒合并；使用别的 Connector 实例发来的伪造结果被拒绝。 |
| 动作结果事务与等待登记事务并发 | 分别强制两种提交顺序。两种情况都能继续原 Turn，且只有一次有效的等待完成。 |
| Turn 取消与工具完成同时发生 | 控制层用事务确定 Turn 终态，动作账本保留外部实际结果及其时间。 |
| 调用方断开 SSE 后重连 | 使用已提交事件游标补齐。快照与事件投影一致。 |
| Connector 租户凭据与资源租户不匹配，或 Writer 试图越过网关 | 在外部调用前拒绝，留下操作审计，并且宿主侧未记录成功状态。 |
| 下一版 Connector 或 DSH 接管旧工单的 Turn | 兼容版本能恢复。不兼容的工单进入可见的待迁移状态，保留原事件、检查点及动作身份。 |
| 反馈反复跳过关键类别，或把生产事件送进重放 | 反馈保留可审计建议，关键规则底线继续生效。重放队列的记录无法被生产派发器领取。 |

测试分为状态机单元测试、MySQL 8.4／InnoDB 事务与竞争测试、Connector 合同测试、DSH 适配器契约测试及跨进程验收。跨进程验收用真实 MySQL、确定性模型与可注入故障的模拟外部服务，检查数据库和模拟服务的副作用计数。真实 DSH 版本的工具约束与恢复能力通过第 0 阶段确认。

### 10.2 回放与上线判据

- **审计回查**读取当时已提交的证据、决定、规则版本和交付回执，用于解释具体事件。**对照回放**在独立环境按当时的接收顺序执行，固定时钟、当时可见的来源快照、规则和测试标签。比较新旧通知与接单结果，避免把迟到事件或后来才看到的信息带进旧决定。模型提议可以录制固定样本，换模型的评估另外报告。
- **影子试点**对真实只读流量保存「会怎样处理」的结果，人工审核遗漏和误报。执行与发信接口在影子环境和命令受理层均限制外部效果。已经由常规流程批准的线上动作与影子决策使用各自的记录和队列作用域。
- **发布条件**包括固定用例中的关键规则无漏报，越权、过期及越过审批的测试副作用为零，已核实可重试用例无重复外部写入。业务样本按角色确定关键告警时限、每人通知预算和可接受误报比例。报告样本量、来源缺口和影子期实测，避免把测试集结果直接当作线上保证。

## 11. 评审决策摘要

| 决策 | 默认方案与代价 | 何时调整 |
| --- | --- | --- |
| 运行单元 | DSH Router 和 DSH Worker 通过宿主协议连接。职责可单独扩容，需维护角色配置、会话隔离与内部协议。 | 模型或隔离资源饱和时增加 Worker Host，通过同一执行协议接入。 |
| 持久化 | MySQL 8.4 LTS（InnoDB）事务内写入持久待办及出站资格。业务与工作一致提交，领取和回放占主库容量。 | 实测持续积压或高扇出后评估分区或 broker，保持关键业务事实的提交语义。 |
| 主动性 | 同一入站事务记录两路义务，后续决定分开提交。共用有权限的事实与 MySQL，单独分配队列和预算。 | 从单控制服务开始，在确认吞吐或隔离瓶颈后评估拆服务。 |
| 通用接入 | Connector 能力注册，策略配置事件和关联。插件须提供身份、版本和数据保障，宿主可按实际能力限制外部写。 | 需表达新的能力类型时版本化 SDK，验证既有驱动的兼容性。 |
| 恢复粒度 | 宿主侧检查点，加 DSH 持久历史和工作区引用。故障后可能重新推理，动作槽位持久复用。 | DSH 适配器证明支持原生续跑后，评估细化检查点。 |
| 外部效果 | 逐动作冻结审批快照，经闸门派发。查证关联原结果，补发另需远端保障，证据不足的目标可能长期停派。 | 按实际验证的供应商能力扩大派发、查证或补发范围。 |
| 常驻执行 | 持久计划和事件形成可重试的唤醒，模型运行和等待分离。计划状态和累计成本带来额外的主库写入。 | 若定时负载长期占主库，先分离消费者或分区，再评估独立调度设施。有事务外调度时仍保留发生身份与入口提交合同。 |
| 记忆 | 按权威类型版本化并按需读取。首版由用户及业务规则维护，成本是来源失效传播与依赖索引。 | 有足够质量、来源追溯和隔离证据后，再评估自动整理或额外索引。 |
| 恢复授权 | MySQL 保存业务状态，独立恢复面保留撤权与删除证据。授权证据不足的范围默认关闭，开通需业务权威补证。 | 依试点的回退窗口和证明时限选择具体存储与留存。 |
| 驱动信任 | 通用适配协议与受信出站分角色。首版受限写由审查过的实现执行，需维护对应能力描述和网络规则。 | 验证受信组件能规范化并约束实际调用后，再开放相应第三方写适配。 |
| 反馈 | 记录决定与反馈，按版本审查发布，初期由人工对照样本。 | 有足够标注和回放覆盖后，再支持生成待审批的改进建议。 |

**首个发布验收。** 按计划创建对账 Ticket，Worker 退出后由有权答复或到期事件继续，校验产物并通过独立审批发布指定版本。另一路用受信异常触发关键通知，在没有 Ticket、两类模型进程均停止时验证最小告警仍可投递。重放相同数据时两路只生成隔离的决定和审计记录。再注入旧请求迟到、取消竞争、回退到动作账本和撤权记录之前，分别验证当前权限、恢复范围与已发生效果。
