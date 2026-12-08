# 基于 DeepSeek Harness 的通用 Super Agent 技术设计

**架构定稿。** 用 DeepSeek Harness（DSH）运行 Router 与 Worker，控制服务分别推进两条回路。**注意力回路**决定哪些事件值得现在告诉谁、放进简报，或只留记录。**工作回路**决定何时创建或续办 Ticket、后台准备什么，以及哪一个确切动作可以执行。两条回路共享授权、证据和审计，分别排队、分别计量。外部系统通过 Connector 接入，MySQL 保存已提交的业务事实。

**首版部署。** 采用 TypeScript、Cordis 插件和 MySQL 8.4 LTS（InnoDB）。控制服务、DSH 和 Connector 进程可以同机部署。控制服务持有 MySQL 应用读写凭据，承载入口 API、工单命令、调度与外部动作账本。Router 与 Worker 由同一个 DSH Host 应用按角色启动为不同进程。Connector 在受限进程中运行，制品首版存于本地持久卷。DSH 会话提供推理上下文和回查记录，宿主以 MySQL 中已提交的事实恢复工单。外部动作按 Connector 的能力选择恢复方式。

## 1. 目标与参考依据

- 支持有单向事件、请求响应、有序队列或定时信号的接入。工单可以没有人类发送者、对话线程或原路回复地址。
- 支持持续跟进、并行任务、安全暂停、人工审批、异常接管和交付去重。外部效果不确定时，保留同一次操作并进入查证流程。
- DeepSeek 原型提供 Router／Worker、订阅直达、确定性准入和事务后分发的参考。AgentScope Durable 提供稳定任务身份、实例接管、持久等待和外部动作结果核实的参考。
- 本设计新增 Connector SDK、宿主侧工单协议与动作网关。所用 DSH 集成点在固定版本做契约验证。具体 API 名称以该版本为准。 [DeepSeek 原型架构](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/docs/007-architecture.md) · [AgentScope Durable 故障恢复](https://github.com/agentscope-ai/agentscope-java/blob/0b3739c6028ec88942ca9b22a55dd68819e4baa7/docs/dev/zh/docs/harness/durable-recovery.md)

### 1.1 三份设计如何合在一起

《Build Your Own Duet》（@choopyplug1，上传 PDF，2026 年 10 月）在第 1–2 页提出注意力和工作两条回路。第 3–7 页给出事件研判、低噪声交付、后台准备和逐动作审批。第 9–13 页讨论沉默的审计、团队归属、租户配额、回放和影子运行。第 13、15 页将这些机制明确归于作者的独立工程设计。本文用它分析主动行为，DeepSeek 提供跨来源续办的工单模型，AgentScope Durable 提供执行恢复边界。

| 参考思路 | 在本项目的落地取舍 |
| --- | --- |
| Duet 文中的共享上下文与统一线程 | 持久化策略、带来源的证据和用户可见时间线。个人视图可呈现统一收件箱，团队按工作空间、收件人和 Ticket 授权读取。每个 Worker 保留独立上下文。 |
| Watch / Judge / Speak | 先保存来源事件，再按业务对象聚合。规则处理已知场景，DSH Router 批量判断语义候选。通知策略单独决定 `alert / digest / silent`。 |
| DeepSeek 的接单与订阅 | 接单独立于通知。验证过的追问或结果可按稳定关联送达同一 Ticket，既可安静准备，也可在尚未建立 Ticket 时先提醒。 |
| Prepare / Gate / Defend | Worker 在授权范围内准备可审阅的产物，每个受限外部动作绑定一个不可变审批版本。凭据留在 Connector，通知和交付都检查出站内容。 |
| AgentScope 稳定 Turn、租约与外部查证 | 退避、等待和接管基于 MySQL。保留逻辑身份和已确认的外部结果。DSH 的恢复粒度由适配器验证。 |
| Learn / Replay | 保存编辑、跳过及补报的反馈，在影子流量和固定语料中检验规则修订。上线策略经授权发布，紧急底线由代码强制。 |

由此固定三个独立决定。**是否接单由工作策略决定，是否打扰由通知策略决定，是否提交外部效果由动作闸门决定。** 优先级描述时效和影响，执行授权描述可对哪些资源做什么。各自记录决定和原因。

## 2. 组件与职责

```mermaid
flowchart LR
    Ext[外部系统] <--> Conn[Connector Host]
    subgraph Control[控制服务]
        Intake[接入与游标] --> Attention[注意力研判和通知决策]
        Intake --> Route[工单路由与准入]
        Attention -->|经规则准入的准备请求| Route
        Route --> Work[Ticket 授权与持久执行]
        Work -->|待审批或已交付事件| Attention
        Attention -->|受策略约束的通知意图| Effects[动作闸门与执行账本]
        Work -->|动作提议| Effects
        Effects -->|结果与待唤醒工作| Work
        Context[策略、证据、审计] --- Attention
        Context --- Work
    end
    Conn -->|标准事件| Intake
    Attention <-->|语义研判| Router[DSH Router]
    Route <-->|归属判断| Router
    Work <-->|领取、续租、检查点| Worker[DSH Worker]
    Effects <-->|执行、查证和结果| Conn
    Control <--> DB[(MySQL InnoDB)]
    Client[API 客户端] <--> Control
```

| 组件 | 持有的职责和接口 |
| --- | --- |
| Connector Registry | 管理实例、版本、启停、配置校验、能力声明和凭据引用。相同 Connector 驱动可配置多个独立实例。 |
| Ingress | 校验接入凭据、签名与载荷，事务写入事件与处理请求，返回受理回执。轮询和队列采用各自的确认协议。 |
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
  args: Json;
  expectedTargetVersion?: string;
};

type Observation =
  | { state: 'running'; remoteRef: string }
  | { state: 'succeeded'; remoteRef?: string; output: Json }
  | { state: 'failed'; code: string; sideEffect: 'none' | 'confirmed' | 'uncertain' }
  | { state: 'canceled'; remoteRef?: string }
  | { state: 'unknown'; reason: string };

type LookupResult = Observation | { state: 'not_started'; evidence: string };

interface Connector {
  read?(request: ReadRequest): Promise<ReadResult>;
  execute?(operation: Operation): Promise<Observation>;
  lookup?(operation: Operation, remoteRef?: string): Promise<LookupResult>;
  cancel?(operation: Operation, remoteRef?: string): Promise<Observation>;
}

interface EventSink {
  accept(event: EventDraft): Promise<{ eventId: string; duplicate: boolean }>;
  acceptBatch?(batch: {
    stream: string;
    batchId: string;
    expectedCursor: string | null;
    nextCursor: string;
    events: EventDraft[];
  }): Promise<{ eventIds: string[]; committedCursor: string }>;
}
```

`EventSink` 由宿主按照经过认证的 Connector 实例注入。Webhook、轮询、队列消费者都调用同一入口。宿主用该实例的 ID 补全事件 `subject`，生成外部对象的 `ResourceRef`。交付属于具名动作，例如 `mail.send` 或 `artifact.publish`，在业务上有独立的目的地选择、模板和发送状态，底层复用 `execute / lookup / cancel`。这样接入方只实现一次外部调用和查证逻辑。

Manifest 声明 `driverId`、`sdkVersion`、配置 schema、事件类型及版本、读操作和动作清单。每个动作声明参数和输出 schema、权限、资源作用域、读写类型、同步或异步模式、是否按 `executionId` 幂等、幂等窗口、可查询的键、条件写入和取消语义。查证返回 `not_started` 需要提供方能证明原身份从未开始，普通查询未找到或仍可能延迟可见时返回 `unknown`。动作版本固定在执行记录中。升级期间先验证配置及协议兼容性，旧版实例保留到尚在运行和待核实的动作结清。Connector 更换实现时以契约测试验证兼容性。

### 3.2 日常接入与确认

| 接入形态 | 受理协议 |
| --- | --- |
| Webhook | 校验签名、有效期、请求大小和实例绑定。用外部稳定事件 ID 去重。事务提交后返回 `202` 和事件 ID；已受理的重复请求返回原回执。 |
| 轮询 | 轮询驱动通过 `acceptBatch` 同事务提交事件及游标。按实例、流和批次 ID 去重，已受理的同批重投返回原回执。新批次比较 `expectedCursor`，避免旧轮询实例覆盖进度。 |
| 队列 | 消息入库和工作记录提交后确认消费。相同消息重投交给入口去重。支持顺序的来源可用分区和源序号，但接入仍应容忍延迟和重复。 |
| 定时器 | 用计划 ID 与计划触发时间生成确定性的事件 ID。停机后的补跑或跳过由计划配置声明。 |
| REST／人工提交 | 认证后提供幂等键。相同键和相同规范化请求返回原回执。同键异参返回 `409`。 |

对于没有原生事件 ID 的来源，驱动得提供稳定业务键及修订规则，并在 Manifest 里记录其适用范围。载荷摘要只在来源明确允许把相同内容视为同一事件时用作身份，避免吞掉两次内容相同的独立请求。入口记录 `occurredAt` 和服务器生成的 `receivedAt`。大载荷先写入校验摘要的持久存储，确认可读后再提交引用，失败留下的孤立对象由后台回收。

## 4. 路由、授权与工单模型

### 4.1 注意力回路

1. **观察与聚合。** 持久入口按来源身份去重，聚合器再按工作空间、信号类型、业务对象与作用域合并近似事件。以一次故障为例，40 个独立错误事件都可追溯，通知只引用同一信号及其变化。可靠重投和业务噪声聚合使用不同的键。每实例配置推送或轮询节奏、超时和调用预算。来源落后或不可用时，收件箱显示覆盖范围与缺口。
2. **研判。** 由代码判断来源权限、对象归属、已知规则、截止时间和最低关注级别。需要语义判断时，DSH Router 在相同可见范围内批量返回 `severity`、影响、截止时间、置信度、证据引用及可选准备建议。宿主验证证据与规则底线。周期性信号可按同类时间段建立基线，样本不足走首次出现路径。严重级别无法证实的事件标为待查，原文里的紧急措辞只作为内容。可客观验证的严重规则可以绕过模型队列。
3. **决定谁何时看到。** 依据业务归属与值班规则选收件人，再按时效、静默时段、个人配额和已知信息决定 `alert / digest / silent`。同一信号的重复证据更新收件箱条目；级别上升或预设升级条件满足时可新发一次。对授权策略明确标记的关键规则预留告警容量，并允许覆盖静默窗口。出站数据策略和收件人权限在这些路径上同样有效。
4. **发送与审计。** 即时告警和简报都通过动作网关。系统通知使用已授权的目的地和最小字段模板。对外业务内容进入第 7 节的审批流程。通知意图、收件人和稳定交付键一起提交，重复排队复用同一个 Delivery。并发即时发送前原子预占额度，确认未发才可释放。审计保留观察范围、输入证据、决策和抑制原因，可回答「看到了什么、为什么没立即告诉我」。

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
| `Input` / `Wait` | 发给工单的结构化输入与等待条件。等待可绑定 `actionId`、审批 ID、业务键加版本或绝对时间。 |
| `Action` / `Delivery` | Action 以 `actionId` 绑定稳定意图和不可变提议版本，获准派发时分配 `executionId`。Delivery 保存交付目的地、内容摘要与同一动作的外部结果。 |

**处理顺序。** 持久化事件 → 解释来源和发件人 → 检查来源策略 → 查找可信关联 → 投递上下文或排队研判。对来源受信且关联唯一的输入，代码可直接投递。归属含糊、需要发起新工作或涉及跨工单协调时，由 Router 输出有 schema 的 `accept / attach / ignore / clarify / stop` 提议。每项提议包含原事件、候选工单、依据以及版本。提交时重新检查权限和工单版本。候选可按工作空间、小批量排队，单条提议验证失败只影响本条。

**授权边界。** 来源连接权限、各类事件触发准备的权限、外部副作用权限分别授予。规则可以授权某一类系统事件开启准备工作。人工指令需要通过明确的入口、经验证的身份和范围校验。已验证的来源携带的文章、附件、消息正文和工具结果是证据。它们可被引用，也可触发已发布的规则，正文无法写入授权。Connector 原生身份经来源映射后使用，跨来源合并依赖可信目录或显式绑定。创建工单、扩大范围、关闭工单、改变授权属于独立操作。

**主动规则的发布模式。** `shadow` 只读并记录会否准备或通知，不启动实际执行或外发；影子与线上分别保存决策。进入 `prepare` 后，可按已发布的规则在隔离环境准备产物，将待审项呈现在经授权的收件箱。外部告警或业务交付进入 `live` 后各按自己的授权逐项开放。明确提出的正常请求在当前用户授权内执行，独立于主动规则试运行。重放与影子模式的派发保护由宿主执行。

**幂等语义。** 同一事件、同一路由规则的默认接单意图只有一条受理结果。确实要拆分多个工单时，由策略显式声明独立接单槽位并分别生成确定性键。扇出固定为一个 `(eventId, ticketId, inputKind)` 一条投递。指令匹配多个候选工单时，默认交由 Router 澄清。上下文型事实可按规则广播。

### 4.3 共享上下文与反馈

上下文分三类。已批准规则保存原文、编译后的可校验策略、版本和发布人，由宿主解释。事实保存 Connector 实例、资源版本、权限和有效期，进入审批时通过相应事实来源核实。模型摘要只用于定位需要读取的记录。收件箱可以呈现一条时间线，同时投影事件、通知、工单和审批。DSH 会话按授权作用域装配上下文，持久记录和可见范围由控制层确定。

记录 `skip / edit / approve / seen / missed` 及作用域和原因。审批被拒、提醒太频繁、渠道不适合、草稿内容有误应分别标记，避免用业务审批结论替代通知质量反馈。系统可提出修改通知阈值、简报顺序和草稿偏好的规则修订。修订要有固定范围、历史数据对照和有权发布者确认。关键规则底线、资源授权、出站和审批政策通过独立的管理权限维护。首版支持记录与人工发布，待累积样本后再做自动生成改进建议。

## 5. 状态机、调度与持久存储

### 5.1 状态与控制协议

| 对象 | 主转移 | 约束 |
| --- | --- | --- |
| Ticket | `OPEN → CLOSED`，已完成的 Ticket 可经授权回到 `OPEN` | `CLOSED` 保存 `completed / canceled / failed` 原因及关闭记录。同范围的追问满足续办策略并通过当前授权复核时，在原 `ticketId` 下创建新 Turn。人工停止关闭原 Ticket 并撤回授权，后续工作需要重新授权并创建关联的新 Ticket。 |
| Turn | `QUEUED → RUNNING → WAITING / PAUSED / SUCCEEDED / FAILED` | `WAITING` 保存明确条件，满足后重新进入 `QUEUED`。`PAUSED` 需要显式恢复，恢复时重新计算仍未满足的条件。终态固定，同一工单可创建新的 Turn。 |
| 取消 | 活动 Turn 转入 `CANCELING`，随后结清为 `CANCELED` 或按已先提交的终态返回 | 接到取消时停止新动作、请求取消在途动作并继续记录实际结果。无法确认的动作进入 `UNKNOWN` 并生成待核实项。 |
| Action | `PROPOSED → AWAITING_APPROVAL / READY / REJECTED`，之后 `READY → DISPATCHING → RUNNING / SUCCEEDED / FAILED / UNKNOWN / CANCELED` | 只有与当前提议绑定的授权才能转 `READY`。审批过期或修改需重新过闸门，跳过终止该提议。`DISPATCHING` 在外部调用前落库。`UNKNOWN` 需要核实。 |
| Delivery | `PENDING → SENT / FAILED / UNKNOWN` | 与 Turn 状态分开。失败可能重试，交付到期、撤回或人工放弃保留原因。 |

同一 Ticket 的用户控制命令串行验证，通过 `expectedRevision` 防止旧操作覆盖新事实。`steer` 在 Adapter 支持的安全边界加入当前 Turn，`enqueue` 新建后续 Turn。可随时提交暂停或取消，请求收到后返回控制回执，界面以 `PAUSED`、`CANCELED` 等提交状态展示实际效果。正在等待的 Turn 可以接受控制和输入，未解除的审批、外部动作或核实条件继续约束执行。

例如，客服单 `CS-0317` 可通过关联键指向一条内部 `Ticket`。修复后再次收到符合原目标的补充要求，复核授权后新建 Turn，继续使用原 `ticketId`。如果只是执行宿主失联，则保留 `ticketId` 和 `turnId`，只创建新的 Attempt。外部客服单关闭可作为一条业务事件，由策略决定是否同时关闭内部 Ticket。

### 5.2 数据库关键约束

业务表统一包含 `tenant_id`，UUID 以 `BINARY(16)` 存储。授权访问层从已验证身份提取租户，仓储接口要求显式租户范围，业务外键使用 `(tenant_id, id)` 组合键，校验父子记录租户一致。调度器等跨租户服务使用独立凭据与受控接口。外部事件键和幂等键采用二进制比较，修订缺省映射为保留的非空值，确保唯一约束按预期生效。业务时刻用 `DATETIME(6)` 保存 UTC，租约判断采用数据库 `UTC_TIMESTAMP(6)`。业务版本使用整数。

| 数据表 | 唯一性与查询入口 |
| --- | --- |
| `connector_instances`、`connector_cursors` | 实例与凭据引用分离。游标按租户、实例、流或分区唯一。 |
| `ingress_events`、`routing_decisions` | 事件按租户、实例、外部 ID、非空修订标识唯一。决策按事件、路由规则和接单槽位保存唯一受理结果及审计历史。 |
| `signals`、`attention_decisions`、`notification_budgets` | 信号按工作空间内的业务键及发生轮次聚合。通知决策和意图按信号版本、收件人和通知槽位去重；额度按收件人及配置的统计窗口更新。 |
| `policy_versions`、`feedback_events` | 保存版本、发布范围和反馈证据。重放固定策略版本并使用隔离标识。 |
| `tickets`、`mandates`、`correlations` | 工单包含当前版本与授权引用。关联按租户、实例、类型、关联键查询，允许匹配多个工单并区分上下文权限。 |
| `turns`、`attempts`、`ticket_inputs` | 同一 Ticket 内 `request_id` 唯一。工单内使用单调输入序号，外部事件投递唯一。Attempt 保存历史，当前推进权以 `ticket_leases` 为准。 |
| `ticket_leases` | 主键 `(tenant_id, ticket_id)`，关联所属工单。随 Ticket 创建且保留该行。领取或接管时锁定该行，更新持有者、到期时间和递增的 `epoch`。释放时清除持有者与到期时间，保留 `epoch`。 |
| `actions`、`action_proposals`、`approvals`、`deliveries` | 动作意图键按工单或系统通知的作用域去重。提议按 Action 和版本唯一，审批绑定提议版本与效果摘要。已进入执行的动作持有唯一执行 ID，可按 Connector 实例与远端引用查询。 |
| `waits` | 等待条件有稳定身份，可按 Action、审批 ID、可验证业务事件键或超时点反查。 |
| `work_items`、`ticket_events` | 工作项按租户、队列和业务动作键去重，用 `(queue, status, available_at, id)` 索引扫描到期行。优先流量使用独立队列和调度配额。公开工单事件按工单和序号回放，游标可续接。 |

业务行、公开事件和工作项通过同一 InnoDB 事务写入。调度事务使用 `READ COMMITTED`，在主库用 `FOR UPDATE SKIP LOCKED` 短批量锁定到期工作项。对推进 Turn 的工作，在同一事务锁定对应的 `ticket_leases` 行，校验租约可领取后更新持有者、到期时间和 `epoch`。有冲突的工单延后处理，`SKIP LOCKED` 跳过的行由后续扫描领取。批量领取采用稳定锁顺序，死锁或锁等待超时后的重试复用原业务幂等键。开启 binlog 时使用行级日志。领取、续租与状态提交均以主库为准。 [MySQL 锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html) · [InnoDB 隔离级别](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html)

提交阶段在同一事务锁定租约并校验租户、工单 ID、持有者、`epoch` 和有效期，再写状态、事件和工作项。模型调用、网络调用与本地工具在事务之外。等待时持久化条件再释放执行槽。到期扫描负责重调度失联令牌，进程启动时也检查到期工作。通知只用于降低延迟，所有可恢复的工作均从持久记录发现。

**公平性与顺序。** 每租户限制积压、活跃工单和 Connector 并发。按 Ticket 串行消费有顺序要求的输入，按 Connector 实例限流。不同 Ticket 可以并行。上游没有序列保证时根据版本和动作身份匹配，按接收顺序保存，迟到事件不能使状态回退。对带版本的更新按前置条件处理。执行队列给人工输入和工具回调保留配额，避免大批新工单挤占已在推进的工单。

## 6. DSH 的具体集成方式

### 6.1 插件组成和角色

| 插件 | 运行在哪 | 提供的能力 |
| --- | --- | --- |
| `super-agent-router` | DSH Host 的 Router profile | 注册 Router preset 与研判卡片。用 `attention_assess` 和 `route_propose` 提交研判与工单提议，通过控制服务读取候选和授权范围内的证据。 |
| `super-agent-worker` | DSH Host 的 Worker profile | 注册 Worker preset、受控上下文读取、`action_propose`、`action_get`、`wait_for`、`report` 和 `handoff`。 |
| `dsh` 适配模块 | 两类 DSH Host 进程共用的应用代码 | 将创建会话、投递、观察、取消和历史读取转为锁定版本的 DSH 调用。记录 DSH 会话 ID、日志位置和适配器能力。 |

初始在固定包版本验证插件生命周期、preset 组合、会话创建和日志读取、inbox 投递、消息标识留存、停止与重启。原型的 `Sessions` 和 `AgentDelivery` 已演示如何从 live session events、持久历史和待收件箱按请求 ID 核对投递。适配器应复用这一语义并测试持久刷写的边界。内置的通用 shell、网络工具和插件管理能力在受管理 preset 中按角色裁减。需要执行任意构建代码的任务通过受限沙箱能力运行。 [原型会话实现](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/src/app/sessions.ts) · [原型投递实现](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/src/app/delivery.ts) · [DSH 权限 preset](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/subsystems/permission-presets.md)

### 6.2 输入、工具与检查点

1. **输入先落库。** `ticket_inputs` 先保存稳定输入 ID 和工单内序号，再投递到 DSH。相同会话的重试先查已持久化历史和可见 inbox。收到请求与会话已读分别记账。宿主只在提交执行边界时推进工单的输入消费位置，边界包含已读输入位置及对应的逻辑进度。
2. **先验证会话写入归属，再决定恢复方法。** 若原会话只有一个可证实的写入者，可按适配器契约继续使用其持久历史。进程失联或持有者无法确认停止时，新 Attempt 使用新的物理 DSH 会话，从已提交的工单摘要、输入、产物和动作账本重建上下文。旧 Attempt 无权提交新状态或新动作。工作区写入也需隔离，可按 Attempt 使用独立工作区，从已发布的不可变快照重建。
3. **工具请求自带持久动作引用。** `action_propose` 在事务提交后返回 `actionId`、当前闸门决定及已分配的 `executionId`（适用时）。Worker 用 `action_get` 查询进度，用 `wait_for` 登记审批或结果条件并退出当前运行。条件结清后唤醒原 Turn。释放执行槽后，其他工单可继续运行。
4. **检查点保存可验证的宿主事实。** 包含 `ticketRevision`、`turnId`、已提交输入序号、Worker 摘要、引用的 DSH 会话和日志位置、当前等待及已登记动作 ID。输入、动作事实、产物仍来自各自权威记录。首版的恢复粒度是这些宿主边界。原生模型步骤的逐步恢复需要 DSH 提供相应持久事件、兼容状态格式和接管契约，作为后续适配能力。

每次准备执行前都给 Worker 指定输入资源、完成条件、产物形式、禁止能力、执行预算和阻塞时的处理。活跃运行时间、模型调用和工具用量按 Ticket 或 Turn 持久记账，接管沿用余额。审批、回调与其他等待有自己的业务截止时间。超出执行预算时生成可审阅的已完成部分和继续条件。沙箱只持有本次 Attempt 的内部能力凭证，外部系统的凭据由 Connector 在受限作用域中代理使用。

## 7. 动作闸门与恢复协议

### 7.1 从提议到授权

| 决定 | 系统行为 |
| --- | --- |
| `allow` | 按显式授权执行受控读取、沙箱内准备或指定的低风险能力。已授权的系统提醒用受限模板和已验证目的地。业务写入的自动执行需要按能力和资源范围单独授权。 |
| `require_approval` | 默认将对外业务发送、发布、删除等有外部影响的动作送审。创建精确的审批快照，绑定提议版本，等待人作出决定。 |
| `deny` | 对越权、硬性禁止、目标不匹配、出站违反约束或关键事实无法核实的动作，返回原因或要求先补证据。普通动作审批不能覆盖硬性禁止。 |

**一份审批对应一个外部效果。** 审批快照包含能力与版本、Connector 实例、规范化目的地、完整内容或可核对的不可变制品、预期目标版本、证据、可撤销性、过期点和审批资格。审批人可在授权界面检查确切内容，简报和锁屏等渠道只发送按权限裁剪的摘要。两种交付即使同屏展示，也各有审批身份。执行内容是被冻结的参数快照，审批绑定其摘要。模型改正文、系统重新解析收件人，或替换制品版本时，原审批都不再满足新提议。编辑会产生新的不可变版本。已经开始派发的动作保留原版本，替换动作需另行核实原效果并重新授权。

**受理与真正派发分两道核验。** 人工批准在同一事务核对提议版本、摘要、审批资格、有效期和当前规则，记录审批结果，将动作转为 `READY`、分配 `executionId` 并入队。自动放行的动作使用同样的 `READY` 提交路径。派发前再次验证 Mandate、出站策略、目标及资源版本。发现漂移或过期时保留原证据并重新评估。在途调用仍按账本查证。校验和远端生效之间存在时间窗口；要求原子前置条件的动作依赖 Connector 支持带版本的条件写入，未声明该能力时不可执行此类动作。

### 7.2 派发、等待和查证

网关以 `(tenant_id, scope_kind, scope_id, intent_id)` 唯一登记逻辑动作。作用域为 Ticket 或持久通知意图。发布阶段的逻辑意图可由制品、目的地与业务步骤确定，重推理时恢复原引用。同一作用域内，重试复用已入账的 `actionId` 与已分配的 `executionId`。宿主约束同一个受审提议只有一次进入派发的身份。工具调用 ID 和 Attempt ID 会随重推理变化，不能作为外部效果的幂等键。

网关保存提议版本、实例与能力版本、参数摘要、授权依据、派发次数、外部引用、进度和结果。可幂等重试的外部请求使用原执行 ID。对账依赖 Connector 声明的回执和查证语义。

```mermaid
sequenceDiagram
    participant W as DSH Worker
    participant T as 控制服务执行模块
    participant G as 动作网关
    participant D as MySQL
    participant C as Connector Host
    participant H as 审批人
    W->>G: 提交动作提议
    G->>D: 保存动作身份和提议版本
    G-->>W: 返回 actionId
    W->>T: 等待 actionId 的结果
    T->>D: 查动作状态并登记等待或返回现有结果
    opt 需要审批
        G-->>H: 展示该动作的审批快照
        H->>G: 批准指定版本与摘要
    end
    G->>D: 提交授权、executionId 和派发工作
    G->>D: 持久记录派发开始
    G->>C: 使用原执行身份请求
    C-->>G: 回执、同步结果或异步事件
    G->>D: 提交结果和唤醒工作
    T->>D: 领取唤醒工作并推进原 Turn
    W->>T: 领取原 Turn 的新执行安排
```

| 中断点 | 恢复动作 |
| --- | --- |
| 授权落库后、派发开始前退出 | 重新领取 `READY`，复核授权及前置条件后使用同一执行身份。 |
| 派发开始已落库，远端结果未知 | 查询原操作。若 Connector 支持在有效期内使用原键幂等启动，可按契约重试。查询暂不可用时退避，等待证明。可信查询明确证明未发生后才允许按策略重发。 |
| 远端结果落库后、Worker 未收到 | 从动作账本重放结果并合并重复唤醒，复用原执行。 |
| 远端无法查证，或幂等窗口过期 | 标为 `UNKNOWN`，附原操作、请求摘要和核实入口。保留人工确认的证据、身份和时间。禁止模型自行把未知改成成功或重新发起同一副作用。 |
| 回调早于远端引用落库 | 优先以携带的 `executionId` 及来源绑定关联。仅有远端 ID 时先入持久孤立回调队列，回执落库后对账。按回调 ID 去重，校验操作者和事件版本。 |
| 等待建立与动作结果提交并发 | 两条事务在同一 Action 行上串行。登记时结果已可用，就直接记结果；等待先登记时，结果提交事务同时写入唤醒工作。重复唤醒按唯一键合并，由执行模块检查当前条件。 |

**一致性承诺。** 对本地请求受理、动作记录和状态提交提供事务与幂等约束。队列可至少一次投递，外部效果由 Connector 的幂等或查证契约决定。租约只限制哪些执行者可更新宿主状态，远端已经发出的调用继续按原执行身份核实。MCP 工具也可以包装成 Connector，副作用能力由具体工具和服务声明，默认按查证能力未知处理。 [AgentScope 对外部恢复的约束](https://github.com/agentscope-ai/agentscope-java/blob/0b3739c6028ec88942ca9b22a55dd68819e4baa7/docs/dev/zh/docs/harness/durable-recovery.md#工具派发与执行)

## 8. 应用 API、权限和可观测性

### 8.1 对外 API

| 路由 | 行为 |
| --- | --- |
| `POST /v1/ingress/{instance}` | 专用 Connector 身份提交事件。原始 webhook 格式由注册实例的入口处理。返回 `eventId` 和已受理状态。 |
| `POST /v1/tickets` | 明确发起工单，输入目标、资源限制和可选交付目的地，返回 `ticketId`、`turnId`。使用 `Idempotency-Key`。 |
| `POST /v1/tickets/{ticketId}/inputs` | 追加上下文、`steer` 或排队新 Turn。使用幂等键，附目标 Turn 或版本（适用时）。 |
| `POST /v1/turns/{turnId}/commands` | `pause / resume / cancel`，包含 `commandId` 和适用的 `expectedRevision`。 |
| `GET /v1/tickets/{ticketId}` | 当前状态、阶段、授权摘要、产物、待审批或待核实项。 |
| `GET /v1/tickets/{ticketId}/events` | 游标分页或 SSE，用最后事件 ID 续接。临时 token 流可作为预览；完整结果、状态和事件从持久记录读取。 |
| `GET /v1/inbox` | 分页读取当前收件人可见的提醒、简报、待办及来源覆盖状态，允许返回无 Ticket 的通知条目。 |
| `GET /v1/approvals/{approvalId}` | 在权限范围内读取不可变动作快照、预期效果和有效期。 |
| `POST /v1/approvals/{approvalId}/decision` | 提交 `approve / edit / skip`，校验身份、提议版本、效果摘要与有效期。编辑生成新版本并重新送审，响应表示已持久受理。 |
| `POST /v1/attention/{decisionId}/feedback` | 对明确的研判或通知决定追加有身份的反馈。策略发布由独立的管理权限处理。 |
| `POST /v1/actions/{executionId}/reconcile` | 由授权人员提交外部结果和证据。审批操作与核实未知效果使用独立权限。 |
| `GET /v1/connectors/{instance}/health` | 连接状态、游标延迟、活动动作和最近失败。配置变更由管理员接口执行并审计。 |

HTTP 语义统一为 `202` 已持久受理、`409` 幂等冲突或版本竞争、`422` 合同输入错误、`429` 流量配额、`503` 暂不可受理。入口 ACK 表示已持久存储。结果以状态 API 或持久事件为准。事件游标过期时返回重取快照的边界。请求体、工具结果和产物按 schema 与大小限制处理。

### 8.2 访问控制和隔离

- **凭据。** Connector 实例用短期或可轮换凭据。宿主只保存 secret reference。模型和通用工作区中只传入必要业务字段或引用。按租户和实例验证目标地址、资源范围与凭据作用域。
- **内容与指令。** 外部邮件、文档、回调和工具输出是数据。宿主依据已验证身份、策略与授权发放执行权限。模型提议不能修改 Connector 注册、扩大 Mandate 或自行批准动作。对回调重放、同节点身份冒用和外发目标做服务端校验。
- **进程。** Worker Host 与 Connector 具备独立身份。工具沙箱限制文件、网络、进程资源和寿命。外部写入走网关。跨进程传递限定作用域的 Ticket 与 Attempt 凭证，过期或失去租约的凭证不能申请新动作。
- **审计与交付。** 日志保留 `eventId / signalId / attentionDecisionId / ticketId / turnId / attemptId / actionId / executionId` 中适用的关联，以及策略版本、批准及核实证据引用。通知、简报、预览和对外交付都检查收件人及数据级别。策略为数据类别指定禁止外发、需显式许可和可发送。未知权限或分类下只显示合规通用提示或保留在受保护界面。敏感原文使用存储访问控制及保留期，监控和错误回执使用脱敏摘要。

### 8.3 监控、巡检与升级

- 注意力侧监控来源新鲜度、关键事件提醒的时效与召回率、误报率、每人即时通知数、静默原因和简报覆盖。工作侧监控 Turn 首次执行延迟、带预算完成率、租约失联率、审批耗时、待核实动作数量及年龄。模型和工具消耗与人工注意力分开计量。召回和误报使用审核标签，批准率只作为补充信号。
- 巡检进程扫描失效租约、无消费者的积压、卡住的等待、超期审批和长期 `UNKNOWN`。确定性巡检可安全补调度；需要判断执行偏离工单目标时生成人工待办或诊断摘要。权限和外部效果仍由控制层处理。
- 用 MySQL 一致性备份及 binlog 做时间点恢复，并与制品存储记录共同可用的恢复点。恢复演练检查历史引用、未结清工单、连接器游标和未核实的外部效果。状态迁移采用兼容扩展和回填，固定 DSH、Connector、提示配置和 schema 版本。缺少旧绑定或兼容版本的工单持久停在待迁移状态。

## 9. 连通性样例与实现布局

### 9.1 月末对账端到端样例

| 顺序 | 发起方及输入 | 持久事实和预期行为 |
| --- | --- | --- |
| 1 | Timer 发出 `reconciliation.due`，业务键 `ledger:2026-11` | 代码按预授权规则创建对账 Ticket，注意力回路记录「在简报中汇报」。相同触发身份重投返回原工单。可无 `actor`、外部讨论和回复地址。 |
| 2 | DSH Worker 通过财务数据 Connector 查询月份账目 | 读取动作根据 Mandate 限定月份和账户范围。输出保存版本和摘要。 |
| 3 | Worker 调用批处理 Connector 的 `reconcile.start` | Turn 进入 `WAITING`。提供方以原执行 ID 回调，同一 Ticket 的原 Turn 被唤醒。 |
| 4 | 邮件 Connector 收到已绑定业务键的补充凭证 | 已验证来源的凭证作为上下文送进原工单。邮件中变更授权或审批的文字仍走业务审批规则。 |
| 5 | Worker 生成差异报告，并提出发布动作 | 控制层保存可审阅的发布参数和报告摘要。注意力回路根据截止时间安排审批提醒。若替换报告版本，重新提交审批。 |
| 6 | 人批准发布，动作网关经对象存储 Connector 提交 | 使用原 `executionId` 执行并保存回执。若需另发对外业务消息，由独立提议、授权和交付记录承载。 |

这个样例自始至终使用同一 Ticket。另一个验证场景是来自受信监控源的关键异常。控制层可以先以授权模板及时提醒值班人，再等待进一步指令开启工单。两个用例分别检验可以安静准备，以及可以先告警再接单。

### 9.2 项目目录结构

采用 TypeScript + pnpm workspace。**控制服务是一个模块化单体，持久业务状态按模块指定写入方。** 三个应用目录对应三种不同的进程职责。只有内部通信协议和 Connector SDK 作为共享包，领域代码、MySQL 实现和 DSH 适配分别留在拥有它们的应用内。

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
│   └── connector-host/              # 受限加载驱动、调用外部系统
├── packages/
│   ├── internal-protocol/           # 私有 API 的版本、schema 和客户端
│   └── connector-sdk/               # 驱动契约、Manifest、契约测试套件
├── connectors/
│   ├── webhook/                     # 参考事件入口
│   ├── timer/                       # 参考定时入口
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
    └── super-agent-technical-design.md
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
│   │   ├── plan-notification.ts
│   │   ├── authorize-action.ts
│   │   ├── register-wait.ts
│   │   └── record-action-outcome.ts
│   ├── modules/
│   │   ├── ingress/                 # 标准事件、去重、源游标与回执
│   │   ├── attention/               # 信号归并、研判、通知计划与预算
│   │   ├── policy/                  # 规则版本、授权检查、通知偏好与反馈
│   │   ├── routing/                 # 准入评估、确定性关联、候选和决策
│   │   ├── tickets/                 # Ticket、Mandate、关联和续办规则
│   │   ├── execution/               # Turn、Attempt、输入、租约和持久等待
│   │   ├── effects/                 # 动作提议、审批、交付、回调和对账
│   │   └── connectors/              # 实例注册、驱动版本、能力和凭据引用
│   ├── platform/
│   │   ├── mysql/                   # 连接、单连接事务、迁移执行
│   │   ├── work-queue/              # 持久领取和重投、工作项去重
│   │   ├── ticket-stream/           # 事务内追加公开事件、游标读取
│   │   └── artifacts/               # 内容校验、持久卷和授权读取
│   └── background/                  # 按队列调用命令，支持影子与回放调度
└── test/
    └── mysql/                       # 真实 InnoDB 的事务、迁移和并发测试
```

各模块把状态转移、模块命令和对应的 SQL 访问放在一起，通过 `index.ts` 暴露调用入口。需要共同提交的变更由 `commands/` 用**同一 MySQL 连接和事务**协调。模块命令接收事务上下文，跨模块命令也可在拒绝时整体回滚。数据库表和事件记录的所有权如下。

| 模块 | 它拥有的持久事实 | 外部访问方式 |
| --- | --- | --- |
| `ingress` | `ingress_events`、`connector_cursors` 及入站受理回执 | Connector Host 提交事件或一页事件及游标。宿主提交后回执，轮询通过已提交游标恢复。 |
| `attention` | `signals`、`attention_decisions`、`notification_budgets` | 宿主保存研判与通知处置及原因。收件箱按权限投影，外发调用动作模块。 |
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
| 接收事件 | 事件、去重回执和路由工作一起提交。轮询批次同时更新已确认游标。 |
| `plan-notification` | 即时通知决策、收件人预算预占、通知意图与后续闸门工作一起提交。静默仍记录原因。 |
| `accept-route` | 在校验候选与策略后，一起提交接单决定、Ticket、Mandate、首个 Turn 和待执行工作。同一接单意图有唯一键。 |
| `authorize-action` | 一起提交提议版本的通过依据、`READY`、稳定 `executionId` 和待派发工作。Connector 调用发生在提交及派发前复核后。 |
| `register-wait` / `record-action-outcome` | 对动作等待，双方按相同的顺序锁定同一个 Action 行。登记方用锁定读检查已提交结果，结果方落库时同时入队检查等待的工作。结果先到可直接满足等待，等待先到则由持久工作唤醒。 |

最后一条只需要共享事务和明确的锁定点。唤醒工作可重投，由执行模块根据当前的等待状态和版本幂等消费。人工暂停期间保留结果和剩余等待条件，恢复后继续检查。数据库里已有结果时，调度器只推进符合条件的 Turn。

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
    ├── main.ts
    ├── load-driver.ts                # 校验注册版本并装载驱动
    ├── source-runner.ts              # 接入、轮询与持久回执
    └── operation-runner.ts           # read、execute、lookup、cancel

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

Router 与 Worker 各用限定角色的内部身份。Connector Host 只获得已注册实例的凭据，进程间调用按实例校验。把数据库权限纳入部署验收，DSH 与 Connector 镜像的环境中只注入其调用所需的配置。即使同机部署，也保留这三种进程职责与访问边界。

#### 按一条可验收链路创建目录

1. 首先落地控制服务最小闭环、DSH Host 两种角色和参考 Connector。同一组样例同时验证紧急告警可独立于工单，以及例行事项可安静准备。输出收件箱记录、产物和待审批快照，在模拟目的地验证授权后的发布。
2. 追加异步执行与故障测试。分别在外部操作生效但宿主尚未存回执，以及结果已落库但 Worker 尚未领取时中止进程。断言恢复使用唯一的 `executionId`、原 `ticketId` 和原 `turnId`。
3. 在扩到真实来源前完成回放与影子比较。用新 Connector 验证变更范围限于驱动包、注册配置与策略。业务模块只有在出现第二个消费者且接口已经稳定时，再考虑拆成共享包。

## 10. 实施顺序和可验收交付物

| 阶段 | 实现 | 验收 |
| --- | --- | --- |
| 0. 固定可验证边界 | 锁定 DSH 版本，验证会话、输入、停止与重建。定义标准事件、两类决定和动作审批快照。 | 用确定性模型验证重复投递和重启。Router、Worker 和 Connector 身份可分别约束。若同一物理会话无法安全接管，用新会话与宿主检查点恢复。 |
| 1. 可校准的端到端切片 | 用 MySQL、Webhook、Timer、DSH Router／Worker 和模拟外部目的地贯通两条回路。实现简报与沉默审计、审批版本、外部动作账本及最小回放。 | 同一种 Ticket 可由两类输入触发。受信异常可先告警，例行工单可安静准备。模拟目的地只执行已授权且版本一致的动作。DSH 停机时入口仍可受理。 |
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
| 外部写入已生效，宿主未存远端回执 | 有查询或幂等能力时取回原结果；能力不足时转 `UNKNOWN` 并可人工核实。两条路径都不生成额外写入。 |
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

| 决策 | 默认方案 | 何时调整 |
| --- | --- | --- |
| 运行单元 | DSH Router 和 DSH Worker，通过宿主协议连接 | 需跨主机部署时增加 Worker Host，仍使用同一工单执行协议。 |
| 持久化 | MySQL 8.4 LTS（InnoDB）工作队列及事务出站记录，制品接口可切对象存储 | 持续积压或高扇出经测量后，引入 broker 或分区。数据库保留领取及回放的关键事实。 |
| 主动性 | 注意力和工作分开提交，共用带权限的上下文和 MySQL，队列和预算独立 | 从单控制服务开始。仅在测得吞吐或隔离瓶颈后拆独立服务。 |
| 通用接入 | Connector 能力注册，策略配置事件和业务关联 | 新来源只要能建立稳定身份、认证与能力契约即可接入。缺少幂等或查证能力的来源仍可接入，其动作恢复能力受合同约束。 |
| 恢复粒度 | 宿主侧检查点，加 DSH 持久历史和工作区引用 | DSH 适配器证明支持原生续跑后，可升级检查点粒度。 |
| 外部效果 | 逐动作冻结审批快照，经闸门派发。可查证动作自动恢复，未知结果进入核实 | 提供方补齐原操作查询、幂等或条件写入能力后，可扩大可信执行范围。 |
| 反馈 | 记录决定与反馈，按版本审查发布 | 有足够标注和回放覆盖后，再支持生成待审批的改进建议。 |

**首个发布验收。** 用定时器创建对账 Ticket，在断开 Worker 后接收原批处理结果，通过审批快照发布一次指定版本的报告。另一路用受信异常触发关键通知，在无 Ticket 且 DSH Router 暂停时验证最小告警仍可投递。重放相同数据时两路只生成隔离的决定和审计记录。
