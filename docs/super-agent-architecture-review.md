# 通用 Super Agent 架构同行评审

> 本报告引用冻结快照及其原始行号。现行设计另见 [评审修订稿](super-agent-technical-design.md)。

**评审结论：保留架构方向，先关闭五项阻断，再作为真实外部写入的实现基线。** 控制服务独占持久状态写入、注意力和工作分别决策、逐动作审批，以及借用 DeepSeek Harness 运行角色会话，这些选择都适合当前约束。最危险的缺口出现在 MySQL 事务跨到外部系统的地方，也出现在无工单告警进入同一套动作闸门的地方。现稿可以支持模拟外部系统的原型和集成验证。 [被评架构](super-agent-architecture/review-baseline/super-agent-technical-design.md)

## 评审范围与独立性

| 项目 | 本次证据与限制 |
| --- | --- |
| 冻结对象 | 2026-12-07 的 564 行架构设计稿，SHA-256 为 `0647554b2a72d3d3c2f337e4d24a6ee64ea9195c9ca25be7e640b76853a434a9`。原稿保持只读。 |
| 范围 | 通用接入、注意力回路、工单执行、审批及外部写入、DeepSeek Harness 集成、MySQL 持久化、权限与隔离、部署、容量、运维、演进和验证。评估对象是目标方案。 |
| 独立性 | 未继承作者会话的独立评审代理，只读同一版本，先完成三条读者走查，再给发现。作者一侧复核证据、补充覆盖与整理结果。 |
| 评审基线 | 使用《架构设计规范》1.1 审阅稿的固定快照衡量文档覆盖和机制。它尚未获组织批准。本报告区分静态设计判断、实现证据、运行验证与批准。 |
| 来源抽查 | 核对本地固定版本的 DeepSeek 原型投递路径、AgentScope Durable 的故障恢复说明，以及《Build Your Own Duet》的作者方法声明。引用项目只作为设计参考。 |
| 已做的验证 | 受评正文、关键时序和事务边界走查。两份嵌入式 Mermaid 图源通过本地语法解析。正式导出图、目标程序、生产容量和运行测试没有提供已验证证据。 |

[冻结设计入口](super-agent-architecture/review-baseline/super-agent-technical-design.md) · [架构设计规范](https://app.notion.com/p/40c1f72198dc81d785d7e6e29bc4feb8) · [DeepSeek 投递实现](https://github.com/deepseek-ai/dsh-superagent-prototype/blob/8c32a9dc5d72c033816c6a8110b37f40cf94fba4/src/app/delivery.ts) · [AgentScope 外部动作恢复](https://github.com/agentscope-ai/agentscope-java/blob/0b3739c6028ec88942ca9b22a55dd68819e4baa7/docs/dev/zh/docs/harness/durable-recovery.md)

## 独立读者走查

独立评审代理使用上述冻结稿。作者未提供答案或解释。表中的可复述指读者找到并说明了文档里的机制，实际运行仍需验证。

| 读者任务 | 实际回答 | 结论 |
| --- | --- | --- |
| 在没有工单、两类模型进程均暂停时，向值班人发出关键告警 | 可追到可信规则、收件人、最小模板和动作网关。入口怎样可靠触发注意力消费，以及无工单时网关究竟用哪份授权，缺少确定答案。 | 主路径可读，发送保证尚未闭合。 [通知决策](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L156) · [派发前复核](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L270) |
| 外部对象已发布、回执丢失，接管者应该做什么 | 可说明用原执行身份查证，证据不足转待核实。文档未明确实际 Connector 的查证键、幂等有效期及原请求在途时的安全重发边界。 | 恢复方向可读，重发判据不足。 [恢复分支](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L304) |
| 添加一个只读轮询 Connector，需要改哪些代码和配置 | 可找到驱动声明、实例凭据、事件策略和批量接入接口。首次游标、流的所有权、旧实例恢复和只读权限的部署证明无法完整判定。 | 变更入口可读，接入交接需要补充。 [连接器协议](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L119) · [模块职责](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L438) |

## 阻断发现

### 查证时尚未开始，不能证明旧请求不会随后生效

**机制缺口，阻断可产生外部副作用的恢复。** 文档在确认操作未发生后允许重发，同时承认租约只能限制宿主写入。派发实例在记录派发开始后暂停，或者请求仍在途中。接管实例观察到外部操作尚未开始并重发。旧请求随后抵达。若供应商按每次调用独立处理，两次写入都可能生效。`not_started` 此处只说明查询时刻的事实。 [查证结果定义](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L117) · [重发规则](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L304) · [租约的限制](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L313)

- **最小修订。** 为能力契约区分当前未见、旧请求已被永久拒绝和可按同一键幂等重发。自动恢复要求有效的远端幂等保证，或远端围栏能使原请求永久失效。其余保持待核实。对窗口外请求、权威性不足的查证和已取消请求分别定规则。
- **复核。** 在旧请求尚未到达供应商时完成查证，再放行旧请求。远端无幂等键时核对接管者不重发。有幂等键时核对远端只生效一次。

### 数据库回到过去，外部系统仍保留已产生的效果

**恢复机制缺口，阻断恢复后自动恢复写入。** 一致性备份覆盖 MySQL 与制品。若时间点早于动作或执行身份入账，而外部发布已生效，恢复库里可能找不到原执行身份，后续重放会重新创建动作。正常恢复协议依赖原执行身份可查。 [执行身份](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L270) · [时间点恢复](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L347)

- **最小修订。** 恢复阶段冻结外发并作废旧进程派发资格。列出可覆盖恢复点之外效果的证据来源和对账范围。可找回稳定外部身份的能力先对账，结果不可确认的保持暂停并记录人工接管责任。明确哪些证明满足重新开放条件。
- **复核。** 恢复至某一次外部发布的账本记录之前，模拟外部发布状态保持原样。重投旧事件并验证恢复期零新增写入，开放后仍复用已核实的外部结果。

### 入口的持久事务没有覆盖注意力回路

**图文与事务合同缺口，阻断无工单关键告警验收。** 架构图让入口独立送达注意力和工单两条回路。入口事务承诺的耐久记录却只列事件、回执和路由工作。如果宿主在已返回受理后退出，文档无法保证注意力有可重新发现的工作。这个问题在无工单且工单路由停用时最明显。 [组件图](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L31) · [入口事务](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L451) · [发布验收](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L564)

- **最小修订。** 在入口事务内为两个消费目标分别写入去重工作，或明确定义注意力消费者如何从持久事件和独立游标查找遗漏。明确哪些事件不走某一路，由谁记录处置。
- **复核。** 暂停工作路由及模型进程，在受理事务后终止控制进程。重启后同一个关键事件被注意力回路处理一次，且可以在没有工单时送出告警。

### 无工单告警缺少可供动作网关复核的授权合同

**授权模型矛盾，阻断首个真实关键告警。** 文档允许按系统通知意图执行无工单动作，并把工单授权记录用于派发前复核。工单授权的定义依附工单。无工单时，网关要么无法完成所述复核，要么依赖尚未定义的替代权限。目标允许发送、收件人仍有权限和能查证外部效果，是三项独立要求。 [无工单决策](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L163) · [工单授权定义](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L179) · [网关作用域与复核](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L264)

- **最小修订。** 定义工单动作和系统通知两种明确授权。后者记录租户、工作空间、触发规则版本、收件人范围、模板／字段许可及撤回条件。通用动作网关根据作用域选相应凭证和复核规则。
- **复核。** 用相同告警分别测试正常发送、值班资格撤销、模板或收件范围变更，包含发送已开始后的查证分支。

### 取消、撤权和派发的生效先后没有定义

**并发设计缺口，阻断权限与取消保证。** 派发前检查及远端效果之间有窗口，文档也承认这一点。可以在检查通过后、持久记录派发开始前撤销授权；也可以在记录派发开始后、发送请求前撤销。按文档无法确定哪一方胜出，界面也无法可靠区分已阻止与已在途。远端资源版本前置条件可以检测对象变更，单靠它无法约束授权撤销。 [取消承诺](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L202) · [核验与派发时序](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L270)

- **最小修订。** 明确一个宿主侧原子生效点，在同一事务复核当前授权、当前提议与派发资格，提交唯一派发身份。生效点前胜出的取消或撤权拒绝新派发；生效点后按已在途处理并核实效果。业务若要求撤销立即作用于远端，能力必须明确支持远端校验或取消保证。
- **复核。** 对原子生效点前后分别注入撤销，检查 API、动作账本、实际发送计数和用户可见状态一致。

## 重大及一般发现

下表给出主要合同缺口。每个验证场景均为后续复核方法，本次以静态反例判断影响。问题分级取决于受阻的读者任务和上线阶段。

| 发现与分类 | 影响 | 最小修订与复核 |
| --- | --- | --- |
| **外部操作终态与已发生效果的映射不完整。** 重大、状态合同缺失。Connector 可返回「失败且效果不明」，取消结果也缺少部分效果字段。 [外部观察类型](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L110) · [动作状态](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L202) | 将操作失败直接写成可重试的失败，可能覆盖真实副作用。迟到回调和人工核实可能相互覆盖。 | 明确执行结果、外部效果、交付结果三类状态及证据优先级。不确定效果进入待核实。强制试验部分写入后失败、取消和成功回调并发、人工核实与迟到结果冲突。 |
| **重推理后如何取回同一动作意图仍依赖推断。** 重大、幂等合同缺失。 [持久身份](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L274) · [重启验收](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L529) | 动作入库后向 Worker 的回执丢失。新会话生成不同工具调用 ID 或措辞，同一业务步骤可能生成第二个动作。 | 由宿主持久化业务动作槽位，提供按槽位查询和同键异参冲突语义，区分重试与新业务意图。在动作事务后、回包前终止进程，改变模型调用 ID，断言仍只有原执行身份。 |
| **动作等待的防漏唤醒只覆盖部分等待类型。** 重大、并发合同缺失。 [等待类型](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L181) · [动作行的事务协议](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L453) | 审批、业务事件或计时条件先落库但此时还没有订阅，后来的等待可能永远不醒。 | 对每一类等待确定结果权威、关联版本和锁定点，或定义可重复扫描已提交事实的恢复规则。对每类分别强制结果先到和等待先到，验证关闭、暂停与续办。 |
| **通知去重键含信号版本、升级判断缺少跨版本判据。** 重大、通知状态未决。 [研判与通知](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L158) · [唯一约束](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L222) | 同一信号的新证据增加版本并产生新键。并发条件下，两次研判可以各自认定应升级，同一收件人被多次打扰。 | 明确同一发生轮次、收件人及一次升级对应的高水位和原子判定。版本变化默认只更新收件箱。注入同级更新、真正升级、暂不可查证发送以及跨静默边界。 |
| **同租户工作空间、驱动实例及旧访问凭证的隔离尚未可验证。** 重大、访问控制合同缺失。 [租户外键](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L216) · [访问边界](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L336) · [进程身份](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L500) | 组合外键约束关系完整性，工作空间可见性仍需按读写对象实施。共享 Connector Host 时也需说明驱动能接触哪些凭据。已打开的事件流或旧产物链接可能跨越撤权时点。 | 给出主体、资源、操作、约束和检查点的矩阵，明确驱动进程的信任与密钥范围、实际网络和文件隔离以及撤权后读时复核。用同租户跨工作空间、跨实例和撤权后继续读取的用例验证。 |
| **轮询只比较游标值，缺少代次及上下文绑定。** 重大、接入合同缺失。 [批量接入](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L126) · [轮询语义](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L142) | 游标重置或值循环后，旧轮询者可能再次满足相等条件。同一批次身份使用不同载荷的结果，以及空批推进、游标失效或版本切换均不明确。 | 增加流代次与读游标权限，校验批次摘要，定义初始及失效行为、空页和多分区。测试提交后丢回执、相同键不同内容、游标回绕与旧实例上报。 |
| **输入序号如何跨推理步提交未冻结。** 重大、DeepSeek Harness 适配条件待验证。 [输入与检查点](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L249) · [验证阶段](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L510) | 若较新的引导消息先消费，用最大已读序号作为检查点可能漏掉旧的普通输入。原型有历史与待收件箱核对，目标设计仍需证明选定版本的刷盘及恢复语义。 | 规定前缀水位或离散已应用记录，抽查晚到旧会话消息的权限、重复应用与快照引用。一并固定 DeepSeek Harness 包、扩展和提示配置，实测普通输入与执行中引导交错、检查点前后崩溃和安全重建。 |
| **制品发布与孤立对象清理缺少交接。** 重大、数据生命周期缺失。 [大载荷处理](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L152) · [制品职责](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L65) | 制品已写入但事务未建引用时，清理程序可把它视为孤立对象。随后提交会留下悬空引用，影响恢复和人所批准的内容。 | 引入受保护暂存状态与可重试清理协议，引用提交与清理都检查可发布状态。测试制品写入后、引用提交前清理，并在恢复演练校验已批准摘要可读。 |
| **关键告警、普通工作和备份恢复的目标没有量化。** 重大、方案条件待定。 [共享运行拓扑](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L68) · [运行指标](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L343) · [发布条件](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L546) | 独立队列仍共享控制进程、数据库和出站渠道。无法从现稿判断保留配额能否在洪峰中兑现时限，或允许丢失多少已接收状态。 | 由业务确认从接收到可见、从接收到投递的不同目标，以及恢复时间、允许数据损失、告警备用渠道。给正常和峰值负载假设，压测慢查询、批量轮询和 Worker 饱和同时发生的情况。 |
| **上线、兼容窗口和回退只覆盖了做法概要。** 重大、运营设计缺失。 [升级与恢复](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L343) · [实施阶段](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L510) | 不清楚旧 Connector 版本保留到何时、谁核查待核实动作、何时冻结派发和停止切换；发布后无法可靠交接。 | 补阶段入口、兼容范围、冻结／前滚条件和运行责任角色。用在途旧版本动作、凭据轮换、游标迁移和撤销后停派的演练复核。 |
| **图形覆盖和消息类型未达完整交付。** 重大、文档缺陷。 [总览图](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L31) · [派发时序](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L278) | 时序把同步回执和异步事件合在同一返回箭头，无法读出早到回调、失回执对账及拒绝分支。两份图源没有覆盖各运行职责与关键实现的独立边界。 | 分开表达同步返回、异步回调、提交与查证。补无工单告警、旧派发实例和新实例接管、过期审批后的关键时序，并核对相应图文和正式成图。 |
| **设计等级和若干状态表述需要校准。** 一般、表达与标记。 [文档开头](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L3) · [状态表](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L200) · [待验证计划](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L510) | 「架构定稿」容易被读为关键机制已有证据；状态表把取消另列，读者需跨行判断取消、等待与交付的终态。 | 标清目标方案及验证状态。在面向用户的状态图与图例使用中文名称，保留必要协议值作为契约映射。 |

## 全范围覆盖与证据

以下结果依该评审采用的审阅稿衡量。各行分别给出适用依据、现有交付和验证状态。运行待验的条目可以与静态设计缺失同时存在。评审发现本身不改变架构文档的正式状态。 [交付体系与共同文档契约](https://app.notion.com/p/40c1f72198dc817382bac264c6546a32) · [符合性与交付验收](https://app.notion.com/p/40c1f72198dc81b8b4abdc6ebf7806ef)

| 合同范围 | 适用事实 | 交付与核验结论 |
| --- | --- | --- |
| 体系总述 | 新建主动式 Agent 系统 | 已有总述和重要选择；缺质量优先级、设计范围与验证状态的读者地图，静态部分满足。 |
| 系统上下文 | 外部来源、用户、审批者与外部执行系统 | 总览结构和两条示例存在；外部依赖契约及系统级关键失败时序缺失，静态部分满足。 |
| 运行与数据单元 | 控制服务、模型宿主、连接器宿主及 MySQL 分权 | 进程划分和写入归属已描述；缺独立层正文、生命周期、故障域和父场景映射。 |
| 组件职责 | 路由、注意力、工单、执行与动作网关有明确职责 | 目录与职责表已具备；组件交互契约和保证归属缺关键下钻，静态部分满足。 |
| 关键实现 | 外部副作用、游标、审批与租约要求精确保证 | 有事务骨架与一条动作时序；存在五项阻断，无法判完整符合。 |
| 能力与领域 | 两条回路、工单与授权彼此独立 | 概念和核心选择清楚；无工单通知授权的领域和权属缺失。 |
| 业务与服务流程 | 自动通知、后台准备、人工批准、外部发出 | 两条例子覆盖部分主路径；分支、责任交接与无法确认后的处置未完整成图成文。 |
| 状态与生命周期 | 审批、动作、交付、取消和工作区独立变化 | 有状态表；外部效果确定性、版本冲突和清理条件缺完整转换。 |
| 数据实体与关系 | 事件、信号、工单、动作与审批持久化 | 有关键键和表清单；缺完整基数、租户内隔离及保留删除关系。 |
| 信息组织 | 收件箱、工单事件、审批详情和回执需要分别查询 | 有接口目录与统一时间线；缺不同角色的发现路径、未知状态解释及撤权影响。 |
| 接口与集成事件 | 可插拔驱动、独立进程和公开 API | SDK 示意与 API 表可读；错误确定性、身份、游标、回调和版本兼容未闭合。 |
| 数据流与血缘 | 外部证据经过模型、制品、通知和审计 | 有证据引用与数据级别概念；缺权限变化下的派生、回放、日志和备份传播合同。 |
| 部署与故障域 | 可同机部署且共享数据库、工作队列与渠道 | 启动角色已列；缺网络、连接池、资源隔离与依赖中断映射，运行未验证。 |
| 安全与授权 | 工单委派、跨渠道身份、通知及对外写入 | 有分层政策和安全意图；缺授权矩阵、真实沙箱限制以及撤权与在途合同，运行未验证。 |
| 容量与关键路径 | 入口洪峰、通知时限与 Worker 争用资源 | 有配额方向和指标；缺负载假设、指标口径、验收阈值和测量，待确认并实测。 |
| 可靠性与运行 | 长任务、外部动作未知、数据库及依赖失败 | 有多个故障用例；恢复点前后的副作用对账、外部渠道降级与接管责任不完整。 |
| 迁移与回退 | 方案明确要滚动升级、时间点恢复与驱动切换 | 有兼容原则；缺兼容窗口、停派／前滚与凭据撤销的具体判据。存量旧系统迁入没有触发事实。 |
| 质量与验证 | 需要独立验证接入、告警、审批和恢复 | 有故障矩阵和影子计划；缺范围化场景参数、可测阈值与结果。已做静态评审，运行待执行。 |
| 架构决定 | 有已给定的 DSH、MySQL 与通用 Connector 约束，也有独立部署、动作保障等选择空间 | 约束守住。尚需记录剩余选项的成本、后果和重评条件；无需重开已确定技术底座。 |
| 风险与未决 | 外部效果、权限、容量和兼容均存在开放问题 | 本报告补齐具体反例和复核；项目风险接受与责任还待有权角色确定。 |
| 接入与运行指南 | 首版试点、重复接入、恢复与接管均已规划 | 有起步与目录；缺权限前提、停派、回退、故障演练和责任交接指南。 |
| 交付评审与例外 | 本次形成全范围设计评审 | 已执行独立读者走查与作者侧复核。未有例外及风险接受证据，各项缺陷尚未对修订稿复核。 |

## 建议的复核顺序

1. **先冻结三份关键合同。** 入站后两路持久消费、两种动作授权的准入与撤权、外部动作派发及查证。把五项阻断的反例写进规格和模拟服务测试。此步骤级别的取舍宜由控制服务、授权与 Connector 契约的责任方共同确认。
2. **用一个受控闭环验证。** 带 MySQL 的真实进程、固定版本的 DeepSeek Harness 和模拟外部写端，先验证无工单告警与一次需审批交付。故障注入覆盖重复事件、过期授权、旧请求延迟、结果先到、进程失联以及恢复点回退。先验证上述不变量，再增加实际渠道和动作种类。
3. **准备受限试点。** 完成隔离、负载、告警时限与恢复演练，记录工作空间权限、外部能力与运行责任。复核通知决策的效果指标及重复写入、权限和恢复的硬性验证。按实测证据限定试点的真实外发范围。

**分离结论。** 文档能支持总体方向评审，适用的分层和专题设计尚有缺口。方案论证支持保留两条回路和单控制服务的方向，真实外写的五项阻断有待关闭。目标实现、生产规模与实际恢复能力均待验证。本报告是同行意见，批准和风险接受状态未有证据。 [受评方案的实施与验收](super-agent-architecture/review-baseline/super-agent-technical-design.md?plain=1#L510)
