# Super Agent 常驻运行专项架构评审

> 本报告指向受评快照及原行号。后续方案见 [架构实现方案](super-agent-technical-design.md)。

**2026-12-08 · 静态评审。** 当前架构可作为模拟闭环的设计基线。保留 DeepSeek Harness（DSH）、MySQL 8.4、通用 Connector、Ticket，以及分别决定“何时告知”和“何时工作”的两条回路。实现的首要差距是把一次可靠执行扩展成可持续、可停止的长期委托。真实写入还取决于连接器能否受网关约束，以及恢复后能否证明用户撤权继续有效。 [现行架构](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md)

## 评审对象与来源

- 待审版本为 2026-12-07 修订稿。主文档 SHA-256 为 `dfd1cae5812d3840cf961c1000e612bfb53add7fb21eb6afe3768d4c4dce3765`。一起阅读了五份专题、上一轮冻结评审，检查了与本轮发现有关的总览、接入、部署、轮次状态和派发图。本文由参与上轮修订的作者走查，独立读者复审及运行测试未执行。采用《架构设计规范》1.1 审阅稿作为评审参照，结论覆盖本次常驻运行范围。 [现行主文档](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md) · [历史同行评审](super-agent-architecture-review.md) · [架构设计规范](https://app.notion.com/p/40c1f72198dc81d785d7e6e29bc4feb8)
- @choopyplug1 的《Build Your Own Duet》第 1–2 页提出双回路，第 3–8 页阐释带来源的共享上下文、研判、提醒、准备和逐动作审批，第 10–13 页讨论团队授权、注意力与计算预算、解释沉默和回放。第 15 页明确八层、双回路及实现样例出自作者分析。 上传 PDF
- Anthropic 的 William Hu 于 2026-11-13 发布《Building always-on agents》，把事件收件箱、定时器、长期记忆、权限、出站队列组织成反复发生的周期。执行会休眠，事件、跟进和用户答复在之后唤醒。Claude Duet 发布文用于核对公开的提醒、后台准备、逐动作审批与断开应用行为。Managed Agents 工程文提供会话历史、Harness 和执行沙箱独立替换的参考。 [常驻运行原文](https://claude.com/resources/articles/building-always-on-agents) · [Claude Duet 发布文](https://claude.com/resources/articles/claude-duet) · [Managed Agents 工程文](https://www.anthropic.com/research/managed-agents)

## 五种运行能力的对照

| 能力 | 当前设计 | 本轮静态判断 |
| --- | --- | --- |
| 事件收件箱 | MySQL 原子受理事件、回执及两路待办。工单租约负责单工单串行，信号和通知使用独立业务身份。 | 基础充分。Anthropic 的每用户单消费者是起步建议。本项目按工单和信号身份并发更合适，仍需给跨渠道回复和收件人简报明确归属。 [两路受理](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/ingress-and-attention.md?plain=1#L7) · [工单调度](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L269) |
| 定时器 | 已有预设计划、条件到期扫描和重启补跑选择。 | 对已建工单的等待已有机制。模型提出的跨轮跟进、重复计划与独立的简报触发尚未形成完整合同。 [定时接入](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L196) · [等待条件](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/state-and-execution.md?plain=1#L43) |
| 长期记忆 | 已有版本化规则、带来源事实、通知记录、工单检查点及反馈。 | 有可复用的现成数据。谁可更新持久用户偏好、每次唤醒读取哪版、撤权后怎样停止使用衍生信息仍需明确。 [共享上下文](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L240) · [数据血缘](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/runtime-boundaries.md?plain=1#L65) |
| 权限 | 区分工单和系统通知，冻结确切动作，借助持久等待释放执行槽，派发与撤权事务串行。 | 设计强项。仍需界定第三方驱动的信任级别、长期委托的停用范围和灾备后的撤权连续性。 [外发权限](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L5) · [信任边界](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/runtime-boundaries.md?plain=1#L50) |
| 出站队列 | 有持久外发意图、派发资格、投递尝试及效果待核实状态。 | 派发和查证已有明确边界。简报编辑、合并节奏、已告知记录和用户回应需补成完整体验。 [通知去重和限额](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/ingress-and-attention.md?plain=1#L50) · [派发授权](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L27) |

上一轮五项阻断已在当前设计找到了对应机制。入站事务同时记录两条义务，无工单通知有自己的授权，撤权与派发有串行生效点，补发须有远端保护，数据库回退先冻结并按效果证据重开。保留这些约束。此次新增的恢复问题是回退可能恢复旧授权，即使外部效果已经全部对清。 [上一轮问题对照](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/operations-and-verification.md?plain=1#L59) · [灾备协议](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L118)

## 阻断发现

### 数据回退可能恢复已撤销的长期委托

**阻断灾备后的自动观察和真实写入。** 备份时客户允许监看某归档并发送值班摘要。稍后客户断开该来源，停用日程。再恢复到断开前，外部审计能证明恢复点后没有发送，新的运行代次也隔离了旧进程。恢复库中的有效授权、计划和审批仍可能是旧状态。方案要求重开时复查批准资格，尚未说明怎样证明复查所用的授权和停用事实是最新的。若复查依赖已回退的数据，旧来源可被新实例重新读取，旧计划也可能复活。对账证明的是外部效果，运行代次证明的是实例资格。 [灾备重开](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L120) · [当前撤权检查](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L32) · [Duet 的应用断开行为](https://claude.com/resources/articles/claude-duet)

- **最小修正。** 把有效权限的恢复作为单独的重开条件。覆盖连接器断开、工单撤权、通知与计划停用，以及适用的删除／遗忘要求。可从独立保留的授权历史或具版本的权威配置恢复。证据不完整的范围保持暂停，再由有权主体重新启用。受保护的读路径和后台接入也按各自权限核验。
- **复核。** 在恢复点之后断开连接、撤销通知授权并删除一个计划，保持远端没有写入。回退后强制重投旧事件、到期计划和旧审批，以读调用、模型输入及远端写次数验证原授权不会恢复生效。单独恢复一项有现行证明的授权，验证开放范围正确。

### 连接器的可写权限缺少可执行的信任分界

**阻断开放第三方驱动的写入。** 方案要求 Connector 实例执行前在线兑付网关资格，又给同一进程供应商凭据与到该供应商的网络通路。对经过审查的受信驱动，这一行为合同可用于受限试点。若同一边界加载了未经审查的第三方代码，实例隔离只能限制受影响范围。工作空间内的实际用权仍需可信组件强制。文章把真实凭据和代理放在智能体环境之外，本项目应同样为 Connector 扩展代码划出边界。 [连接器部署](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/runtime-boundaries.md?plain=1#L32) · [出站边界](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/runtime-boundaries.md?plain=1#L63) · [Anthropic 凭据代理设计](https://www.anthropic.com/research/managed-agents)

- **最小修正。** SDK 可接任意协议与供应商，运行授权按驱动的来源和能力授予。首版将经审查的生产写驱动明确纳入可信计算基。第三方代码的写入若要开放，令可信的出站组件持有可写凭据、在线兑付资格并核对允许的操作与目标。由部署阻断驱动自行取得同等凭据或直连写通道。只读驱动的只读性应由提供方和部署共同保证。
- **复核。** 在受控模拟 Connector 上分别验证没有资格、资格与动作不匹配、驱动跨实例，以及经配置的只读能力无法执行写操作。以凭据和网络边界测试、模拟服务器副作用计数作为结果。先核对应部署类别，再确认能宣称的接入能力。

## 重大设计缺口

### 一次性跟进、周期计划和结束条件需要同一份唤醒合同

**影响无人在线时的自行跟进。** 条件等待能唤醒原轮次，定时源可生成确定性事件。若一个轮次已经完成，但用户授权“周五还没收到回复就提醒”，文档无法确定谁创建并拥有这次后续唤醒、怎样避免停机后重复执行、收到回复或取消后是否仍会触发。每轮预算也无法单独约束一项长期计划累计产生的运行次数。 [定时器接入](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L196) · [计时等待](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/state-and-execution.md?plain=1#L43) · [Anthropic 的定时器分类](https://claude.com/resources/articles/building-always-on-agents#the-core-primitives)

- **最小修正。** 分清业务等待的截止、一次性跟进和周期计划。让宿主持久化创建人或委托方、作用域、版本、触发时间、失效条件与预算。提交一次发生记录、下一次状态、标准事件及两路受理义务时形成可重试的边界。明确轮次已结束后的续办归属、停机补跑上限、时区和取消并发。模型只提出跟进，宿主依据委托决定能否登记。
- **复核。** 拿一个已经让出执行槽的工单做例子。用户离线，模型进程暂停，系统跨到期限；分别注入调度器提交前后退出、回复先到、取消先到和跨时区重启。证明每个到期计划只生成一次受理，解除条件后不会再次发出提醒。

### 跨运行记忆缺少写入、读取和失效规则

**影响多天连续协作和隐私。** 当前方案已经把规则、事实、摘要分开。用户上次纠正的偏好何时成为下次行为依据，旧会话中引用的已失效事实怎样过滤，维护人员怎样修订或删除，仍需设计。仅在工具读取时校验权利，无法说明持久摘要、生成的简报和新会话上下文应怎样处理权限变化。Anthropic 的记忆研究也记录了未经验证或过时的笔记在后续会话被采信的风险。 [共享上下文与反馈](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L240) · [检查点重建](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/state-and-execution.md?plain=1#L65) · [Anthropic 的记忆原语](https://claude.com/resources/articles/building-always-on-agents#the-core-primitives) · [智能体记忆研究](https://www.anthropic.com/research/components-of-agent-memory)

- **最小修正。** 首版复用现有数据，把用户明确指令、可修正偏好、消息送达事实、工单进展和来源指针列为不同类型。指定作用域、可写主体、冲突顺序、版本、保留期限及失效传播。新运行按需加载当前有权内容。授权从权威状态读取。模型观察可形成待确认记录，外部正文只进入证据路径。先支持人工纠正和版本审计。
- **复核。** 在一次运行中调整通知偏好并关闭旧来源；更换 DSH 物理会话，尝试加载旧摘要、派生简报及历史快照。新运行须应用现行偏好和可见范围，且能说出偏好来源。允许审计的历史继续按当前权限读取。

### 用户的回复和停止需要成为可恢复的控制事件

**影响多渠道澄清与用户监督。** 精确审批和轮次暂停已经定义，通用接入也有业务关联。方案还无法说明“我刚回复的是哪条澄清”“停掉代理的主动跟进后，还会观察来源、准备草稿或发简报吗”。当两个工单同时等待同一用户，跨渠道普通回复缺少强绑定。值班人员撤回应用也需要知道哪类活动已经停止、哪类已在途。 [工单关联及澄清](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L225) · [用户 API](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L322) · [Anthropic 的延迟工具调用](https://claude.com/resources/articles/building-always-on-agents#the-core-primitives)

- **最小修正。** 为澄清、审批请求、人工跟进分别定义可审计的回复关联。服务端校验来源身份、请求对象和版本、当前处理人资格及期限，业务归属含糊时澄清。工作空间及个人控制界面分别显示观察、后台准备、提醒和写入的启停范围。现有工单取消与在途核实继续按自己的边界处理。分开显示关闭来源、停止主动跟进、暂停工单，以及删除已保留信息的结果。
- **复核。** 两个工单在不同渠道等待同一人员；发送乱序、重复、过期和错误工作空间的回复。能证明获授权的答案仅结清对应等待，普通文字无法批准冻结动作。停止计划与完成工单后，检查待派发消息、到期唤醒和可见状态各自符合合同。

### 低噪声简报还缺少生成窗口与送达记忆

**影响持续使用的价值。** 目前信号按发生轮次去重，已授权和已确认发出的级别分开记录。这能避免重复升级，但无法确定晨报是否再次把夜间已成功告知的事件呈现为新消息，以及怎样区分“已检查、无异常”“来源未检查”和“提醒效果待核实”。用户注意力预算还应覆盖简报条目和待审批提醒，系统计算预算则应覆盖反复唤醒。 [注意力回路](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L203) · [通知进度](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/ingress-and-attention.md?plain=1#L50) · 上传 PDF，第 3、5、11–12 页

- **最小修正。** 按工作空间与收件人定义简报时间窗、时区、截止点、稳定交付身份及允许的聚合规则。以已提交的告知或渠道观察区分新情况、进展和待核实投递。对受信关键规则保留独立通道。合并通知时保留逐动作审批。渠道确认与用户已读继续独立。
- **复核。** 重放跨午夜、静默期、从一个时区切换到另一个时区，以及夜间已发、已发待查证、来源未检查四类轨迹。检查简报的条目分类、交付次数、合并后的审批独立性及可解释的沉默原因。

### 工作恢复和产物验收需要不同的完成证据

**影响长期工单的可靠交付。** 检查点可恢复输入、工作区、动作、预算和轮次身份。工单有验收标准，Worker 可报告完成。现稿未给出何种验证结果能把草稿变成可交付成果，或由谁确认部分完成、失败和最终交付。报告生成、工单成功、人工批准和外部发布应分别有可查依据。DSH 的原生会话续跑仍以固定版本实测为条件。 [工单验收对象](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L226) · [DSH 工具和检查点](super-agent-architecture/review-baseline/2026-12-07/super-agent-technical-design.md?plain=1#L286) · [Anthropic 的结构化交接与质量验证](https://www.anthropic.com/research/harness-design-long-running-apps)

- **最小修正。** 为首个工单模板定义验收依据、执行者和产物版本。可确定检查优先交给代码，例如输入月份、账户覆盖和金额加总。需业务判断的结果交有资格的人确认。检查点记录已完成步骤、未决问题、证据、待验证内容和余额。只有任务复杂度和试验结果支持时，再引入独立模型评估。
- **复核。** 让月末对账在中断后恢复，注入一份可读、格式正确但漏掉一个账户的报告。验证报告可供修订，验收条件仍未满足，原批处理结果和动作身份可复用。另行验证当报告通过但外部发布待核实时，系统准确显示两种状态。

### 试点度量从受理开始，无法衡量观察前的遗漏

**影响常驻能力和通知质量的验收。** 当前目标从入口收到或提交事件到查询、送达，能衡量服务处理。某个来源每几小时轮询一次或游标落后时，关键事件可能尚未入站，入口后的全部指标仍能达标。低噪声也需区分“来源没看到”“看到但研判压低”“已决定通知但渠道失败”。 [现行容量与目标](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/operations-and-verification.md?plain=1#L5) · [来源覆盖与首游标](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/ingress-and-attention.md?plain=1#L38) · [Anthropic 对安静起步与评测的建议](https://claude.com/resources/articles/building-always-on-agents#the-core-primitives)

- **最小修正。** 为首批来源定义观测覆盖周期、最新可核实游标或检查时刻、最大可接受滞后、受理到可见及渠道确认三个阶段。来源时间可靠时衡量端到端，否则公开覆盖证据和缺口。同时测关键漏报、可行动提醒占比、用户解释查询、简报重复率、工单验收质量以及每种唤醒的计算和注意力支出。
- **复核。** 模拟已发生但尚未被轮询读取的关键事件、来源静默失效、渠道故障和普通工单突发流量。报告各阶段的分母与失败原因。用固定标签比较“受保护的收件箱加简报”与开启关键模板提醒后的遗漏和噪声，再决定是否扩范围。PDF 中的示例门槛用作校准参考。

## 读者走查与实施判断

| 要复述的场景 | 当前成品给出的答案 | 结论 |
| --- | --- | --- |
| 没有 Ticket，两类模型进程均停止，受信严重事件到达 | 连到入口事务、独立注意力待办、确定性规则、系统通知授权、动作网关。仍受数据库和渠道可用性及权限约束。 | 设计路径可解释。 [接入时序](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/figures/ingress-and-attention-1.svg) |
| 无新来源事件，助手几天后按约跟进，期间进程更换且用户未上线 | 找得到预设计划和条件到期扫描。缺代理提出跟进的登记权威，以及轮次结束后跟进开启、取消与耗尽预算的规则。 | 端到端欠缺。 [持久等待](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/state-and-execution.md?plain=1#L39) |
| 回执丢失，接管查询未发现，随后旧请求抵达 | 撤权和派发的先后可解释，缺少远端保护时停止补发，保留原执行待核实。 | 设计机制可解释，供应商证明待验。 [接管时序](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/figures/dispatch-and-recovery-2.svg) |
| 客户断开连接后回退备份，旧计划到期 | 有运行代次、出站冻结与外部对账，缺权威授权恢复与读和计划的重开证明。 | 恢复后安全路径未闭合。 [恢复与开放](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/dispatch-and-recovery.md?plain=1#L118) |
| 接入一个第三方驱动并允许向外部系统写入 | 能找到实例隔离、动作网关和能力注册，不能确定驱动是否属于可信计算基及拦截实际用权的位置。 | 写入的扩展边界未闭合。 [运行拓扑](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/figures/runtime-boundaries-1.svg) |

**修订顺序。** 先补闭环生命周期、用户控制和授权灾备，定义可运行的驱动信任范围。定时记录、版本化记忆和外发队列可先复用现有 MySQL 与控制服务。把首个模拟闭环改成“观察并安静准备 → 休眠 → 定时或有权回复唤醒 → 验证产物 → 精确批准 → 审核送达证据”。同批验收无工单关键告警，并注入撤权后回退、审批回包丢失和来源盲区。模拟通过后先进入只读影子和受保护的收件箱，外发按授权和能力分批开启。 [现行发版计划](super-agent-architecture/review-baseline/2026-12-07/super-agent-architecture/operations-and-verification.md?plain=1#L33)

**状态。** 以上是修订稿的设计覆盖、静态反例和复核条件。实现、实际故障恢复和生产资格待验证。阈值、值班归属、驱动信任级别及各工作空间的主动运行边界仍需项目责任方决定。正文与已交付图未作改动。
