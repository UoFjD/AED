# `aed` 架构设计纲领

> [!IMPORTANT]
> **一句话定位**：`aed`（Agent Environment / Automated External Defibrillator）是一个面向异构 Coding Agent 的极简微内核运行时。它不自行调用大模型、不重造单兵 Agentic Loop、不内置死板的团队角色或工作流，而是把 98% 的重活外包给现有 CLI Harness、`MQTT`、`SQLite`、`Git` 与 `Unix Socket / SSH`，自己只做**连续异步工程世界**与**回合制（Turn-based）ACP 进程池**之间的中断控制器、记忆账本与物理安全护栏。

---

## 1. 背景与设计动机（Why `aed`）

现有多 Agent 编程工具普遍陷入两种极端：

1. **大包大揽型框架（手太长）**：自行接管模型 API、工具执行循环与上下文压缩，试图重造一套 IDE + 云中继 + 编排引擎。结果单兵能力永远落后于每日迭代的官方 CLI（Codex CLI、Claude Code、`agy`、OpenCode），工程体量膨胀至数万行，难以私有化掌控。
2. **终端刮取与群聊黑板型（太脆弱 / 太吵闹）**：要么依赖 PTY 注入与终端文本解析（脆弱且存在合规隐患），要么把多 Agent 简化为“所有人说话唤醒所有人”的公共聊天室，在礼貌互吹（`LGTM` / `Thanks`）中迅速耗尽 Token 额度，或在层层口头总结中丢失关键工程细节。

`aed` 采取 **`Any%` 极限外包路线**：承认单兵推理已经被各大官方 CLI 解决、UI/远程中继已经被 Alma/Zed 等客户端解决、代码同步与隔离已经被 Git 解决。`aed` 只填补它们之间唯一缺失的那块缝隙——**让一组常驻内存的异构 ACP 进程与外部确定性工具链（编译器、仿真器、监控脚本、人类终端）在同一条受控事件脊柱上异步协作，闲时零 Token 静默休眠，满足条件时精确电击唤醒，失控时由内核物理熔断。**

---

## 2. 六条不可退让的核心公理

在具体语言、第三方库与参数格式均可替换的前提下，以下六条公理定义了 `aed` 的架构边界：

### 公理一：推理中立（Zero Inference Ownership）
`aed` 把每个 Agent 视为严格遵守 `ACP`（输入/轨迹采集）与 `MCP`（系统调用注入）的黑盒状态机。`aed` 绝不拼接模型底层 API 请求、不介入单轮内部的思维链与工具循环、不实现自定义上下文压缩算法，也不使用 PTY 键盘模拟。

### 公理二：异构节点总线平权（Symmetry on the Event Junction）
标准 **MQTT 事件交汇处**让构建脚本、外部看门狗、手机桥接程序与模型 Agent 都能主动发布事件、订阅通配符 Topic、参与协作。平权指节点可以按能力接入，授权依据由实例所有者决定。发布测试结果、为事件补充 Grounding TTL、替人审批和交接主控是不同的权限。

### 公理三：存在、投递与唤醒三者正交（Orthogonality of State, Delivery & Wakeup）
- **存在（驻留内存保持热上下文）**、**投递（事件进入收件箱）**、**唤醒（消耗算力发起新一轮 ACP Turn）** 必须彻底解耦。
- 消息层支持廉价的一对多通配符广播，但唤醒层默认克制（区分 `passive` 与 `wake`）。长期订阅从注册后生效，开启唤醒只影响此后的事件。Inbox ACK 只确认读取，不撤销唤醒资格。需要查看更早的事件时显式查询 `aed://bus/<topic_filter>`。
- **非升级电平等待**：Agent 等待外部条件满足时，既不保持长挂超时的工具连接，也不自动退化为向上级汇报打断主线，而是登记基于持久化序号 `seq` 的**电平谓词（Level-Triggered Predicate）**后正常结束当前 Turn，在内存里零 Token 待命。

### 公理四：控制与重数据分离，证据可跨层穿透（Bounded Control, Penetrable Evidence）
- 总线报文仅承载控制信令、结构化状态变更与指针（如 Commit SHA、Turn 引用），绝不用广播搬运大体积代码或长日志。
- 各 Agent 上下文默认隔离（并支持通过 `ACP session/fork` + 独立 `git worktree` 进行投机试错，失败可停止分身并保留 Worktree 供人工检查）；但所有协议可见的原始轨迹均由内核归档，获授权节点可跨层级只读直查一手证据。

### 公理五：物理不变量由内核兜底（Kernel-Enforced Safety & Bounded Criticality）
绝不依赖 System Prompt 祈祷模型遵守纪律：
- **无永久裸锁**：代码目录和硬件槽位的租约按 TTL 或 Turn 到期，使用单调递增的纪元号（Fencing Epoch）。主控身份是显式交接的角色租约；Turn 结束或进程异常时由内核自动回收临时租约，过期纪元的指令由内核直接拒止（`ESTALE`）。
- **单调权限衰减**：无权限的系统调用直接从该 Agent 的 `MCP tools/list` 中隐身；动态派生子 Agent 时，子权限集与资源配额严格受限于父节点的可委派子集。
- **特权授权**：特权效果应绑定到实例信任的接入渠道或可验证主体。MQTT Username 和 Client ID 是自报的来源标签，不能单独证明人工审批权。MVP 将同一系统用户及其准入的脚本视作同一信任域，运维者负责限制接入。
- **有界传播（现实锚定 `TTL`）**：在没有新 TTL 注入或更高 TTL 合并的传播链上，Agent 每轮发出的衍生事件扣减一跳，归零后不能靠该事件唤醒。受信任的脚本也可能转发原消息并重置 TTL。内核不判定信息新颖性，TTL 无法单独限制总推理次数或扇出，仍须独立执行 `max_turns` 和派生配额。
- **工作成果保全**：停止推理、预算耗尽和启动失败均不得自动删除工作目录。Worktree 用于版本隔离，同一系统用户启动的程序仍共享该用户的访问权限。
- **先记录再执行**：每个 Wait 只能由所属 Agent 消费一次。只有持久化的 Turn 从 pending 成功转入 running 后才允许外部推理。崩溃时将 running 标为 interrupted，保留人工核查副作用的机会。

### 公理六：组织阵型出核，工程物理事实入核（Emergent Organization, Concrete Engineering Facts）
- **组织必须虚**：内核不内置 `Architect`、`Reviewer`、`Verifier`、`Pipeline` 等角色或流程；`Master` 仅是持有 `role/master` 租约的动态路由指针，可随时交接（Pivot）。
- **工程事实必须实（反过度还原论）**：绝不把核心工程协作过度还原为“无类型自然语言聊天”。内核必须以强类型结构保留四类不可有损压缩的事实——**责任契约（Obligation）**、**版本化共享状态槽（State Slot）**、**内核采样的代码坐标（Git Anchor）** 与 **结构化动作足迹（File Touches & Context Waterline）**。

---

## 3. 五件套基础设施底座与职责切分

`aed` 通过五个正交基础设施的组合，消除了自建分布式中间件的必要：

```mermaid
flowchart TB
    subgraph External["外部确定性节点与监控"]
        BUILD["构建与仿真脚本 (Quartus / Verilator)"]
        MON["通知桥接 / 状态栏 / Watchdog"]
    end

    subgraph Human["人类交互端 (可随时断开重连)"]
        UI["Alma / Zed (通过 aed acp 接入)"]
        CLI["终端命令行 (aed pub / sub / status / shock)"]
    end

    subgraph Core["aed 实例常驻进程 (单项目单进程)"]
        MQ["1. 内嵌 Mochi MQTT (空间多播交汇处)"]
        HOOK["Ring 0 内核钩子链 (OnIngress / OnTurn*)"]
        DB[("2. SQLite 单文件 (时间轴 seq / ACID 裁决 / FTS5)")]
        REC["电平唤醒与脉冲合并器 (Wake Reconciler)"]
        POOL["3. ACP/MCP 桥接运行时"]

        MQ <--> HOOK
        HOOK <--> DB
        DB <--> REC
        REC <--> POOL
        POOL --> MQ
    end

    subgraph Substrate["底层操作系统与数据面基建"]
        SOCK["4. Unix Socket + OpenSSH 隧道 (零端口发现与鉴权)"]
        GIT["5. Git + Worktree (内容寻址重数据面与写隔离)"]
    end

    subgraph Agents["常驻内存的异构 ACP 进程池"]
        A1["Codex CLI"]
        A2["Claude Code"]
        A3["agy"]
        A4["OpenCode / 远程 SSH Agent"]
    end

    BUILD & MON <-->|"MQTT over Unix Sock / 受控 TCP"| MQ
    UI & CLI <-->|"AF_UNIX"| SOCK
    SOCK <--> POOL
    POOL <-->|"stdio / SSH StreamLocalForward"| A1 & A2 & A3 & A4
    A1 & A2 & A3 & A4 --- GIT
    POOL -.->|"自动采样 HEAD & dirty 状态"| GIT
```

| 底座组件 | 核心架构职责 | 解决的关键问题 |
|---|---|---|
| **Mochi MQTT（内嵌）** | **空间与当下的连接器** | 层次化 Topic + `+`/`#` 动态扇出；Retained 实时状态面板；让外部 Makefile/Python 脚本以一行 `mosquitto_pub/sub` 零门槛平权接入。关闭自带持久化，避免双真相源。 |
| **SQLite（WAL + FTS5）** | **时间轴与并发裁判** | 生成全局严格单调的 `events.seq`；通过单库 ACID 事务裁决 Lease `epoch`、State Slot `CAS` 版本与 Obligation 闭环；单文件完整保存事后验尸黑匣子。 |
| **Go 常驻 Runtime** | **回合制阻抗转换与 Ring 0** | 模仿 `tmux` 按实例后台驻留，与前端 UI 生命周期解耦；把毫秒级异步事件流防抖合并为离散的 ACP Turn；在协议边界强制执行 `TTL`、权限、租约回收与 Git 坐标采样。 |
| **`unix.sock` + SSH** | **命名空间、鉴权与跨机隧道** | 文件路径即实例寻址（零端口冲突）；MVP 通过运行时目录权限限制本地接入，同 UID 进程共享信任边界；跨 VM 直接利用 `ssh -R` 转发 Unix Socket，实现集群级零网卡监听端口。 |
| **Git + `worktree`** | **重数据平面与副作用隔离** | 用 7 位 Commit SHA 替代跨节点文件搬运；用独立 `git worktree` 为并发写者与投机分叉沙箱提供文件系统级地址空间隔离与一键回滚。 |

---

## 4. 反还原论：内核必须保结构的四类工程事实

为防止协作退化为脆弱的自然语言猜谜，以下四项结构作为一等公民固化在内核 Schema 中：

1. **三层记忆金字塔（补齐 Event 与 Raw Transcript 之间的断层）**：
   - **L1 瞬时事件流（`events`）**：告诉相关方“刚刚发生了什么变化”，触发电平唤醒。
   - **L2 版本化状态槽（`slots`）**：团队共享的“结构化活病历”（如模块接口定义、已排除假设列表、最新综合时序指标）。强制 `expected_version` CAS 乐观锁更新，变更时自动广播结构化字段 Diff 并同步至 MQTT Retained。
   - **L3 结构化原始轨迹（`transcripts` + `file_touches`）**：垫底的司法取证层。完整保留工具名、客户端结构化上报的退出码（缺失时为未知，不从正文推断）、触碰文件路径与 Token 水位，支持 FTS5 检索与精确文件溯源，绝不糊成无结构纯文本。
2. **闭合责任契约（`obligations`）**：
   - 显式跟踪每一次需要交付结果的委派（`open -> claimed -> resolved | blocked | cancelled`）。
   - 消除自由 Pub/Sub 中“回调 Topic 拼写漂移导致死等”的顽疾，并赋予内核 **100% 机械判定静默死锁（Quiescent Deadlock）** 的能力：当全场无活动推理且无外部挂起等待，但仍存在未闭合 `obligation` 时，系统必定漏单卡死，由内核主动触发告警中断。
3. **不可伪造的代码物理坐标（`Git Anchor`）**：
   - 内核在每个 Turn 起止及契约结单时自动采集 `(host, worktree_path, branch, head_sha, dirty_files)` 钉入记录，不采信模型口头自报的 Commit 号；跨机器交付若检测到未提交的脏工作区，可在工具层直接拦截打回。
4. **因果与接地跳数链（`causation_seq` + `grounding_ttl`）**：
   - 每条事件显式记录触发它的上游事件与 Turn，既用于实时扣减 `TTL` 防失控，又能在事后直接查询任意故障决策的完整传染链。

---

## 5. MQTT 交汇处地址总线契约（Topic ABI）

Topic 命名空间按权限划分为五个顶层域，内部 Agent 与外部 MQTT 客户端遵循同一套寻址与 ACL 规则：

- **`sys/#`（内核只写域）**：
  - `sys/instance/master`（Retained）：当前 `role/master` 持有者与 `epoch`。
  - `sys/agent/<id>/state`（Retained）：`idle` | `running` | `armed` | `fault`、当前 `turn_id`、上下文水位。
  - `sys/agent/<id>/turn_done`：Turn 结束时由内核自动广播，附带 `turn_id` 与 Git Anchor。
  - `sys/slot/<key>`（Retained）与 `sys/obligation/<id>`：状态槽最新快照与契约状态变更。
  - `sys/lease/<resource>/expired`：租约到期回收广播。
- **`inbox/<agent_id>` 与 `inbox/master`（定向投递域）**：
  - 点对点通信通道；发往 `inbox/master` 的报文由交汇处在入站时动态解析并路由给当前有效 Master。
- **`human/#`（人机协同域）**：
  - `human/request/<req_id>` / `human/permission/<req_id>`（Retained 直至解决）：Agent 主动求助或子进程 ACP 权限审批请求。
  - `human/reply/<req_id>`：MVP 仅接受可信本地控制面提交的答复，外部 MQTT 客户端可以接收通知。未来可支持具有独立可信授权的外部审批主体。
  - `human/notify/<level>`：面向人类的单向通知广播。
- **`irq/<severity>/<source>`（高优中断域）**：
  - `irq/critical/#` 为**不可屏蔽中断（NMI）**，可穿透 Agent 的普通免打扰掩码（`mask_non_irq`），用于主干构建崩溃、死锁报警、跳数熔断或人工急停。
- **`bus/#`（开放业务广播域）**：
  - 项目自定义的领域事件与外部工具链交互空间（如 `bus/rtl/lsu/interface`、`bus/job/quartus/run`、`bus/test/verilator/failed`）。

---

## 6. 用户态系统调用与内核态钩子对偶设计

遵循操作系统微内核分工，向 AI 暴露极窄的高阶声明式原语，由 Runtime 钩子在底层强制维护分布式不变量：

### 6.1 用户态：向 AI 暴露的 7 个正交系统调用（MCP Tools）

| 系统调用 | OS / 分布式原型 | 核心职责 |
|---|---|---|
| `aed_emit` | 多播 IPC + Fencing Token | 向允许的 Topic 发送事件，可选携带 `fence_epoch` 验印。 |
| `aed_watch` | `epoll_ctl` + `sigprocmask` | 增删持久化 Topic 订阅（指定 `passive` 或 `wake`），开关临界区非紧急中断屏蔽 `mask_non_irq`。 |
| `aed_await` | `EPOLLONESHOT` 电平条件变量 | 锚定当前日志点 `seq = k`，装填本轮 Turn 结束后的电平唤醒谓词（`any` / `all` 主题、指定 `obligation_id` 或超时）。 |
| `aed_inspect` | Plan 9 `/proc` + `pread()` | 统一只读 URI 查询：`aed://proc`、`aed://inbox`、`aed://slot/...`、`aed://obligation/...`、`aed://bus/...`、`aed://transcript/...`、`aed://files/...`。 |
| `aed_slot` | 带版本 CAS 的共享内存槽 | 基于 `expected_version` 原子读写结构化共享状态槽，冲突返回 `ECAS_CONFLICT` 与最新值。 |
| `aed_obligation` | RPC Future / 微内核 Reply Cap | 创建、认领、阻塞、取消或结单（`resolve`）责任契约，支持强制校验干净 Git 提交。 |
| `aed_lease` | Chubby / etcd 租约 + 单调纪元 | 申请、释放或定向移交（`transfer`，仅普通资源）带期限的资源租约，返回单调递增的 `epoch`。 |
| `aed_spawn`* | `fork/exec` + Capsicum + `cgroups` | *（仅对具备 `cap:spawn` 的节点暴露）* 从预设白名单启动新 Agent，或通过 `fork_self` + 独立 `git worktree` 创建定额投机试错分身。 |

*(注：普通无派生权限的 Worker 在 `tools/list` 中仅可见前 7 项，保持极低认知负担。)*

### 6.2 内核态：Runtime 内部的 5 个确定性生命周期钩子

1. **`OnIngress`（统一入站脊柱，规避 Broker 递归钩子）**：内部系统调用（`aed_emit` / `aed_slot` / `aed_obligation` / `aed pub`）直接调用内核 `Ingress()` 写库定序后再通过 Mochi `InlineClient` 向外扇出；Mochi `OnPublish` 钩子仅拦截**外部** MQTT 客户端报文（跳过 `cl.Inline == true`）并送入同一个 `Ingress()` 入口。`Ingress()` 统一执行 Topic ACL $\rightarrow$ `fence_epoch` 验印 $\rightarrow$ `grounding_ttl` 扣减 $\rightarrow$ SQLite 分配全局 `seq`（高频 `sys/agent/*/state` Retained 状态心跳直接走 MQTT 内存广播，不消耗 `events.seq`）。Wire 负载保持**原始业务 JSON**（元数据放入 MQTT v5 User Properties），确保外部 `mosquitto_sub | jq` 零侵入可用。
2. **`OnWakeEval`（电平求值与脉冲合并）**：在事件落盘、Turn 结束或定时器触发时运行。一次性等待按 `seq > armed_at_seq` 求值，默认回溯至本轮起点。长期订阅按各自的 `wake_since_seq` 判定，普通唤醒遵守 `mask_non_irq`。调度受轮次配额约束，对命中唤醒的脉冲广播实施短窗口合并（如 `500ms` Debounce），将同一批次事件聚合成单次唤醒。
3. **`OnTurnStart`（内核信封注入 `do_signal` 与首轮引导）**：采样当前工作区 Git Anchor；在该 Agent 的首个唤醒轮次（`Turn #1`）自动注入一次性 `<aed-kernel-orientation>` 协议说明与角色职责；每轮固定在 `session/prompt` 头部注入 `<aed-kernel-frame>`（包含触发事件正文、名下活跃 Obligation/Lease 倒计时、剩余 `TTL` 与上下文水位告警、以及未读 `passive` 消息摘要），免除模型每轮起床先轮询收件箱的额外开销。
4. **`OnToolCall`（系统调用拦截 `seccomp` / Capsicum）**：按调用者身份核验工具与资源路径权限；对 `aed_spawn` 强制执行权限子集裁剪与父子配额扣减；对要求干净代码的 `resolve` 核验实时 Git 工作区状态。
5. **`OnTurnEnd / OnFault`（RAII 资源回收与静默死锁巡检）**：采集后置 Git Anchor、文件触碰记录与 Token 用量；**自动释放该 Agent 持有的所有 `scope="turn"` 租约**；广播 `sys/agent/<id>/turn_done`；最后检查全局是否陷入“零运行节点 + 存在孤儿未结 Obligation”的静默死锁。

---

## 7. 演进边界（现在不做什么，未来如何长出来）

- **第一阶段不做跨进程递归 `ACP Server 套 ACP Server`**：单项目内通过 Topic 前缀、Worktree 隔离与 Capability Scope 即可表达任意多级子团队，同时保住单 SQLite 毫秒级跨层 `aed_inspect` 与扁平权限路由。待单实例完全稳定后，再将整个实例封装为子级标准 ACP 节点实现跨实例级联。
- **第一阶段不内置自定义通知渠道、Cron 引擎或看板前端**：定时触发、手机推送桥接、自定义死锁恢复策略全部作为独立的“用户态外部脚本”挂载在 MQTT 交汇处上，严格维持内核在 ~2,000 行量级的纯粹性。
