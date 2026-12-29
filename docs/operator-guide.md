# 本地项目的 AED 监督指南

顶层 Codex 与用户直接沟通，负责目标、权限判断、验收、集成和进度汇报。AED 中的 MA 负责派单和汇合，Worker 在独立工作树交付。即使守护进程停止，监督者仍可直接查看 Git、数据库和本地反馈。

## 启动一个项目会话

在项目根目录打开本地 Codex，把下面这段发给它，将 <AED_HOME> 替换为 AED 仓库的绝对路径，并填写最后一行。不要把顶层指令塞进 Worker 的 instructions。

```text
Read and follow <AED_HOME>/docs/prompts/project-supervisor.md.
Use this repository as the project. Keep a stable, unique project slug.
Project goal: <describe the deliverable and acceptance criteria>
```

[项目监督者](prompts/project-supervisor.md)管理一项工程。[AED 维护者](prompts/aed-maintainer.md)在 AED 仓库处理反馈。两者通过文件异步通信。每个项目运行自己的实例，按 workspace 的绝对路径区分。两个配置指向同一目录会共享数据库和运行路径。实例名无法隔离它们。

## 首次准备

以下命令在目标项目根目录的 Bash 中执行。示例适用于已授权给 OpenCode 使用的本地 Git 仓库。先核对仓库、工作树、当前实例、模型访问权限和用户的项目规则。未经授权的项目不要向模型发送内容。

```bash
AED_HOME="${AED_HOME:-$HOME/AED}"  # 若检出在其他目录，请改为实际路径
AED="$AED_HOME/bin/aed"
WS=$(git rev-parse --show-toplevel)
CFG="$WS/aed.toml"
git -C "$WS" status -sb
git -C "$WS" rev-parse --verify HEAD
git -C "$WS" worktree list
command -v opencode
go version -m "$AED" | grep 'vcs\.'
```

- 本机使用独立二进制，避免 PATH 上的旧版本。新检出若缺少它，在 AED 仓库执行 `mkdir -p bin && CGO_ENABLED=0 go build -trimpath -mod=readonly -o bin/aed ./cmd/aed`。记录启动时的实际二进制版本，后来替换的文件不能证明已运行进程的版本。
- 已有配置先读取。若 workspace 不等于仓库根，按配置文件所在目录解析并调整 WS。不要在同一工作区启动第二套实例。项目根目录应忽略 `.aed/`，也可用该仓库的 Git 本地 exclude 文件，避免状态、凭据和工作树进入提交。
- 仅对新实例使用[两节点模板](../examples/aed.dogfood.toml)。示例要求 OpenCode 已有 DeepSeek 模型权限。先确认目标目录和其他现有配置。模板的并发上限为 2，主控 128、Worker 64 是持续开发示例，首次启动前按下节估算并修改各自的 `max_turns`。实例累计上限默认未开启。首次启动会创建持久状态和分支 `aed/worker`。
- `delegate` 只处理上游实际发出的审批请求。OpenCode 可能自行执行命令。独立工作树隔离文件变更，不隔离同 UID 权限。核对实际请求后才用 `approve`。详见[设计决策](design-decisions.md)。

### 先按项目规划轮数

`max_turns` 是 **每个 Agent 可改的累计 Turn 上限**，与模型账户余额无关。旧模板 16/8 仅适合短试用，现有配置不会随模板更新。新项目在已授权范围内按计划批次设值。已有项目保留用户设定，额度即将不足时主动给出具体调整建议，别等两个节点都停止才告知用户。

- 实测一次普通交付消耗 MA 两轮（派单、验收）和 Worker 一轮。修正一次通常又是一批。静态双节点在这个节奏下还能完成约 `min(MA 剩余轮数 // 2, Worker 剩余轮数)` 批，额外唤醒会消耗余量。还要检查实例累计上限。至少给收尾留一轮 MA，最好在只剩一批时就报告。
- 修改现有 `[agents.arch]` 和 `[agents.worker]` 各自的 `max_turns`。下表按全新、无派生节点、每批 2:1 估算。任选适合的数值，表中均为示例。

| 计划 | arch | worker | 约可交付批次 |
|---|---:|---:|---:|
| 短试用 | 16 | 8 | 8 |
| 持续开发 | 128 | 64 | 64 |
| 预计 128 批 | 256 | 128 | 128 |

- **改成 128 表示累计上限 128，并非追加 128。** 已用 16 和 8 时，两者均设为 128 后分别剩 112 和 120，按上述比例约能再交付 56 批。若要在该状态下再做 64 批，至少需要 144 和 72。存在动态子节点时还需计入派生消耗，以启动后的实际剩余值为准。
- 省略 `max_turns` 或设为 0 会按 200 处理。只有实例级 `max_total_turns` 和 `max_concurrent_turns` 的 0 表示不额外限制。前者跨重启累计，后者只限制同时运行数量。单项责任的 spec 不会自动建立新的计数器。

### 启动与调整

```bash
# 仅在确认新建时复制，不覆盖原配置。也可以将配置放在仓库外并改用绝对 workspace。
cp -n "$AED_HOME/examples/aed.dogfood.toml" "$CFG"
# 现在编辑 CFG 中两个 max_turns，确认路径、模型和预算再启动。
# 若本地配置不入库，可在该仓库的 .git/info/exclude 里注明 /aed.toml 和 /.aed/
"$AED" status --verbose "$CFG"
# 仅在该项目需要启动且已确认停止时执行
"$AED" up "$CFG"
"$AED" status --verbose "$CFG"
```

启动后确认 master、Agent 状态、模型请求和选型、配额、订阅、工作树及未结责任。若 Agent 为 fault，先看 failure_stage 和受限 stderr。selection=accepted 不证明实际推理模型。不要自动放宽权限或重启其他项目。

### 已有实例如何调高上限

静态成员达到上限时显示 `idle (max_turns)`。进程、会话和已装填的 Wait 都保留。普通事件可继续入库。主控没有剩余轮次时，新的前端请求会收到明确错误。不要靠 `shock`、`resume` 或重复发布来续额。

1. 用 `"$AED" status --verbose "$CFG"` 核对节点使用量、实例上限、现有责任、审批与分支。确认有权调节上限，说明恢复后可能立即执行积压工作。没有授权时先提出具体建议。
2. 使用启动时的配置路径，只修改目标静态节点的 `max_turns`。例如原来已用 16 和 8 轮，想再做约 64 批，将 arch 和 worker 分别设为 144 和 72。不要把数字填成新增轮数。
3. 对支持在线调整的实例执行以下命令，无需停机。核对实际应用结果、剩余轮数和旧责任，避免重复派单。

```bash
"$AED" up "$CFG" && "$AED" status --verbose "$CFG"
```

重复执行不会重复增加预算。降低上限不取消当前轮次，下次派发受新值约束。动态子节点已分配的轮数不会自动返还。其他有效配置（如模型、权限、成员、实例总量和并发）发生变化时，不会部分应用。改变 workspace 会指向另一个实例，请先检查工作区。在线调节不解除 flatline，也不修复故障进程。

**旧版本首次迁移。** `1bdb022` 及以前的 daemon 没有在线调整入口。只替换 CLI 无法升级已运行的进程。在获准停机且无活跃任务的安全边界，记录配置、Git、关键责任、审批、Wait、会话 ID 和主控 epoch。若旧 daemon 仍运行，用旧 CLI 停止它。旧版可能先关闭控制端口，等锁失败时排查旧进程，不能删锁强启。

```bash
"$OLD_AED" down "$CFG" && flock -w 10 "$WS/.aed/lock" true
# 确认已停止，再用新二进制启动原实例。可在此之前调整获准的上限。
"$AED" up "$CFG" && "$AED" status --verbose "$CFG"
```

完整重启保留累计计数，适配器会尝试恢复原会话，也可能重建。旧版已取消的 Wait 不会凭空恢复。核对状态后再派新任务。

## 派单、监督与验收

模板每次接收一个任务。先在一次性空仓库试跑下例。真实项目改用明确的英文目标、允许路径和可执行验收条件。先记下 status 的最高 seq，再发送。批次标识用于人工关联，内核不据此去重。

```bash
"$AED" pub -c "$CFG" inbox/master '{"batch":"demo-001","goal":"Create proof.txt with exactly one line reading AED_READY and a trailing newline. Commit locally.","scope":["proof.txt"],"acceptance":"printf \"AED_READY\\n\" | cmp - proof.txt"}'
# 将 0 换成派单前记录的序号。此命令持续监听，单独运行，Ctrl-C 只停止客户端。
"$AED" sub -c "$CFG" --since-seq 0 'bus/review/#'
```

1. 核对入站事件、MA Turn、`sys/obligation/<id>` 和对应 Wait。未生成责任时先判断 MA 是否还在运行。已经部分派单时仅补缺项。不要因为终端观察超时就重派。
2. Worker 提交并 resolve 或 block。MA 发出 `bus/review/check`。它是模板约定的验收请求。用责任状态、Git Anchor、提交和独立测试验证。等待屏障按责任终态释放，主控可能早于 Worker 的 turn_done 醒来。此时可以复验固定 SHA，需要操作同一工作树时先核对进程状态。无回报时优先检查责任和轨迹。
3. 对照开始 SHA 与交付 SHA。示例可执行 `git -C "$WS" diff --stat HEAD aed/worker` 和 `git -C "$WS" show aed/worker:proof.txt`。真实验收固定完整 SHA，核对 Worker 工作区和基线差异，在[干净副本复验](operations.md)。只按项目授权集成，避免覆盖并行修改。
4. 下一批前检查 Worker 原分支是否已包含需要的变更。复用工作树不会自动同步主分支。失败时提供反例，仅返工相关任务。MA 通过一次 `aed_await` 对多个 ID 汇合的方法见[自举分工](dogfooding.md)。
5. 里程碑和阻塞时向人汇报。长任务活跃期间约每 15 分钟简报一次，包含项目、批次、进展、证据、人工干预、下一步。无人运行的项目会话不会自行定时发消息。

### Worker 已提交但责任未结清

只监听 `bus/review/#` 收不到停摆告警。可另开终端运行 `"$AED" sub -c "$CFG" --since-seq 0 'irq/critical/#'`，将 0 换成派单前的序号。收到 `quiescent_deadlock` 时先核对 `orphan_obligations` 的当前状态。仍有有效等待时，告警本身可能不会唤醒主控。

若 Worker 已空闲，核实原 Assignee、Wait、未提交变更及外部副作用，独立验收固定 SHA。提交或正常结束一轮都不能证明履约。确认仅漏结单且原责任仍未结清后，向 `inbox/<原 Assignee>` 发一次定向消息，附原 ID、SHA 和验收结果。此操作可能消耗一轮额度。

> Settle only obligation <ID> for commit <SHA>. Independent verification: <results>. Recheck ownership and state. If already terminal, take no action. If still assigned to you and verified complete, resolve that ID only. Otherwise report the blocker. Do not edit files, rerun jobs, or create obligations.

核对原 ID 的终态和原 Wait 的推进情况。若证据不全或仍有操作在途，先查明情况，不凭告警重派。

## 观测顺序

`status --verbose` 的 `context_tokens_est` 是最近一次结算的 Turn 所报告的输入与输出 Token 之和。缓存读取另列，不额外相加。运行中可能仍显示上一轮的数值。它不能表示实时上下文占用、剩余窗口或费用。缺少用量报告时，零值也不能证明窗口为空。安排长任务时按文件范围分批，优先使用客户端明确提供的上下文用量和上限。

```bash
"$AED" status --verbose "$CFG"
python3 "$AED_HOME/scripts/observe.py" "$WS"
python3 "$AED_HOME/scripts/observe.py" "$WS" --turn 2
python3 "$AED_HOME/scripts/observe.py" "$WS" --summary
"$AED" interrupted -c "$CFG" list
```

脚本用 Python 3.9+ 和 SQLite 只读打开当前工作区。第一条脚本命令仅返回最近的 12 轮、12 项责任和 20 条事件。第二条按实际 Turn ID 展开工具分组、退出码、证据 ID 和发出事件。第三条运行[轨迹 SQL](trajectory.sql)，覆盖整个实例，建议在里程碑使用。时间为 Unix 毫秒。默认不输出正文、参数、原始事件载荷或凭据，部分客户端把完整 Shell 命令写进工具名，脚本只用轮内编号 tool_group 表示相同标题，不能跨轮比较。主题名和标识仍可能敏感。停机后仍可从数据库查询。

新记录的 `exit_code` 只取客户端结构化数值。脚本中的 `null` 或 Inspect 中缺失该字段表示未知，不能按成功计。旧记录可能包含文本推断值，不回填。仅有文本提示时，先在对应 Turn 搜索 `exited`，未命中可按 item ID 读取 `?item_id=<id>&full=true` 查看原始输出。验收提交仍须独立运行检查并记录实际退出码。

| 现象 | 优先核查 | 判断边界 |
|---|---|---|
| 没有唤醒 | topic、effective_target、TTL、Mask、Wake 起点、Wait 和可用轮次 | Inbox ACK 不撤销 Wake。仅有游标差距不能推断丢失 |
| MA 未派单 | inbox 事件对应的触发序号、工具次数、实际责任行 | 只有 end_turn 不能证明已交付 |
| 结单后停滞 | updated_seq 的事件时间至 MA 下一轮 started_at、组合等待和期限 | 先确认其他责任是否已全部进入终态 |
| 重复调用或输出过大 | 同轮重复 tool_group、exit_code、text_bytes 和具体 item ID | 非零退出也可能来自预期的失败测试 |
| 异常开销 | 直接子轮次、输入、缓存、输出、剩余预算 | 缓存与输入口径各异，不直接相加计费 |
| 需要人工介入 | 记录审批、补派、切主、确认中断和原因 | 人工救援不一定都能从事件反推 |

需要具体证据时，按已授权的 Agent 能力使用 `aed_inspect`，例如 `aed://obligation/<id>`、`aed://transcript/worker/turn/2`。确认 item ID 后再追加 `?item_id=8&full=true`。读取 Inbox 用 `ack=false` 避免移动消费游标。顶层 Codex 不必接入 Agent 的 MCP 身份。仅在必要时按 ID 本地只读查询原始证据。审批、日志和回放均避免转发原文。中断处理和交接见[恢复手册](recovery.md)。

### 主控已启动，但迟迟没有派单

先记下原始事件 seq、Agent 和 Turn ID，用同一组标识复查。运行中的轮次可在 `aed status --verbose` 查看 `liveness`。需要 CLI 和 daemon 均包含 `1911fad`，只更换 CLI 无法读取旧进程尚未记录的时间。不要为获取诊断中断现有任务。

| 字段 | 含义 |
|---|---|
| `turn_elapsed_ms` | 从数据库记录的轮次起点至本次查询的毫秒数 |
| `prompt_elapsed_ms` | 本次 ACP 调用已经过的毫秒数，包括等待上游和工具执行的时间 |
| `last_update_age_ms` | 距本轮最近一次收到 ACP session/update 的毫秒数，包括尚未写入轨迹的片段。none 表示这次调用还未收到更新 |
| `no matching active prompt` | 该运行轮次没有对应的在途调用记录，可能处于准备、收尾、快照切换或旧版 daemon。不能据此断定故障 |

这些时间只反映 AED 能看到的边界，不能证明上游是否正在重试。

以下时间是监督者的检查节奏，不是超时或重试条件。

1. 收到请求后，先确认主控 Turn 的 trigger_seqs 包含该事件。没有对应 Turn 时检查路由、Wait、Mask 和预算。已有 running Turn 则不要重复发布。模板里的 1500 秒只在 MA 调用 `aed_await` 后生效，不能限制首次派单耗时。
2. 若约一分钟仍无派单，查看 `status --verbose` 的 Pending Permissions 和该节点的运行信息。审批请求需单独核对。记录最近一次更新只表明适配器发送过消息，不能证明模型正在推理。看不到更新也无法区分排队、重试、网络延迟和模型首包耗时。
3. 仍无变化时可在约五分钟再采样一次，期间继续独立准备验收。用 `observe.py "$WS" --turn <id>` 检查工具与发出事件，`recorded_after_ms` 是轨迹条目写入距 Turn 起点的时间。内核帧来自 AED，文本和思考片段可能缓冲，不能从第一条落库时间反推首个 ACP 更新。
4. 超过项目可接受的等待时间时，汇报两次观察和影响，先核对实际责任、工作树与副作用。若决定取消，确认主控仍在目标轮次，检查其终态后再判断是否补派。仅补缺失的工作。没有可用的重试证据时不要推断供应商故障。

## 提交反馈和查收回复

仅报告能影响真实交付的具体问题。先查已有决策和同项目回复，区分项目失败、模型误用、适配器限制和 AED 缺陷。阻塞时尽早报告，同时尝试不重复副作用的绕行。不要为收集反馈额外唤醒 Worker。

```bash
PROJECT=project-a  # 每个仓库固定一个不同的简短标识，仅用字母、数字、短横线和下划线
BOX="$AED_HOME/work/feedback/$PROJECT"
install -d -m 700 "$BOX"
DRAFT=$(mktemp "$BOX/$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX.draft")
ID=$(basename "$DRAFT" .draft)
cp "$AED_HOME/docs/templates/feedback.md" "$DRAFT"
# 用编辑器填完 .draft，再在同一目录发布
mv -n "$BOX/$ID.draft" "$BOX/$ID.md"
# 下次里程碑查看同名回复
test ! -f "$BOX/$ID.response.md" || cat "$BOX/$ID.response.md"
```

顶层项目 Codex 只创建自己的新报告。反馈中只留必要的本机证据定位信息。原报告保持不变，补充材料用新 ID 引用旧 ID。无共享目录写权限时保留本地草稿并报告路径，不扩大访问范围。

本机已配置当前 AED 会话每小时检查一次。其他机器克隆本仓库不会自动继承定时任务。手动审查可以在 AED 会话发送 `Read docs/prompts/aed-maintainer.md and review pending local reports now.`

AED 维护者按[维护指令](prompts/aed-maintainer.md)扫描，每份报告对应一份[回复](templates/response.md)。选一个 Status 和一个 Disposition。未回复或 in_progress 需要继续跟踪，needs_evidence 等待新证据，deferred 等待决策，resolved 表示已给出可验证结论。已修复时在项目下一次安全升级后复测。若结论不成立，附反例另起报告。示例文件名为 `project-a/20261228T040000Z-abc123.md` 与 `project-a/20261228T040000Z-abc123.response.md`。

共享目录是同机、同信任域的异步邮箱，未纳入 Git。它不授予项目访问权，也不触发 AED Wake。定时审查依赖本机 Codex 调度，会话里也可随时要求立即检查。没有回报期限保证。

### 跨会话通知失败时

原生 Codex 消息只用于加速沟通。先提交报告，再按需发送含项目名和报告 ID 的短通知。发送成功也要以对应回复确认处理结论。接收方可能正处于活跃 Turn，避免重复提醒。

若 `send_message_to_thread` 返回传输错误，投递状态未知。可用 `read_thread` 做一次只读检查。若也失败，沿用原报告 ID 等待文件回复，继续项目工作。不要循环重发、手工改写本机端口或重启 AED。没有文件的临时咨询若需要跟进，补写一份报告即可。向用户报告阻塞时注明失败的工具、时间和报告路径。
