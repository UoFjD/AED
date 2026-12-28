# 主控交接与停摆 Worker 责任重派（人工运维手册）

若静态成员因轮数耗尽而停止，先看[已有实例如何调高上限](operator-guide.md#已有实例如何调高上限)。原成员可恢复时，无需仅因达到上限就取消责任或更换成员。

仅由操作者显式判断和选择，内核不会自动重试、重派或补发指令。先收集 Git 与轨迹证据，再决定让原会话恢复还是执行 `cancel` + `open`；不要重复触发已生效的副作用。

## 1. 现场与证据

崩溃恢复时，守护进程在同一事务中把遗留的 `running` 轮次标为 `interrupted`，每轮向所属 Agent 的 `turns_used` 补记一次。再次重启不会重复扣减。尚未开始的 `pending` 轮次不在本次补扣范围内。这里统计的是执行轮数，不能由此推断模型服务商收费。确认中断不会退回轮次，也不会重新执行。

- `aed status [config.toml]` 查看 Agent 状态、Worktree 分支、Lease 和未结 Obligation（配置是位置参数，无 `-c`）。`aed master [-c config.toml]` 查看主控；`aed master -c config.toml set <agent_id>` 强制切换 `role/master`（目标必须已注册，递增 `epoch`，写 Retained `sys/instance/master` `{holder,epoch}`；不停止旧轮、不迁移 wait 或订阅）。
- 交接前置：旧主控若仍保留 `inbox/master` 的 wake 订阅，会继续按主题匹配被唤醒；交接前让它结束当前轮，并由它自己调用 `aed_watch({"unsubscribe":["inbox/master"]})`（`subscribe` 子项需 `sub:<filter>`，`wake=true` 还需 `wake:<filter>`；`unsubscribe` 不查权限）。新主控不会自动获得摘要；用 `aed pub [-c config.toml] inbox/master '<文本或JSON>'` 发送交接说明（`inbox/master` 的 `effective_target` 动态指向当前 `role/master` 持有者，Wire 同时转发 `inbox/<holder>`）。`aed shock [-c config.toml] <agent_id> [message]` 只是人工向 `inbox/<id>` 发 `{"shock":...}` 唤醒。
- 停摆定位：`aed status` 中状态可能是 `stopped` 或 `fault`；`aed interrupted [-c config.toml] list` 列出 `turn=<id> agent=<id> trigger_seqs=...` 和人工重派提示（`aed pub inbox/<agent> '<fresh instructions>'`）。`aed interrupted [-c config.toml] ack <turn_id>` 只记录确认，不重放、不发事件；仅接受未确认的 `interrupted` 轮次，重复确认报 `[ESTALE]`。
- `aed_inspect` 入参：`uri`（必填）、`query`、`since_seq`、`limit`（默认 50，上限 200）、`ack`（仅 inbox，默认 `true`）；按 URI 校验 `inspect:<kind>`。常用 URI：`aed://proc`（`inspect:proc`，含 `worktree_path`、`git_branch`）；`aed://obligation/<id>`（`inspect:obligation`，含 `spec_json`、`require_clean_git`、`result_json`、`resolved_git`）；`aed://transcript/<agent>/turn/<turn_id>`（`inspect:transcript`，原始条目用 `?item_id=<id>&full=true`）；`aed://files/<path>`（`inspect:files`）；`aed://bus/<filter>`（需 `sub:<filter>`）。
- Git 证据：从 `aed://proc` 取 Worktree 路径后核对 `git -C <path> status --porcelain --ignored --untracked-files=all`、`git -C <path> rev-parse HEAD`、`git -C <path> branch --show-current`、`git worktree list --porcelain`。停止、到期或 `aed down` 都保留目录与分支 `aed/<agent>`；复用前核对真实路径位于 `.aed/worktrees/<id>`、Git 注册记录和分支一致，禁止强删或覆盖脏文件。旧分支提交不会自动进入新 Agent 的 Worktree，须在交接说明和 spec 中写明 SHA、未提交文件与清理边界。

## 2. 主控交接

1. 人工确认新主控具备所需能力（如 `inspect:*`、`obligation:*`、对应 `sub:`/`wake:`）；执行 `aed master -c config.toml set <new_master>`（`-c` 放在 `set` 前）。MCP `aed_lease` 对 `role/master` 的 acquire、release 和 transfer 均返回 `[EPERM]`。旧配置 `instance.allow_agent_master_transfer` 不再生效，依赖自主交接的部署须改由人类操作。普通资源仍支持 transfer。
2. 交接内容由人工整理并发送：未结或已取消的 Obligation ID、旧 Worker 的分支、提交、未提交文件和已执行的外部副作用（构建、测试、发布等）、旧主控的待办。不要把旧 wait 当作新主控的等待：旧主控的 `aed_await` 仍归旧 Agent；新主控须自行调用 `aed_await`（`timeout_sec` 必填且 1..86400；`any_topics`/`all_topics` 需对应 `sub:<filter>`；`obligations` 需全部进入 `resolved`/`blocked`/`cancelled`；新的 `aed_await` 会取消调用者先前的 armed wait）。

## 3. 用现有 cancel + open 重派停摆 Worker 的责任

1. 先判定不自动重试旧轮：检查旧 Turn 的原始轨迹、`aed://files/<path>`、旧 obligation 状态与 Git 现场；`aed interrupted ack <turn_id>` 只能在人工决定后确认，本身不会启动替代工作。若要唤醒仍可运行的原 Worker 续做，只能人工 `aed pub inbox/<agent> '<fresh instructions>'`；重派给其他 Worker 走下面步骤。
2. 取原责任：用 `aed_inspect` 读取 `aed://obligation/<old_id>` 的完整 `spec_json`、`title`、`require_clean_git`。新 `open` 必须原样保留原 `spec` 的目标、允许改动范围和验收条件；可补充交接说明（旧 SHA、已完成步骤、禁止重复的副作用）。
3. 取消旧责任：由旧 `issuer` 或当前 `role/master` 持有者调用 `aed_obligation({"action":"cancel","id":"<old_id>"})`；调用者须有 `obligation:cancel` 权限，无需 `result`。仅 `open`/`claimed` 可取消，终态返回 `[EINVAL]`；取消不检查 Git、不删除记录，状态转 `cancelled` 并向 `sys/obligation/<old_id>` 发事件（`effective_target=issuer`）。
4. 新建责任：调用 `aed_obligation({"action":"open","assignee":"<new_worker>","title":"...","spec":<原 spec>,"require_clean_git":true,"parent_id":"<old_id>"})`。`action` 必填，`open` 还必填 `assignee`、`title`；`id` 自动生成并在返回值中给出；`require_clean_git` 默认 `true`；`spec` 完整落库，但事件仅在不超过 4096 字节时内联，超限以 `spec_truncated` 和 `inspect_uri` 提示。调用者须有 `obligation:open`；新事件为 `sys/obligation/<new_id>`（`effective_target=新 assignee`；`ext:<group>` 另发 `bus/obligation/ext/<group>`）。新 Worker 可 `claim`（若跳过，`resolve` 也接受 `open`）后工作；`resolve` 仅 assignee 可调用且必须有 `result`，`require_clean_git=true` 时检查 Worktree 干净并采样 `resolved_git`（`host`/`cwd`/`branch`/`head_sha`/`dirty_count`，内部 `.aed` 路径不计），脏或未跟踪返回 `[EDIRTY_WORKTREE]`。
5. 等待与旧 ID：`cancel` 使 `<old_id>` 进入终态，因此等待该旧 ID 的 `aed_await(obligations=[...])` 中对应子句立即满足；若组合的所有子句均满足且调用者空闲，才触发唤醒。新责任有全新 ID，不会被旧等待自动跟踪；新主控或派单方应重新 `aed_await`，在 `obligations` 中填新 ID（同时等待其他未结责任则一并列出），不要把旧 ID 当作新工作的完成条件。
6. 防止重复副作用并验收：新 Worker 开工前先核对旧轨迹和文件/Git 证据，只补未完成部分；测试/构建可幂等重跑，但生成、写入、发布等外部动作须先确认未发生或已可安全重复。结束时核对新 `resolved_git` 的 `head_sha` 并人工验收（干净只证明 Git 状态，不证明测试通过）；旧 Worktree 保留，等待人工清理或复核后复用。

## 4. 具体示例

假设旧主控 `arch` 交接给 `lead`，Worker `lsu` 已停止（重启后查到 `turn=42` 为 `interrupted`），旧责任 `obl_old123` 的 `spec` 为 `{"module":"rtl/lsu","allowed":["rtl/lsu.sv"],"acceptance":"make test-lsu"}`，旧分支 `aed/lsu` 停于 `9c31a4b`。旧主控已结束当前轮并自行退订 `inbox/master`。

```bash
aed status aed.toml
aed interrupted -c aed.toml list              # 人工确认 turn=42、agent=lsu
aed interrupted -c aed.toml ack 42             # 只确认，不重派
aed master -c aed.toml                         # 查看当前 master
aed master -c aed.toml set lead                # 人工切主，递增 epoch
aed pub -c aed.toml inbox/master '{"handoff":"arch->lead","old":"obl_old123","branch":"aed/lsu@9c31a4b"}'
```

新主控 `lead` 具备 `obligation:*`（及 `inspect:*`）且已是 `role/master` 持有者，依次调用 MCP：

```json
{"action":"cancel","id":"obl_old123"}
{"action":"open","assignee":"lsu2","title":"Fix LSU store-to-load forwarding","spec":{"module":"rtl/lsu","allowed":["rtl/lsu.sv"],"acceptance":"make test-lsu"},"require_clean_git":true,"parent_id":"obl_old123"}
{"timeout_sec":600,"obligations":["obl_<返回的新ID>"]}
```

前两行分别是 `aed_obligation` 的 arguments；第三行是 `aed_await` 的 arguments。`lsu2` 的新 Worktree 不包含 `aed/lsu@9c31a4b` 的提交或未提交文件；spec 中应明确先核对旧证据、从该 SHA 恢复还是仅补齐剩余步骤，并由 `lsu2` 自己提交、用 `resolve` 留下新的干净 `resolved_git`。旧记录与旧 Worktree 不自动删除，旧等待不自动迁移。
