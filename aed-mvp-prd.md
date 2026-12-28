# `aed` v0.1 MVP 产品需求与实现规格书（PRD）

## 1. MVP 目标与范围界定

### 1.1 MVP 核心目标
以 **~2,000–2,500 行纯 Go 代码（无 CGO、单静态二进制）** 交付 `aed` v0.1，达成以下北极星验收场景（Self-Hosting Target）：
> 在一台 Linux 开发机（可含一台 SSH 可达的远程编译/仿真机）上，通过一份 `aed.toml` 同时拉起至少两种异构官方 CLI（如 Codex CLI、Claude Code、`agy`、OpenCode 中的任意组合），接入一个外部构建/测试脚本（通过标准 `mosquitto_pub/sub`），支持通过 Alma / Zed（`aed acp`）或命令行下达任务，无人工搬运地完成 **“主控拆解派单（Obligation） $\rightarrow$ 独立 Worktree 编码 $\rightarrow$ 外部脚本异步测试脉冲报错合并唤醒 $\rightarrow$ 跨 Agent 原始轨迹审查（`aed_inspect`） $\rightarrow$ 长耗时外部任务期间全员零 Token 待命 $\rightarrow$ 完结通知人类”** 的完整闭环。

### 1.2 非目标（Non-Goals for v0.1）
- **不做 Web / 桌面 GUI**：人类交互 UI 完全复用外部 ACP 客户端（Alma / Zed）与 `aed` CLI + `mosquitto_sub`。
- **不做闲置进程销毁与冷启动自动迁移**：实例运行期间，已启动的 ACP 子进程保持常驻内存待命（`Idle`）；仅在子进程意外崩溃或整个 `aed` 实例重启时调用 ACP `session/load` 或 `session/resume`。
- **不做跨 `aed` 实例的进程级递归嵌套与 MQTT 跨实例桥接**：v0.1 一个项目对应一个 `aed` 实例进程。
- **不做跨主机自动 Git 分支同步引擎**：v0.1 优先保证**同机多 Worktree（或共享网络文件系统）**开箱即用；跨主机 SSH Agent 在 v0.1 仅提供**控制面（ACP stdio + `aed mcp-stdio` Unix Socket 转发）**支持，代码树同步由项目构建脚本或外部 Git Hook 负责，`aed` 内核仅负责采样与校验 Commit SHA 是否存在/干净。

### 1.3 反目标（Anti-Goals：即使容易写也禁止加入）
- 禁止在 `aed` 内直接引入任何 LLM 厂商 SDK 或拼接聊天补全 HTTP 请求。
- 禁止使用 PTY / `expect` / 屏幕刮取控制任何 Agent。
- 禁止允许 LLM 在 `aed_spawn` 中传入未在 `aed.toml` 注册的任意二进制路径或裸 Shell 命令。
- 禁止提供无过期时间的永久互斥锁。

---

## 2. 技术栈与运行形态

| 组件 | 明确选型与约束 |
|---|---|
| 语言与构建 | Go 1.27.5+（与 `go.mod` 一致），`CGO_ENABLED=0` 单文件编译 `cmd/aed` |
| 嵌入式数据库 | `modernc.org/sqlite`，开启 `PRAGMA journal_mode=WAL;`、`PRAGMA synchronous=NORMAL;`、`PRAGMA foreign_keys=ON;`、启用 `FTS5`；**所有写操作经过单一序列化 Writer 连接（`MaxOpenConns(1)` for writer，独立只读连接池供 `aed_inspect` 并发读）** |
| 嵌入式 MQTT | `github.com/mochi-mqtt/server/v2`，启用 `InlineClient: true`，禁用 Mochi 内置持久化 Store，挂载自定义 `AuthHook` 与 `SpineHook` |
| ACP / MCP 协议 | 标准 JSON-RPC 2.0 over stdio（及面向不支持 `MCP-over-ACP` 节点的 `aed mcp-stdio` Unix Socket 桥接） |
| 配置文件 | TOML（`github.com/BurntSushi/toml`） |
| 运行时路径布局 | 项目状态目录：`<project>/.aed/`（存放 `state.db`、`lock`、`worktrees/`、`mqtt.token`）<br>Socket 物理路径：`$XDG_RUNTIME_DIR/aed/<sha256(abs_project_path)[:16]>/` 下放置 `run.sock` 与 `mqtt.sock`（规避 Linux `sun_path` 108 字节长度限制），并在 `<project>/.aed/` 下创建指向该目录的符号链接 `run -> ...` |

### 2.1 单实例文件锁与守护模型
- 实例通过持有 `<project>/.aed/lock` 的 `flock(LOCK_EX | LOCK_NB)` 确立唯一存活权。
- 执行 `aed up` 或首次执行 `aed acp` 时，若检测不到存活锁，则自动后台化（`setsid`）启动常驻守护进程，初始化 SQLite、Mochi MQTT 与预设常驻（`autostart = true`）的 ACP 子进程。**`autostart = true` 仅完成子进程拉起、`initialize` 与 `session/new` 握手并停靠在 `Idle` 状态（0 Token 消耗），绝不自发执行首轮推理，直至首个唤醒事件到达。**
- 前端 `aed acp` 断开时，后台实例及所有 ACP 子进程**保持存活**；唯有显式执行 `aed down` 时才优雅关闭所有 ACP Session 并退出。

### 2.2 MQTT 接入鉴权与外部身份映射
- **Unix Socket（`mqtt.sock`）**：依赖外层运行时目录 `0700` VFS 权限，**免密直连**（保障本机一行 `mosquitto_pub --unix ...` 零配置可用）。来源标签映射为 `ext:<mqtt_username || mqtt_client_id || "local">`。
- **TCP 监听（`tcp_listen` 非空时）**：强制校验 MQTT `Password == .aed/mqtt.token`（常量时间比较），通过后沿用 Unix Socket 的来源标签规则。共享 Token 只证明持有接入凭据。
- **信任边界**：单用户可信 VM 中，能访问本地管理 Socket 的同 UID 程序属于同一信任域。Username 和 Client ID 均由客户端声明，标签匹配仅适合给可信脚本分类，不能单独用来授予审批权或防止其他准入客户端重置 TTL。
- **外部客户端默认 ACL**：只允许向 `bus/#`、`inbox/#`、`irq/#` 发布。可以订阅 `#`，不能通过 MQTT 发布审批答复。
- **单向入站脊柱（防 Mochi Hook 递归与双写）**：所有内部生产者（MCP 工具、`aed pub`、`aed acp`、内核事件）统一先调用 Go `hub.Ingress()` 完成校验与 SQLite `INSERT` 拿 `seq`，再调 Mochi `InlineClient` 向外广播（Wire 报文保持**原始 `payload_json`**，元数据写入 MQTT v5 User Properties，不包裹私有外层 JSON）；Mochi `OnPublish` 钩子遇到 `cl.Inline == true` 直接放行，仅拦截外部客户端报文送入 `hub.Ingress()`。高频状态心跳 `sys/agent/<id>/state` 仅发 MQTT Retained 报文，不写入 `events` 表、不消耗 `seq`。

---

## 3. 配置文件规范（`aed.toml`）

```toml
[instance]
name = "ffff-cpu"
workspace = "."                  # Git 仓库根目录（相对于配置文件）
initial_master = "arch"          # 初始授予 role/master 租约的 agent id
max_grounding_ttl = 8            # 人类/外部现实事件赋予的初始唤醒 TTL
max_concurrent_turns = 0         # 实例同时运行的 Turn 上限，0 不额外限制
max_total_turns = 0              # 该数据库累计 Turn 上限，0 不额外限制
wake_debounce_ms = 500           # 脉冲广播合并静默窗口
default_lease_ttl_sec = 900      # 跨 Turn 租约最大默认秒数

[mqtt]
unix_socket = true               # 默认开启 $XDG_RUNTIME_DIR/.../mqtt.sock
tcp_listen = ""                  # 默认为空（不监听网卡）；如需跨机直连可设 "127.0.0.1:18830"
grounding_principals = ["ext:*"] # 省略时默认匹配全部准入外部来源。显式 [] 禁用外部 TTL 补充

# 允许动态 spawn 或静态引用的 Harness 白名单预设
[presets.codex]
command = "codex-acp"
args = []

[presets.claude]
command = "claude-agent-acp"
args = []

[presets.agy]
command = "agy"
args = ["acp"]

[presets.opencode]
command = "opencode"
args = ["acp"]

# 静态定义的初始团队成员
[agents.arch]
preset = "claude"
autostart = true
worktree = "shared"              # "shared" | "isolated" (.aed/worktrees/<id>)
permission_mode = "delegate"     # "auto_worktree" | "delegate" | "deny"
max_turns = 200                  # 该 Agent 的累计轮数上限，省略或非正数取 200，跨重启保留已用量
instructions = "You are the initial Master coordinator for FFFF CPU. Decompose work via aed_obligation and sleep via aed_await."
# 可选远程执行字段（用于 M4 远程 SSH Agent，默认省略表示本地执行）：
# host = "ssh://user@fpga-vm"
# remote_workspace = "/work/ffff"
# remote_aed_bin = "aed"         # 远程机器 PATH 中预装的同版本 aed 静态二进制
# ssh_args = ["-p", "22"]
capabilities = [
  "emit:inbox/#", "emit:bus/#", "emit:human/#",
  "sub:#", "wake:#",
  "slot:read:#", "slot:write:#",
  "obligation:*", "lease:*", "inspect:*",
  "spawn:max_children=4"
]
subscriptions = [
  { filter = "inbox/master", wake = true },
  { filter = "inbox/arch", wake = true },
  { filter = "irq/critical/#", wake = true },
  { filter = "bus/#", wake = false }
]

[agents.lsu]
preset = "codex"
autostart = true
worktree = "isolated"            # 自动创建 git worktree .aed/worktrees/lsu (分支 aed/lsu)
permission_mode = "auto_worktree"
max_turns = 100
capabilities = [
  "emit:inbox/#", "emit:bus/rtl/#", "emit:bus/job/#", "emit:human/request/#",
  "sub:inbox/lsu", "sub:bus/#", "sub:irq/#",
  "wake:inbox/lsu", "wake:bus/test/#", "wake:irq/critical/#",
  "slot:read:#", "slot:write:rtl/lsu/#",
  "obligation:claim", "obligation:resolve", "obligation:block",
  "lease:lock/rtl/#", "inspect:*",
  "spawn:fork_only,max_children=2"
]
subscriptions = [
  { filter = "inbox/lsu", wake = true },
  { filter = "irq/critical/#", wake = true },
  { filter = "bus/rtl/+/interface", wake = false }
]
```

---

## 4. 数据库 Schema 规范（SQLite DDL）

所有表在实例首次启动时自动迁移创建：

```sql
-- 1. 实例元数据
CREATE TABLE instance_meta (
    key         TEXT PRIMARY KEY,
    value_json  TEXT NOT NULL
);

-- 2. Agent 注册与运行态
CREATE TABLE agents (
    id                  TEXT PRIMARY KEY,
    parent_id           TEXT REFERENCES agents(id),
    preset              TEXT NOT NULL,          -- 预设名，或 "fork:<source_agent_id>"
    host                TEXT NOT NULL DEFAULT 'local', -- 'local' 或 'ssh://user@host'
    worktree_mode       TEXT NOT NULL,          -- 'shared' | 'isolated'
    worktree_path       TEXT NOT NULL,
    git_branch          TEXT,
    acp_session_id      TEXT,
    state               TEXT NOT NULL,          -- 'idle' | 'running' | 'fault' | 'stopped'
    mask_non_irq        INTEGER NOT NULL DEFAULT 0,
    capabilities_json   TEXT NOT NULL,
    turns_used          INTEGER NOT NULL DEFAULT 0,
    max_turns           INTEGER NOT NULL DEFAULT 200,
    expires_at          INTEGER,                -- Unix ms，用于临时投机分身超时回收
    last_inbox_ack_seq  INTEGER NOT NULL DEFAULT 0,
    last_wake_eval_seq  INTEGER NOT NULL DEFAULT 0,
    context_tokens_est  INTEGER NOT NULL DEFAULT 0,
    created_at          INTEGER NOT NULL
);

-- 3. 全局事件脊柱（唯一单调时钟 seq）
CREATE TABLE events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    topic               TEXT NOT NULL,
    effective_target    TEXT,                   -- 如 inbox/master 解析后的实际 agent_id
    sender              TEXT NOT NULL,          -- 'agent:<id>' | 'human:<client>' | 'ext:<id>' | 'sys:kernel'
    causation_turn_id   INTEGER,
    causation_seq       INTEGER,
    grounding_ttl       INTEGER NOT NULL,
    fence_epoch         INTEGER,
    reply_to            TEXT,
    git_anchor_json     TEXT,                   -- {host, cwd, branch, head_sha, dirty_count}
    payload_json        TEXT NOT NULL,
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_events_topic_seq ON events(topic, seq);

-- 4. 持久化订阅表
CREATE TABLE subscriptions (
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    topic_filter        TEXT NOT NULL,
    wake_since_seq      INTEGER, -- NULL 为 passive，非 NULL 表示 wake，仅匹配更大的序号，0 有效
    created_seq         INTEGER NOT NULL,
    PRIMARY KEY (agent_id, topic_filter)
);

-- 5. 非升级电平等待表（EPOLLONESHOT 语义）
CREATE TABLE waits (
    id                  TEXT PRIMARY KEY,
    agent_id            TEXT NOT NULL REFERENCES agents(id) ON DELETE CASCADE,
    armed_at_seq        INTEGER NOT NULL,
    any_filters_json    TEXT,                   -- ["bus/build/done", "irq/critical/#"]
    all_filters_json    TEXT,                   -- 所有过滤器在 seq > armed_at_seq 均至少命中一次
    obligation_ids_json TEXT,                   -- 等待指定 obligation 进入终态 ('resolved'|'blocked'|'cancelled')
    deadline_ms         INTEGER,                -- 超时绝对时间戳
    status              TEXT NOT NULL,          -- 'armed' | 'triggered' | 'cancelled'
    triggered_by_json   TEXT,                   -- 匹配的 seq 列表或 'timeout'
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_waits_status_agent ON waits(status, agent_id);

-- 6. 版本化共享状态槽（反还原论中间记忆层）
CREATE TABLE slots (
    key                 TEXT PRIMARY KEY,
    version             INTEGER NOT NULL DEFAULT 1,
    content_json        TEXT NOT NULL,
    summary             TEXT NOT NULL,
    updated_by          TEXT NOT NULL,
    updated_turn_id     INTEGER,
    updated_at          INTEGER NOT NULL
);

-- 7. 闭合责任契约（防回调漂移 + 静默死锁判定）
CREATE TABLE obligations (
    id                  TEXT PRIMARY KEY,       -- 如 'obl_01J...'
    parent_id           TEXT REFERENCES obligations(id),
    issuer              TEXT NOT NULL,
    assignee            TEXT NOT NULL,          -- 目标 agent_id 或外部组 'ext:quartus'
    title               TEXT NOT NULL,
    spec_json           TEXT NOT NULL,
    require_clean_git   INTEGER NOT NULL DEFAULT 0,
    status              TEXT NOT NULL,          -- 'open' | 'claimed' | 'resolved' | 'blocked' | 'cancelled'
    result_json         TEXT,
    resolved_git_json   TEXT,
    created_seq         INTEGER NOT NULL,
    updated_seq         INTEGER NOT NULL
);
CREATE INDEX idx_obligations_status ON obligations(status);

-- 8. 分布式租约与单调纪元（统一互斥锁、硬件槽位与 role/master）
CREATE TABLE leases (
    resource            TEXT PRIMARY KEY,       -- 如 'role/master', 'lock/rtl/lsu_if'
    holder              TEXT,                   -- 当前持有者 agent_id（释放后置 NULL，但保留 epoch！）
    epoch               INTEGER NOT NULL DEFAULT 0,
    scope               TEXT NOT NULL,          -- 'turn' | 'ttl' | 'manual_role'
    bound_turn_id       INTEGER,
    expires_at          INTEGER                 -- Unix ms；'role/master' 默认可为 NULL 直至显式 pivot
);

-- 9. Turn 执行记录与结构化原始轨迹
CREATE TABLE turns (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id            TEXT NOT NULL REFERENCES agents(id),
    trigger_seqs_json   TEXT NOT NULL,          -- 唤醒本轮的事件 seq 数组
    inherited_ttl       INTEGER NOT NULL,
    git_start_json      TEXT,
    git_end_json        TEXT,
    input_tokens        INTEGER DEFAULT 0,
    cached_tokens       INTEGER DEFAULT 0,
    output_tokens       INTEGER DEFAULT 0,
    stop_reason         TEXT,                   -- 'end_turn' | 'cancelled' | 'error'
    started_at          INTEGER NOT NULL,
    ended_at            INTEGER
);

CREATE TABLE transcript_items (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id             INTEGER NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL,
    item_seq            INTEGER NOT NULL,
    kind                TEXT NOT NULL,          -- 'kernel_frame' | 'user_text' | 'agent_text' | 'thought' | 'tool_call' | 'tool_result' | 'plan'
    tool_name           TEXT,
    exit_code           INTEGER,
    content_text        TEXT NOT NULL,
    raw_json            TEXT,
    created_at          INTEGER NOT NULL
);

CREATE VIRTUAL TABLE transcript_fts USING fts5(
    agent_id UNINDEXED,
    kind UNINDEXED,
    tool_name,
    content_text,
    content='transcript_items',
    content_rowid='id'
);

CREATE TABLE file_touches (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    turn_id             INTEGER NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    agent_id            TEXT NOT NULL,
    file_path           TEXT NOT NULL,
    op                  TEXT NOT NULL,          -- 'read' | 'edit' | 'write' | 'git_dirty'
    created_at          INTEGER NOT NULL
);
CREATE INDEX idx_file_touches_path ON file_touches(file_path, turn_id DESC);
```

---

## 5. 向 AI 暴露的 MCP 工具精确契约（7+1 Syscalls）

所有 MCP 工具统一以 `aed_` 为前缀，避免与 CLI 自带工具重名。错误统一返回结构化前缀码：`[EPERM]`、`[ESTALE]`、`[ECAS_CONFLICT]`、`[EDIRTY_WORKTREE]`、`[EQUOTA]`、`[EINVAL]`。

### 5.1 `aed_emit`
- **入参**：
  - `topic` (`string`, required)：目标 Topic（禁止 `sys/#`）。
  - `payload` (`object | string`, required)：业务负载（单条序列化后上限 `32 KiB`，超限直接报 `[EINVAL] payload too large; write heavy data to a file or slot`）。
  - `fence_epoch` (`integer`, optional) + `fence_resource` (`string`, optional)：若提供，内核原子校验 `leases[fence_resource].epoch == fence_epoch && holder == caller`，不匹配直接拒止并返回 `[ESTALE]`。
  - `reply_to` (`string`, optional)：建议接收方回信的 Topic 或 Obligation ID。
- **返回**：`{ "seq": 142, "ttl": 7 }`。

### 5.2 `aed_watch`
- **入参**：
  - `subscribe` (`array<{filter: string, wake: boolean}>`, optional)
  - `unsubscribe` (`array<string>`, optional)
  - `mask_non_irq` (`boolean`, optional)：设为 `true` 时，类似 POSIX `sigprocmask(SIG_BLOCK)`，除 `irq/critical/#` 外的一切 `wake` 唤醒请求（不推进 `last_wake_eval_seq`）被挂起推迟；当 Agent 主动设回 `false`（或当前 `aed_await` 超时到期自动复位 `mask_non_irq = false`）时，立即对挂起期间到达的未处理唤醒事件重跑一次 `Reconcile()`。`aed_await` 显式装填的条件不受 `mask_non_irq` 屏蔽。
- **返回**：当前生效的订阅列表与 `mask_non_irq` 状态。`wake` 由 `wake_since_seq IS NOT NULL` 推导。
- **生效时间**：一次调用的订阅、取消和 Mask 变更在同一写事务提交。令 S 为该事务内已入库的最大事件序号（空库取 0）。新订阅令 `created_seq = S`，只匹配 `seq > created_seq` 的事件。Wake 另须满足 `seq > wake_since_seq`。各过滤器独立判断，结果取并集，同一事件只计一次。定向投递按 `effective_target` 独立匹配。
- **模式变更**：首次 Wake 或 Passive 升级 Wake 时，`wake_since_seq` 取 S。升级保留此前未读消息，旧消息不会因此唤醒。降级清空唤醒边界，保留可读边界。重复注册同一模式不移动边界。取消后该过滤器不再提供可见性，重新订阅从新 S 开始。已提交的 Turn 不因退订而撤销。
- **启动与恢复**：静态配置、Spawn 默认订阅和动态注册使用相同规则。重启时持久化记录保留，配置显式列出的过滤器按配置模式重新应用，删除配置项不自动退订。旧库升级保留 `created_seq`，旧 Wake 以原注册序号作为唤醒边界，旧 Passive 取 NULL。旧库没有历史升级时间，无法精确还原。升级会删除旧 `wake` 列，回退旧二进制前须恢复升级前的数据库备份。
- **扫描**：订阅和事件在一致快照中读取。提交订阅唤醒前重新核对订阅和 Mask，若已改变则放弃候选并重新求值。注册、切换与 Mask 均不主动推进任何 Agent 游标，也不改写 Wait 的装填序号。

### 5.3 `aed_await`
- **入参**：
  - `any_topics` (`array<string>`, optional)：任一 Topic Filter 出现 `seq > armed_at_seq` 的新事件即满足（校验调用者具备对应 `sub:<filter>` 权限即可，无需长期 `wake:<filter>` 权限）。
  - `all_topics` (`array<string>`, optional)：列表内**每一个** Topic Filter 在 `seq > armed_at_seq` 均至少出现过一条事件才满足。
  - `obligations` (`array<string>`, optional)：等待指定的 Obligation ID 全部进入终态（`resolved` / `blocked` / `cancelled`）。
  - `emit`（可选）：随等待发送一个事件，沿用 `aed_emit` 的参数与权限、租约验印、TTL 和路由规则。事件写入、取消旧 Wait 和建立新 Wait 在同一个 SQLite 事务中完成。事务失败时保留原 Wait，不发布请求。提交成功后才通知订阅者和调度器，返回值增加 `emitted_seq` 和 `emitted_ttl`。原子性只覆盖本地数据库，不能保证 MQTT 必达或外部任务仅执行一次。
  - `since_seq`（可选）：显式值（含 0）优先。省略时，带 `emit` 的等待以 `emitted_seq` 为起点，独立等待默认回溯至本轮 `turn_start_seq`，以捕获同轮中已经到达的快速回执。事件匹配均使用严格大于起点的序号。
  - `timeout_sec` (`integer`, required，上限 `86400`)。
  - 以事件落库记录的毫秒时间为准。截止时刻（含）前已满足全部条件时，即使扫描延迟也优先返回命中。责任以终态更新事件为准。缺失的责任不会阻止超时。
- **组合与跨轮次语义**：若同时传入多个子句（如 `any_topics` + `obligations`），各非空子句之间取逻辑 **AND**。若在等待满足前该 Agent 因高优 `irq/critical/#` 被中途唤醒了一轮，只要该 Agent 在中断处理轮未调用新的 `aed_await` 覆盖，原未满足的 `armed` 等待继续保留生效。**调用立即返回** `{ "wait_id": "w_...", "armed_at_seq": 140, "note": "Finish your current turn cleanly; kernel will wake you when predicate holds." }`。

### 5.4 `aed_inspect`
- **入参**：`uri` (`string`, required), `query` (`string`, optional), `since_seq` (`integer`, optional), `limit` (`integer`, default `50`, max `200`), `ack` (`boolean`, default `true` for `aed://inbox`)。
- **双游标**：`last_wake_eval_seq` 表示可安全越过的连续扫描进度。未屏蔽时，可越过已排除的连续前缀，命中的订阅事件随 Pending Turn 提交推进。Inbox 只查询 `seq > last_inbox_ack_seq` 且符合注册边界或定向投递条件的事件，排除已记入 `wake_delivered` 的记录。**Inbox ACK 不撤销 Wake 资格**，读过但未通过信封投递的 Wake 事件仍可能触发 Turn。
- **支持的 URI 路由表**：
  - `aed://proc`：返回全队 Agent 状态、Worktree 分支/HEAD、活跃 Lease、剩余 `max_turns` 配额。
  - `aed://inbox`：按上述规则返回未读事件。默认 `ack=true`，只将 Inbox 游标推进至本页返回的最大序号。
  - `aed://slot` 与 `aed://slot/<key>`：列出所有槽位摘要，或读取指定槽位的完整 `version + content_json`。
  - `aed://obligation` 与 `aed://obligation/<id>`：支持 `?status=open&assignee=self` 过滤。
  - `aed://bus/<topic_filter>`：按 `since_seq` 回放历史事件流（使用 `+` / `#` 匹配）。
  - `aed://transcript/<agent_id>` 列出最近轮次，追加 `/turn/<turn_id>` 查看该轮条目。指定 `query` 时在对应范围内先过滤再分页，返回 FTS5 匹配片段。默认结果省略 `raw_json`，整个工具结果 JSON 最多 8192 字节，不含传输封装。预览可能截断，`has_more=true` 时保留原查询并在 URI 中使用 `?before_id=<next_before_id>` 继续读取更早的记录。轮次内条目在页内按 ID 升序展示。
  - 需要原始证据时，在指定轮次 URI 后追加 `?item_id=<id>&full=true`，不要同时传 `query`。显式整轮 `?full=true` 仍可用，全文不受默认预算限制，上游客户端可能截断或转存。
  - `aed://files/<relative_path>`：查询 `file_touches` 索引，返回最近修改或读取过该文件的 `(agent_id, turn_id, op, timestamp)`。

### 5.5 `aed_slot`
- **入参**：`key` (`string`), `expected_version` (`integer`, 新建传 `0`), `value` (`object`), `summary` (`string`, 必填一句话变更说明)。
- **行为**：单事务执行 CAS。若当前数据库 `version != expected_version`，返回 `[ECAS_CONFLICT]` 并附带当前数据库中的最新 `{version, value, updated_by}`；若成功，`version + 1`，自动计算顶层键值 Diff，发布 `sys/slot/<key>`（Retained）及 `bus/slot/<key>/updated` 事件。

### 5.6 `aed_obligation`
- **入参**：
  - `action` (`"open" | "claim" | "resolve" | "block" | "cancel"`)
  - `id` (`string`, `open` 时省略自动生成，其余必填)
  - `assignee` (`string`, `open` 时必填：内部 `<agent_id>` 或外部工作组 `"ext:<group>"`), `title` (`string`), `spec` (`object`), `require_clean_git` (`boolean`, default `true`)
  - `result` (`object`, `resolve`/`block` 时必填)
- **隐式定向唤醒路由（无需手动订 `sys/obligation/#`）**：
  - `open` 时：若 `assignee` 为内部 Agent，事件 `sys/obligation/<id>` 自动设置 `effective_target = assignee`（隐式触发被委派方唤醒）；若 `assignee == "ext:<group>"`，同时发布至 `bus/obligation/ext/<group>` 供外部 MQTT Worker 订阅接单。
  - `resolve` / `block` / `cancel` 时：事件自动设置 `effective_target = issuer`（即便派单方未显式保持 `aed_await`，也会作为定向回执唤醒 `issuer`；若派单方装填了 `aed_await(obligations=[id])` 则合并为同一次唤醒）。
  - 同样地，任何发往 `inbox/master` 的事件在 `Ingress()` 中动态解析当前 `role/master` 持有者写入 `events.effective_target`（MQTT Wire 上保留原主题并同时转发 `inbox/<holder>`）；`Reconcile()` 与 `aed://inbox` 始终将 `effective_target == agent.id` 视为必达唤醒命中，保证 Master Pivot 后零黑洞路由。
- **关键 Git 校验**：当 `action == "resolve"` 且 `require_clean_git == 1` 时，Runtime 当场检查调用者 Worktree 的完整 `git status --porcelain`（**包含非 gitignore 的新建未跟踪文件 `??`**，远程 `ssh://` 节点通过 `ssh <host> git -C <remote_worktree> status --porcelain` 执行）；若输出非空，**拒绝结单并返回 `[EDIRTY_WORKTREE] uncommitted or untracked files in ...; git add & commit first`**。必须成功采样干净且带有提交 SHA 的 `Git Anchor` 才能结单，并写入 `resolved_git_json`。

### 5.7 `aed_lease`
- **入参**：`action` (`"acquire" | "release" | "transfer"`), `resource` (`string`), `scope` (`"turn" | integer` 秒数), `target_agent` (`string`, `transfer` 时必填)。
- **行为**：
  - `acquire`：若当前 `holder IS NULL` 或 `expires_at <= now` 或 `holder == caller`，原子执行 `epoch = epoch + 1, holder = caller`，返回 `{ "granted": true, "epoch": 19, "expires_at": ... }`；否则返回 `{ "granted": false, "current_holder": "...", "expires_at": ... }`。
  - `role/master` 特殊保护：普通 Agent 不可 `acquire("role/master")`，仅允许当前 Master 调用 `transfer`（需具备 `lease:role/master` 权限）或由人类通过 `aed master set <agent>` 强制抢占并递增 `epoch`。

### 5.8 `aed_spawn`（按 `cap:spawn` 动态暴露）
- **入参**：`name` (`string`), `mode` (`"fork_self"` 或 `aed.toml` 中的 `preset` 名), `capabilities` (`array<string>`), `max_turns` (`integer`), `ttl_sec` (`integer`), `worktree` (`"shared" | "isolated"`), `initial_prompt` (`string`, optional)。
- **内核强制约束（严格维持 `1 Agent = 1 独立 OS 子进程` 不变量）**：
  1. 校验 `capabilities` 中每一项均为调用者自身权限的模式子集（否则 `[EPERM]`）；`max_children=N` 限制的是**当前并发存活子进程数**（若子进程被赋予 `spawn:max_children=k`，从父节点的并发子槽位中扣减）。
  2. 从调用者剩余 `max_turns` 中直接划拨 `child.max_turns`（调用者自身可用配额同步扣减，子进程退出后未用完的余额退回父节点）；`initial_prompt` 作为首条 `inbox/<child>` 事件入库唤醒子进程。
  3. `worktree == "isolated"` 时自动执行 `git worktree add -b aed/<name> .aed/worktrees/<name> HEAD`。子进程继承父进程的审批模式。启动失败、到期、预算耗尽和停止均保留目录与分支，清理由用户显式执行。复用目录前核对实际路径、Git 注册记录和分支。`.aed` 和 `.aed/worktrees` 必须为真实目录。
  4. `mode == "fork_self"` 时：在目标 Worktree 目录启动**全新** ACP 子进程；若该 Preset 支持跨进程 `session/fork`（基于本地持久化会话 ID），直接 fork 父会话上下文；若该 Preset 不支持跨进程 fork，则自动降级为 `session/new` 并在首轮信封中自动注入父节点最近摘要与 `aed://transcript/<parent_id>` 取证指引，绝不将两个逻辑 Agent 复用到同一个 stdio 进程上。

---

## 6. 内核状态机、唤醒调度与竞态消除细则

```mermaid
stateDiagram-v2
    [*] --> Idle: ACP 进程握手完成
    Idle --> Running: Reconciler 投递 session/prompt
    Running --> Idle: 收到 ACP Turn End (自动回收 turn 租约)
    Running --> Fault: 进程意外退出 / RPC 断流
    Idle --> Fault: 进程意外退出
    Fault --> Idle: 自动重启进程并 session/load 恢复成功
    Idle --> Idle: 静态成员轮数耗尽，暂停派发
    Idle --> Stopped: 动态成员轮数耗尽或 TTL 到期 / aed down
```

静态成员的 `max_turns` 是累计调度门限。耗尽后保持 Idle，保留 ACP 进程、会话、订阅、游标和 Wait。已运行的 Turn 允许结束，等待的绝对截止时间继续计时。显式 `aed up` 使用原配置路径，通过本地控制面一次性应用静态成员轮数上限差值，保留已用量和子节点分配，并重新调度。修改其他有效配置时需重启，实例级上限仍独立生效。动态 Spawn 成员的退出和返还规则不变。

### 6.1 彻底消除“等待与到达竞态”的电平规则
`waits` 不作为 Agent 的互斥主状态，而是附加在 Agent 上的正交装填记录：
1. Agent 在 `Turn #5` 执行中途（时刻 $t_1$）调用 `aed_await(any_topics=["bus/build/done"])`，本轮起始序号为 `seq = 200`。数据库立即写入 `armed_at_seq = 200, status = 'armed'`。
2. 哪怕在时刻 $t_1 + 50\text{ms}$（Agent 还没把 `Turn #5` 的最后一句话说完，仍处于 `Running`），外部脚本就已经发来了 `bus/build/done`（落库为 `seq = 201`）：
   - `seq = 201` 入库触发一次 `Reconcile()`，发现目标 Agent 处于 `Running`，跳过唤醒；
   - 时刻 $t_2$，Agent 结束 `Turn #5` 变回 `Idle`，`OnTurnEnd` **必须立即再次触发 `Reconcile()`**；
   - `Reconcile()` 检查 `status == 'armed'` 的等待记录，查询 `events WHERE seq > 200`，立即命中 `seq = 201`，标记该 `wait` 为 `triggered`，经过合并窗口后无缝发起 `Turn #6`！
   - **结论**：无需强制 `session/cancel` 打断当前轮，也绝不会漏掉任何在工具返回与 Turn 结束之间到达的事件。

### 6.2 唤醒合并（Debounce）与 `<aed-kernel-frame>` 格式
当处于 `Idle` 的 Agent 被某条新事件命中唤醒条件（`wake` 订阅或 `armed` wait 满足）时：
1. 若事件属于 `irq/critical/#` 或 `inbox/<self>`（点对点直发），默认 `50ms` 快速派发；若属于 `bus/#` 通配符广播，启动 `wake_debounce_ms`（默认 `500ms`，最长不超过首次命中后 `2000ms` Max-Wait 上限，防止高频流饿死）定时器。
2. 定时器到期时，一次性提取该 Agent 所有尚未消费的唤醒事件、当前持有的活跃 Lease/Obligation 及水位状态，拼装如下固定头部作为 `session/prompt` 的首段文本：

```xml
<aed-kernel-frame agent="lsu" turn="6" seq_now="208" grounding_ttl="6/8" turns_left="94/100">
  <git branch="aed/lsu" head="9c31a4b" dirty="0" worktree=".aed/worktrees/lsu"/>
  <wake-reason type="await_triggered" wait_id="w_01J9...">
    <event seq="201" topic="bus/test/verilator/failed" sender="ext:verilator">{"case":"ld_fwd_03","cycle":1840}</event>
    <event seq="202" topic="bus/test/verilator/failed" sender="ext:verilator">{"case":"st_replay_01","cycle":2210}</event>
  </wake-reason>
  <active-obligations>
    <obl id="obl_01J8..." status="claimed" title="Fix LSU store-to-load forwarding corner cases"/>
  </active-obligations>
  <passive-inbox unread="3" hint="Call aed_inspect('aed://inbox') if needed"/>
</aed-kernel-frame>
```

### 6.3 现实锚定 `TTL` 扣减算法
- 人类通过 `aed acp` / `aed pub` 发出的事件，以及已准入的外部客户端发出的、来源标签匹配 `[mqtt].grounding_principals` 的事件：`grounding_ttl = max_grounding_ttl`（默认 `8`）。显式空列表不影响人类输入。未匹配的外部消息照常落库和投递，初始 TTL 为 0。
- 某轮 `Turn` 由事件集合 $E_{\text{trig}}$ 唤醒，则该轮继承基准值为：
  $$T_{\text{turn}} = \max_{e \in E_{\text{trig}}} (e.\text{grounding\_ttl})$$
  *（取 $\max$ 而非 $\min$ 的原因：只要合并批次里包含哪怕一条真实的外部测试结果或人类指示，本轮推理就获得了现实锚定，不应被顺带合并进来的旧闲聊事件拖死。）*
- 该 Agent 在本轮中通过 `aed_emit` / `aed_slot` / `aed_obligation` 产生的所有事件，其 `grounding_ttl = max(0, T_turn - 1)`。
- 当一条事件 `grounding_ttl == 0` 时：照常写入 `events` 表并可供 `passive` 读取，但**不触发任何其他 Agent 的 `wake` 订阅**，同时内核单次发出 `irq/warn/ttl_exhausted`（自身 `ttl = 0`，仅通知人类监控端，不唤醒 AI）。
- TTL 约束连续衍生的传播深度。受信任的外部脚本若转发旧输入，也可能重新启动自主传播。内核不检测内容新颖性，独立保留每个 Agent 的 `max_turns`、子节点并发和派生预算限制。

实例的两个可选上限按非负整数配置。并发满时保留待处理请求和触发依据。累计上限按数据库中全部 Turn 行计算，重启不清零，已占额度的 Pending Turn 仍可执行。额度在提交派发事务时最终校验，耗尽时拒绝新增 Turn，前端会收到明确错误。上限不限制单轮模型费用、事件数或外部脚本的工作量。

完整重启后，缺少运行配置的动态成员停止调度，解除租约并取消等待，保留责任、工作树、历史和分支。静态节点按当前配置扣除历代子节点已用轮次，未用分配不再占用父节点预算。参见[人工交接](docs/recovery.md)。

### 6.4 静默死锁（Quiescent Deadlock）巡检算法
每次任何 Agent 进入 `Idle` / `Fault` 且当前待派发唤醒队列为空时，若同时满足：
1. 所有 Agent 均不为 `Running`；
2. 没有任何 `status == 'armed'` 的 `wait` 正在等待未到期的外部 Topic 或 `deadline_ms`；
3. `SELECT COUNT(*) FROM obligations WHERE status IN ('open', 'claimed') > 0`；
则等待 `2s` 二次确认后，内核向 `irq/critical/quiescent_deadlock` 发布告警事件，并强制以 `grounding_ttl = 2` 唤醒当前 `role/master` 持有者介入善后（同一批孤儿契约仅自动唤醒 Master 一次，若 Master 处理后仍静默，则挂起等待人类介入，防止死锁巡检自身变成死循环）。

当其他节点还有有效 Wait 时，另检查没有自身 Wait 的空闲本地责任人。对这些未结责任，在同样的静默确认后发往同一主题，TTL 为 0，供观察者读取，不主动唤醒或重派。外部责任人不参与这一分支。

---

## 7. ACP 客户端适配与外部交互接口

### 7.1 四大 CLI 的握手能力声明、MCP 注入与崩溃恢复

ACP 初始化及会话建立共用 30 秒。CLI 等待实例就绪的期限为 35 秒，以便呈现故障节点。SSH 默认非交互，连接默认 10 秒，远端 Git 命令单次上限 15 秒，调用方更短的期限优先。远端 SSH 服务须允许反向 Unix Socket 转发。

启动子进程（`cmd.Dir = agent.worktree_path`，远程节点通过 `ssh -o ExitOnForwardFailure=yes -R <remote_sock>:<local_mcp_sock> <host> "cd <remote_workspace> && ..."`）并执行 ACP `initialize`：
- **`clientCapabilities` 声明为 `{}`（空能力集）**：**故意不声明宿主代管 `fs/*` 与 `terminal/*`**，迫使四大 CLI 直接使用各自内置的原生文件系统与 Shell 执行器在所属 `worktree_path`（及远程主机本地环境）就地执行命令，避免跨 SSH 反向代理本地文件/终端的错位灾难。`file_touches` 表由 ACP `session/update` 中的 `tool_call.locations` **结合** `OnTurnEnd` 前后 `git status/diff` 变更列表共同提取。
- **`permission_mode = "auto_worktree"` 判定细则**：自动批准所有只读请求、工作目录位于该 Agent Worktree 内的 Shell/Terminal 执行（确保 Agent 可自主执行测试与 `git add/commit`），以及目标路径全部落在 `agent.worktree_path` 内的文件写请求；凡明确指向 `agent.worktree_path` 之外的文件写操作一律拒绝。
- **信任边界**：Shell 执行请求须显式提供工作目录，缺失时拒绝自动批准。目录检查无法约束命令的全部副作用。同 UID 的 Agent 和管理端属于同一信任域，不可信代码需另外隔离。
- **诊断**：`aed status` 显示显式请求模型和选型结果。`accepted` 表示适配器接受请求，`unconfirmed` 表示未确认，仍可能使用默认模型。每次启动在内存保留最近 64 KiB 标准错误，状态最多返回末尾 8 行，每行截取 512 字节，按常见凭据特征遮盖。分享前仍需检查敏感信息。
- **首轮内核协议引导（`<aed-kernel-orientation>`）**：因各 CLI 的 `systemPrompt` 扩展字段不统一，Runtime 在每个 Agent 的 **`Turn #1`** 首部一次性注入 `<aed-kernel-orientation>`（附上 `aed.toml` 中的 `instructions`、当前身份与权限列表，并明确铁律：*禁止在 bash 中跑 `sleep` 轮询，等待外部或他人结果必须调 `aed_await` 并结束当前 Turn；结单 `resolve` 前必须 `git commit`*）。
- **MCP 注入协商**：
  1. **支持 `mcpCapabilities.acp == true`**（如 `codex-acp`、`claude-agent-acp`）：在 `session/new` 中直接注入 `{"type": "acp", "name": "aed", "serverId": "aed:<agent_id>"}`。
  2. **未声明 `MCP-over-ACP`**（如当前版本的 `agy`、`opencode`）：在 `session/new` 的 `mcpServers` 中注入 `aed`（远程节点用 `remote_aed_bin`）的 `mcp-stdio --sock <sock> --agent <agent_id>`，通过该进程的 `AED_MCP_TOKEN` 环境变量注入临时令牌。
- **子进程崩溃恢复（`Fault --> Idle`）**：子进程意外退出时采用指数退避重试（`1s, 3s, 9s`，最多连续 3 次）；优先尝试 `session/load`（或 `session/resume`）原 `acp_session_id`；若底层 CLI 返回会话不存在或不支持恢复，则自动降级调用 `session/new` 重建新会话，并在下一轮 `<aed-kernel-frame>` 中标记 `<recovery-notice previous_turn="N"/>` 提示其通过 `aed_inspect("aed://transcript/<self>")` 找回崩溃前上下文；连续 3 次启动即崩则锁定在 `Fault` 并抛 `irq/critical/agent_fault`。

### 7.2 面向 Alma / Zed 的 `aed acp` 薄前端行为
`aed acp [path/to/aed.toml]` 是一个无状态 stdio 桥接进程，连接实例的 `run.sock`：
- **非破坏性附着（类 `tmux attach`）**：外部 IDE/Alma 连接后无论调用 `session/new` 还是 `session/load`，均**非破坏性地附着**到实例唯一的外部主控逻辑会话，绝不重置当前 Master 的上下文。
- **并发排队与取消边界**：收到外部 IDE 的 `session/prompt` 时，若当前 `role/master` 处于 `Idle` 则立即执行并实时流式回传 `session/update`；若 Master 正忙于后台自主 Turn，则将该人类输入排入最高优队首并保持外部 `session/prompt` RPC 挂起，待当前后台 Turn 结束后紧接着执行人类 Turn 并流式返回。排队期间主控不可用时，调用收到错误。切换到可用主控后由当前持有者处理仍在排队的输入。客户端断连撤销尚未派发的排队请求，已经运行的 Turn 可继续。human:acp 的 inbox/master 事件保留审计记录，仅通过专用队列派发，避免重复唤醒。用户在 IDE 点击停止（发出 `session/cancel`）**仅取消 Master 当前正在执行的 Turn**，不影响其他后台 Worker（全局急停需显式执行 `aed flatline`）。
- **严禁非法悬空推送（Unsolicited Updates）**：当外部 IDE 没有在途的 `session/prompt` RPC 时，即使 Master 在后台被 MQTT 唤醒执行了自主轮次，`aed acp` **也不向空闲 stdio 管道裸推悬空 `session/update`**（防止违反客户端状态机）；后台新增的 Master 轮次完整保存在 SQLite 中——客户端重连调 `session/load` 时按实例时间轴完整回放（跨 Master Pivot 时统一回放历任 `role/master` 轮次并在切换处插入系统分隔提示），或在下一次人类发起 `session/prompt` 的响应流开头以简要 `[Background turns completed: ...]` 摘要块先行同步。
- **权限审批**：策略为 `delegate` 时，通过 MQTT `human/permission/<req_id>` 发布通知并向已连接的 ACP 客户端转发。审批通过本地控制面提交，可用 `aed approve <req_id>` 或附加 `--deny`。外部 MQTT 脚本不能代替人审批。

### 7.3 CLI 命令清单
```bash
aed up [config.toml]                 # 启动实例，已运行时仅在线应用静态成员 max_turns（幂等）
aed down [config.toml]               # 优雅停止所有 ACP 进程并关闭实例
aed status [--verbose] [config.toml]             # 打印实例内所有 Agent 状态、Worktree、Lease、未结 Obligation
aed acp [config.toml]                # 作为标准 ACP Agent stdio 入口（未启动则自动 up）
aed pub <topic> <json_or_text>       # 从命令行或 Makefile 发送外部锚定事件（重置满血 TTL）
aed interrupted [-c config.toml] list          # 列出未确认的中断
aed interrupted [-c config.toml] ack <turn_id> # 确认，不自动重放
aed sub [-c config.toml] [--since-seq N] [topic_filter]               # 订阅并流式打印事件脊柱（默认 '#'，经 run.sock 输出含 seq/ttl 的富日志）
aed master [set <agent_id>]          # 查看或强制切换当前 role/master 租约（递增 epoch）
aed approve <req_id> [--deny]        # 命令行批准或拒绝挂起的权限请求
aed shock <agent_id> [message]       # 手动电击唤醒指定空闲 Agent
aed flatline                         # 紧急熔断：取消所有正在运行的 Turn 并冻结自动唤醒
aed resume                           # 解除 flatline 冻结状态并触发一次全局 Reconcile()
```

`aed sub` 默认从建立订阅时的最新序号开始。显式 `--since-seq N` 按升序补读 `seq > N` 的匹配记录，0 从头读取。断开时以最后一个成功读取的序号续读。Hub 的有界通知只用于触发查询，历史以 SQLite 为准。该选项不改变 Agent 的 Watch、Inbox ACK 或 Await。根级通配符 `#` 和 `+` 不匹配以 `$` 开头的主题。需要这些主题时使用显式过滤器，例如 `$SYS/#`。

`aed status --verbose` 展示订阅边界、游标、Mask、Wait、预算、近期触发和适配器故障阶段。模型选择获接受只证明请求被接受。缺少实际模型元数据时显示 unknown。参见[离线运维](docs/operations.md)和[轨迹分析](docs/trajectory.sql)。

---

## 8. 模块划分与分阶段交付里程碑（Implementation Roadmap）

建议按 4 个递进里程碑推进，每一阶段均可独立运行自动化测试：

| 里程碑 | 交付内容与估算代码量 | 确定性验收标准（Exit Criteria） |
|---|---|---|
| **M1：无 LLM 内核脊柱**<br>(`internal/store`, `internal/hub`, `internal/reconcile`, ~950 LOC) | SQLite 全套 Schema、Mochi MQTT `OnPublish` 落盘钩子、`TTL` 递减、Lease `epoch` 验印、State Slot CAS、Obligation 状态机、`500ms` 脉冲合并与电平 `await`、编写一个 **Mock ACP Echo/Script Agent** 用于测试 | 不启动任何真大模型、不花一分钱 Token，单测 + 集成测试 100% 跑通：① 先到事件不漏唤醒（电平测试）；② 10 条并发报错合并为 1 次唤醒；③ 两个 Mock Agent 互发消息在第 8 跳精准触发 `ttl_exhausted` 停机；④ 孤儿 Obligation 在 2 秒内触发 `quiescent_deadlock` 中断。 |
| **M2：异构 ACP 进程池与 MCP 桥**<br>(`internal/harness`, `internal/mcp`, ~800 LOC) | 常驻 ACP 子进程管理、`MCP-over-ACP` 与 `aed mcp-stdio` 双传输自动协商、7+1 个 MCP 工具实现、Transcript FTS5 与 `file_touches` 落库、Git Anchor 自动采样与 `git worktree` 隔离 | 实测同时拉起至少 2 种真实 CLI（如 `codex-acp` + `agy` 或 `opencode`）：主控创建 Obligation 派单给独立 Worktree 中的 Worker，Worker 未 commit 时 `resolve` 被 `[EDIRTY_WORKTREE]` 拦回，commit 后结单自动唤醒主控，主控通过 `aed_inspect("aed://transcript/...")` 读到 Worker 原始工具输出。 |
| **M3：人类前端与外部工具链闭环**<br>(`cmd/aed`, `internal/acpserver`, ~450 LOC) | `aed acp` 薄前端（接入 Alma / Zed）、`PermissionRequest` 双路审批、`aed pub/sub/status/master/shock/flatline` CLI | 将 `aed acp` 填入 Alma（或 Zed），下达任务后断开客户端；外部脚本通过 `mosquitto_sub` 接单休眠模拟构建，完成后 `mosquitto_pub` 回传唤醒 Master；重连客户端历史与状态完整无损。 |
| **M4：自举与远程 SSH 扩展**<br>(~250 LOC) | `host = "ssh://..."` 子进程拉起 + `ssh -R` Unix Socket 自动转发；使用 `aed` 自身协调两个异构 CLI 开发 `aed` 的第一个增量特性 | 远程 VM 上的 CLI 零网卡端口暴露成功调用主机 MCP 工具；完成首次 Self-Hosting 实战提交。 |
