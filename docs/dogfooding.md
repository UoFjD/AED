# AED 受监督自举

本项目默认由 DeepSeek Worker 实现，DeepSeek Master（MA）负责拆单、检查交付和汇报。需要独立判断或某个客户端出现兼容问题时，MA 可换用 agy 或 Codex ACP（gpt-6.2-sol）。这项偏好只用于项目开发，不改变 AED 的内核、模型默认值或工具命名。

## 每轮怎么跑

1. 在无推送远端的独立克隆中启动实例。按独立交付范围开启隔离 Worker。改动相邻函数时单独复核合并结果。检查实际模型、工具发现和上游授权配置。同 UID 的程序共享访问权限。
2. MA 复用已有文件与符号引用，把目标、允许改动范围和验收命令写进短小的英文 `Obligation.spec`。有多个任务时用一个 `aed_await` 汇合。先看提交号、状态和测试摘要，出现疑点才展开指定证据。
   - 若主控结束后没有派单，先核对本批事件、对应 Turn、工具调用和责任列表。确认调用与新责任均为零时，才重发一次明确任务。已有部分责任时仅补派缺失项。未确认前不重发可能产生副作用的指令。
3. Worker 先验证失败，再实现、测试、提交和结单。失败时报告可复现原因。主控负责返工派单，不默认重跑整组任务。
4. 监督者在独立副本核对每个交付 SHA、改动范围、数据与权限边界及必要性。用独立断言验收可能丢数据或改变协议的路径。合并候选还须通过全量竞态测试、静态分析与无 CGO 构建。
5. 记录验收结果、调用量和人工介入，更新 [Backlog](../aed-backlog.md)。单独列输入、缓存读取、输出，缺少价格时不估算实际账单。重点减少返工和整段轨迹传输，不以行数或关单量代替验收。

## 可复用指令

Master

> Delegate one scoped obligation per independent change. Include known references, allowed files, and observable acceptance criteria. Before ending the dispatch turn, verify that every task has a returned obligation ID or give a specific blocker. Wait for all IDs in one call, then end the turn. Report commit SHAs for independent verification. On failure, reassign only the affected work with the failing example. Never merge or push.

Worker

> Reproduce the issue with a focused test. Use the supplied references first. Make the smallest correct change, run the relevant tests, and commit only assigned files in your worktree. Do not weaken existing tests. Resolve with the SHA and evidence, or block with a specific reason before ending the turn. Use the exact tool identifiers exposed by your client.
