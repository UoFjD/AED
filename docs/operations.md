# AED 离线运维指南：敏感状态保留、冷备份、恢复与归档

本指南仅用于已退役或一次性沙箱副本，禁止在运行中的真实实例上演练。AED 不执行自动清理，也不会上传任何数据；保留、复制、归档和删除都由操作者显式决定。以下命令中的 `$WS` 是解析后的工作区目录。

## 数据与敏感边界
- `config.ResolvePaths` 以 `instance.workspace`（相对 `aed.toml` 解析）为根定位 `.aed/`：`state.db` 及可能的 `state.db-wal`、`state.db-shm` 保存事件、责任、槽、等待、轮次、文件触碰和 `transcript_items`（含 FTS5 索引）。完整提示词、工具参数/输出和路径都可能在其中，全部按敏感数据保留；停机后仍可能有未合并的 WAL。
- `.aed/mqtt.token` 是明文共享 MQTT 口令（0600）；`.aed/daemon.log` 记录 daemon 与适配器的标准错误，可能含额外敏感信息；`.aed/lock`、`.aed/run` 是锁和指向临时运行目录的符号链接。
- 运行目录位于 `$XDG_RUNTIME_DIR/aed/<sha256($WS绝对路径)前16位>`（未设置时用 `/tmp/aed-<uid>`），含 `run.sock`、`mcp.sock`、`mqtt.sock`；仅运行期存在，不纳入冷备份。
- `.aed/worktrees/<agent>/` 是独立 Git 工作树，包含未跟踪/忽略文件和指向主仓库的 `.git` 文件；分支引用位于主仓库 `.git`。停机不会自动删除工作树，须与完整工作区一起保留或单独归档。
- 适配器原始诊断仅保存在 daemon 内存（每适配器最近 64 KiB，输出前部分遮盖）；适配器命令、预设、凭据和环境变量来自 `aed.toml` 及外部环境/配置，不在 `.aed` 备份内，需单独受控保管。
- 无默认留存期限或清理任务。含凭据和完整轨迹的归档应离线加密并限制权限，禁止上传到外部网络；共享 MQTT 令牌不构成独立身份认证。
## 停机后的冷备份与校验

1. 显式停实例并确认已停止；此后不得启动实例或写库：
   ```sh
   aed down /path/aed.toml
   aed status /path/aed.toml   # 必须显示 stopped
   ```
2. 创建私密备份目录并取得一致的 SQLite 副本（二选一，勿混用）：
   - SQLite 备份 API（无需 `sqlite3` CLI，已包含已提交的 WAL 内容）：
     ```sh
     install -d -m 700 "$BACKUP"
     python3 -c 'import sqlite3,sys; s=sqlite3.connect(sys.argv[1]); d=sqlite3.connect(sys.argv[2]); s.backup(d); d.close(); s.close()' "$WS/.aed/state.db" "$BACKUP/state.db"
     ```
     若已安装 `sqlite3` CLI，也可用：`sqlite3 "$WS/.aed/state.db" ".backup '$BACKUP/state.db'"`
   - 冷拷贝 WAL 集（必须在停机后整组复制；若存在 WAL/SHM 必须一并带上，不能只拷 `state.db`）：`cp -a "$WS/.aed/state.db"* "$BACKUP/"`
3. 复制其余敏感状态：`cp -a "$WS/.aed/mqtt.token" "$WS/.aed/daemon.log" "$BACKUP/"`
4. 在副本上校验完整性，必须输出 `ok`：
   ```sh
   python3 -c 'import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("PRAGMA integrity_check").fetchone()[0])' "$BACKUP/state.db"
   ```
5. 归档整个退役工作区（仅复制/打包，不删除原目录，保留原现场）：
   ```sh
   tar -C "$(dirname "$WS")" -cpf "$BACKUP/workspace.tar" "$(basename "$WS")"
   ```
   工作树依赖主仓库 `.git`；若主仓库不在该工作区内，须一并归档 `.git` 或明确记录其边界，否则工作树无法完整恢复。
## 恢复到独立 scratch
不要覆盖或启动原 `.aed`。在新 scratch 目录分别验证备份副本与整工作区归档：
```sh
SCRATCH=$(mktemp -d /tmp/aed-restore.XXXXXX)
cp -a "$BACKUP/state.db" "$SCRATCH/restored-state.db"
python3 -c 'import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("PRAGMA integrity_check").fetchone()[0])' "$SCRATCH/restored-state.db"
tar -C "$SCRATCH" -xpf "$BACKUP/workspace.tar"
chmod -R go-rwx "$SCRATCH"
python3 -c 'import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute("PRAGMA integrity_check").fetchone()[0])' "$SCRATCH/$(basename "$WS")/.aed/state.db"
```
两次均须输出 `ok`。若需试运行，只在新路径的副本上进行；原归档与原工作区保持不动。
## Git SHA 验收复演（全新分离本地克隆）
不要用现有脏工作树代替交付验收；在一次性本地克隆中精确检出交付 SHA、确认干净、记录实际 SHA/命令/退出码：
```sh
SRC=/path/to/repo
REF=<交付分支或提交>
SHA=$(git -C "$SRC" rev-parse "$REF^{commit}")
CLONE=$(mktemp -d /tmp/aed-sha.XXXXXX)/repo
git clone --no-hardlinks --no-checkout "$SRC" "$CLONE"
git -C "$CLONE" checkout --detach "$SHA"
test "$(git -C "$CLONE" rev-parse HEAD)" = "$SHA"
test -z "$(git -C "$CLONE" status --porcelain --untracked-files=all)"
CMD='go test ./...'
{
  echo "requested_sha=$SHA"
  echo "actual_sha=$(git -C "$CLONE" rev-parse HEAD)"
  echo "command=$CMD"
  echo "status_before=$(git -C "$CLONE" status --porcelain --untracked-files=all | wc -l)"
  (cd "$CLONE" && sh -c "$CMD")
  rc=$?
  echo "exit_status=$rc"
  echo "status_after=$(git -C "$CLONE" status --porcelain --untracked-files=all | wc -l)"
  exit "$rc"
} 2>&1 | tee "$CLONE.acceptance.log"
```
日志必须同时记录请求 SHA、实际 SHA、完整命令、退出码和前后干净状态；退出码非 0 或状态非空即不接受。克隆不会自动清理。
## 明确限制
- 未跟踪和忽略文件不属于 Git SHA 内容，只能随完整工作区归档保留；干净工作树只证明 Git 状态，不证明任务正确、构建产物匹配或外部结果一致。
- 数据库备份不包含外部副作用（已发消息、远端调用、已执行命令），恢复或重演不会撤销它们；重演须隔离并自行承担重复副作用风险。
- 凭据、会话密钥、上游配置和适配器环境不由 AED 备份或脱敏保证；归档按密钥管理，任何命令都不自动上传或删除原始证据。
