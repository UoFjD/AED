# AED: the second worst agentic development environment—still better than you pasting prompts between terminals

You asked one agent to fix the parser, another to reproduce the bug, and a machine in the next room to run the build. Somehow you got the job of telling each of them when the others were done.

**AED runs a persistent team of coding agents and ordinary programs on a machine you control.** Give it a task from an editor or a shell. Agents can delegate work, end their turn while they wait, and wake up when the evidence arrives. Close the editor. The team keeps working. Come back to a commit, a test result, or an unusually well-documented reason why neither exists.

AED stands for *Agent Environment*. The CLI also accepts *Automated External Defibrillator* as a design philosophy.

[Try it without a model](#try-it-without-a-model) · [Run a real task](#run-a-real-task) · [Connect an editor](#connect-an-editor) · [Operate the team](#operate-the-team) · [Recover work](#when-nothing-happens)

## Where it fits

For a change one agent can finish in one sitting, use that agent. AED earns its keep when work crosses a **wait**, a **machine**, or a **handoff**.

- **A long build.** An agent sends a build request, registers a wait, and ends its turn. A build script publishes the result over MQTT. Nobody needs to spend a model turn asking whether the compiler is finished.
- **A second opinion.** Spawn a temporary reviewer with a smaller turn budget and fewer permissions. With a compatible adapter, fork the current session into a separate Git worktree. Keep the diff even if the reviewer runs out of turns.
- **A change of shift.** Hand the logical `master` address to another running agent. New requests follow the role. Existing work stays with its owner, and the history shows the handoff.

The team can mix local and SSH-hosted agents. The two-agent example below is one arrangement. There is no permanent position for a paid model whose job is to stare at the other models.

## Try it without a model

From the repository root, on Linux with Git and Go 1.27.5 or later, run these commands in Bash. The first build may download Go dependencies.

```bash
mkdir -p bin
CGO_ENABLED=0 go build -trimpath -mod=readonly -o bin/aed ./cmd/aed
AED="$PWD/bin/aed"
"$AED" help
go test -count=1 -v ./cmd/aed -run '^TestNorthStarEndToEndBinaryCLIAndACPWorkflow$'
```

Look for `--- PASS: TestNorthStarEndToEndBinaryCLIAndACPWorkflow`. This runs a real daemon, CLI, ACP front end and temporary Git repository with two scripted agents. One delegates, the other tries to close the task with a dirty worktree, gets turned down, commits, and tries again. The coordinator looks up the worker's transcript and publishes a verification event. Both MCP transports get exercised. No provider credentials are involved.

## Run a real task

The [sample team](examples/aed.dogfood.toml) runs two OpenCode ACP processes using `opencode-go/deepseek-v4.1-flash`. You need an authenticated `opencode` with access to that model, or you can edit the preset and both model selections before starting. **Real turns can incur charges.** AED uses the credentials and tools available to the underlying programs.

Use a trusted, single-user development machine or VM. A Git worktree separates edits. A process running as you still has your filesystem and network access. The sample's `delegate` mode forwards approval requests the adapter actually makes. Some operations may run without a request.

### 1. Give the team a disposable repository

Continue in the same shell from the AED checkout. The two Git identity settings apply only to the disposable repository.

```bash
command -v opencode
WS=$(mktemp -d)
CFG="$WS/aed.toml"
git init -q "$WS"
git -C "$WS" config user.name "AED Demo"
git -C "$WS" config user.email "demo@example.invalid"
printf '/.aed/\n/aed.toml\n' >> "$WS/.git/info/exclude"
git -C "$WS" commit --allow-empty -m 'Give the agents something to branch from'
cp examples/aed.dogfood.toml "$CFG"
printf 'Workspace: %s\nConfig: %s\n' "$WS" "$CFG"
```

Read the config before starting. The coordinator (`arch`) and implementer (`worker`) have separate instructions, capabilities and turn caps. The example allows 128 and 64 cumulative turns respectively. For a short trial, lower their `max_turns` to 16 and 8. Setting either to zero selects the default of 200.

```bash
"$AED" up "$CFG"
"$AED" status --verbose "$CFG"
```

Check that `arch` holds the master role and both agents started. If either reports a fault, check the startup stage, adapter and model access before dispatching. Keep the displayed `seq` for replay on an existing project.

### 2. Send one small job

```bash
"$AED" pub -c "$CFG" inbox/master '{
  "batch": "demo-001",
  "goal": "Create proof.txt containing exactly one line, AED_READY, with a trailing newline. Commit locally.",
  "scope": ["proof.txt"],
  "acceptance": "printf \"AED_READY\\n\" | cmp - proof.txt"
}'
"$AED" sub -c "$CFG" --since-seq 0 '#'
```

The subscription replays events and keeps listening. On a fresh project you can see the whole exchange. On a busy one, replace `0` with the pre-dispatch sequence number. **Ctrl-C stops the listener**. It leaves the daemon and the job alone.

The expected sequence is a task on `inbox/master`, an obligation on `sys/obligation/<id>`, a worker turn, then a review request on `bus/review/check`. That last topic is a convention of this sample. A blocked task can also reach review. If you see a pending approval or no progress, [check the state](#when-nothing-happens) before sending anything again.

### 3. Check the work

The worker commits to `aed/worker`. The file will be conspicuously absent from your main checkout. This is one of the features.

```bash
"$AED" status --verbose "$CFG"
git -C "$WS" log -1 --oneline aed/worker
git -C "$WS" diff --stat HEAD aed/worker
SHA=$(git -C "$WS" rev-parse aed/worker)
git -C "$WS" show "${SHA}:proof.txt" | cmp - <(printf 'AED_READY\n')
```

Compare the SHA with the reported delivery. The last command should exit successfully with no output. For real work, inspect the diff and run acceptance checks against that exact commit in a clean checkout. Integration is your call.

When the trial is idle and you're done, stop it with `"$AED" down "$CFG"`. The repository, branches and local records remain in `$WS`. To use an existing project, start from a committed Git checkout, keep `.aed/` out of version control, and inspect its existing configuration first. The absolute workspace path identifies the instance. Renaming the team does not give you another database.

## Connect an editor

Configure an Agent Client Protocol (ACP) client to launch this command over stdio, using absolute paths on the host running AED.

```text
/path/to/aed acp /path/to/project/aed.toml
```

Use the executable as the command and `acp` and the config path as separate arguments. Start the team with `aed up` first. For a daemon on a VM, the editor can use a remote environment or launch the same command there over a non-interactive SSH connection with clean stdio.

- A new session attaches to the existing master. Loading the session replays the master timeline, including handoffs.
- A prompt queues behind a busy master and streams the reply. Background work stays quiet until the next prompt, when you get a short summary. Load history for the actual text.
- Cancelling a master turn leaves independent workers alone. Disconnecting the client leaves the daemon running.

## How the pieces fit

```text
  Editor ── ACP ──┐                          ┌── ACP ── local coding agent
                  ├── AED daemon ────────────┤
  Shell ── CLI ───┘       │                  └── SSH ── remote ACP agent
                          │
          ┌───────────────┼─────────────────┐
       SQLite            Git               MQTT
    events, waits     worktrees,       build scripts,
    and transcripts   commit IDs       devices, bridges
```

AED follows a rule we call **Any%**. If Git already knows the diff, ask Git. If an agent already knows how to drive its tools, let it. AED handles the parts that fall between them.

| Mechanism | What you get |
| --- | --- |
| ACP on both sides | Your editor sees one logical agent. Each underlying harness keeps its own model, tool loop and session. |
| MCP tools | Agents use the Model Context Protocol over stdio or a compatible native ACP transport. Presets select the transport. |
| Watch and Await | A passive subscription delivers messages. A wake subscription can start a turn. A one-shot wait can catch a reply that arrived earlier in the same turn. |
| Obligations | A named owner, a spec, an ID and a recorded outcome. Wait for several IDs together, then inspect each outcome. Blocked and cancelled count as terminal too. |
| Dynamic members | Agents with permission can use `aed_spawn` and delegate recursively. Children draw from the parent's budget and cannot grant themselves broader capabilities. |
| Leases and slots | Lease a scarce resource such as a test rig. Use version-checked slots for shared state so stale writers cannot quietly overwrite newer decisions. |
| Evidence | Inspect recorded events, tool calls, transcripts and Git anchors. Follow an item ID to the full record when a preview leaves out the interesting bit. |

### Bring a machine that has no language model

A remote coding agent and a remote build machine are different jobs. For the former, configure an agent's `host = "ssh://user@host"` and `remote_workspace`, and provision its adapter and tool channel. For the latter, a script that speaks MQTT is enough.

For example, a build runner can listen on `bus/build/request` and publish a commit ID, exit status and log location on `bus/build/result/<job-id>`. Give the requesting agent the relevant capabilities and use `aed_await` with an atomic emit and a timeout. These are example business topics. You supply the runner.

The sample enables the Unix socket at `.aed/run/mqtt.sock`, disables TCP and sets `grounding_principals = []`. External events can be recorded without supplying fresh wake budget. To let a trusted runner supply it, review the grounding policy before startup. Omitting the setting defaults to `ext:*`. A shared MQTT password does not authenticate individual usernames or client IDs. Keep the broker inside your trust boundary. External MQTT clients cannot approve actions on a human's behalf.

## Operate the team

Commands below assume the shell variables from the walkthrough and a running instance.

| Intent | Command |
| --- | --- |
| Inspect turns, limits, waits and pending approvals | `"$AED" status --verbose "$CFG"` |
| Follow critical alerts | `"$AED" sub -c "$CFG" 'irq/critical/#'` |
| Approve one reviewed request | `"$AED" approve -c "$CFG" REQUEST_ID` |
| Deny it | `"$AED" approve -c "$CFG" REQUEST_ID --deny` |
| Check the master and its epoch | `"$AED" master -c "$CFG"` |
| Hand the role to an eligible member | `"$AED" master -c "$CFG" set AGENT_ID` |
| Cancel active turns and freeze scheduling | `"$AED" flatline -c "$CFG"` |
| Allow scheduling again | `"$AED" resume -c "$CFG"` |
| Stop the daemon | `"$AED" down "$CFG"` |

**Need more turns?** Edit only the static agents' `max_turns` in the original config and run `"$AED" up "$CFG"` again. A change from 16 to 24 gives an agent that spent 16 turns another 8. Running the command twice still gives it 8. Processes, sessions and waits stay in place. Queued work may start immediately. Instance-wide limits still apply. A binary upgrade requires a separate restart.

## When nothing happens

1. **Look at status.** Check for a pending approval, an exhausted cap, a fault, a frozen scheduler or an active wait. A long tool call can be quiet for a long time.
2. **Read the events.** A listener on `bus/review/#` misses `irq/critical/quiescent_deadlock`. Replay from the last known sequence. AED can alert on orphaned work and wake the master in eligible cases. An armed wait can leave the alert visible without a wake.
3. **Check the receipt.** If a worker committed but left an obligation open, verify ownership, side effects, the exact commit and tests. If only settlement is missing, ask the original worker to close the same ID without repeating the work.
4. **After a crash**, run `"$AED" interrupted -c "$CFG" list`. A recovered running turn counts once against the agent's cap. Inspect uncommitted files and external effects before deciding what to repeat. `ack TURN_ID` records acknowledgement only.

For offline inspection, run `python3 scripts/observe.py "$WS" --summary` from this checkout. Use `--turn 3` instead for a particular turn. Treat the database, logs, credentials and transcripts as private project data.

## Further reading

Most of the detailed documentation is in Chinese. The [example configuration](examples/aed.dogfood.toml) and [supervisor prompt](docs/prompts/project-supervisor.md) are in English.

- [Operator guide](docs/operator-guide.md) · [Recovery](docs/recovery.md) · [Backups and verification](docs/operations.md)
- [How AED works on AED](docs/dogfooding.md) · [Design decisions](docs/design-decisions.md)
- [Architecture](aed-design.md) · [MVP specification](aed-mvp-prd.md) · [Backlog and known limits](aed-backlog.md)

For changes to AED itself, run `go test -count=1 -race ./...`, `go vet ./...` and the static build above. If you're adding a new way to tell whether a job is done, first check whether the job already told us.

## License

AED is licensed under the [BSD 2-Clause License](LICENSE). Third-party components retain their own terms. Include both `LICENSE` and [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt) when distributing the Linux amd64 binary built above.

For a different target, toolchain or dependency set, check `go version -m bin/aed` and refresh the notices from the corresponding upstream sources. Review embedded code too, particularly the third-party notices shipped by `modernc.org/sqlite` and `modernc.org/libc`. Separately installed agents and adapters have their own licenses.
