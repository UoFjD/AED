package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/aed-runtime/aed/internal/acpserver"
	"github.com/aed-runtime/aed/internal/config"
	"github.com/aed-runtime/aed/internal/daemon"
	"github.com/aed-runtime/aed/internal/harness"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "up":
		err = cmdUp(args)
	case "down":
		err = cmdDown(args)
	case "status":
		err = cmdStatus(args)
	case "acp":
		err = cmdACP(args)
	case "pub":
		err = cmdPub(args)
	case "sub":
		err = cmdSub(args)
	case "master":
		err = cmdMaster(args)
	case "approve":
		err = cmdApprove(args)
	case "shock":
		err = cmdShock(args)
	case "flatline":
		err = cmdFlatline(args)
	case "resume":
		err = cmdResume(args)
	case "interrupted":
		err = cmdInterrupted(args)
	case "mcp-stdio":
		err = cmdMCPStdio(args)
	case "_daemon":
		err = cmdDaemon(args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "aed %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `aed - Agent Environment / Automated External Defibrillator v0.1

Usage:
  aed up [config.toml]
  aed down [config.toml]
  aed status [--verbose] [config.toml]
  aed acp [config.toml]
  aed pub [-c config.toml] <topic> <json_or_text>
  aed sub [-c config.toml] [--since-seq N] [topic_filter]
  aed master [-c config.toml] [set <agent_id>]
  aed approve [-c config.toml] <req_id> [--deny]
  aed shock [-c config.toml] <agent_id> [message]
  aed flatline [-c config.toml]
  aed resume [-c config.toml]
  aed interrupted [-c config.toml] [list]
  aed interrupted [-c config.toml] ack <turn_id>
  aed mcp-stdio --sock <sock> --agent <id>  (set AED_MCP_TOKEN)`)
}

func resolveConfigAndPaths(explicit string) (string, *config.Config, config.Paths, error) {
	cfgPath, err := config.FindConfig(explicit)
	if err != nil {
		return "", nil, config.Paths{}, err
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return "", nil, config.Paths{}, err
	}
	paths, err := config.ResolvePaths(cfg.Instance.WorkspaceAbs)
	if err != nil {
		return "", nil, config.Paths{}, err
	}
	return cfgPath, cfg, paths, nil
}

func ensureRunning(cfgPath string, paths config.Paths) (bool, error) {
	if daemon.IsRunning(paths) {
		return false, nil
	}
	if err := os.MkdirAll(paths.StateDir, 0o700); err != nil {
		return false, err
	}
	logFile, err := os.OpenFile(filepath.Join(paths.StateDir, "daemon.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return false, err
	}
	defer logFile.Close()

	exe, err := os.Executable()
	if err != nil {
		return false, err
	}
	cmd := exec.Command(exe, "_daemon", cfgPath)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return false, fmt.Errorf("spawn daemon: %w", err)
	}
	_ = cmd.Process.Release()

	// Allow a timed-out adapter to close and the daemon to expose its fault.
	deadline := time.Now().Add(harness.InitTimeout + 5*time.Second)
	for time.Now().Before(deadline) {
		if daemon.IsRunning(paths) {
			return true, nil
		}
		time.Sleep(40 * time.Millisecond)
	}
	return false, fmt.Errorf("daemon failed to become ready (check %s)", filepath.Join(paths.StateDir, "daemon.log"))
}

func cmdDaemon(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("config path required")
	}
	exe, _ := os.Executable()
	d, err := daemon.New(args[0], exe)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return d.Run(ctx)
}

func cmdUp(args []string) error {
	explicit := ""
	if len(args) > 0 {
		explicit = args[0]
	}
	cfgPath, cfg, paths, err := resolveConfigAndPaths(explicit)
	if err != nil {
		return err
	}
	started, err := ensureRunning(cfgPath, paths)
	if err != nil {
		return err
	}
	if started {
		fmt.Printf("aed instance %q started (run=%s, mqtt=%s)\n", cfg.Instance.Name, paths.RunSock, paths.MQTTSock)
		return nil
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()
	res, err := cl.Reload(context.Background(), cfg.ConfigPath)
	if err != nil {
		return err
	}
	changes := append([]daemon.ReloadChange(nil), res.Changes...)
	sort.Slice(changes, func(i, j int) bool { return changes[i].AgentID < changes[j].AgentID })
	fmt.Printf("aed instance %q already running (run=%s, mqtt=%s)\n", cfg.Instance.Name, paths.RunSock, paths.MQTTSock)
	for _, ch := range changes {
		fmt.Printf("agent %s max_turns: %d -> %d\n", ch.AgentID, ch.OldMaxTurns, ch.NewMaxTurns)
	}
	return nil
}

func cmdDown(args []string) error {
	explicit := ""
	if len(args) > 0 {
		explicit = args[0]
	}
	_, cfg, paths, err := resolveConfigAndPaths(explicit)
	if err != nil {
		return err
	}
	if !daemon.IsRunning(paths) {
		if err := waitForDaemonStop(paths, 5*time.Second); err != nil {
			return err
		}
		fmt.Printf("aed instance %q is not running\n", cfg.Instance.Name)
		return nil
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Down(context.Background()); err != nil {
		return err
	}
	if err := waitForDaemonStop(paths, 5*time.Second); err != nil {
		return err
	}
	fmt.Printf("aed instance %q stopped\n", cfg.Instance.Name)
	return nil
}

func waitForDaemonStop(paths config.Paths, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		held, err := daemon.InstanceLockHeld(paths.LockFile)
		if err != nil {
			return fmt.Errorf("probe daemon lock: %w", err)
		}
		if !held {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("timed out after %s waiting for daemon lock %s to be released", timeout, paths.LockFile)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func cmdStatus(args []string) error {
	explicit := ""
	verbose := false
	for _, arg := range args {
		switch {
		case arg == "--verbose":
			verbose = true
		case strings.HasPrefix(arg, "-"):
			return fmt.Errorf("unknown status option %q", arg)
		case explicit == "":
			explicit = arg
		default:
			return fmt.Errorf("usage: aed status [--verbose] [config.toml]")
		}
	}
	_, cfg, paths, err := resolveConfigAndPaths(explicit)
	if err != nil {
		return err
	}
	if !daemon.IsRunning(paths) {
		fmt.Printf("instance: %s (stopped)\n", cfg.Instance.Name)
		return nil
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()

	var st *daemon.StatusResult
	if verbose {
		st, err = cl.StatusVerbose(context.Background())
	} else {
		st, err = cl.Status(context.Background())
	}
	if err != nil {
		return err
	}
	masterStr := "(none)"
	if st.Master != nil {
		masterStr = fmt.Sprintf("%s (epoch=%d)", st.Master.Holder, st.Master.Epoch)
	}
	fmt.Printf("instance: %s | master: %s | seq: %d | flatlined: %v\n", st.Instance, masterStr, st.LatestSeq, st.Flatlined)
	fmt.Printf("sockets:  run=%s mqtt=%s\n\n", paths.RunSock, paths.MQTTSock)

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "AGENT\tPRESET\tSTATE\tTURNS\tHOST\tWORKTREE\tBRANCH")
	for _, ag := range st.Agents {
		state := ag.State
		if state == "idle" && ag.ParentID == "" && ag.TurnsUsed >= ag.MaxTurns {
			state = "idle (max_turns)"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d/%d\t%s\t%s\t%s\n",
			ag.ID, ag.Preset, state, ag.TurnsUsed, ag.MaxTurns, ag.Host, ag.WorktreeMode, ag.GitBranch)
	}
	_ = tw.Flush()

	if verbose {
		writeStatusVerbose(os.Stdout, st)
	} else {
		for _, ag := range st.Agents {
			a := st.Adapters[ag.ID]
			if a.RequestedModel != "" {
				fmt.Printf("%s model requested=%q selection=%s\n", ag.ID, a.RequestedModel, a.Selection)
			}
			if a.Stderr != "" {
				fmt.Printf("%s adapter stderr: %q\n", ag.ID, a.Stderr)
			}
		}
	}
	if len(st.Leases) > 0 {
		fmt.Println("\nActive Leases:")
		for _, l := range st.Leases {
			fmt.Printf("  - %s holder=%s epoch=%d scope=%s\n", l.Resource, l.Holder, l.Epoch, l.Scope)
		}
	}
	if len(st.OpenObligations) > 0 {
		fmt.Println("\nOpen Obligations:")
		for _, o := range st.OpenObligations {
			fmt.Printf("  - %s [%s] %s -> %s: %s\n", o.ID, o.Status, o.Issuer, o.Assignee, o.Title)
		}
	}
	if len(st.PendingPermissions) > 0 {
		fmt.Println("\nPending Permissions:")
		for _, p := range st.PendingPermissions {
			fmt.Printf("  - %s agent=%s tool=%s\n", p.ReqID, p.AgentID, p.ToolCall.Title)
		}
	}
	return nil
}

func cmdACP(args []string) error {
	explicit := ""
	if len(args) > 0 {
		explicit = args[0]
	}
	cfgPath, _, paths, err := resolveConfigAndPaths(explicit)
	if err != nil {
		return err
	}
	if _, err := ensureRunning(cfgPath, paths); err != nil {
		return err
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	srv := acpserver.New(cl, os.Stdin, os.Stdout)
	return srv.Serve(ctx)
}

func dialFromFlag(args []string) (*daemon.Client, []string, error) {
	fs := flag.NewFlagSet("aed", flag.ContinueOnError)
	cfgFlag := fs.String("c", "", "path to aed.toml")
	if err := fs.Parse(args); err != nil {
		return nil, nil, err
	}
	_, _, paths, err := resolveConfigAndPaths(*cfgFlag)
	if err != nil {
		return nil, nil, err
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return nil, nil, err
	}
	return cl, fs.Args(), nil
}

func cmdPub(args []string) error {
	cl, rest, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	if len(rest) < 2 {
		return fmt.Errorf("usage: aed pub [-c config.toml] <topic> <json_or_text>")
	}
	topic := rest[0]
	raw := strings.Join(rest[1:], " ")
	payloadJSON := raw
	if !json.Valid([]byte(raw)) {
		b, _ := json.Marshal(raw)
		payloadJSON = string(b)
	}
	seq, ttl, err := cl.Pub(context.Background(), topic, payloadJSON)
	if err != nil {
		return err
	}
	fmt.Printf("published topic=%s seq=%d ttl=%d\n", topic, seq, ttl)
	return nil
}

func cmdSub(args []string) error {
	fs := flag.NewFlagSet("sub", flag.ContinueOnError)
	cfgFlag := fs.String("c", "", "path to aed.toml")
	sinceFlag := fs.Int64("since-seq", 0, "replay events with seq greater than N (use 0 to include all history)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var since *int64
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "since-seq" {
			v := *sinceFlag
			since = &v
		}
	})
	rest := fs.Args()
	filter := "#"
	if len(rest) > 0 {
		filter = rest[0]
	}
	_, _, paths, err := resolveConfigAndPaths(*cfgFlag)
	if err != nil {
		return err
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	stream, err := cl.SubFrom(ctx, filter, since)
	if err != nil {
		return err
	}
	for ev := range stream.Events {
		fmt.Printf("[seq=%d ttl=%d sender=%s] %s %s\n", ev.Seq, ev.GroundingTTL, ev.Sender, ev.Topic, ev.PayloadJSON)
	}
	end := <-stream.Done
	if errors.Is(end.Err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "aed sub: stopped at last cursor seq=%d\n", end.Cursor)
		return nil
	}
	if end.Err != nil {
		return fmt.Errorf("stream ended at last cursor seq=%d: %w", end.Cursor, end.Err)
	}
	return nil
}

func cmdMaster(args []string) error {
	cl, rest, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx := context.Background()
	if len(rest) == 0 {
		l, err := cl.MasterGet(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("master=%s epoch=%d\n", l.Holder, l.Epoch)
		return nil
	}
	if len(rest) == 2 && rest[0] == "set" {
		l, err := cl.MasterSet(ctx, rest[1])
		if err != nil {
			return err
		}
		fmt.Printf("master=%s epoch=%d\n", l.Holder, l.Epoch)
		return nil
	}
	return fmt.Errorf("usage: aed master [set <agent_id>]")
}

func cmdApprove(args []string) error {
	fs := flag.NewFlagSet("approve", flag.ContinueOnError)
	cfgFlag := fs.String("c", "", "path to aed.toml")
	deny := fs.Bool("deny", false, "deny permission request")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rest := fs.Args()
	if len(rest) < 1 {
		return fmt.Errorf("usage: aed approve [-c config.toml] <req_id> [--deny]")
	}
	// Allow --deny after req_id as well
	reqID := rest[0]
	allow := !*deny
	for _, a := range rest[1:] {
		if a == "--deny" {
			allow = false
		}
	}
	_, _, paths, err := resolveConfigAndPaths(*cfgFlag)
	if err != nil {
		return err
	}
	cl, err := daemon.Dial(paths.RunSock)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Approve(context.Background(), reqID, allow, "cli"); err != nil {
		return err
	}
	fmt.Printf("permission %s allow=%v\n", reqID, allow)
	return nil
}

func cmdShock(args []string) error {
	cl, rest, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	if len(rest) < 1 {
		return fmt.Errorf("usage: aed shock [-c config.toml] <agent_id> [message]")
	}
	msg := "manual shock"
	if len(rest) > 1 {
		msg = strings.Join(rest[1:], " ")
	}
	if err := cl.Shock(context.Background(), rest[0], msg); err != nil {
		return err
	}
	fmt.Printf("shocked %s\n", rest[0])
	return nil
}

func cmdFlatline(args []string) error {
	cl, _, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Flatline(context.Background()); err != nil {
		return err
	}
	fmt.Println("instance flatlined")
	return nil
}

func cmdResume(args []string) error {
	cl, _, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	if err := cl.Resume(context.Background()); err != nil {
		return err
	}
	fmt.Println("instance resumed")
	return nil
}

func formatTriggerSeqs(seqs []int64) string {
	if seqs == nil {
		seqs = []int64{}
	}
	b, _ := json.Marshal(seqs)
	return string(b)
}

func cmdInterrupted(args []string) error {
	cl, rest, err := dialFromFlag(args)
	if err != nil {
		return err
	}
	defer cl.Close()
	ctx := context.Background()
	if len(rest) == 0 || (len(rest) == 1 && rest[0] == "list") {
		turns, err := cl.ListInterruptedTurns(ctx)
		if err != nil {
			return err
		}
		if len(turns) == 0 {
			fmt.Println("no pending interrupted turns")
			return nil
		}
		for _, t := range turns {
			fmt.Printf("turn=%d agent=%s trigger_seqs=%s\n", t.ID, t.AgentID, formatTriggerSeqs(t.TriggerSeqs))
			fmt.Printf("  re-dispatch (manual): aed pub inbox/%s '<fresh instructions>'\n", t.AgentID)
		}
		return nil
	}
	if rest[0] == "ack" {
		if len(rest) != 2 {
			return fmt.Errorf("usage: aed interrupted [-c config.toml] ack <turn_id>")
		}
		id, err := strconv.ParseInt(rest[1], 10, 64)
		if err != nil || id <= 0 {
			return fmt.Errorf("invalid turn id %q", rest[1])
		}
		turn, err := cl.AcknowledgeInterruptedTurn(ctx, id)
		if err != nil {
			return err
		}
		fmt.Printf("acknowledged turn=%d agent=%s trigger_seqs=%s\n", turn.ID, turn.AgentID, formatTriggerSeqs(turn.TriggerSeqs))
		fmt.Printf("  re-dispatch (manual): aed pub inbox/%s '<fresh instructions>'\n", turn.AgentID)
		return nil
	}
	return fmt.Errorf("usage: aed interrupted [-c config.toml] [list | ack <turn_id>]")
}

func cmdMCPStdio(args []string) error {
	fs := flag.NewFlagSet("mcp-stdio", flag.ContinueOnError)
	sock := fs.String("sock", "", "path to daemon mcp.sock")
	agent := fs.String("agent", "", "agent id")
	token := fs.String("token", "", "ephemeral agent token (or set AED_MCP_TOKEN)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	tok := *token
	if tok == "" {
		tok = os.Getenv("AED_MCP_TOKEN")
	}
	if *sock == "" || *agent == "" || tok == "" {
		return fmt.Errorf("usage: aed mcp-stdio --sock <sock> --agent <id> [--token <token> | AED_MCP_TOKEN]")
	}
	cl, err := daemon.Dial(*sock)
	if err != nil {
		return err
	}
	defer cl.Close()

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	ctx := context.Background()
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		resp, err := cl.MCPRPC(ctx, *agent, tok, json.RawMessage(line))
		if err != nil {
			// Return JSON-RPC error frame cleanly
			errFrame, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"error":   map[string]any{"code": -32000, "message": err.Error()},
			})
			_, _ = os.Stdout.Write(append(errFrame, '\n'))
			continue
		}
		if len(bytes.TrimSpace(resp)) > 0 && string(bytes.TrimSpace(resp)) != "null" {
			_, _ = os.Stdout.Write(append(resp, '\n'))
		}
	}
	return sc.Err()
}
