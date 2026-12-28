package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
)

type Config struct {
	ConfigPath string                  `toml:"-"`
	Instance   InstanceConfig          `toml:"instance"`
	MQTT       MQTTConfig              `toml:"mqtt"`
	Presets    map[string]PresetConfig `toml:"presets"`
	Agents     map[string]AgentConfig  `toml:"agents"`
}

type InstanceConfig struct {
	Name                     string `toml:"name"`
	Workspace                string `toml:"workspace"`
	WorkspaceAbs             string `toml:"-"`
	InitialMaster            string `toml:"initial_master"`
	MaxGroundingTTL          int    `toml:"max_grounding_ttl"`
	WakeDebounceMS           int    `toml:"wake_debounce_ms"`
	DefaultLeaseTTLSec       int    `toml:"default_lease_ttl_sec"`
	AllowAgentMasterTransfer bool   `toml:"allow_agent_master_transfer"`
	MaxConcurrentTurns       int    `toml:"max_concurrent_turns"`
	MaxTotalTurns            int    `toml:"max_total_turns"`
}

type MQTTConfig struct {
	UnixSocket          bool     `toml:"-"`
	UnixSocketRaw       *bool    `toml:"unix_socket"`
	TCPListen           string   `toml:"tcp_listen"`
	GroundingPrincipals []string `toml:"grounding_principals"`
}

type PresetConfig struct {
	Command      string   `toml:"command"`
	Args         []string `toml:"args"`
	MCPTransport string   `toml:"mcp_transport"` // "stdio" (default) | "acp" | "auto"
}

type SubscriptionConfig struct {
	Filter string `toml:"filter" json:"filter"`
	Wake   bool   `toml:"wake" json:"wake"`
}

type AgentConfig struct {
	ID              string               `toml:"-"`
	Preset          string               `toml:"preset"`
	Model           string               `toml:"model"`
	Autostart       bool                 `toml:"autostart"`
	Worktree        string               `toml:"worktree"`
	PermissionMode  string               `toml:"permission_mode"`
	MaxTurns        int                  `toml:"max_turns"`
	Instructions    string               `toml:"instructions"`
	Host            string               `toml:"host"`
	RemoteWorkspace string               `toml:"remote_workspace"`
	RemoteAEDBin    string               `toml:"remote_aed_bin"`
	SSHArgs         []string             `toml:"ssh_args"`
	Capabilities    []string             `toml:"capabilities"`
	Subscriptions   []SubscriptionConfig `toml:"subscriptions"`
}

type Paths struct {
	WorkspaceAbs  string
	StateDir      string
	StateDB       string
	LockFile      string
	WorktreesDir  string
	MQTTTokenFile string
	RunLink       string
	RuntimeDir    string
	RunSock       string
	MCPSock       string
	MQTTSock      string
}

func Load(path string) (*Config, error) {
	absCfg, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	var cfg Config
	if _, err := toml.DecodeFile(absCfg, &cfg); err != nil {
		return nil, fmt.Errorf("decode %s: %w", absCfg, err)
	}
	cfg.ConfigPath = absCfg

	if cfg.Instance.Name == "" {
		cfg.Instance.Name = filepath.Base(filepath.Dir(absCfg))
	}
	if cfg.Instance.Workspace == "" {
		cfg.Instance.Workspace = "."
	}
	ws := cfg.Instance.Workspace
	if !filepath.IsAbs(ws) {
		ws = filepath.Join(filepath.Dir(absCfg), ws)
	}
	wsAbs, err := filepath.Abs(ws)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace: %w", err)
	}
	cfg.Instance.WorkspaceAbs = wsAbs

	if cfg.Instance.MaxGroundingTTL <= 0 {
		cfg.Instance.MaxGroundingTTL = 8
	}
	if cfg.Instance.WakeDebounceMS <= 0 {
		cfg.Instance.WakeDebounceMS = 500
	}
	if cfg.Instance.DefaultLeaseTTLSec <= 0 {
		cfg.Instance.DefaultLeaseTTLSec = 900
	}
	if cfg.Instance.MaxConcurrentTurns < 0 {
		return nil, fmt.Errorf("instance.max_concurrent_turns must be >= 0")
	}
	if cfg.Instance.MaxTotalTurns < 0 {
		return nil, fmt.Errorf("instance.max_total_turns must be >= 0")
	}

	if cfg.MQTT.UnixSocketRaw == nil {
		cfg.MQTT.UnixSocket = true
	} else {
		cfg.MQTT.UnixSocket = *cfg.MQTT.UnixSocketRaw
	}
	if cfg.MQTT.GroundingPrincipals == nil {
		cfg.MQTT.GroundingPrincipals = []string{"ext:*"}
	}

	if len(cfg.Agents) == 0 {
		return nil, fmt.Errorf("config must define at least one agent under [agents.*]")
	}
	if cfg.Instance.InitialMaster == "" {
		return nil, fmt.Errorf("instance.initial_master is required")
	}
	if _, ok := cfg.Agents[cfg.Instance.InitialMaster]; !ok {
		return nil, fmt.Errorf("instance.initial_master %q is not defined in [agents]", cfg.Instance.InitialMaster)
	}

	for name, pr := range cfg.Presets {
		if pr.MCPTransport == "" {
			pr.MCPTransport = "stdio"
		}
		if pr.MCPTransport != "stdio" && pr.MCPTransport != "acp" && pr.MCPTransport != "auto" {
			return nil, fmt.Errorf("preset %q has invalid mcp_transport %q (want stdio, acp, or auto)", name, pr.MCPTransport)
		}
		cfg.Presets[name] = pr
	}

	for id, ag := range cfg.Agents {
		ag.ID = id
		if _, ok := cfg.Presets[ag.Preset]; !ok {
			return nil, fmt.Errorf("agent %q references unknown preset %q", id, ag.Preset)
		}
		if ag.Worktree == "" {
			ag.Worktree = "shared"
		}
		if ag.Worktree != "shared" && ag.Worktree != "isolated" {
			return nil, fmt.Errorf("agent %q has invalid worktree mode %q (want shared or isolated)", id, ag.Worktree)
		}
		if ag.PermissionMode == "" {
			ag.PermissionMode = "delegate"
		}
		if ag.PermissionMode != "auto_worktree" && ag.PermissionMode != "delegate" && ag.PermissionMode != "deny" {
			return nil, fmt.Errorf("agent %q has invalid permission_mode %q", id, ag.PermissionMode)
		}
		if ag.MaxTurns <= 0 {
			ag.MaxTurns = 200
		}
		if ag.Host == "" {
			ag.Host = "local"
		}
		if ag.Host != "local" {
			if !strings.HasPrefix(ag.Host, "ssh://") {
				return nil, fmt.Errorf("agent %q host %q must be 'local' or 'ssh://...'", id, ag.Host)
			}
			if ag.RemoteWorkspace == "" {
				return nil, fmt.Errorf("remote agent %q requires remote_workspace", id)
			}
			if ag.RemoteAEDBin == "" {
				ag.RemoteAEDBin = "aed"
			}
		}
		cfg.Agents[id] = ag
	}

	return &cfg, nil
}

func ResolvePaths(workspaceAbs string) (Paths, error) {
	abs, err := filepath.Abs(workspaceAbs)
	if err != nil {
		return Paths{}, fmt.Errorf("abs workspace: %w", err)
	}
	sum := sha256.Sum256([]byte(abs))
	hash16 := hex.EncodeToString(sum[:])[:16]

	rtBase := os.Getenv("XDG_RUNTIME_DIR")
	if rtBase == "" {
		rtBase = filepath.Join(os.TempDir(), fmt.Sprintf("aed-%d", os.Getuid()))
	}
	rtDir := filepath.Join(rtBase, "aed", hash16)
	// Enforce Linux sun_path 108-byte limit even when XDG_RUNTIME_DIR is unusually long.
	if len(filepath.Join(rtDir, "mqtt.sock")) > 100 {
		rtDir = filepath.Join(os.TempDir(), fmt.Sprintf("aed-%d", os.Getuid()), hash16)
	}
	stateDir := filepath.Join(abs, ".aed")
	if info, err := os.Lstat(stateDir); err == nil {
		if !info.IsDir() {
			return Paths{}, fmt.Errorf("state directory must be a real directory: %s", stateDir)
		}
	} else if !os.IsNotExist(err) {
		return Paths{}, err
	}

	return Paths{
		WorkspaceAbs:  abs,
		StateDir:      stateDir,
		StateDB:       filepath.Join(stateDir, "state.db"),
		LockFile:      filepath.Join(stateDir, "lock"),
		WorktreesDir:  filepath.Join(stateDir, "worktrees"),
		MQTTTokenFile: filepath.Join(stateDir, "mqtt.token"),
		RunLink:       filepath.Join(stateDir, "run"),
		RuntimeDir:    rtDir,
		RunSock:       filepath.Join(rtDir, "run.sock"),
		MCPSock:       filepath.Join(rtDir, "mcp.sock"),
		MQTTSock:      filepath.Join(rtDir, "mqtt.sock"),
	}, nil
}

// FindConfig locates aed.toml given an optional explicit path.
func FindConfig(explicit string) (string, error) {
	if explicit != "" {
		return filepath.Abs(explicit)
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := wd
	for {
		cand := filepath.Join(dir, "aed.toml")
		if _, err := os.Stat(cand); err == nil {
			return cand, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "", fmt.Errorf("aed.toml not found in %s or any parent directory", wd)
}
