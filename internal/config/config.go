package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const DefaultConfigPath = "/etc/ota-device/config.json"

// AutoPollConfig controls autonomous remote manifest polling.
type AutoPollConfig struct {
	Enabled      bool   `json:"enabled"`
	BootDelaySec int    `json:"boot_delay_sec"`
	IntervalSec  int    `json:"interval_sec"`
	ManifestURL  string `json:"manifest_url"`
}

// InstallConfig controls RAUC bundle installation behavior.
type InstallConfig struct {
	PreferStreaming bool     `json:"prefer_streaming"`
	NBDProbePaths   []string `json:"nbd_probe_paths"`
	TimeoutSec      int      `json:"timeout_sec"`
	DownloadSec     int      `json:"download_timeout_sec"`
	PreRebootCmd    string   `json:"pre_reboot_cmd"`
}

// CheckItem defines a single post-upgrade self-check command.
type CheckItem struct {
	Name string `json:"name"`
	Cmd  string `json:"cmd"`
}

// SelfCheckConfig controls post-upgrade boot verification.
type SelfCheckConfig struct {
	RetryMax             int         `json:"retry_max"`
	RetryWaitSec         int         `json:"retry_wait_sec"`
	OnRollbackCmd        string      `json:"on_rollback_cmd,omitempty"`
	OnRollbackTimeoutSec int         `json:"on_rollback_timeout_sec,omitempty"`
	Checks               []CheckItem `json:"checks"`
}

// Config is the hardware-agnostic runtime configuration injected per board.
type Config struct {
	SocketPath     string          `json:"socket_path"`
	StateFile      string          `json:"state_file"`
	DataDir        string          `json:"data_dir"`
	VersionFile    string          `json:"version_file"`
	RaucSystemConf string          `json:"rauc_system_conf"`
	AutoPoll       AutoPollConfig  `json:"auto_poll"`
	Install        InstallConfig   `json:"install"`
	SelfCheck      SelfCheckConfig `json:"selfcheck"`
}

// Default returns safe, board-neutral defaults.
func Default() Config {
	return Config{
		SocketPath:     "/run/ota-device/otad.sock",
		StateFile:      "/run/ota-device/state.json",
		DataDir:        "/var/lib/containers/ota",
		VersionFile:    "/etc/ota-version",
		RaucSystemConf: "/etc/rauc/system.conf",
		AutoPoll: AutoPollConfig{
			Enabled:      false,
			BootDelaySec: 300,
			IntervalSec:  900,
		},
		Install: InstallConfig{
			PreferStreaming: true,
			NBDProbePaths:   []string{"/sys/module/nbd", "/dev/nbd0"},
			TimeoutSec:      1800,
			DownloadSec:     1200,
		},
		SelfCheck: SelfCheckConfig{
			RetryMax:             3,
			RetryWaitSec:         30,
			OnRollbackTimeoutSec: 15,
		},
	}
}

// Load reads a JSON config file and merges it over defaults.
// If path is empty, DefaultConfigPath is used. If the file does not exist and
// allowMissing is true, defaults are returned.
func Load(path string, allowMissing bool) (Config, error) {
	cfg := Default()
	if path == "" {
		path = DefaultConfigPath
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && allowMissing {
			return cfg, nil
		}
		return cfg, fmt.Errorf("read config %s: %w", path, err)
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate normalizes and checks invariants on the loaded configuration.
func (c *Config) Validate() error {
	if c.SocketPath == "" {
		return errors.New("socket_path must not be empty")
	}
	if c.StateFile == "" {
		return errors.New("state_file must not be empty")
	}
	if c.DataDir == "" {
		return errors.New("data_dir must not be empty")
	}
	if c.AutoPoll.IntervalSec <= 0 {
		c.AutoPoll.IntervalSec = 900
	}
	if c.AutoPoll.BootDelaySec < 0 {
		c.AutoPoll.BootDelaySec = 0
	}
	if c.Install.TimeoutSec <= 0 {
		c.Install.TimeoutSec = 1800
	}
	if c.Install.DownloadSec <= 0 {
		c.Install.DownloadSec = 1200
	}
	if c.SelfCheck.RetryMax <= 0 {
		c.SelfCheck.RetryMax = 1
	}
	if c.SelfCheck.RetryWaitSec < 0 {
		c.SelfCheck.RetryWaitSec = 0
	}
	if c.SelfCheck.OnRollbackTimeoutSec <= 0 {
		c.SelfCheck.OnRollbackTimeoutSec = 15
	}
	return nil
}

func (c Config) FailedVersionsPath() string {
	return filepath.Join(c.DataDir, "failed-versions")
}
