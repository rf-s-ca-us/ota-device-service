package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAllowMissingReturnsDefaults(t *testing.T) {
	cfg, err := Load(filepath.Join(t.TempDir(), "nonexistent.json"), true)
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if cfg.SocketPath != "/run/ota-device/otad.sock" {
		t.Fatalf("unexpected default socket path: %s", cfg.SocketPath)
	}
	if cfg.AutoPoll.Enabled {
		t.Fatalf("expected auto_poll disabled by default")
	}
}

func TestLoadMergesOverrides(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.json")
	body := `{
		"data_dir": "/tmp/custom-ota",
		"auto_poll": {"enabled": true, "interval_sec": 60, "manifest_url": "https://example.test/latest.json"},
		"selfcheck": {"retry_max": 2, "retry_wait_sec": 5, "checks": [{"name": "ok", "cmd": "true"}]}
	}`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p, false)
	if err != nil {
		t.Fatalf("load failed: %v", err)
	}
	if cfg.DataDir != "/tmp/custom-ota" {
		t.Fatalf("data_dir=%s", cfg.DataDir)
	}
	if !cfg.AutoPoll.Enabled || cfg.AutoPoll.IntervalSec != 60 {
		t.Fatalf("unexpected auto_poll: %+v", cfg.AutoPoll)
	}
	if len(cfg.SelfCheck.Checks) != 1 || cfg.SelfCheck.Checks[0].Name != "ok" {
		t.Fatalf("unexpected checks: %+v", cfg.SelfCheck.Checks)
	}
	// Unspecified fields keep defaults.
	if cfg.SocketPath != "/run/ota-device/otad.sock" {
		t.Fatalf("default socket_path lost: %s", cfg.SocketPath)
	}
	if cfg.SelfCheck.OnRollbackTimeoutSec != 15 {
		t.Fatalf("expected default on_rollback_timeout_sec=15, got %d", cfg.SelfCheck.OnRollbackTimeoutSec)
	}
}

func TestLoadParsesOnRollbackCmdAndDefaultsTimeout(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.json")
	body := `{"selfcheck": {"on_rollback_cmd": "diagctl capture --trigger ota-rollback"}}`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p, false)
	if err != nil {
		t.Fatalf("load failed: %v", err)
	}
	if cfg.SelfCheck.OnRollbackCmd != "diagctl capture --trigger ota-rollback" {
		t.Fatalf("unexpected on_rollback_cmd: %q", cfg.SelfCheck.OnRollbackCmd)
	}
	if cfg.SelfCheck.OnRollbackTimeoutSec != 15 {
		t.Fatalf("expected default on_rollback_timeout_sec=15, got %d", cfg.SelfCheck.OnRollbackTimeoutSec)
	}
}
