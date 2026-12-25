package api

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rf-s-ca-us/ota-device-service/internal/config"
	"github.com/rf-s-ca-us/ota-device-service/internal/engine"
)

type blockingRunner struct {
	gate chan struct{}
}

func (b *blockingRunner) Run(_ context.Context, name string, args ...string) (string, string, error) {
	if name == "fw_printenv" {
		return args[0] + "=0\n", "", nil
	}
	if name == "rauc" && len(args) >= 2 && args[0] == "status" && args[1] == "--output-format=json" {
		return `{"compatible":"test-v2","booted":"A","boot_primary":"rootfs.0","slots":[{"rootfs.0":{"class":"rootfs","bootname":"A","boot_status":"good","slot_status":{"bundle":{"version":"100-a"}}}},{"rootfs.1":{"class":"rootfs","bootname":"B","boot_status":"good","slot_status":{"bundle":{"version":"99-z"}}}}]}`, "", nil
	}
	return "", "", nil
}

func (b *blockingRunner) RunStreaming(_ context.Context, onLine func(string), _ string, _ ...string) error {
	if onLine != nil {
		onLine("25% Checking bundle")
	}
	<-b.gate
	if onLine != nil {
		onLine("100% Installing done.")
	}
	return nil
}

func TestUDSConcurrentStatusNotBlockedAndWriteReturns409(t *testing.T) {
	dir := t.TempDir()
	bundle := filepath.Join(dir, "v1.raucb")
	_ = os.WriteFile(bundle, []byte("bundle"), 0o644)

	cfg := config.Default()
	cfg.SocketPath = filepath.Join(dir, "otad.sock")
	cfg.StateFile = filepath.Join(dir, "state.json")
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.VersionFile = filepath.Join(dir, "ota-version")
	_ = os.WriteFile(cfg.VersionFile, []byte("100-a\n"), 0o644)

	br := &blockingRunner{gate: make(chan struct{})}
	eng := engine.New(cfg, engine.Options{
		Runner:  br,
		SleepFn: func(context.Context, time.Duration) bool { return true },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := NewServer(cfg.SocketPath, eng)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown(context.Background())
	eng.Start(ctx)
	_ = eng.WaitBootReady(ctx)

	// Verify 0600 permissions on unix socket.
	info, err := os.Stat(cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 socket perms, got %o", info.Mode().Perm())
	}

	client := NewClient(cfg.SocketPath)

	// 1. Start install -> 202 Accepted.
	code, raw, err := client.DoJSON(ctx, http.MethodPost, "/v1/install", engine.InstallRequest{
		Target: bundle,
		Reboot: false,
	})
	if err != nil || code != http.StatusAccepted {
		t.Fatalf("expected 202, got code=%d raw=%s err=%v", code, string(raw), err)
	}

	// 2. While install is blocked in RAUC, GET /v1/status responds immediately.
	code, raw, err = client.DoJSON(ctx, http.MethodGet, "/v1/status", nil)
	if err != nil || code != http.StatusOK {
		t.Fatalf("status failed while busy: code=%d err=%v", code, err)
	}
	var st engine.StatusResponse
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	if !st.Busy || st.FSMState != engine.StateInstalling {
		t.Fatalf("expected busy installing status, got %+v", st)
	}

	// 3. Second concurrent install -> 409 Conflict.
	code, _, err = client.DoJSON(ctx, http.MethodPost, "/v1/install", engine.InstallRequest{
		Target: bundle,
		Reboot: false,
	})
	if err != nil || code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for concurrent install, got code=%d err=%v", code, err)
	}

	close(br.gate)
	eng.Wait()
}
