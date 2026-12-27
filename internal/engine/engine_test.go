package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rf-s-ca-us/ota-device-service/internal/config"
	"github.com/rf-s-ca-us/ota-device-service/internal/sys"
)

type fakeRunner struct {
	mu          sync.Mutex
	calls       []string
	env         map[string]string
	raucJSON    string
	failStream  bool
	failInstall bool
	failCheck   string
	installWait chan struct{}
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{
		env: map[string]string{"upgrade_available": "0", "bootcount": "0"},
		raucJSON: `{
			"compatible": "test-board-v2",
			"booted": "A",
			"boot_primary": "rootfs.0",
			"slots": [
				{"rootfs.0": {"class": "rootfs", "device": "/dev/slot0", "state": "booted", "bootname": "A", "boot_status": "good", "slot_status": {"bundle": {"version": "100-aaaa"}}}},
				{"rootfs.1": {"class": "rootfs", "device": "/dev/slot1", "state": "inactive", "bootname": "B", "boot_status": "good", "slot_status": {"bundle": {"version": "99-0000"}}}}
			]
		}`,
	}
}

func (f *fakeRunner) record(cmd string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, cmd)
}

func (f *fakeRunner) hasCallPrefix(prefix string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if strings.HasPrefix(c, prefix) {
			return true
		}
	}
	return false
}

func (f *fakeRunner) Run(ctx context.Context, name string, args ...string) (string, string, error) {
	full := name + " " + strings.Join(args, " ")
	f.record(full)
	switch name {
	case "fw_printenv":
		f.mu.Lock()
		v := f.env[args[0]]
		f.mu.Unlock()
		return args[0] + "=" + v + "\n", "", nil
	case "fw_setenv":
		f.mu.Lock()
		f.env[args[0]] = args[1]
		f.mu.Unlock()
		return "", "", nil
	case "rauc":
		if len(args) >= 2 && args[0] == "status" && args[1] == "--output-format=json" {
			return f.raucJSON, "", nil
		}
		return "ok\n", "", nil
	case "/bin/sh":
		if len(args) >= 2 && f.failCheck != "" && strings.Contains(args[1], f.failCheck) {
			return "", "check failed", errors.New("exit 1")
		}
		return "", "", nil
	default:
		return "", "", nil
	}
}

func (f *fakeRunner) RunStreaming(ctx context.Context, onLine func(string), name string, args ...string) error {
	full := name + " " + strings.Join(args, " ")
	f.record(full)
	if f.installWait != nil {
		<-f.installWait
	}
	if name == "rauc" && len(args) >= 2 && args[0] == "install" {
		target := args[1]
		if (strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://")) && f.failStream {
			if onLine != nil {
				onLine("streaming network drop")
			}
			return errors.New("streaming failed")
		}
		if f.failInstall {
			return errors.New("signature verification failed")
		}
		if onLine != nil {
			onLine("10% Checking bundle")
			onLine("50% Copying image to rootfs.1")
			onLine("100% Installing done.")
		}
		return nil
	}
	return nil
}

func testConfig(t *testing.T) config.Config {
	dir := t.TempDir()
	verFile := filepath.Join(dir, "ota-version")
	_ = os.WriteFile(verFile, []byte("100-aaaa\n"), 0o644)
	sysConf := filepath.Join(dir, "system.conf")
	_ = os.WriteFile(sysConf, []byte("[system]\ncompatible=test-board-v2\n"), 0o644)
	nbd := filepath.Join(dir, "nbd0")
	_ = os.WriteFile(nbd, []byte("ok"), 0o644)

	cfg := config.Default()
	cfg.SocketPath = filepath.Join(dir, "otad.sock")
	cfg.StateFile = filepath.Join(dir, "state.json")
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.VersionFile = verFile
	cfg.RaucSystemConf = sysConf
	cfg.Install.NBDProbePaths = []string{nbd}
	cfg.SelfCheck = config.SelfCheckConfig{
		RetryMax:     2,
		RetryWaitSec: 1,
		Checks: []config.CheckItem{
			{Name: "link", Cmd: "check_link"},
			{Name: "dns", Cmd: "check_dns"},
		},
	}
	return cfg
}

func noSleep(_ context.Context, _ time.Duration) bool { return true }

func TestBootSelfCheckPassMarksGoodAndPrunes(t *testing.T) {
	cfg := testConfig(t)
	_ = sys.AppendFailedVersion(cfg.FailedVersionsPath(), "95-old")
	_ = sys.AppendFailedVersion(cfg.FailedVersionsPath(), "105-newer")

	fr := newFakeRunner()
	fr.env["upgrade_available"] = "1"

	eng := New(cfg, Options{Runner: fr, SleepFn: noSleep})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng.Start(ctx)
	if err := eng.WaitBootReady(ctx); err != nil {
		t.Fatal(err)
	}
	if !fr.hasCallPrefix("rauc status mark-good") {
		t.Fatal("expected rauc status mark-good")
	}
	if fr.env["upgrade_available"] != "0" {
		t.Fatalf("expected upgrade_available=0, got %q", fr.env["upgrade_available"])
	}
	kept := sys.ReadFailedVersions(cfg.FailedVersionsPath())
	if len(kept) != 1 || kept[0] != "105-newer" {
		t.Fatalf("unexpected failed-versions after prune: %v", kept)
	}
	if st := eng.Status(ctx); st.FSMState != StateIdle {
		t.Fatalf("expected idle after selfcheck pass, got %s", st.FSMState)
	}
}

func TestBootSelfCheckFailureBlacklistsAndRebootsWithoutTouchingEnv(t *testing.T) {
	cfg := testConfig(t)
	fr := newFakeRunner()
	fr.env["upgrade_available"] = "1"
	fr.failCheck = "check_dns"

	eng := New(cfg, Options{Runner: fr, SleepFn: noSleep})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	eng.Start(ctx)
	if err := eng.WaitBootReady(ctx); err != nil {
		t.Fatal(err)
	}
	if fr.hasCallPrefix("rauc status mark-good") {
		t.Fatal("mark-good must not be called when selfcheck fails")
	}
	if fr.hasCallPrefix("fw_setenv") {
		t.Fatal("selfcheck failure must not modify U-Boot env")
	}
	if !fr.hasCallPrefix("systemctl reboot") {
		t.Fatal("expected reboot on permanent selfcheck failure")
	}
	if !sys.ContainsFailedVersion(cfg.FailedVersionsPath(), "100-aaaa") {
		t.Fatal("expected current version added to failed-versions")
	}
	if st := eng.Status(ctx); st.FSMState != StateRebooting {
		t.Fatalf("expected rebooting state to block further writes, got %s", st.FSMState)
	}
}

func TestInstallStreamingFallbackDownloadAndSingleFlight(t *testing.T) {
	payload := []byte("fake-rauc-bundle-bytes")
	sum := sha256.Sum256(payload)
	goodSHA := hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	cfg := testConfig(t)
	fr := newFakeRunner()
	fr.failStream = true

	eng := New(cfg, Options{Runner: fr, HTTPClient: srv.Client(), SleepFn: noSleep})
	ctx := context.Background()
	eng.Start(ctx)
	_ = eng.WaitBootReady(ctx)

	job, err := eng.StartInstall(ctx, InstallRequest{
		Target:        srv.URL + "/update.raucb",
		ExpectVersion: "102-bbbb",
		SHA256:        goodSHA,
		Reboot:        false,
	})
	if err != nil {
		t.Fatalf("StartInstall failed: %v", err)
	}
	eng.Wait()

	got, ok := eng.GetJob(job.ID)
	if !ok || got.State != JobPendingReboot {
		t.Fatalf("expected pending reboot job, got %+v", got)
	}
	if fr.env["bootcount"] != "0" || fr.env["upgrade_available"] != "1" {
		t.Fatalf("expected U-Boot env committed, got %+v", fr.env)
	}
	if !fr.hasCallPrefix("rauc install " + srv.URL) {
		t.Fatal("expected streaming install attempted first")
	}
	if !fr.hasCallPrefix("rauc install " + filepath.Join(cfg.DataDir, "bundle-102-bbbb.raucb")) {
		t.Fatal("expected local fallback install after streaming failure")
	}
	// Cached bundle removed on success.
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "bundle-102-bbbb.raucb")); !os.IsNotExist(err) {
		t.Fatal("expected local downloaded bundle cleaned up after install")
	}
	// While installed_pending_reboot, another install must return ErrBusy.
	if _, err := eng.StartInstall(ctx, InstallRequest{Target: srv.URL + "/x.raucb"}); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected ErrBusy while pending reboot, got %v", err)
	}
}

func TestInstallFailureLeavesEnvUntouched(t *testing.T) {
	cfg := testConfig(t)
	localBundle := filepath.Join(t.TempDir(), "bad.raucb")
	_ = os.WriteFile(localBundle, []byte("bad"), 0o644)

	fr := newFakeRunner()
	fr.failInstall = true

	eng := New(cfg, Options{Runner: fr, SleepFn: noSleep})
	ctx := context.Background()
	eng.Start(ctx)
	_ = eng.WaitBootReady(ctx)

	job, err := eng.StartInstall(ctx, InstallRequest{Target: localBundle, Reboot: true})
	if err != nil {
		t.Fatal(err)
	}
	eng.Wait()

	got, _ := eng.GetJob(job.ID)
	if got.State != JobFailed {
		t.Fatalf("expected failed job, got %s", got.State)
	}
	if fr.hasCallPrefix("fw_setenv") {
		t.Fatal("failed install must NEVER modify U-Boot env")
	}
	if st := eng.Status(ctx); st.FSMState != StateIdle {
		t.Fatalf("expected FSM back to idle after failure, got %s", st.FSMState)
	}
}

func TestTriggerPollGuardsDowngradeAndBlacklist(t *testing.T) {
	var manifest map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(manifest)
	}))
	defer srv.Close()

	cfg := testConfig(t)
	cfg.AutoPoll.ManifestURL = srv.URL + "/latest.json"
	_ = sys.AppendFailedVersion(cfg.FailedVersionsPath(), "103-bad")

	fr := newFakeRunner()
	eng := New(cfg, Options{Runner: fr, HTTPClient: srv.Client(), SleepFn: noSleep})
	ctx := context.Background()
	eng.Start(ctx)
	_ = eng.WaitBootReady(ctx)

	// Older version -> skipped.
	manifest = map[string]string{"version": "99-old", "url": srv.URL + "/99.raucb"}
	res, err := eng.TriggerPoll(ctx)
	if err != nil || res.Action != "skipped" {
		t.Fatalf("expected downgrade skipped, got res=%+v err=%v", res, err)
	}

	// Blacklisted version -> skipped.
	manifest = map[string]string{"version": "103-bad", "url": srv.URL + "/103.raucb"}
	res, err = eng.TriggerPoll(ctx)
	if err != nil || res.Action != "skipped" {
		t.Fatalf("expected blacklisted skipped, got res=%+v err=%v", res, err)
	}
}

func TestLoggingGoesToWritersNotOtadLog(t *testing.T) {
	cfg := testConfig(t)
	localBundle := filepath.Join(t.TempDir(), "bad.raucb")
	_ = os.WriteFile(localBundle, []byte("bad"), 0o644)

	fr := newFakeRunner()
	fr.failInstall = true

	var outBuf, errBuf bytes.Buffer
	prefix := true
	eng := New(cfg, Options{
		Runner:       fr,
		SleepFn:      noSleep,
		LogOut:       &outBuf,
		LogErr:       &errBuf,
		SyslogPrefix: &prefix,
	})
	ctx := context.Background()
	eng.Start(ctx)
	_ = eng.WaitBootReady(ctx)

	job, err := eng.StartInstall(ctx, InstallRequest{Target: localBundle, Reboot: false})
	if err != nil {
		t.Fatal(err)
	}
	eng.Wait()

	if _, err := os.Stat(filepath.Join(cfg.DataDir, "otad.log")); !os.IsNotExist(err) {
		t.Fatalf("otad.log must not be created, stat err=%v", err)
	}
	if !strings.Contains(outBuf.String(), "<6>[INFO] ["+job.ID+"]") {
		t.Fatalf("expected INFO log on LogOut with job id %s, got: %q", job.ID, outBuf.String())
	}
	if !strings.Contains(errBuf.String(), "<3>[ERROR] ["+job.ID+"] FAILED:") {
		t.Fatalf("expected ERROR log on LogErr with job id %s, got: %q", job.ID, errBuf.String())
	}
}

func TestBootSelfCheckFailureRunsOnRollbackCmdBeforeReboot(t *testing.T) {
	cfg := testConfig(t)
	cfg.SelfCheck.OnRollbackCmd = "diagctl capture --trigger ota-rollback"
	cfg.SelfCheck.OnRollbackTimeoutSec = 5

	fr := newFakeRunner()
	fr.env["upgrade_available"] = "1"
	fr.failCheck = "check_dns"

	var errBuf bytes.Buffer
	eng := New(cfg, Options{Runner: fr, SleepFn: noSleep, LogOut: &bytes.Buffer{}, LogErr: &errBuf})
	ctx := context.Background()
	eng.Start(ctx)
	if err := eng.WaitBootReady(ctx); err != nil {
		t.Fatal(err)
	}

	hookIdx, rebootIdx := -1, -1
	for i, c := range fr.calls {
		if c == "/bin/sh -c diagctl capture --trigger ota-rollback" && hookIdx == -1 {
			hookIdx = i
		}
		if c == "systemctl reboot" && rebootIdx == -1 {
			rebootIdx = i
		}
	}
	if hookIdx == -1 {
		t.Fatalf("expected on_rollback_cmd to run, calls=%v", fr.calls)
	}
	if rebootIdx == -1 || hookIdx >= rebootIdx {
		t.Fatalf("expected on_rollback_cmd before reboot (hookIdx=%d rebootIdx=%d), calls=%v", hookIdx, rebootIdx, fr.calls)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "otad.log")); !os.IsNotExist(err) {
		t.Fatalf("otad.log must not be created during selfcheck rollback")
	}
}

func TestBootSelfCheckFailureContinuesRebootWhenOnRollbackCmdFails(t *testing.T) {
	cfg := testConfig(t)
	cfg.SelfCheck.OnRollbackCmd = "failing_diag_hook"
	cfg.SelfCheck.OnRollbackTimeoutSec = 5

	fr := newFakeRunner()
	fr.env["upgrade_available"] = "1"
	fr.failCheck = "failing_diag_hook"
	cfg.SelfCheck.Checks = []config.CheckItem{{Name: "dns", Cmd: "failing_diag_hook_check"}}

	var errBuf bytes.Buffer
	eng := New(cfg, Options{Runner: fr, SleepFn: noSleep, LogOut: &bytes.Buffer{}, LogErr: &errBuf})
	ctx := context.Background()
	eng.Start(ctx)
	if err := eng.WaitBootReady(ctx); err != nil {
		t.Fatal(err)
	}
	if !fr.hasCallPrefix("/bin/sh -c failing_diag_hook") {
		t.Fatalf("expected rollback hook attempted, calls=%v", fr.calls)
	}
	if !fr.hasCallPrefix("systemctl reboot") {
		t.Fatalf("expected reboot to continue despite failing rollback hook, calls=%v", fr.calls)
	}
	if !strings.Contains(errBuf.String(), "on_rollback_cmd failed (continuing rollback)") {
		t.Fatalf("expected warning about hook failure, got: %q", errBuf.String())
	}
}
