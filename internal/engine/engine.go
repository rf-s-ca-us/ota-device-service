package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rf-s-ca-us/ota-device-service/internal/config"
	"github.com/rf-s-ca-us/ota-device-service/internal/state"
	"github.com/rf-s-ca-us/ota-device-service/internal/sys"
)

const Version = "0.1.0"

// FSM states.
const (
	StateBootCheck     = "boot_check"
	StateSelfChecking  = "selfchecking"
	StateIdle          = "idle"
	StateInstalling    = "installing"
	StateSwitching     = "switching"
	StatePendingReboot = "installed_pending_reboot"
	StateRebooting     = "rebooting"
)

// Job states.
const (
	JobRunning       = "running"
	JobSucceeded     = "succeeded"
	JobFailed        = "failed"
	JobPendingReboot = "installed_pending_reboot"
	JobRebooting     = "rebooting"
)

var (
	ErrBusy       = errors.New("ota engine busy")
	ErrBadRequest = errors.New("invalid request")
)

// Job tracks one install, switch-slot, or reboot operation.
type Job struct {
	ID            string   `json:"id"`
	Kind          string   `json:"kind"` // install | switch | reboot | selfcheck
	State         string   `json:"state"`
	Stage         string   `json:"stage"`
	Percent       int      `json:"percent"`
	Step          int      `json:"step"`
	Source        string   `json:"source,omitempty"`
	Target        string   `json:"target,omitempty"`
	TargetSlot    string   `json:"target_slot,omitempty"`
	ExpectVersion string   `json:"expect_version,omitempty"`
	Reboot        bool     `json:"reboot"`
	CreatedAt     int64    `json:"created_at"`
	UpdatedAt     int64    `json:"updated_at"`
	FinishedAt    int64    `json:"finished_at,omitempty"`
	Error         string   `json:"error,omitempty"`
	ExitCode      int      `json:"exit_code"`
	Log           []string `json:"log"`
}

func (j *Job) clone() *Job {
	if j == nil {
		return nil
	}
	cp := *j
	if j.Log != nil {
		cp.Log = make([]string, len(j.Log))
		copy(cp.Log, j.Log)
	}
	return &cp
}

// InstallRequest describes a POST /v1/install payload.
type InstallRequest struct {
	Target           string `json:"target"` // URL or local file path
	ExpectCompatible string `json:"expect_compatible,omitempty"`
	ExpectVersion    string `json:"expect_version,omitempty"`
	SHA256           string `json:"sha256,omitempty"`
	Reboot           bool   `json:"reboot"`
	Force            bool   `json:"force,omitempty"`
	Source           string `json:"source,omitempty"`
}

// SwitchSlotRequest describes a POST /v1/switch-slot payload.
type SwitchSlotRequest struct {
	TargetSlot string `json:"target_slot"` // A | B
	Reboot     bool   `json:"reboot"`
	Force      bool   `json:"force,omitempty"`
	Source     string `json:"source,omitempty"`
}

// PollResult summarizes one manifest check cycle.
type PollResult struct {
	Action        string `json:"action"` // skipped | started | error
	Reason        string `json:"reason,omitempty"`
	LocalVersion  string `json:"local_version,omitempty"`
	RemoteVersion string `json:"remote_version,omitempty"`
	JobID         string `json:"job_id,omitempty"`
}

// StatusResponse is returned by GET /v1/status and `otactl status --json`.
type StatusResponse struct {
	ServiceVersion string                 `json:"service_version"`
	FSMState       string                 `json:"fsm_state"`
	Busy           bool                   `json:"busy"`
	Compatible     string                 `json:"compatible"`
	OTAVersion     string                 `json:"ota_version"`
	BootID         string                 `json:"boot_id"`
	UptimeSec      string                 `json:"uptime_sec,omitempty"`
	DataAvailKB    uint64                 `json:"data_avail_kb"`
	BootedSlot     string                 `json:"booted_slot"`
	BootPrimary    string                 `json:"boot_primary"`
	NextBootSlot   string                 `json:"next_boot_slot"`
	RunningVersion string                 `json:"running_version"`
	Slots          map[string]sys.SlotInfo `json:"slots"`
	Env            map[string]string      `json:"env"`
	FailedVersions []string               `json:"failed_versions"`
	AutoPoll       config.AutoPollConfig  `json:"auto_poll"`
	ActiveJob      *Job                   `json:"active_job"`
	LastJob        *Job                   `json:"last_job,omitempty"`
}

// Engine is the single-flight OTA state machine daemon core.
type Engine struct {
	cfg        config.Config
	runner     sys.Runner
	httpClient *http.Client
	nowFn      func() time.Time
	sleepFn    func(ctx context.Context, d time.Duration) bool

	mu        sync.RWMutex
	fsmState  string
	activeJob *Job
	lastJob   *Job
	jobs      map[string]*Job
	jobOrder  []string

	bootDone chan struct{}
	wg       sync.WaitGroup

	logMu        sync.Mutex
	logOut       io.Writer
	logErr       io.Writer
	syslogPrefix bool
}

// Options allows tests to inject deterministic hooks.
type Options struct {
	Runner       sys.Runner
	HTTPClient   *http.Client
	NowFn        func() time.Time
	SleepFn      func(ctx context.Context, d time.Duration) bool
	LogOut       io.Writer
	LogErr       io.Writer
	SyslogPrefix *bool
}

func New(cfg config.Config, opts Options) *Engine {
	runner := opts.Runner
	if runner == nil {
		runner = sys.OSRunner{}
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}
	sleepFn := opts.SleepFn
	if sleepFn == nil {
		sleepFn = func(ctx context.Context, d time.Duration) bool {
			if d <= 0 {
				return true
			}
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return false
			case <-t.C:
				return true
			}
		}
	}
	logOut := opts.LogOut
	if logOut == nil {
		logOut = os.Stdout
	}
	logErr := opts.LogErr
	if logErr == nil {
		logErr = os.Stderr
	}
	syslogPrefix := os.Getenv("JOURNAL_STREAM") != ""
	if opts.SyslogPrefix != nil {
		syslogPrefix = *opts.SyslogPrefix
	}
	return &Engine{
		cfg:          cfg,
		runner:       runner,
		httpClient:   client,
		nowFn:        nowFn,
		sleepFn:      sleepFn,
		fsmState:     StateBootCheck,
		jobs:         make(map[string]*Job),
		bootDone:     make(chan struct{}),
		logOut:       logOut,
		logErr:       logErr,
		syslogPrefix: syslogPrefix,
	}
}

// Start executes boot_check (and post-upgrade selfcheck if upgrade_available=1)
// and launches the optional background auto_poll loop.
func (e *Engine) Start(ctx context.Context) {
	_ = os.MkdirAll(e.cfg.DataDir, 0o755)
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.runBootSequence(ctx)
		close(e.bootDone)
		if e.cfg.AutoPoll.Enabled && e.cfg.AutoPoll.ManifestURL != "" {
			e.runAutoPollLoop(ctx)
		}
	}()
}

// WaitBootReady blocks until boot_check (and any boot selfcheck) completes or ctx expires.
func (e *Engine) WaitBootReady(ctx context.Context) error {
	select {
	case <-e.bootDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Wait stops waiting for background worker goroutines (used during graceful shutdown).
func (e *Engine) Wait() {
	e.wg.Wait()
}

func (e *Engine) logEvent(level, msg string) {
	w := e.logOut
	prio := "<6>"
	switch level {
	case "WARN":
		w = e.logErr
		prio = "<4>"
	case "ERROR":
		w = e.logErr
		prio = "<3>"
	default:
		level = "INFO"
	}
	var line string
	if e.syslogPrefix {
		line = fmt.Sprintf("%s[%s] %s\n", prio, level, msg)
	} else {
		line = fmt.Sprintf("[%s] %s\n", level, msg)
	}
	e.logMu.Lock()
	_, _ = io.WriteString(w, line)
	e.logMu.Unlock()
}

func (e *Engine) writeDisplay(snap state.DisplaySnapshot) {
	snap.TS = e.nowFn().Unix()
	_ = state.WriteAtomic(e.cfg.StateFile, snap)
}

func (e *Engine) newJobID(prefix string) string {
	var b [2]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s", e.nowFn().Format("20060102-150405"), prefix, hex.EncodeToString(b[:]))
}

func (e *Engine) recordJobLocked(j *Job) {
	e.jobs[j.ID] = j
	e.jobOrder = append(e.jobOrder, j.ID)
	if len(e.jobOrder) > 32 {
		drop := e.jobOrder[0]
		e.jobOrder = e.jobOrder[1:]
		if e.activeJob == nil || e.activeJob.ID != drop {
			delete(e.jobs, drop)
		}
	}
}

func (e *Engine) appendJobLog(j *Job, msg string) {
	e.appendJobLogLevel(j, "INFO", msg)
}

func (e *Engine) appendJobLogLevel(j *Job, level, msg string) {
	e.logEvent(level, fmt.Sprintf("[%s] %s", j.ID, msg))
	e.mu.Lock()
	defer e.mu.Unlock()
	line := fmt.Sprintf("%s %s", e.nowFn().Format("15:04:05"), msg)
	j.Log = append(j.Log, line)
	if len(j.Log) > 400 {
		j.Log = j.Log[len(j.Log)-400:]
	}
	j.UpdatedAt = e.nowFn().Unix()
}

func (e *Engine) runBootSequence(ctx context.Context) {
	val, err := sys.ReadEnvValue(ctx, e.runner, "upgrade_available")
	if err != nil || strings.TrimSpace(val) != "1" {
		e.mu.Lock()
		e.fsmState = StateIdle
		e.mu.Unlock()
		e.writeDisplay(state.DisplaySnapshot{State: "idle", FSMState: StateIdle, Step: 1})
		return
	}

	job := &Job{
		ID:        e.newJobID("selfcheck"),
		Kind:      "selfcheck",
		State:     JobRunning,
		Stage:     "selfchecking",
		Step:      1,
		Source:    "boot",
		CreatedAt: e.nowFn().Unix(),
		UpdatedAt: e.nowFn().Unix(),
	}
	e.mu.Lock()
	e.fsmState = StateSelfChecking
	e.activeJob = job
	e.recordJobLocked(job)
	e.mu.Unlock()

	e.appendJobLog(job, fmt.Sprintf("upgrade_available=1, starting %d self-checks (retry %dx, wait %ds)",
		len(e.cfg.SelfCheck.Checks), e.cfg.SelfCheck.RetryMax, e.cfg.SelfCheck.RetryWaitSec))

	for _, chk := range e.cfg.SelfCheck.Checks {
		if !e.runSingleCheck(ctx, job, chk) {
			if ctx.Err() != nil {
				return
			}
			curVer := sys.ReadTextFile(e.cfg.VersionFile)
			_ = sys.AppendFailedVersion(e.cfg.FailedVersionsPath(), curVer)
			e.appendJobLogLevel(job, "ERROR", fmt.Sprintf("self-check [%s] failed permanently; recorded %q in failed-versions and rebooting for U-Boot rollback", chk.Name, curVer))
			if hookCmd := strings.TrimSpace(e.cfg.SelfCheck.OnRollbackCmd); hookCmd != "" {
				timeoutSec := e.cfg.SelfCheck.OnRollbackTimeoutSec
				if timeoutSec <= 0 {
					timeoutSec = 15
				}
				e.appendJobLogLevel(job, "WARN", fmt.Sprintf("running on_rollback_cmd (timeout %ds): %s", timeoutSec, hookCmd))
				hookCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
				_, stderr, hookErr := e.runner.Run(hookCtx, "/bin/sh", "-c", hookCmd)
				cancel()
				if hookErr != nil {
					e.appendJobLogLevel(job, "WARN", fmt.Sprintf("on_rollback_cmd failed (continuing rollback): %v (%s)", hookErr, strings.TrimSpace(stderr)))
				}
			}
			e.mu.Lock()
			job.State = JobFailed
			job.Error = fmt.Sprintf("self-check [%s] failed", chk.Name)
			job.FinishedAt = e.nowFn().Unix()
			e.lastJob = job.clone()
			e.fsmState = StateRebooting
			e.mu.Unlock()
			e.writeDisplay(state.DisplaySnapshot{
				State:    "failed",
				FSMState: StateRebooting,
				Step:     1,
				Message:  "OTA SELFCHECK FAILED",
				Err1:     job.Error,
				Err2:     "Rebooting for U-Boot rollback",
				JobID:    job.ID,
			})
			e.triggerSystemReboot(ctx)
			return
		}
	}

	// All checks passed -> mark-good and clear upgrade_available.
	if _, stderr, err := e.runner.Run(ctx, "rauc", "status", "mark-good"); err != nil {
		e.appendJobLogLevel(job, "ERROR", fmt.Sprintf("rauc status mark-good failed: %v (%s)", err, strings.TrimSpace(stderr)))
		e.finishJobToIdle(job, JobFailed, fmt.Sprintf("mark-good failed: %v", err), 1)
		return
	}
	if err := sys.SetEnvValue(ctx, e.runner, "upgrade_available", "0"); err != nil {
		e.appendJobLogLevel(job, "ERROR", fmt.Sprintf("fw_setenv upgrade_available 0 failed: %v", err))
		e.finishJobToIdle(job, JobFailed, err.Error(), 1)
		return
	}
	_ = sys.PruneFailedVersions(e.cfg.FailedVersionsPath(), sys.ReadTextFile(e.cfg.VersionFile))
	e.appendJobLog(job, "all self-checks passed; mark-good complete and upgrade converged")
	e.finishJobToIdle(job, JobSucceeded, "", 0)
	e.writeDisplay(state.DisplaySnapshot{State: "idle", FSMState: StateIdle, Step: 1})
}

func (e *Engine) runSingleCheck(ctx context.Context, job *Job, chk config.CheckItem) bool {
	maxTry := e.cfg.SelfCheck.RetryMax
	if maxTry <= 0 {
		maxTry = 1
	}
	wait := time.Duration(e.cfg.SelfCheck.RetryWaitSec) * time.Second
	for attempt := 1; attempt <= maxTry; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		_, _, err := e.runner.Run(ctx, "/bin/sh", "-c", chk.Cmd)
		if err == nil {
			e.appendJobLog(job, fmt.Sprintf("self-check [%s] passed (attempt %d/%d)", chk.Name, attempt, maxTry))
			return true
		}
		e.appendJobLogLevel(job, "WARN", fmt.Sprintf("self-check [%s] failed (attempt %d/%d)", chk.Name, attempt, maxTry))
		if attempt < maxTry {
			if !e.sleepFn(ctx, wait) {
				return false
			}
		}
	}
	return false
}

func (e *Engine) runAutoPollLoop(ctx context.Context) {
	if !e.sleepFn(ctx, time.Duration(e.cfg.AutoPoll.BootDelaySec)*time.Second) {
		return
	}
	for {
		_, _ = e.TriggerPoll(ctx)
		if !e.sleepFn(ctx, time.Duration(e.cfg.AutoPoll.IntervalSec)*time.Second) {
			return
		}
	}
}

func (e *Engine) finishJobToIdle(job *Job, finalState, errMsg string, exitCode int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	job.State = finalState
	job.Stage = finalState
	job.Error = errMsg
	job.ExitCode = exitCode
	job.FinishedAt = e.nowFn().Unix()
	job.UpdatedAt = job.FinishedAt
	e.lastJob = job.clone()
	if e.activeJob != nil && e.activeJob.ID == job.ID {
		e.activeJob = nil
	}
	if e.fsmState != StateRebooting {
		e.fsmState = StateIdle
	}
}

func (e *Engine) triggerSystemReboot(ctx context.Context) {
	if cmd := strings.TrimSpace(e.cfg.Install.PreRebootCmd); cmd != "" {
		_, _, _ = e.runner.Run(ctx, "/bin/sh", "-c", cmd)
	}
	_, _, _ = e.runner.Run(ctx, "sync")
	_, _, _ = e.runner.Run(ctx, "systemctl", "reboot")
}

// Status returns a complete, non-blocking board + OTA snapshot.
func (e *Engine) Status(ctx context.Context) StatusResponse {
	e.mu.RLock()
	fsm := e.fsmState
	active := e.activeJob.clone()
	last := e.lastJob.clone()
	e.mu.RUnlock()

	raucSt, _ := sys.QueryRaucStatus(ctx, e.runner)
	sys.EnrichRaucStatusFromCentral(&raucSt, e.cfg.DataDir)
	compat := raucSt.Compatible
	if compat == "" {
		compat = sys.ReadSystemCompatible(e.cfg.RaucSystemConf)
	}
	env := sys.ReadEnvSnapshot(ctx, e.runner)

	var availKB uint64
	var stfs syscall.Statfs_t
	if err := syscall.Statfs(e.cfg.DataDir, &stfs); err == nil {
		availKB = (stfs.Bavail * uint64(stfs.Bsize)) / 1024
	}

	uptime := ""
	if raw := sys.ReadTextFile("/proc/uptime"); raw != "" {
		fields := strings.Fields(raw)
		if len(fields) > 0 {
			uptime = fields[0]
		}
	}

	return StatusResponse{
		ServiceVersion: Version,
		FSMState:       fsm,
		Busy:           fsm != StateIdle && fsm != StatePendingReboot,
		Compatible:     compat,
		OTAVersion:     sys.ReadTextFile(e.cfg.VersionFile),
		BootID:         sys.ReadTextFile("/proc/sys/kernel/random/boot_id"),
		UptimeSec:      uptime,
		DataAvailKB:    availKB,
		BootedSlot:     raucSt.BootedSlot,
		BootPrimary:    raucSt.BootPrimary,
		NextBootSlot:   raucSt.NextBootSlot,
		RunningVersion: raucSt.RunningVer,
		Slots:          raucSt.Slots,
		Env:            env,
		FailedVersions: sys.ReadFailedVersions(e.cfg.FailedVersionsPath()),
		AutoPoll:       e.cfg.AutoPoll,
		ActiveJob:      active,
		LastJob:        last,
	}
}

// GetJob returns a copy of a tracked job by ID.
func (e *Engine) GetJob(id string) (*Job, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	j, ok := e.jobs[id]
	if !ok {
		return nil, false
	}
	return j.clone(), true
}

// StartInstall validates and asynchronously launches a single-flight RAUC install.
func (e *Engine) StartInstall(ctx context.Context, req InstallRequest) (*Job, error) {
	req.Target = strings.TrimSpace(req.Target)
	if req.Target == "" {
		return nil, fmt.Errorf("%w: target (url or file path) is required", ErrBadRequest)
	}

	localCompat := sys.ReadSystemCompatible(e.cfg.RaucSystemConf)
	if req.ExpectCompatible != "" && localCompat != "" && req.ExpectCompatible != localCompat {
		return nil, fmt.Errorf("%w: board compatible=%s does not match expected %s", ErrBadRequest, localCompat, req.ExpectCompatible)
	}
	if !req.Force && req.ExpectVersion != "" && sys.ContainsFailedVersion(e.cfg.FailedVersionsPath(), req.ExpectVersion) {
		return nil, fmt.Errorf("%w: version %s is in failed-versions blacklist (use force to override)", ErrBadRequest, req.ExpectVersion)
	}

	raucSt, _ := sys.QueryRaucStatus(ctx, e.runner)
	targetSlot := sys.OtherSlot(raucSt.BootedSlot)

	e.mu.Lock()
	if e.fsmState != StateIdle {
		cur := e.fsmState
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: current state is %s", ErrBusy, cur)
	}
	job := &Job{
		ID:            e.newJobID("install"),
		Kind:          "install",
		State:         JobRunning,
		Stage:         "checking",
		Percent:       1,
		Step:          1,
		Source:        req.Source,
		Target:        req.Target,
		TargetSlot:    targetSlot,
		ExpectVersion: req.ExpectVersion,
		Reboot:        req.Reboot,
		CreatedAt:     e.nowFn().Unix(),
		UpdatedAt:     e.nowFn().Unix(),
	}
	e.fsmState = StateInstalling
	e.activeJob = job
	e.recordJobLocked(job)
	snap := job.clone()
	e.mu.Unlock()

	e.writeDisplay(state.DisplaySnapshot{
		State:      "upgrading",
		FSMState:   StateInstalling,
		Percent:    1,
		Step:       1,
		TargetSlot: targetSlot,
		Message:    "Preparing OTA package...",
		JobID:      snap.ID,
	})

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		runCtx, cancel := context.WithTimeout(context.Background(), time.Duration(e.cfg.Install.TimeoutSec)*time.Second)
		defer cancel()
		e.executeInstall(runCtx, job, req, localCompat)
	}()

	return snap, nil
}

func (e *Engine) executeInstall(ctx context.Context, job *Job, req InstallRequest, localCompat string) {
	isURL := strings.HasPrefix(req.Target, "http://") || strings.HasPrefix(req.Target, "https://")
	e.appendJobLog(job, fmt.Sprintf("install job started: target=%s slot=%s reboot=%v", req.Target, job.TargetSlot, req.Reboot))

	if isURL && (req.ExpectCompatible != "" || req.ExpectVersion != "") {
		bc, bv, err := sys.ProbeRemoteBundleManifest(ctx, e.httpClient, req.Target)
		if err == nil && (bc != "" || bv != "") {
			e.appendJobLog(job, fmt.Sprintf("remote manifest probe: compatible=%s version=%s", bc, bv))
			if req.ExpectCompatible != "" && bc != "" && bc != req.ExpectCompatible {
				e.failInstall(job, fmt.Sprintf("bundle compatible=%s != expected %s", bc, req.ExpectCompatible))
				return
			}
			if localCompat != "" && bc != "" && bc != localCompat {
				e.failInstall(job, fmt.Sprintf("bundle compatible=%s != board %s", bc, localCompat))
				return
			}
			if req.ExpectVersion != "" && bv != "" && bv != req.ExpectVersion {
				e.failInstall(job, fmt.Sprintf("bundle version=%s != expected %s", bv, req.ExpectVersion))
				return
			}
		}
	}

	e.updateJobProgress(job, "installing", 5, 1, "Installing bundle...")

	installed := false
	if isURL {
		if e.cfg.Install.PreferStreaming && sys.NBDAvailable(e.cfg.Install.NBDProbePaths) {
			e.appendJobLog(job, "NBD available, attempting streaming rauc install")
			if err := e.runRaucInstall(ctx, job, req.Target); err == nil {
				installed = true
			} else {
				e.appendJobLogLevel(job, "WARN", fmt.Sprintf("streaming install failed (%v), falling back to local download", err))
			}
		} else {
			e.appendJobLog(job, "streaming disabled or NBD unavailable, downloading bundle locally")
		}
		if !installed {
			localPath, err := e.downloadBundle(ctx, job, req.Target, req.SHA256, req.ExpectVersion)
			if err != nil {
				e.failInstall(job, err.Error())
				return
			}
			if err := e.runRaucInstall(ctx, job, localPath); err != nil {
				e.failInstall(job, fmt.Sprintf("local rauc install failed: %v", err))
				return
			}
			_ = os.Remove(localPath)
			installed = true
		}
	} else {
		if _, err := os.Stat(req.Target); err != nil {
			e.failInstall(job, fmt.Sprintf("bundle file not found: %s", req.Target))
			return
		}
		if err := e.runRaucInstall(ctx, job, req.Target); err != nil {
			e.failInstall(job, fmt.Sprintf("rauc install failed: %v", err))
			return
		}
		installed = true
	}

	if !installed {
		e.failInstall(job, "rauc install did not complete")
		return
	}

	// Commit U-Boot A/B rollback counters ONLY after RAUC install succeeds.
	e.appendJobLog(job, "rauc install succeeded; committing bootcount=0 and upgrade_available=1")
	if err := sys.SetEnvValue(ctx, e.runner, "bootcount", "0"); err != nil {
		e.failInstall(job, err.Error())
		return
	}
	if err := sys.SetEnvValue(ctx, e.runner, "upgrade_available", "1"); err != nil {
		e.failInstall(job, err.Error())
		return
	}

	if req.Reboot {
		e.mu.Lock()
		job.State = JobRebooting
		job.Stage = "rebooting"
		job.Percent = 100
		job.Step = 4
		job.UpdatedAt = e.nowFn().Unix()
		e.fsmState = StateRebooting
		e.mu.Unlock()
		e.writeDisplay(state.DisplaySnapshot{
			State:      "upgrading",
			FSMState:   StateRebooting,
			Percent:    100,
			Step:       4,
			TargetSlot: job.TargetSlot,
			Message:    "Rebooting into new slot...",
			JobID:      job.ID,
		})
		e.appendJobLog(job, "triggering system reboot")
		e.sleepFn(ctx, 2*time.Second)
		e.triggerSystemReboot(ctx)
		return
	}

	e.mu.Lock()
	job.State = JobPendingReboot
	job.Stage = "installed_pending_reboot"
	job.Percent = 100
	job.Step = 4
	job.FinishedAt = e.nowFn().Unix()
	job.UpdatedAt = job.FinishedAt
	e.lastJob = job.clone()
	e.activeJob = nil
	e.fsmState = StatePendingReboot
	e.mu.Unlock()
	e.writeDisplay(state.DisplaySnapshot{
		State:      "idle",
		FSMState:   StatePendingReboot,
		Percent:    100,
		Step:       4,
		TargetSlot: job.TargetSlot,
		Message:    "Installed; awaiting reboot",
		JobID:      job.ID,
	})
	e.appendJobLog(job, "install complete; awaiting manual reboot")
}

func (e *Engine) runRaucInstall(ctx context.Context, job *Job, target string) error {
	return e.runner.RunStreaming(ctx, func(line string) {
		line = strings.TrimSpace(line)
		if line == "" {
			return
		}
		e.appendJobLog(job, line)
		if pct, msg, ok := sys.ParseProgressLine(line); ok {
			step := sys.MapStep(pct, msg)
			e.updateJobProgress(job, "installing", pct, step, msg)
		}
	}, "rauc", "install", target)
}

func (e *Engine) updateJobProgress(job *Job, stage string, pct, step int, msg string) {
	e.mu.Lock()
	if pct > job.Percent {
		job.Percent = pct
	}
	if step > job.Step {
		job.Step = step
	}
	job.Stage = stage
	job.UpdatedAt = e.nowFn().Unix()
	curPct := job.Percent
	curStep := job.Step
	targetSlot := job.TargetSlot
	e.mu.Unlock()

	e.writeDisplay(state.DisplaySnapshot{
		State:      "upgrading",
		FSMState:   StateInstalling,
		Percent:    curPct,
		Step:       curStep,
		TargetSlot: targetSlot,
		Message:    msg,
		JobID:      job.ID,
	})
}

func (e *Engine) failInstall(job *Job, errMsg string) {
	e.appendJobLogLevel(job, "ERROR", "FAILED: "+errMsg)
	e.writeDisplay(state.DisplaySnapshot{
		State:      "failed",
		FSMState:   StateIdle,
		Percent:    0,
		Step:       1,
		TargetSlot: job.TargetSlot,
		Message:    "OTA FAILED",
		Err1:       errMsg,
		Err2:       "Boot env left untouched",
		JobID:      job.ID,
	})
	e.finishJobToIdle(job, JobFailed, errMsg, 1)
}

func (e *Engine) downloadBundle(ctx context.Context, job *Job, rawURL, expectedSHA, verTag string) (string, error) {
	name := "bundle.raucb"
	if verTag != "" {
		safe := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '.' || r == '_' {
				return r
			}
			return '_'
		}, verTag)
		name = "bundle-" + safe + ".raucb"
	}
	dest := filepath.Join(e.cfg.DataDir, name)
	if expectedSHA != "" {
		if ok, _ := verifyFileSHA256(dest, expectedSHA); ok {
			e.appendJobLog(job, "reusing verified cached bundle "+dest)
			return dest, nil
		}
		_ = os.Remove(dest)
	}

	dlCtx, cancel := context.WithTimeout(ctx, time.Duration(e.cfg.Install.DownloadSec)*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(dlCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", fmt.Errorf("download request: %w", err)
	}
	dlClient := &http.Client{Transport: e.httpClient.Transport}
	resp, err := dlClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("download bundle: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("download bundle HTTP %d", resp.StatusCode)
	}

	tmp := dest + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return "", fmt.Errorf("create temp bundle: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(f, h), resp.Body); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return "", fmt.Errorf("write bundle: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if expectedSHA != "" && !strings.EqualFold(gotSHA, strings.TrimSpace(expectedSHA)) {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("bundle sha256 mismatch: got %s want %s", gotSHA, expectedSHA)
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	e.appendJobLog(job, "downloaded bundle to "+dest)
	return dest, nil
}

func verifyFileSHA256(path, want string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false, err
	}
	return strings.EqualFold(hex.EncodeToString(h.Sum(nil)), strings.TrimSpace(want)), nil
}

// StartSwitchSlot marks the alternate slot active via RAUC and optionally reboots.
func (e *Engine) StartSwitchSlot(ctx context.Context, req SwitchSlotRequest) (*Job, error) {
	slotName, err := sys.SlotNameForBootName(req.TargetSlot)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	target := strings.ToUpper(strings.TrimSpace(req.TargetSlot))
	raucSt, err := sys.QueryRaucStatus(ctx, e.runner)
	if err != nil {
		return nil, fmt.Errorf("query rauc status: %w", err)
	}
	if !req.Force {
		if raucSt.BootedSlot == target {
			return nil, fmt.Errorf("%w: slot %s is already active", ErrBadRequest, target)
		}
		if s, ok := raucSt.Slots[target]; !ok || s.BootStatus != "good" {
			return nil, fmt.Errorf("%w: target slot %s boot_status is not good", ErrBadRequest, target)
		}
	}

	e.mu.Lock()
	if e.fsmState != StateIdle {
		cur := e.fsmState
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: current state is %s", ErrBusy, cur)
	}
	job := &Job{
		ID:         e.newJobID("switch"),
		Kind:       "switch",
		State:      JobRunning,
		Stage:      "switching",
		Percent:    50,
		Step:       3,
		Source:     req.Source,
		Target:     "slot:" + target,
		TargetSlot: target,
		Reboot:     req.Reboot,
		CreatedAt:  e.nowFn().Unix(),
		UpdatedAt:  e.nowFn().Unix(),
	}
	e.fsmState = StateSwitching
	e.activeJob = job
	e.recordJobLocked(job)
	snap := job.clone()
	e.mu.Unlock()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		runCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		e.appendJobLog(job, fmt.Sprintf("rauc status mark-active %s", slotName))
		if _, stderr, err := e.runner.Run(runCtx, "rauc", "status", "mark-active", slotName); err != nil {
			e.appendJobLogLevel(job, "ERROR", fmt.Sprintf("mark-active failed: %v (%s)", err, strings.TrimSpace(stderr)))
			e.finishJobToIdle(job, JobFailed, fmt.Sprintf("mark-active failed: %v", err), 1)
			return
		}
		if req.Reboot {
			e.mu.Lock()
			job.State = JobRebooting
			job.Stage = "rebooting"
			job.Percent = 100
			job.Step = 4
			e.fsmState = StateRebooting
			e.mu.Unlock()
			e.appendJobLog(job, "slot switched; rebooting")
			e.sleepFn(runCtx, 2*time.Second)
			e.triggerSystemReboot(runCtx)
			return
		}
		e.appendJobLog(job, "slot switched; manual reboot pending")
		e.finishJobToIdle(job, JobSucceeded, "", 0)
	}()

	return snap, nil
}

// StartReboot triggers a controlled reboot from idle or installed_pending_reboot.
func (e *Engine) StartReboot(ctx context.Context, source string) (*Job, error) {
	e.mu.Lock()
	if e.fsmState != StateIdle && e.fsmState != StatePendingReboot {
		cur := e.fsmState
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: current state is %s", ErrBusy, cur)
	}
	job := &Job{
		ID:        e.newJobID("reboot"),
		Kind:      "reboot",
		State:     JobRebooting,
		Stage:     "rebooting",
		Percent:   100,
		Step:      4,
		Source:    source,
		Reboot:    true,
		CreatedAt: e.nowFn().Unix(),
		UpdatedAt: e.nowFn().Unix(),
	}
	e.fsmState = StateRebooting
	e.activeJob = job
	e.recordJobLocked(job)
	snap := job.clone()
	e.mu.Unlock()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		runCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		e.appendJobLog(job, "reboot requested")
		e.sleepFn(runCtx, time.Second)
		e.triggerSystemReboot(runCtx)
	}()

	return snap, nil
}

// TriggerPoll fetches the configured latest.json manifest and initiates an
// install only if remote run_number > local run_number and not blacklisted.
func (e *Engine) TriggerPoll(ctx context.Context) (PollResult, error) {
	manifestURL := strings.TrimSpace(e.cfg.AutoPoll.ManifestURL)
	if manifestURL == "" {
		return PollResult{Action: "skipped", Reason: "manifest_url not configured"}, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return PollResult{Action: "error", Reason: err.Error()}, err
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return PollResult{Action: "error", Reason: err.Error()}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err = fmt.Errorf("manifest HTTP %d", resp.StatusCode)
		return PollResult{Action: "error", Reason: err.Error()}, err
	}
	var manifest struct {
		Version string `json:"version"`
		URL     string `json:"url"`
		SHA256  string `json:"sha256"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&manifest); err != nil {
		return PollResult{Action: "error", Reason: err.Error()}, err
	}
	if manifest.Version == "" || manifest.URL == "" {
		return PollResult{Action: "skipped", Reason: "manifest missing version or url"}, nil
	}

	localVer := sys.ReadTextFile(e.cfg.VersionFile)
	if sys.ContainsFailedVersion(e.cfg.FailedVersionsPath(), manifest.Version) {
		return PollResult{
			Action:        "skipped",
			Reason:        "remote version is in failed-versions blacklist",
			LocalVersion:  localVer,
			RemoteVersion: manifest.Version,
		}, nil
	}
	remoteRun := sys.RunNumberOf(manifest.Version)
	localRun := sys.RunNumberOf(localVer)
	if remoteRun <= localRun {
		reason := "already up to date"
		if remoteRun < localRun {
			reason = "remote version older than local (downgrade blocked by auto-poll)"
		}
		return PollResult{
			Action:        "skipped",
			Reason:        reason,
			LocalVersion:  localVer,
			RemoteVersion: manifest.Version,
		}, nil
	}

	job, err := e.StartInstall(ctx, InstallRequest{
		Target:        manifest.URL,
		ExpectVersion: manifest.Version,
		SHA256:        manifest.SHA256,
		Reboot:        true,
		Source:        "auto_poll",
	})
	if err != nil {
		return PollResult{
			Action:        "error",
			Reason:        err.Error(),
			LocalVersion:  localVer,
			RemoteVersion: manifest.Version,
		}, err
	}
	return PollResult{
		Action:        "started",
		LocalVersion:  localVer,
		RemoteVersion: manifest.Version,
		JobID:         job.ID,
	}, nil
}
