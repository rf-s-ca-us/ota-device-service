package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/rf-s-ca-us/ota-device-service/internal/api"
	"github.com/rf-s-ca-us/ota-device-service/internal/config"
	"github.com/rf-s-ca-us/ota-device-service/internal/engine"
)

func Run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("otactl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	sock := fs.String("socket", "", "path to otad unix socket")
	cfgPath := fs.String("config", config.DefaultConfigPath, "path to config.json (used to resolve socket_path)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	rest := fs.Args()
	if len(rest) == 0 {
		usage(stderr)
		return 2
	}

	socketPath := *sock
	if socketPath == "" {
		cfg, _ := config.Load(*cfgPath, true)
		socketPath = cfg.SocketPath
	}
	client := api.NewClient(socketPath)
	ctx := context.Background()

	switch rest[0] {
	case "version":
		fmt.Fprintln(stdout, engine.Version)
		return 0
	case "healthz":
		return simpleGet(ctx, client, "/v1/healthz", stdout, stderr)
	case "status":
		return cmdStatus(ctx, client, rest[1:], stdout, stderr)
	case "install":
		return cmdInstall(ctx, client, rest[1:], stdout, stderr)
	case "switch-slot":
		return cmdSwitchSlot(ctx, client, rest[1:], stdout, stderr)
	case "reboot":
		return cmdReboot(ctx, client, rest[1:], stdout, stderr)
	case "poll":
		return cmdPoll(ctx, client, stdout, stderr)
	case "job":
		return cmdJob(ctx, client, rest[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command: %s\n", rest[0])
		usage(stderr)
		return 2
	}
}

func usage(w io.Writer) {
	fmt.Fprintln(w, `Usage: otactl [--socket PATH] [--config PATH] <command> [args]

Commands:
  status [--json]
  install <url|file> [--expect-compat COMPAT] [--expect-version VER] [--sha256 HEX] [--no-reboot] [--force] [--source SRC] [--wait]
  switch-slot <A|B> [--no-reboot] [--force] [--source SRC]
  reboot [--source SRC]
  poll
  job <job_id> [--follow]
  healthz
  version`)
}

func simpleGet(ctx context.Context, client *api.Client, path string, stdout, stderr io.Writer) int {
	code, raw, err := client.DoJSON(ctx, "GET", path, nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprint(stdout, string(raw))
	if code >= 200 && code < 300 {
		return 0
	}
	return 1
}

func cmdStatus(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	code, raw, err := client.DoJSON(ctx, "GET", "/v1/status", nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if code != 200 || *asJSON {
		fmt.Fprint(stdout, string(raw))
		if code == 200 {
			return 0
		}
		return 1
	}
	var st engine.StatusResponse
	if err := json.Unmarshal(raw, &st); err != nil {
		fmt.Fprint(stdout, string(raw))
		return 0
	}
	fmt.Fprintf(stdout, "state:      %s (busy=%v)\n", st.FSMState, st.Busy)
	fmt.Fprintf(stdout, "compatible: %s\n", st.Compatible)
	fmt.Fprintf(stdout, "slot:       booted=%s next=%s running=%s\n", st.BootedSlot, st.NextBootSlot, st.RunningVersion)
	fmt.Fprintf(stdout, "ota-ver:    %s\n", st.OTAVersion)
	fmt.Fprintf(stdout, "auto-poll:  enabled=%v\n", st.AutoPoll.Enabled)
	if st.ActiveJob != nil {
		fmt.Fprintf(stdout, "active-job: %s (%s %s %d%%)\n", st.ActiveJob.ID, st.ActiveJob.Kind, st.ActiveJob.Stage, st.ActiveJob.Percent)
	}
	return 0
}

func cmdInstall(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("install", flag.ContinueOnError)
	fs.SetOutput(stderr)
	expectCompat := fs.String("expect-compat", "", "expected RAUC compatible string")
	expectVer := fs.String("expect-version", "", "expected bundle version")
	sha := fs.String("sha256", "", "expected sha256 hex for fallback download")
	noReboot := fs.Bool("no-reboot", false, "do not reboot automatically after install")
	force := fs.Bool("force", false, "override failed-versions blacklist")
	source := fs.String("source", "cli", "request source tag")
	wait := fs.Bool("wait", false, "follow job until terminal state")
	// Allow target before or after flags for operator ergonomics.
	if err := fs.Parse(reorderFlagArgs(args, map[string]bool{
		"--expect-compat": true, "--expect-version": true, "--sha256": true, "--source": true,
		"-expect-compat": true, "-expect-version": true, "-sha256": true, "-source": true,
	})); err != nil {
		return 2
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(stderr, "install requires <url|file>")
		return 2
	}
	req := engine.InstallRequest{
		Target:           fs.Arg(0),
		ExpectCompatible: *expectCompat,
		ExpectVersion:    *expectVer,
		SHA256:           *sha,
		Reboot:           !*noReboot,
		Force:            *force,
		Source:           *source,
	}
	code, raw, err := client.DoJSON(ctx, "POST", "/v1/install", req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprint(stdout, string(raw))
	if code < 200 || code >= 300 {
		return 1
	}
	if !*wait {
		return 0
	}
	var resp struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || resp.JobID == "" {
		return 0
	}
	return followJob(ctx, client, resp.JobID, stdout, stderr)
}

func cmdSwitchSlot(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("switch-slot", flag.ContinueOnError)
	fs.SetOutput(stderr)
	noReboot := fs.Bool("no-reboot", false, "do not reboot after marking slot active")
	force := fs.Bool("force", false, "skip good/active slot guard")
	source := fs.String("source", "cli", "request source tag")
	if err := fs.Parse(reorderFlagArgs(args, map[string]bool{"--source": true, "-source": true})); err != nil {
		return 2
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(stderr, "switch-slot requires <A|B>")
		return 2
	}
	req := engine.SwitchSlotRequest{
		TargetSlot: fs.Arg(0),
		Reboot:     !*noReboot,
		Force:      *force,
		Source:     *source,
	}
	code, raw, err := client.DoJSON(ctx, "POST", "/v1/switch-slot", req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprint(stdout, string(raw))
	if code >= 200 && code < 300 {
		return 0
	}
	return 1
}

func cmdReboot(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("reboot", flag.ContinueOnError)
	fs.SetOutput(stderr)
	source := fs.String("source", "cli", "request source tag")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	code, raw, err := client.DoJSON(ctx, "POST", "/v1/reboot", map[string]string{"source": *source})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprint(stdout, string(raw))
	if code >= 200 && code < 300 {
		return 0
	}
	return 1
}

func cmdPoll(ctx context.Context, client *api.Client, stdout, stderr io.Writer) int {
	code, raw, err := client.DoJSON(ctx, "POST", "/v1/poll", nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprint(stdout, string(raw))
	if code >= 200 && code < 300 {
		return 0
	}
	return 1
}

func cmdJob(ctx context.Context, client *api.Client, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("job", flag.ContinueOnError)
	fs.SetOutput(stderr)
	follow := fs.Bool("follow", false, "poll until terminal state")
	if err := fs.Parse(reorderFlagArgs(args, nil)); err != nil {
		return 2
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(stderr, "job requires <job_id>")
		return 2
	}
	if *follow {
		return followJob(ctx, client, fs.Arg(0), stdout, stderr)
	}
	return simpleGet(ctx, client, "/v1/jobs/"+fs.Arg(0), stdout, stderr)
}

func followJob(ctx context.Context, client *api.Client, jobID string, stdout, stderr io.Writer) int {
	seen := 0
	for {
		code, raw, err := client.DoJSON(ctx, "GET", "/v1/jobs/"+jobID, nil)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if code != 200 {
			fmt.Fprint(stderr, string(raw))
			return 1
		}
		var resp struct {
			Job engine.Job `json:"job"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		for i := seen; i < len(resp.Job.Log); i++ {
			fmt.Fprintln(stdout, resp.Job.Log[i])
		}
		seen = len(resp.Job.Log)
		switch resp.Job.State {
		case engine.JobSucceeded, engine.JobPendingReboot, engine.JobRebooting:
			return 0
		case engine.JobFailed:
			return 1
		}
		time.Sleep(time.Second)
	}
}

// reorderFlagArgs moves flags before positional arguments so Go's stdlib flag
// package accepts `otactl install <url> --no-reboot`.
func reorderFlagArgs(args []string, valueFlags map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if len(a) > 1 && a[0] == '-' {
			flags = append(flags, a)
			if valueFlags[a] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

func Main() {
	os.Exit(Run(os.Args[1:], os.Stdout, os.Stderr))
}
