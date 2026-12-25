package sys

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// RunNumberOf extracts the integer prefix before '-' (e.g. "114-d232a803" -> 114).
// Empty or non-numeric prefixes return 0.
func RunNumberOf(version string) int {
	v := strings.TrimSpace(version)
	if idx := strings.IndexByte(v, '-'); idx >= 0 {
		v = v[:idx]
	}
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// ReadTextFile returns the trimmed contents of a small text file, or "" on error.
func ReadTextFile(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// ReadEnvValue queries U-Boot environment via fw_printenv.
func ReadEnvValue(ctx context.Context, r Runner, key string) (string, error) {
	out, stderr, err := r.Run(ctx, "fw_printenv", key)
	if err != nil {
		return "", fmt.Errorf("fw_printenv %s: %w (%s)", key, err, strings.TrimSpace(stderr))
	}
	line := strings.TrimSpace(out)
	if idx := strings.IndexByte(line, '='); idx >= 0 {
		return strings.TrimSpace(line[idx+1:]), nil
	}
	return line, nil
}

// SetEnvValue writes a U-Boot environment variable via fw_setenv.
func SetEnvValue(ctx context.Context, r Runner, key, value string) error {
	_, stderr, err := r.Run(ctx, "fw_setenv", key, value)
	if err != nil {
		return fmt.Errorf("fw_setenv %s=%s: %w (%s)", key, value, err, strings.TrimSpace(stderr))
	}
	return nil
}

// ReadEnvSnapshot collects standard A/B U-Boot variables (best-effort).
func ReadEnvSnapshot(ctx context.Context, r Runner) map[string]string {
	keys := []string{"upgrade_available", "bootcount", "bootlimit", "BOOT_ORDER", "BOOT_A_LEFT", "BOOT_B_LEFT"}
	res := make(map[string]string, len(keys))
	for _, k := range keys {
		if v, err := ReadEnvValue(ctx, r, k); err == nil {
			res[k] = v
		}
	}
	return res
}

// ReadFailedVersions returns deduplicated lines from failed-versions.
func ReadFailedVersions(path string) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	seen := make(map[string]struct{})
	var out []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if _, ok := seen[line]; !ok {
			seen[line] = struct{}{}
			out = append(out, line)
		}
	}
	return out
}

// ContainsFailedVersion reports whether target is listed in failed-versions.
func ContainsFailedVersion(path, target string) bool {
	if target == "" {
		return false
	}
	for _, v := range ReadFailedVersions(path) {
		if v == target {
			return true
		}
	}
	return false
}

// AppendFailedVersion appends version to failed-versions (creating parent dirs).
func AppendFailedVersion(path, version string) error {
	version = strings.TrimSpace(version)
	if version == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if ContainsFailedVersion(path, version) {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintln(f, version)
	return err
}

// PruneFailedVersions removes stale entries whose run_number <= currentVersion's
// run_number, keeping newer entries (and non-numeric entries) intact.
func PruneFailedVersions(path, currentVersion string) error {
	items := ReadFailedVersions(path)
	if len(items) == 0 {
		return nil
	}
	cur := RunNumberOf(currentVersion)
	var kept []string
	for _, item := range items {
		rn := RunNumberOf(item)
		if rn == 0 || rn > cur {
			kept = append(kept, item)
		}
	}
	sort.Strings(kept)
	var body string
	if len(kept) > 0 {
		body = strings.Join(kept, "\n") + "\n"
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(body), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
