package sys

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// SlotInfo summarizes one A/B bootable rootfs slot from `rauc status`.
type SlotInfo struct {
	Name          string `json:"name"`
	BootName      string `json:"bootname"`
	State         string `json:"state"`
	BootStatus    string `json:"boot_status"`
	BundleVersion string `json:"bundle_version"`
	InstalledTS   string `json:"installed_timestamp"`
	Device        string `json:"device"`
}

// RaucStatus holds parsed board slot state from `rauc status --output-format=json`.
type RaucStatus struct {
	Compatible    string              `json:"compatible"`
	BootedSlot    string              `json:"booted_slot"`     // A | B
	BootPrimary   string              `json:"boot_primary"`    // rootfs.0 | rootfs.1
	NextBootSlot  string              `json:"next_boot_slot"`  // A | B
	RunningVer    string              `json:"running_version"` // booted slot bundle version
	Slots         map[string]SlotInfo `json:"slots"`           // keyed by "A", "B"
}

// ParseRaucStatusJSON parses the JSON emitted by `rauc status --output-format=json`.
func ParseRaucStatusJSON(raw string) (RaucStatus, error) {
	var doc struct {
		Compatible  string              `json:"compatible"`
		Booted      string              `json:"booted"`
		BootPrimary string              `json:"boot_primary"`
		Slots       []map[string]struct {
			Class      string `json:"class"`
			Device     string `json:"device"`
			State      string `json:"state"`
			BootName   string `json:"bootname"`
			BootStatus string `json:"boot_status"`
			SlotStatus struct {
				Bundle struct {
					Version string `json:"version"`
				} `json:"bundle"`
				Installed struct {
					Timestamp string `json:"timestamp"`
				} `json:"installed"`
			} `json:"slot_status"`
		} `json:"slots"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return RaucStatus{}, fmt.Errorf("parse rauc status json: %w", err)
	}
	res := RaucStatus{
		Compatible:  doc.Compatible,
		BootedSlot:  strings.ToUpper(doc.Booted),
		BootPrimary: doc.BootPrimary,
		Slots:       make(map[string]SlotInfo),
	}
	for _, entry := range doc.Slots {
		for name, s := range entry {
			if s.Class != "rootfs" || s.BootName == "" {
				continue
			}
			bn := strings.ToUpper(s.BootName)
			info := SlotInfo{
				Name:          name,
				BootName:      bn,
				State:         s.State,
				BootStatus:    s.BootStatus,
				BundleVersion: s.SlotStatus.Bundle.Version,
				InstalledTS:   s.SlotStatus.Installed.Timestamp,
				Device:        s.Device,
			}
			res.Slots[bn] = info
			if name == doc.BootPrimary {
				res.NextBootSlot = bn
			}
			if bn == res.BootedSlot {
				res.RunningVer = info.BundleVersion
			}
		}
	}
	if res.NextBootSlot == "" {
		res.NextBootSlot = res.BootedSlot
	}
	return res, nil
}

// ParseCentralRaucStatus parses RAUC's central.raucs INI-style file into
// slot section -> key -> value (e.g. "slot.rootfs.0" -> {"bundle.version": "..."}).
func ParseCentralRaucStatus(raw string) map[string]map[string]string {
	out := make(map[string]map[string]string)
	var cur string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			cur = strings.TrimSpace(line[1 : len(line)-1])
			if _, ok := out[cur]; !ok {
				out[cur] = make(map[string]string)
			}
			continue
		}
		if cur == "" {
			continue
		}
		if idx := strings.IndexByte(line, '='); idx > 0 {
			k := strings.TrimSpace(line[:idx])
			v := strings.TrimSpace(line[idx+1:])
			out[cur][k] = v
		}
	}
	return out
}

// EnrichRaucStatusFromCentral fills missing BundleVersion / InstalledTS / RunningVer
// from RAUC's persistent central.raucs (used by RAUC 1.15+ data-directory mode).
func EnrichRaucStatusFromCentral(st *RaucStatus, dataDir string) {
	if st == nil || dataDir == "" {
		return
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "rauc-data", "central.raucs"))
	if err != nil {
		return
	}
	central := ParseCentralRaucStatus(string(raw))
	for bn, slot := range st.Slots {
		sec := central["slot."+slot.Name]
		if sec == nil {
			sec = central[slot.Name]
		}
		if sec == nil {
			continue
		}
		if slot.BundleVersion == "" && sec["bundle.version"] != "" {
			slot.BundleVersion = sec["bundle.version"]
		}
		if slot.InstalledTS == "" && sec["installed.timestamp"] != "" {
			slot.InstalledTS = sec["installed.timestamp"]
		}
		st.Slots[bn] = slot
		if bn == st.BootedSlot && st.RunningVer == "" && slot.BundleVersion != "" {
			st.RunningVer = slot.BundleVersion
		}
	}
}

// QueryRaucStatus runs `rauc status --output-format=json` and parses it.
func QueryRaucStatus(ctx context.Context, r Runner) (RaucStatus, error) {
	out, stderr, err := r.Run(ctx, "rauc", "status", "--output-format=json")
	if err != nil {
		return RaucStatus{}, fmt.Errorf("rauc status: %w (%s)", err, strings.TrimSpace(stderr))
	}
	return ParseRaucStatusJSON(out)
}

// ReadSystemCompatible extracts `compatible=...` from /etc/rauc/system.conf.
func ReadSystemCompatible(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "compatible=") {
			return strings.TrimSpace(strings.TrimPrefix(line, "compatible="))
		}
	}
	return ""
}

// NBDAvailable checks whether any configured NBD probe path exists.
func NBDAvailable(paths []string) bool {
	for _, p := range paths {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

// OtherSlot returns the alternate A/B bootname.
func OtherSlot(slot string) string {
	if strings.EqualFold(slot, "B") {
		return "A"
	}
	return "B"
}

// SlotNameForBootName maps A/B to RAUC rootfs slot names.
func SlotNameForBootName(bootName string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(bootName)) {
	case "A":
		return "rootfs.0", nil
	case "B":
		return "rootfs.1", nil
	default:
		return "", fmt.Errorf("invalid slot %q: must be A or B", bootName)
	}
}

var pctLineRe = regexp.MustCompile(`^\s*(\d+)%\s+(.*)$`)

// ParseProgressLine extracts percentage and message from a RAUC stdout line.
func ParseProgressLine(line string) (pct int, msg string, ok bool) {
	m := pctLineRe.FindStringSubmatch(line)
	if m == nil {
		return 0, "", false
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, "", false
	}
	if n < 0 {
		n = 0
	}
	if n > 100 {
		n = 100
	}
	return n, strings.TrimSpace(m[2]), true
}

// MapStep maps raw RAUC progress percentage & message to monotonic step (1..4).
func MapStep(pct int, msg string) int {
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "installing done") && pct >= 100:
		return 4
	case strings.Contains(low, "marking") || strings.Contains(low, "updating slots done") || pct >= 96:
		return 3
	case strings.Contains(low, "updating slots") || strings.Contains(low, "checking slot") ||
		strings.Contains(low, "copying image") || strings.Contains(low, "rootfs.") ||
		strings.Contains(low, "boot.") || pct >= 40:
		return 2
	default:
		return 1
	}
}

// ProbeRemoteBundleManifest fetches the trailing 64 KiB of a verity RAUC bundle
// to read its embedded compatible and version fields before invoking rauc.
// Non-verity or servers without Range support return empty strings without error.
func ProbeRemoteBundleManifest(ctx context.Context, client *http.Client, url string) (compat string, version string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return "", "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", err
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.ContentLength <= 0 {
		return "", "", nil
	}
	total := resp.ContentLength
	start := total - 65536
	if start < 0 {
		start = 0
	}
	rreq, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", "", err
	}
	rreq.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, total-1))
	rresp, err := client.Do(rreq)
	if err != nil {
		return "", "", err
	}
	defer rresp.Body.Close()
	if rresp.StatusCode != http.StatusPartialContent && rresp.StatusCode != http.StatusOK {
		return "", "", nil
	}
	tail, err := io.ReadAll(io.LimitReader(rresp.Body, 128*1024))
	if err != nil {
		return "", "", err
	}
	for _, line := range strings.Split(string(tail), "\n") {
		line = strings.TrimSpace(strings.Trim(line, "\r\x00"))
		if compat == "" && strings.HasPrefix(line, "compatible=") {
			compat = strings.TrimSpace(strings.TrimPrefix(line, "compatible="))
		}
		if version == "" && strings.HasPrefix(line, "version=") {
			version = strings.TrimSpace(strings.TrimPrefix(line, "version="))
		}
	}
	return compat, version, nil
}
