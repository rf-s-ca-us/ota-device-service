package sys

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunNumberOf(t *testing.T) {
	cases := map[string]int{
		"114-d232a803":      114,
		"114-d232a803-v1.1": 114,
		"0":                 0,
		"":                  0,
		"abc-123":           0,
	}
	for in, want := range cases {
		if got := RunNumberOf(in); got != want {
			t.Errorf("RunNumberOf(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestFailedVersionsLifecycle(t *testing.T) {
	p := filepath.Join(t.TempDir(), "failed-versions")
	if err := AppendFailedVersion(p, "110-aaaa"); err != nil {
		t.Fatal(err)
	}
	if err := AppendFailedVersion(p, "115-bbbb"); err != nil {
		t.Fatal(err)
	}
	if err := AppendFailedVersion(p, "115-bbbb"); err != nil {
		t.Fatal(err)
	}
	if !ContainsFailedVersion(p, "115-bbbb") {
		t.Fatal("expected 115-bbbb in failed versions")
	}
	if err := PruneFailedVersions(p, "112-cccc"); err != nil {
		t.Fatal(err)
	}
	got := ReadFailedVersions(p)
	if len(got) != 1 || got[0] != "115-bbbb" {
		t.Fatalf("expected only [115-bbbb] after prune, got %v", got)
	}
}

func TestParseRaucStatusJSON(t *testing.T) {
	sample := `{
		"compatible": "lubancat-rk3566-v2",
		"booted": "A",
		"boot_primary": "rootfs.1",
		"slots": [
			{"rootfs.0": {"class": "rootfs", "device": "/dev/mmcblk0p4", "state": "booted", "bootname": "A", "boot_status": "good", "slot_status": {"bundle": {"version": "114-v1.0"}}}},
			{"rootfs.1": {"class": "rootfs", "device": "/dev/mmcblk0p5", "state": "inactive", "bootname": "B", "boot_status": "good", "slot_status": {"bundle": {"version": "115-v1.1"}}}},
			{"boot.0":   {"class": "boot",   "device": "/dev/mmcblk0p2", "state": "active"}}
		]
	}`
	st, err := ParseRaucStatusJSON(sample)
	if err != nil {
		t.Fatal(err)
	}
	if st.BootedSlot != "A" || st.NextBootSlot != "B" || st.RunningVer != "114-v1.0" {
		t.Fatalf("unexpected parsed status: %+v", st)
	}
	if len(st.Slots) != 2 {
		t.Fatalf("expected 2 rootfs slots, got %d", len(st.Slots))
	}
}

func TestEnrichRaucStatusFromCentral(t *testing.T) {
	dir := t.TempDir()
	centralDir := filepath.Join(dir, "rauc-data")
	if err := os.MkdirAll(centralDir, 0o755); err != nil {
		t.Fatal(err)
	}
	centralContent := `
[slot.rootfs.0]
bundle.version=114-d232a803-v1.0
installed.timestamp=2026-12-12T05:17:51Z

[slot.rootfs.1]
bundle.version=122-f8b8ccff
installed.timestamp=2026-12-25T09:23:41Z
`
	if err := os.WriteFile(filepath.Join(centralDir, "central.raucs"), []byte(centralContent), 0o644); err != nil {
		t.Fatal(err)
	}

	st := RaucStatus{
		BootedSlot: "B",
		Slots: map[string]SlotInfo{
			"A": {Name: "rootfs.0", BootName: "A"},
			"B": {Name: "rootfs.1", BootName: "B"},
		},
	}
	EnrichRaucStatusFromCentral(&st, dir)
	if st.RunningVer != "122-f8b8ccff" {
		t.Fatalf("expected RunningVer=122-f8b8ccff, got %q", st.RunningVer)
	}
	if st.Slots["A"].BundleVersion != "114-d232a803-v1.0" || st.Slots["B"].InstalledTS != "2026-12-25T09:23:41Z" {
		t.Fatalf("unexpected enriched slots: %+v", st.Slots)
	}
}

func TestParseProgressAndStep(t *testing.T) {
	pct, msg, ok := ParseProgressLine("  43% Copying image to rootfs.1 ")
	if !ok || pct != 43 || msg != "Copying image to rootfs.1" {
		t.Fatalf("unexpected progress: ok=%v pct=%d msg=%q", ok, pct, msg)
	}
	if step := MapStep(pct, msg); step != 2 {
		t.Fatalf("expected step 2, got %d", step)
	}
	if step := MapStep(100, "Installing done."); step != 4 {
		t.Fatalf("expected step 4, got %d", step)
	}
}

func TestProbeRemoteBundleManifest(t *testing.T) {
	payload := strings.Repeat("X", 1024) + "\ncompatible=lubancat-rk3566-v2\nversion=120-deadbeef\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "1075")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	c, v, err := ProbeRemoteBundleManifest(context.Background(), srv.Client(), srv.URL+"/update.raucb")
	if err != nil {
		t.Fatal(err)
	}
	if c != "lubancat-rk3566-v2" || v != "120-deadbeef" {
		t.Fatalf("got compat=%q ver=%q", c, v)
	}
}
