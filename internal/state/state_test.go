package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteAtomicClampsAndSerializes(t *testing.T) {
	p := filepath.Join(t.TempDir(), "run", "state.json")
	err := WriteAtomic(p, DisplaySnapshot{
		State:      "upgrading",
		FSMState:   "installing",
		Percent:    140,
		Step:       0,
		TargetSlot: "B",
		Message:    "Copying image",
	})
	if err != nil {
		t.Fatalf("WriteAtomic failed: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read written state: %v", err)
	}
	var got DisplaySnapshot
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Percent != 100 || got.Step != 1 || got.TS == 0 {
		t.Fatalf("unexpected clamped values: %+v", got)
	}
}
