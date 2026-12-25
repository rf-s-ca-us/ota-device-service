package state

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// DisplaySnapshot is atomically written to /run/ota-device/state.json for
// zero-dependency read-only consumers such as framebuffer HUD daemons.
type DisplaySnapshot struct {
	State      string `json:"state"`       // idle | upgrading | failed
	FSMState   string `json:"fsm_state"`   // detailed FSM state
	Percent    int    `json:"percent"`     // 0..100
	Step       int    `json:"step"`        // 1..4
	TargetSlot string `json:"target_slot"` // A | B
	Message    string `json:"message"`
	Err1       string `json:"err1"`
	Err2       string `json:"err2"`
	JobID      string `json:"job_id,omitempty"`
	TS         int64  `json:"ts"`
}

// WriteAtomic writes snapshot as JSON via tmp+rename so readers never observe
// partial content.
func WriteAtomic(path string, snap DisplaySnapshot) error {
	if snap.TS == 0 {
		snap.TS = time.Now().Unix()
	}
	if snap.Step < 1 {
		snap.Step = 1
	}
	if snap.Step > 4 {
		snap.Step = 4
	}
	if snap.Percent < 0 {
		snap.Percent = 0
	}
	if snap.Percent > 100 {
		snap.Percent = 100
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
