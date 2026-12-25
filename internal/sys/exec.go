package sys

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"os/exec"
	"sync"
)

// Runner abstracts external command execution so the engine can be thoroughly
// unit-tested on any host without touching RAUC or U-Boot.
type Runner interface {
	Run(ctx context.Context, name string, args ...string) (stdout string, stderr string, err error)
	RunStreaming(ctx context.Context, onLine func(line string), name string, args ...string) error
}

// OSRunner executes real commands via os/exec.
type OSRunner struct{}

func (OSRunner) Run(ctx context.Context, name string, args ...string) (string, string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func (OSRunner) RunStreaming(ctx context.Context, onLine func(line string), name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	var mu sync.Mutex
	emit := func(line string) {
		if onLine == nil || line == "" {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		onLine(line)
	}

	var wg sync.WaitGroup
	scanPipe := func(r io.Reader) {
		defer wg.Done()
		sc := bufio.NewScanner(r)
		sc.Split(scanLinesOrCR)
		buf := make([]byte, 0, 64*1024)
		sc.Buffer(buf, 512*1024)
		for sc.Scan() {
			emit(sc.Text())
		}
	}
	wg.Add(2)
	go scanPipe(stdout)
	go scanPipe(stderr)
	wg.Wait()
	return cmd.Wait()
}

// scanLinesOrCR splits tokens on both '\n' and '\r' so RAUC progress updates
// emitted with carriage returns are delivered immediately.
func scanLinesOrCR(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	for i, b := range data {
		if b == '\n' || b == '\r' {
			return i + 1, data[:i], nil
		}
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}
