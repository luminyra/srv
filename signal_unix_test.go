//go:build unix

package srv

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestSignalContextTwoSignals(t *testing.T) {
	if os.Getenv("SRV_SIGNAL_TEST_CHILD") == "1" {
		ctx, stop := SignalContext(t.Context())
		defer stop()
		fmt.Println("listening")
		<-ctx.Done()
		fmt.Println("canceled:", context.Cause(ctx))
		time.Sleep(time.Minute)
		t.Fatal("second signal did not exit")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSignalContextTwoSignals$")
	cmd.Env = append(os.Environ(), "SRV_SIGNAL_TEST_CHILD=1")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(stdout)
	for _, step := range []struct {
		line   string
		signal os.Signal
	}{{"listening", syscall.SIGTERM}, {"canceled: srv: received signal terminated", os.Interrupt}} {
		if !lines.Scan() || lines.Text() != step.line {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("expected %q, got %q (%v)", step.line, lines.Text(), lines.Err())
		}
		if err := cmd.Process.Signal(step.signal); err != nil {
			_ = cmd.Wait()
			t.Fatal(err)
		}
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("second signal succeeded, want exit status 130")
	} else if exit, ok := errors.AsType[*exec.ExitError](err); !ok || exit.ExitCode() != 128+int(syscall.SIGINT) {
		t.Fatalf("expected exit status 130, got %v", err)
	}
}
