//go:build windows

package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"time"
)

// -------------------------------------------------------------------
// Function: configureManagedCmd
// -------------------------------------------------------------------
func configureManagedCmd(cmd *exec.Cmd) {
	// Windows uses default process creation attributes; process-tree shutdown
	// is performed via taskkill /T in gracefulStopProcess and forceKillProcess.
}

// -------------------------------------------------------------------
// Function: gracefulStopProcess
// -------------------------------------------------------------------
func gracefulStopProcess(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	if pid <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tk := exec.CommandContext(ctx, "taskkill", "/T", "/PID", strconv.Itoa(pid))
	return tk.Run()
}

// -------------------------------------------------------------------
// Function: forceKillProcess
// -------------------------------------------------------------------
func forceKillProcess(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	if pid <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tk := exec.CommandContext(ctx, "taskkill", "/T", "/F", "/PID", strconv.Itoa(pid))
	if err := tk.Run(); err != nil {
		if killErr := cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, os.ErrProcessDone) {
			return killErr
		}
	}
	return nil
}
