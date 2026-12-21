//go:build !windows

package main

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// -------------------------------------------------------------------
// Function: configureManagedCmd
// -------------------------------------------------------------------
func configureManagedCmd(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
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
	err := syscall.Kill(-pid, syscall.SIGTERM)
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		if sigErr := cmd.Process.Signal(syscall.SIGTERM); sigErr != nil &&
			!errors.Is(sigErr, os.ErrProcessDone) && !errors.Is(sigErr, syscall.ESRCH) {
			return sigErr
		}
	}
	return nil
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
	err := syscall.Kill(-pid, syscall.SIGKILL)
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		if killErr := cmd.Process.Kill(); killErr != nil &&
			!errors.Is(killErr, os.ErrProcessDone) && !errors.Is(killErr, syscall.ESRCH) {
			return killErr
		}
	}
	return nil
}
