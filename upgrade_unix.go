//go:build unix

package srv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
)

const upgradeSupported = true

// upgradeState is the JSON value of upgradeEnv: the ready pipe and the
// listening sockets, by descriptor number in the new process.
type upgradeState struct {
	Ready     int                `json:"ready"`
	Listeners []upgradeInherited `json:"listeners"`
}

type upgradeInherited struct {
	Network string `json:"network"`
	Address string `json:"address"`
	FD      int    `json:"fd"`
}

// inherit takes over the descriptors that a parent passed with upgradeEnv.
func inherit() (map[listenKey][]*os.File, *os.File, error) {
	value, ok := os.LookupEnv(upgradeEnv)
	if !ok {
		return nil, nil, nil
	}
	os.Unsetenv(upgradeEnv)
	var state upgradeState
	if err := json.Unmarshal([]byte(value), &state); err != nil {
		return nil, nil, fmt.Errorf("srv: parse %s: %w", upgradeEnv, err)
	}
	// Keep the descriptors out of the processes this one starts.
	open := func(fd int, name string) *os.File {
		syscall.CloseOnExec(fd)
		return os.NewFile(uintptr(fd), name)
	}
	inherited := make(map[listenKey][]*os.File, len(state.Listeners))
	for _, l := range state.Listeners {
		key := listenKey{l.Network, l.Address}
		inherited[key] = append(inherited[key], open(l.FD, l.Network+":"+l.Address))
	}
	return inherited, open(state.Ready, "ready"), nil
}

// dupListeners duplicates the descriptors of the open listeners for the new
// process. u.mu must be held, so that no listener closes meanwhile.
//
// The duplicates are raw descriptors on purpose: handing an *os.File to
// os/exec calls its Fd method, which puts the socket, shared with the
// listener, into blocking mode and can leave the listener's Accept stuck.
func (u *Upgrader) dupListeners() ([]int, []listenKey, error) {
	fds := make([]int, 0, len(u.listeners))
	keys := make([]listenKey, 0, len(u.listeners))
	for l := range u.listeners {
		fd, err := dupListener(l.Listener)
		if err != nil {
			closeFDs(fds)
			return nil, nil, fmt.Errorf("srv: upgrade listener %s %s: %w", l.key.network, l.key.address, err)
		}
		fds = append(fds, fd)
		keys = append(keys, l.key)
	}
	return fds, keys, nil
}

func dupListener(ln net.Listener) (int, error) {
	sc, ok := ln.(syscall.Conn)
	if !ok {
		return -1, fmt.Errorf("%T has no file descriptor", ln)
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return -1, err
	}
	dup, dupErr := -1, error(nil)
	err = raw.Control(func(fd uintptr) {
		// Hold ForkLock so that no process started meanwhile inherits
		// the duplicate before it is marked close-on-exec.
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		if dup, dupErr = syscall.Dup(int(fd)); dupErr == nil {
			syscall.CloseOnExec(dup)
		}
	})
	if err == nil {
		err = dupErr
	}
	return dup, err
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		syscall.Close(fd)
	}
}

// spawn starts the new process with fds as its listeners and waits for its
// ready signal. It closes fds.
func (u *Upgrader) spawn(ctx context.Context, fds []int, keys []listenKey) error {
	defer closeFDs(fds)
	path := u.cfg.Path
	var err error
	if path == "" {
		path, err = os.Executable()
	} else {
		path, err = exec.LookPath(path)
	}
	if err != nil {
		return fmt.Errorf("srv: upgrade: %w", err)
	}
	args := u.cfg.Args
	if args == nil {
		args = os.Args[1:]
	}
	env := u.cfg.Env
	if env == nil {
		env = os.Environ()
	}

	// Descriptors 0-2 are the standard streams, 3 is the ready pipe and the
	// listeners follow.
	state := upgradeState{Ready: 3, Listeners: make([]upgradeInherited, len(keys))}
	for i, key := range keys {
		state.Listeners[i] = upgradeInherited{Network: key.network, Address: key.address, FD: 4 + i}
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("srv: upgrade: %w", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("srv: upgrade: %w", err)
	}
	defer r.Close()

	files := []uintptr{0, 1, 2, w.Fd()}
	for _, fd := range fds {
		files = append(files, uintptr(fd))
	}
	pid, err := syscall.ForkExec(path, append([]string{path}, args...), &syscall.ProcAttr{
		Env:   append(slices.DeleteFunc(slices.Clone(env), isUpgradeEnv), upgradeEnv+"="+string(encoded)),
		Files: files,
	})
	w.Close()
	if err != nil {
		return fmt.Errorf("srv: upgrade: start %s: %w", path, err)
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return fmt.Errorf("srv: upgrade: %w", err)
	}
	exited := make(chan error, 1)
	go func() {
		state, err := process.Wait()
		if err == nil && !state.Success() {
			err = errors.New(state.String())
		}
		exited <- err
	}()
	signaled := make(chan bool, 1)
	go func() {
		var b [1]byte
		n, _ := r.Read(b[:])
		signaled <- n == 1
	}()

	select {
	case ok := <-signaled:
		if ok {
			u.cfg.Logger.Info("upgraded process ready", "pid", pid)
			return nil
		}
		// The pipe closed without a signal: the process exited, or it
		// can no longer report readiness.
		err = errors.New("new process exited before it was ready")
	case <-ctx.Done():
		err = fmt.Errorf("new process not ready: %w", context.Cause(ctx))
	}
	_ = process.Kill()
	return fmt.Errorf("srv: upgrade: %w (pid %d: %v)", err, pid, <-exited)
}

func isUpgradeEnv(kv string) bool { return strings.HasPrefix(kv, upgradeEnv+"=") }
