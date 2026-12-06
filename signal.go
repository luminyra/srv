package srv

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// SignalContext cancels its context on the first SIGINT or SIGTERM, with a
// context.Cause that names the signal, like signal.NotifyContext. Unlike
// signal.NotifyContext, a second signal exits the process immediately with the
// shell convention status 128+signo (130 for SIGINT, 143 for SIGTERM) until the
// returned stop function is called. Use it to let a stuck shutdown be cut short.
func SignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)

	done := make(chan struct{})
	released := make(chan struct{})
	go func() {
		defer close(released)
		defer signal.Stop(signals)
		select {
		case <-done:
			return
		case sig := <-signals:
			cancel(fmt.Errorf("srv: received signal %v", sig))
		}
		select {
		case <-done:
		case sig := <-signals:
			os.Exit(exitStatus(sig))
		}
	}()

	stop := sync.OnceFunc(func() {
		close(done)
		cancel(nil)
		<-released
	})
	return ctx, stop
}

func exitStatus(sig os.Signal) int {
	if s, ok := sig.(syscall.Signal); ok {
		return 128 + int(s)
	}
	return 1
}
