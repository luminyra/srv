package srv

import (
	"context"
	"errors"
	"testing"
)

func TestSignalContextStopAndParent(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	ctx, stop := SignalContext(parent)
	cancel()
	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal(ctx.Err())
	}
	stop()
	stop()

	ctx, stop = SignalContext(t.Context())
	stop()
	if !errors.Is(ctx.Err(), context.Canceled) || context.Cause(ctx) != context.Canceled {
		t.Fatal(ctx.Err(), context.Cause(ctx))
	}
}
