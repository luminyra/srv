package srv

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestBlockedSetReadyDoesNotPreventShutdown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		blockOn bool
	}{
		{name: "initial notification", blockOn: true},
		{name: "withdrawal", blockOn: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const shutdownBudget = time.Second
				app := testApp(Config{ShutdownTimeout: shutdownBudget})
				blocked, peer := fakeServer(), fakeServer()
				states, peerStates := make(chan bool, 2), make(chan bool, 2)
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				defer unblock()
				blocked.readiness = func(ready bool) {
					states <- ready
					if ready == tc.blockOn {
						<-release
					}
				}
				peer.readiness = func(ready bool) { peerStates <- ready }
				cleanup := make(chan error, 1)
				app.Add(
					Cleanup("shared", func(ctx context.Context) error {
						cleanup <- ctx.Err()
						return nil
					}),
					Together(Serve("blocked", blocked), Serve("peer", peer)),
				)
				done := backgroundRun(t, app)
				if !<-states || !<-peerStates {
					t.Fatal("expected initial readiness for both endpoints")
				}
				start := time.Now()
				app.Stop()
				if <-peerStates {
					t.Fatal("blocked endpoint prevented the peer from withdrawing readiness")
				}

				err := <-done
				requireError(t, err, "blocked", PhaseShutdown, context.DeadlineExceeded)
				if !strings.Contains(err.Error(), "withdraw readiness") {
					t.Fatalf("wrong timeout: %v", err)
				}
				if elapsed := time.Since(start); elapsed > shutdownBudget {
					t.Errorf("shutdown took %s, want at most %s", elapsed, shutdownBudget)
				}
				select {
				case err := <-cleanup:
					if err != nil {
						t.Errorf("cleanup lost its shutdown budget: %v", err)
					}
				default:
					t.Error("shared resource did not get cleaned up")
				}
				if tc.blockOn {
					select {
					case state := <-states:
						t.Errorf("SetReady(%t) overlapped the blocked SetReady(true)", state)
					default:
					}
				} else if <-states {
					t.Fatal("blocked notification should have been a withdrawal")
				}
				unblock()
				if tc.blockOn && <-states {
					t.Fatal("the final withdrawal was lost after the blocked notification returned")
				}
			})
		})
	}
}

func TestWithdrawTimeoutAllowsSlowWithdrawal(t *testing.T) {
	for _, withdraw := range []time.Duration{0, 6 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			app := testApp(Config{WithdrawTimeout: withdraw, DrainDelay: time.Second})
			announcer := fakeServer()
			var withdrawn time.Time
			announcer.readiness = func(ready bool) {
				if !ready {
					time.Sleep(5 * time.Second) // a synchronous deregistration
					withdrawn = time.Now()
				}
			}
			var drained time.Time
			app.Add(
				Cleanup("store", func(context.Context) error { drained = time.Now(); return nil }),
				Serve("announcer", announcer),
			)
			done := backgroundRun(t, app)
			synctest.Wait()
			app.Stop()
			err := <-done
			if withdraw == 0 {
				requireError(t, err, "announcer", PhaseShutdown, context.DeadlineExceeded)
				time.Sleep(5 * time.Second) // let the abandoned withdrawal return
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if drained.Sub(withdrawn) != time.Second {
				t.Fatalf("drain delay started %s before the withdrawal finished", time.Second-drained.Sub(withdrawn))
			}
		})
	}
}
