package srv_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/luminyra/srv"
)

// A minimal HTTP service. Real services pass srv.SignalContext to Run; this
// example stops itself after one readiness request.
func Example() {
	app := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	mux := http.NewServeMux()
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	web := srv.HTTP("127.0.0.1:0", &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second})

	app.Add(
		// Shared resources first: they are released last.
		srv.Cleanup("db", func(context.Context) error {
			fmt.Println("db closed")
			return nil
		}),
		srv.Serve("http", web),
	)

	go func() {
		defer app.Stop()
		// web.Addr reports the port chosen for ":0" once HTTP has started;
		// /readyz turns 200 when every component has started.
		for {
			if addr := web.Addr(); addr != nil {
				resp, err := http.Get("http://" + addr.String() + "/readyz")
				if err != nil {
					fmt.Println(err)
					return
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err == nil && resp.StatusCode == http.StatusOK {
					fmt.Println(resp.StatusCode, string(body))
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()

	if err := app.Run(context.Background()); err != nil {
		fmt.Println(err)
	}
	// Output:
	// 200 ok
	// db closed
}

// Start an HTTP endpoint on an available port and query its liveness probe.
func ExampleHTTP() {
	mux := http.NewServeMux()
	mux.Handle("GET /livez", srv.LiveHandler())
	web := srv.HTTP("127.0.0.1:0", &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second})
	if err := web.Start(context.Background()); err != nil {
		panic(err)
	}
	defer web.Close()

	resp, err := http.Get("http://" + web.Addr().String() + "/livez")
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	fmt.Println(resp.Status)
	// Output: 200 OK
}

// Components start in registration order and stop in reverse stage order.
// Members of Together start in order but stop in parallel, as one stage that
// finishes before the earlier stages stop.
func ExampleTogether() {
	app := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	var mu sync.Mutex
	var stopped []string
	member := func(name string) srv.Component {
		return srv.Hook(name, func(context.Context) error {
			fmt.Println("start", name)
			return nil
		}, func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			stopped = append(stopped, name) // order varies: the members stop in parallel
			return nil
		})
	}
	app.Add(
		srv.Hook("db", func(context.Context) error {
			fmt.Println("start db")
			return nil
		}, func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(stopped)
			fmt.Println("stopped together:", stopped)
			fmt.Println("stop db")
			return nil
		}),
		srv.Together(member("http"), member("grpc")),
		srv.Hook("stop", func(context.Context) error {
			app.Stop() // stop as soon as everything has started
			return nil
		}, nil),
	)
	_ = app.Run(context.Background())
	// Output:
	// start db
	// start http
	// start grpc
	// stopped together: [grpc http]
	// stop db
}

// Probe reports each failing dependency check as a *srv.CheckError.
func ExampleApp_Probe() {
	app := srv.New(srv.Config{Logger: slog.New(slog.DiscardHandler)})
	errOffline := errors.New("offline")
	app.Check("cache", func(context.Context) error { return errOffline })
	app.Check("db", func(context.Context) error { return nil })

	go func() {
		defer app.Stop()
		for !app.Ready() {
			time.Sleep(time.Millisecond)
		}
		err := app.Probe(context.Background())
		if failure, ok := errors.AsType[*srv.CheckError](err); ok {
			fmt.Println(failure.Name, errors.Is(err, errOffline))
		}
	}()
	_ = app.Run(context.Background())
	// Output:
	// cache true
}
