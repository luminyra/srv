// Command service composes a journal service with srv: one Protobuf service
// exposed over native gRPC and browser transports, plus shared resources and a
// dependency check.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/luminyra/ioc"
	"github.com/luminyra/sl"
	"github.com/luminyra/srv"
	journalv1 "github.com/luminyra/srv/examples/service/journal/v1"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/sse"
	"github.com/luminyra/trans/ws"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
)

type config struct {
	httpAddr  string
	grpcAddr  string
	tls       *tls.Config
	lifecycle srv.Config
}

// service is the assembled process: the app and the components it owns.
type service struct {
	app      *srv.App
	store    *journal
	endpoint *trans.Endpoint
	web      *srv.HTTPServer
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.httpAddr, "http", "127.0.0.1:8080", "HTTP listen address")
	flag.StringVar(&cfg.grpcAddr, "grpc", "127.0.0.1:9090", "gRPC listen address")
	cert := flag.String("tls-cert", "", "optional HTTP TLS certificate in PEM format")
	key := flag.String("tls-key", "", "optional HTTP TLS private key in PEM format")
	flag.DurationVar(&cfg.lifecycle.DrainDelay, "drain-delay", 300*time.Millisecond, "delay after withdrawing readiness")
	flag.DurationVar(&cfg.lifecycle.ShutdownTimeout, "shutdown-timeout", 4*time.Second, "total shutdown budget")
	flag.DurationVar(&cfg.lifecycle.StageReserve, "stage-reserve", 300*time.Millisecond, "target time reserved per shutdown stage")
	flag.DurationVar(&cfg.lifecycle.CheckTimeout, "check-timeout", 250*time.Millisecond, "time allowed for one dependency check")
	flag.DurationVar(&cfg.lifecycle.CheckInterval, "check-interval", 500*time.Millisecond, "interval for updating gRPC health")
	flag.Parse()

	logger := slog.New(sl.NewFormatHandler(
		slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}),
		sl.Redact("password", "token", "authorization"),
		sl.FormatErrors(),
	))
	if err := run(cfg, *cert, *key, logger); err != nil {
		var attrs []any
		if failure, ok := errors.AsType[*srv.Error](err); ok {
			attrs = append(attrs, "component", failure.Component, "phase", failure.Phase)
		}
		logger.Error("service failed", append(attrs, "err", err)...)
		os.Exit(1)
	}
}

func run(cfg config, certFile, keyFile string, logger *slog.Logger) error {
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return err
		}
		cfg.tls = &tls.Config{Certificates: []tls.Certificate{cert}}
	}
	svc, err := newService(cfg, logger)
	if err != nil {
		return err
	}
	ctx, stop := srv.SignalContext(context.Background())
	defer stop()
	err = svc.app.Run(ctx)
	if ctx.Err() != nil {
		// The cause names the signal that started shutdown.
		logger.Info("service stopped", "cause", context.Cause(ctx))
	}
	return err
}

func newService(cfg config, logger *slog.Logger) (*service, error) {
	container := ioc.New()
	container.Provide(func(*ioc.Container) (*journal, error) {
		return &journal{logger: logger}, nil
	})
	store, err := container.Resolve[*journal]()
	if err != nil {
		return nil, err
	}

	endpoint := trans.NewEndpoint(cfg.grpcAddr, trans.Options{
		SSE:       &sse.Server{Logger: logger},
		WebSocket: &ws.Server{Logger: logger},
	})
	gateway := endpoint.Gateway()
	if err := journalv1.RegisterJournalServiceTrans(gateway, &journalRPC{store: store}); err != nil {
		return nil, errors.Join(err, endpoint.Close(), container.Close(context.Background()))
	}
	// Reflection lets grpcurl explore this loopback service.
	reflection.Register(endpoint.Server())

	cfg.lifecycle.Logger = logger
	app := srv.New(cfg.lifecycle)
	mux := http.NewServeMux()
	mux.Handle("GET /readyz", app.ReadyHandler())
	mux.Handle("GET /livez", srv.LiveHandler())
	// Toggle the journal dependency to watch readiness and gRPC health change.
	mux.HandleFunc("POST /demo/dependency/{state}", func(w http.ResponseWriter, r *http.Request) {
		switch state := r.PathValue("state"); state {
		case "up", "down":
			store.setDown(state == "down")
			w.WriteHeader(http.StatusNoContent)
		default:
			gateway.WriteError(w, r, journalError(codes.InvalidArgument, reasonDependencyStateInvalid,
				"use up or down", "invalid demo dependency state", slog.String("state", state)))
		}
	})
	mux.Handle("/", gateway)
	web := srv.HTTP(cfg.httpAddr, &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig:         cfg.tls,
	})

	app.Add(
		// Shared resources are registered first, so they are released last.
		srv.Cleanup("ioc", container.Close),
		srv.Hook("seed", func(context.Context) error {
			for _, text := range []string{"journal initialized", "ready for new entries"} {
				if _, err := store.append(text); err != nil {
					return err
				}
			}
			return nil
		}, nil),
		srv.Serve("grpc", endpoint),
		// The gateway drains its streams while HTTP stops accepting requests.
		srv.Together(
			srv.Drain("gateway", gateway),
			srv.Serve("http", web),
		),
		srv.Hook("announce", func(context.Context) error {
			logger.Info("listening", "http", web.Addr().String(), "grpc", endpoint.Addr().String())
			return nil
		}, nil),
	)
	app.Check("journal", store.Check)
	return &service{app: app, store: store, endpoint: endpoint, web: web}, nil
}
