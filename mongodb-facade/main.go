package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zefir01/ai-platform/services/egregon/core/telemetrysdk"
	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/streamablehttp"
)

func main() { os.Exit(run()) }

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	defer telemetrysdk.Run(ctx, "mongodb-mcp-facade")()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	connectionProfile, err := profileFromEnvironment(os.LookupEnv)
	if err != nil {
		log.Error("invalid connection profile", "error", err.Error())
		return 2
	}

	var state probes
	listener, err := net.Listen("tcp", probeAddress)
	if err != nil {
		log.Error("cannot listen for probes", "error", err.Error())
		return 1
	}
	probeServer := &http.Server{Handler: state.handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := probeServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Error("probe server stopped", "error", err.Error())
		}
	}()

	pool := streamablehttp.NewPool(streamablehttp.NewClient(), clientName, log)
	impl := &facade{profile: connectionProfile, pool: pool, log: log}
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		pool.Reap(ctx)
	}()

	state.setRunning(true)
	err = mcpsdk.Run(ctx, mcpsdk.Options{Implementation: impl, Logger: log, RefuseRedelivered: true})
	state.setRunning(false)

	stop()
	<-reaped
	pool.Close()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = probeServer.Shutdown(shutdownCtx)

	switch {
	case err == nil:
		return 0
	case errors.Is(err, mcpsdk.ErrInvalidConfiguration):
		log.Error("invalid configuration", "error", err.Error())
		return 2
	default:
		log.Error("controller stopped", "error", err.Error())
		return 1
	}
}
