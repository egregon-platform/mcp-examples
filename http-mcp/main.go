// Command http-mcp-adapter is an Egregon MCP controller that serves the tools of remote MCP servers reached over
// Streamable HTTP. It is built only on the public API of the Egregon MCP controller SDK; the hosting operator starts
// it from an McpController and writes the bootstrap document the SDK reads. See README.md.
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
)

func main() { os.Exit(run()) }

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	defer telemetrysdk.Run(ctx, "http-mcp-adapter")()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))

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

	impl := newAdapter(log)
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		impl.pool.Reap(ctx)
	}()

	state.setRunning(true)
	err = mcpsdk.Run(ctx, mcpsdk.Options{Implementation: impl, Logger: log})
	state.setRunning(false)

	stop()
	<-reaped
	impl.pool.Close()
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
