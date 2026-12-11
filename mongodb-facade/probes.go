package main

import (
	"net/http"
	"sync/atomic"
)

// probeAddress is the fixed address of the probe server. The McpController spec declares the probes (the hosting
// operator copies them into the workload); they must target this port.
const probeAddress = ":8080"

const (
	startupPath   = "/startupz"
	livenessPath  = "/livez"
	readinessPath = "/readyz"
)

// Readiness is the state of the process, not of kcp, NATS or the MongoDB server: the SDK retries the first two inside
// Run, and the MongoDB tool server is the upstream container, whose own readiness is declared on the upstream.
type probes struct{ started, running atomic.Bool }

func (p *probes) setRunning(running bool) {
	if running {
		p.started.Store(true)
	}
	p.running.Store(running)
}

func (p *probes) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+startupPath, func(w http.ResponseWriter, _ *http.Request) {
		if !p.started.Load() {
			http.Error(w, "the SDK loop has not been entered yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET "+livenessPath, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET "+readinessPath, func(w http.ResponseWriter, _ *http.Request) {
		if !p.running.Load() {
			http.Error(w, "the SDK loop is not running", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
