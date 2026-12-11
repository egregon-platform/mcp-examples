package main

import (
	"net/http"
	"sync/atomic"
)

// probeAddress is the fixed address of the probe server. The McpController spec declares the probes (the hosting
// operator copies them into the workload); they must target this port.
const probeAddress = ":8080"

// Probe paths.
const (
	startupPath   = "/startupz"
	livenessPath  = "/livez"
	readinessPath = "/readyz"
)

// probes answers the liveness and readiness probes.
//
//	/startupz  200 from the moment the SDK loop was first entered; 503 before.
//	/livez   200 while the process can answer HTTP at all.
//	/readyz  200 from the moment the SDK loop (mcpsdk.Run) is running until shutdown begins or Run returns; 503 otherwise.
//
// Readiness is the state of the process, not of kcp or NATS: the SDK reports temporary unavailability of those by
// retrying inside Run, and exposes no signal of it.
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
