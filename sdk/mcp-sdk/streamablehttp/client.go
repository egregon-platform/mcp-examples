package streamablehttp

import (
	"context"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"
)

// NewClient is the HTTP client of every session: it reaches only the URL it is given and carries the credential
// headers only there. Every attempt is an otelhttp client span; the upstream is not ours, so no trace context is sent to
// it, and the span never sees the query of the URL, which may carry the credential.
func NewClient() *http.Client {
	base := &http.Transport{
		// No proxy from the environment: the endpoint and everything on the way to it come from the Mcp.
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     30 * time.Second,
	}
	return &http.Client{
		Transport: queryHidden{traced: otelhttp.NewTransport(queryRestored{base}, otelhttp.WithPropagators(propagation.NewCompositeTextMapPropagator()))},
		// A redirect would carry the credential headers to a location the Mcp did not name.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

type queryKey struct{}

// queryHidden passes the request to the otelhttp transport without the URL query; queryRestored puts it back right
// before the request is sent.
type queryHidden struct{ traced http.RoundTripper }

func (t queryHidden) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.RawQuery == "" {
		return t.traced.RoundTrip(req)
	}
	hidden := req.Clone(context.WithValue(req.Context(), queryKey{}, req.URL.RawQuery))
	hidden.URL.RawQuery = ""
	return t.traced.RoundTrip(hidden)
}

type queryRestored struct{ next http.RoundTripper }

func (t queryRestored) RoundTrip(req *http.Request) (*http.Response, error) {
	if query, ok := req.Context().Value(queryKey{}).(string); ok {
		req = req.Clone(req.Context())
		req.URL.RawQuery = query
	}
	return t.next.RoundTrip(req)
}
