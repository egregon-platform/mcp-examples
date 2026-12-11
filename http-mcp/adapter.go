package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/streamablehttp"
)

// clientName is how the adapter identifies itself to the upstreams it opens sessions with.
const clientName = "egregon-http-mcp-adapter"

// Reasons of the local refusals the adapter itself produces, all before any upstream effect.
const (
	reasonUpstreamURLInvalid = streamablehttp.ReasonUpstreamURLInvalid
	reasonCredentialsInvalid = "credentials_invalid"
	reasonCredentialsMissing = "credentials_missing"
)

// adapter is an mcpsdk.Implementation that serves the tools of remote MCP servers over Streamable HTTP. The upstream
// endpoint is always the addressed Mcp's spec.url, the headers are always the selected credential context's Secret,
// and the tool arguments are only ever tool data.
type adapter struct {
	pool *streamablehttp.Pool
	log  *slog.Logger
}

func newAdapter(log *slog.Logger) *adapter {
	return &adapter{pool: streamablehttp.NewPool(streamablehttp.NewClient(), clientName, log), log: log}
}

// Discover lists the tools the upstream offers to the selected credential context, as the upstream declared them.
func (a *adapter) Discover(ctx context.Context, req mcpsdk.DiscoverRequest) ([]json.RawMessage, error) {
	target, err := targetOf(req.Mcp, req.Credentials)
	if err != nil {
		return nil, err
	}
	var tools []json.RawMessage
	err = a.pool.With(ctx, target, func(s *streamablehttp.Session) (err error) {
		tools, err = s.ListTools(ctx)
		return err
	})
	return tools, err
}

// Invoke runs one tool at the upstream. How the upstream's answer, or its absence, becomes an Outcome:
//
//	CallToolResult (also isError: true)      Result, byte for byte
//	JSON-RPC error                           RPCError, data absent / null / value kept
//	proven not run (not sent, HTTP 3xx/4xx)  LocalRefusal
//	anything else after the request was sent a returned error: the SDK reports that the effect is unknown
//
// The request carries _meta.progressToken = Call.CallID. The upstream's notifications/progress with that token, sent on
// the event stream of the response, are forwarded to the caller as PROGRESS replies (Call.Progress) before the result.
//
// The call is sent once. A timeout, a dropped connection or an HTTP 5xx is never retried here.
func (a *adapter) Invoke(ctx context.Context, call mcpsdk.Call) (mcpsdk.Outcome, error) {
	target, err := targetOf(call.Mcp, call.Credentials)
	if err != nil {
		var refusal *streamablehttp.EffectFreeFailure
		if errors.As(err, &refusal) {
			return mcpsdk.LocalRefusal(refusal.Reason, refusal.Message), nil
		}
		return mcpsdk.Outcome{}, err
	}
	var result json.RawMessage
	err = a.pool.With(ctx, target, func(s *streamablehttp.Session) (err error) {
		result, err = s.CallTool(ctx, call.Tool, call.Arguments, call.CallID, a.forwardProgress(ctx, call))
		return err
	})
	return streamablehttp.OutcomeOf(result, err)
}

// forwardProgress sends each progress notification of the upstream for this call to the caller as a PROGRESS reply. A
// notification that cannot be delivered is dropped: progress is informational and the result does not depend on it.
func (a *adapter) forwardProgress(ctx context.Context, call mcpsdk.Call) func(json.RawMessage) {
	return func(params json.RawMessage) {
		if err := call.Progress(ctx, params); err != nil {
			a.log.Warn("a progress notification of the upstream was not forwarded", "mcp", call.Mcp.Namespace+"/"+call.Mcp.Name, "tool", call.Tool, "error", err.Error())
		}
	}
}

// targetOf derives the upstream URL and the complete header set from the Mcp and the credential context the SDK
// selected. A refusal is an *streamablehttp.EffectFreeFailure. There is no fallback: an override without a Secret, or a declared
// default Secret that is missing from the context, never becomes an anonymous request.
func targetOf(mcp mcpsdk.Mcp, creds mcpsdk.Credentials) (streamablehttp.Target, error) {
	target, err := checkedURL(mcp.Spec.URL)
	if err != nil {
		return streamablehttp.Target{}, err
	}
	key := streamablehttp.Key{McpUID: mcp.UID, URL: target, Override: creds.Override()}
	secret, hasSecret := creds.Secret()
	switch {
	case creds.Override() && !hasSecret:
		return streamablehttp.Target{}, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsMissing, Message: "an override context carries no Secret; no request is made"}
	case !creds.Override() && mcp.Spec.DefaultSecretName != "" && !hasSecret:
		return streamablehttp.Target{}, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsMissing, Message: "the Mcp declares a default Secret but the context carries none; no anonymous request is made"}
	case !hasSecret:
		key.Credentials = "anonymous"
		return streamablehttp.Target{Key: key}, nil
	}
	headers, err := headersOf(secret)
	if err != nil {
		return streamablehttp.Target{}, err
	}
	kind := "default"
	if creds.Override() {
		kind = "override"
	}
	key.Credentials = fmt.Sprintf("%s:%s/%s@%s", kind, secret.Namespace, secret.Name, secret.ResourceVersion)
	return streamablehttp.Target{Key: key, Headers: headers}, nil
}

func checkedURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return "", &streamablehttp.EffectFreeFailure{Reason: reasonUpstreamURLInvalid, Message: "Mcp spec.url must be an absolute http(s) URL with a host and no userinfo"}
	}
	return raw, nil
}

// headersOf turns the Secret into the complete header set: every key is a header name and every value is the complete
// header value, with no prefix added. A Secret that cannot be sent as it is, or that carries nothing, is refused rather
// than sent in part or as an anonymous request.
func headersOf(secret mcpsdk.SecretSnapshot) (http.Header, error) {
	if len(secret.Data) == 0 {
		return nil, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsInvalid, Message: fmt.Sprintf("Secret %s/%s has no data; it must hold at least one HTTP header", secret.Namespace, secret.Name)}
	}
	headers := make(http.Header, len(secret.Data))
	for name, value := range secret.Data {
		canonical := http.CanonicalHeaderKey(name)
		switch {
		case !validHeaderName(name):
			return nil, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsInvalid, Message: fmt.Sprintf("Secret %s/%s key %q is not an HTTP header name", secret.Namespace, secret.Name, name)}
		case streamablehttp.OwnsHeader(name):
			return nil, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsInvalid, Message: fmt.Sprintf("Secret %s/%s key %q is a header the adapter owns", secret.Namespace, secret.Name, name)}
		case !validHeaderValue(value):
			return nil, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsInvalid, Message: fmt.Sprintf("Secret %s/%s key %q is not a valid HTTP header value (empty, or with control characters such as a trailing newline)", secret.Namespace, secret.Name, name)}
		}
		headers[canonical] = append(headers[canonical], string(value))
	}
	return headers, nil
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isToken := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
		if !isToken {
			return false
		}
	}
	return true
}

func validHeaderValue(value []byte) bool {
	if len(value) == 0 {
		return false
	}
	for _, c := range value {
		if c < ' ' && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}
