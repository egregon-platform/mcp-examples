package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"unicode/utf8"

	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
	"github.com/zefir01/ai-platform/services/egregon/mcp-sdk/streamablehttp"
)

const clientName = "egregon-mongodb-mcp-facade"

const (
	reasonCredentialsMissing  = "credentials_missing"
	reasonCredentialsInvalid  = "credentials_invalid"
	reasonArgumentsInvalid    = "arguments_invalid"
	reasonArgumentNotAllowed  = "argument_not_allowed"
	reasonMongoConnectFailure = "mongodb_connect_failed"
)

// connectionName labels the connection of a session in the MongoDB MCP server; without it the server derives a label
// from the host of the connection string.
const connectionName = "egregon"

type facade struct {
	profile profile
	pool    *streamablehttp.Pool
	log     *slog.Logger
}

// Discover lists the tools the callers of the selected credential context get. It needs a session, so it makes the
// connection of the session: with a login the database refuses, the catalogue is unavailable.
func (f *facade) Discover(ctx context.Context, req mcpsdk.DiscoverRequest) ([]json.RawMessage, error) {
	target, err := f.target(req.Mcp, req.Credentials)
	if err != nil {
		return nil, err
	}
	var tools []json.RawMessage
	err = f.pool.With(ctx, target, func(s *streamablehttp.Session) error {
		listed, err := s.ListTools(ctx)
		if err != nil {
			return err
		}
		tools, err = publicCatalogue(listed)
		return err
	})
	return tools, err
}

// Invoke runs one tool on the connection of the session of the call's credential context. Arguments are the caller's,
// with the connectionId of the session added; the result is the upstream's, byte for byte. How the answer, or its
// absence, becomes an Outcome is streamablehttp.OutcomeOf. The call is sent once; only a proof that the upstream did
// not know the session (HTTP 404) makes the pool open a new session, with a new connection, and send it once more.
func (f *facade) Invoke(ctx context.Context, call mcpsdk.Call) (mcpsdk.Outcome, error) {
	target, err := f.target(call.Mcp, call.Credentials)
	if err != nil {
		return streamablehttp.OutcomeOf(nil, err)
	}
	arguments, err := checkedArguments(call.Arguments)
	if err != nil {
		return streamablehttp.OutcomeOf(nil, err)
	}
	var result json.RawMessage
	err = f.pool.With(ctx, target, func(s *streamablehttp.Session) (err error) {
		id, _ := s.Binding().(string)
		result, err = s.CallTool(ctx, call.Tool, withConnectionID(arguments, id), call.CallID, f.forwardProgress(ctx, call))
		if err == nil && resultIsError(result) {
			f.retireIfConnectionLost(ctx, s, id)
		}
		return err
	})
	return streamablehttp.OutcomeOf(result, err)
}

// target derives the session identity of a call or a discovery from the Mcp and the credential context the SDK
// selected: the session is that of this Mcp lifetime and generation, this Secret in this version, and nothing else.
// There is no fallback: without a Secret holding a login no connection is made.
func (f *facade) target(mcp mcpsdk.Mcp, creds mcpsdk.Credentials) (streamablehttp.Target, error) {
	secret, ok := creds.Secret()
	if !ok {
		return streamablehttp.Target{}, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsMissing, Message: "the credential context carries no Secret; no MongoDB connection is made without a login"}
	}
	username, password := string(secret.Data["username"]), string(secret.Data["password"])
	if username == "" || password == "" || !utf8.ValidString(username) || !utf8.ValidString(password) {
		return streamablehttp.Target{}, &streamablehttp.EffectFreeFailure{Reason: reasonCredentialsInvalid, Message: fmt.Sprintf("Secret %s/%s must hold the keys username and password as non-empty UTF-8 text", secret.Namespace, secret.Name)}
	}
	kind := "default"
	if creds.Override() {
		kind = "override"
	}
	return streamablehttp.Target{
		Key: streamablehttp.Key{
			McpUID:      mcp.UID,
			URL:         f.profile.upstreamURL,
			Credentials: fmt.Sprintf("%s:%s/%s@%s", kind, secret.Namespace, secret.Name, secret.ResourceVersion),
			Override:    creds.Override(),
			Generation:  strconv.FormatInt(mcp.Generation, 10),
		},
		Initializer: f.connect(username, password),
	}, nil
}

// connect is the Initializer of a session: the hidden connect that makes the one MongoDB connection of the session and
// binds its connectionId to the session. Any failure, including a result that does not carry the id, ends the session
// at the upstream, which closes whatever connection it had made. Nothing of a user's data has been touched, so the
// failure is a refusal before any effect; its text is redacted because the upstream may echo the connection string.
func (f *facade) connect(username, password string) streamablehttp.Initializer {
	return func(ctx context.Context, s *streamablehttp.Session) (any, error) {
		redact := newRedactor(username, password)
		failure := func(format string, args ...any) error {
			return &streamablehttp.EffectFreeFailure{Reason: reasonMongoConnectFailure, Message: redact.text(fmt.Sprintf(format, args...))}
		}
		arguments, err := marshalPlain(map[string]string{
			"connectionString": f.profile.connectionString(username, password),
			"connectionName":   connectionName,
		})
		if err != nil {
			return nil, failure("the connect arguments cannot be encoded: %v", err)
		}
		result, err := s.CallTool(ctx, "connect", arguments, "", nil)
		if err != nil {
			var native *streamablehttp.RPCFailure
			if errors.As(err, &native) {
				return nil, failure("the MongoDB MCP server refused the connect: %s", native.Message)
			}
			return nil, failure("the connect request failed: %v", err)
		}
		var outcome struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			StructuredContent struct {
				ConnectionID *string `json:"connectionId"`
			} `json:"structuredContent"`
		}
		if err := json.Unmarshal(result, &outcome); err != nil {
			return nil, failure("the connect result is not a tool result")
		}
		if outcome.IsError {
			text := ""
			if len(outcome.Content) > 0 {
				text = outcome.Content[0].Text
			}
			return nil, failure("the MongoDB connection failed: %s", text)
		}
		id := outcome.StructuredContent.ConnectionID
		if id == nil || *id == "" || len(*id) > 256 || !printable(*id) {
			return nil, failure("the connect result has no structured connectionId")
		}
		return *id, nil
	}
}

func printable(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func checkedArguments(raw json.RawMessage) (json.RawMessage, error) {
	if raw == nil {
		return nil, nil
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil || members == nil {
		return nil, &streamablehttp.EffectFreeFailure{Reason: reasonArgumentsInvalid, Message: "the tool arguments are not a JSON object"}
	}
	for name := range members {
		if slices.Contains(callerArgumentsRejected, name) {
			return nil, &streamablehttp.EffectFreeFailure{Reason: reasonArgumentNotAllowed, Message: fmt.Sprintf("the argument %q belongs to the platform and cannot be supplied by a caller", name)}
		}
	}
	return raw, nil
}

func withConnectionID(arguments json.RawMessage, id string) json.RawMessage {
	quoted, _ := json.Marshal(id)
	head := `{"` + connectionIDArgument + `":` + string(quoted)
	var members []byte
	if trimmed := bytes.TrimSpace(arguments); len(trimmed) > 0 {
		members = bytes.TrimSpace(trimmed[1 : len(trimmed)-1])
	}
	if len(members) == 0 {
		return json.RawMessage(head + "}")
	}
	return json.RawMessage(head + "," + string(members) + "}")
}

func resultIsError(result json.RawMessage) bool {
	var outcome struct {
		IsError bool `json:"isError"`
	}
	return json.Unmarshal(result, &outcome) == nil && outcome.IsError
}

// retireIfConnectionLost runs after a tool answered with an error: the upstream may have closed the connection of the
// session (its connection limit, an idle reaper, a failed driver), which a tool reports only as text. The facade asks
// the upstream for the structured state of its connections instead of reading that text; when the connection of the
// session is gone or broken the session is retired, so the NEXT call opens a new session and a new connection. The
// failed call is answered as it was and is never repeated.
func (f *facade) retireIfConnectionLost(ctx context.Context, s *streamablehttp.Session, id string) {
	listed, err := s.CallTool(ctx, "list-connections", nil, "", nil)
	if err != nil {
		f.log.Warn("the connections of a session could not be listed after a tool error; the session is kept", "error", err.Error())
		return
	}
	var outcome struct {
		IsError           bool `json:"isError"`
		StructuredContent struct {
			Connections *[]struct {
				ConnectionID string `json:"connectionId"`
				State        string `json:"state"`
			} `json:"connections"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(listed, &outcome); err != nil || outcome.IsError || outcome.StructuredContent.Connections == nil {
		f.log.Warn("the connections of a session were not listed after a tool error; the session is kept")
		return
	}
	for _, connection := range *outcome.StructuredContent.Connections {
		if connection.ConnectionID == id {
			if connection.State != "errored" && connection.State != "disconnected" {
				return
			}
			break
		}
	}
	f.log.Info("the MongoDB connection of a session is gone or broken; the next call opens a new session")
	s.Retire()
}

// forwardProgress sends each progress notification of the upstream for this call to the caller as a PROGRESS reply. A
// notification that cannot be delivered is dropped: progress is informational and the result does not depend on it.
func (f *facade) forwardProgress(ctx context.Context, call mcpsdk.Call) func(json.RawMessage) {
	return func(params json.RawMessage) {
		if err := call.Progress(ctx, params); err != nil {
			f.log.Warn("a progress notification of the upstream was not forwarded", "mcp", call.Mcp.Namespace+"/"+call.Mcp.Name, "tool", call.Tool, "error", err.Error())
		}
	}
}
