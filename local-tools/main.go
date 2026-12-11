// Command localtools is a complete MCP controller built only on the public API of the SDK: two local tools,
// echo and clock, that need no URL, no HTTP and no Secret. It shows the whole contract of an Implementation:
// native tool declarations, exact argument text, a full CallToolResult, an isError result and a native RPC error.
//
// The hosting operator starts it from an McpController and writes the bootstrap document; run by hand it needs
// EGREGON_BOOTSTRAP_FILE and the files the document names.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	mcpsdk "github.com/zefir01/ai-platform/services/egregon/mcp-sdk"
)

// tools are native MCP tool declarations. The SDK stores them as they are written here.
var tools = []json.RawMessage{
	json.RawMessage(`{
		"name": "echo",
		"title": "Echo",
		"description": "Returns the message it is given.",
		"inputSchema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
		"outputSchema": {"type": "object", "properties": {"message": {"type": "string"}}},
		"annotations": {"readOnlyHint": true}
	}`),
	json.RawMessage(`{
		"name": "clock",
		"title": "Clock",
		"description": "Returns the current time of the controller in RFC 3339.",
		"inputSchema": {"type": "object", "additionalProperties": false}
	}`),
}

type localTools struct{ now func() time.Time }

// Discover lists every tool. The SDK applies the Mcp tools_whitelist and the credential context; these tools need no
// credentials, so the context is ignored.
func (localTools) Discover(context.Context, mcpsdk.DiscoverRequest) ([]json.RawMessage, error) {
	return tools, nil
}

// Summary is the authored short purpose of each tool.
func (localTools) Summary(tool string) string {
	switch tool {
	case "echo":
		return "Returns the message it is given, to show a tool with a required string argument."
	case "clock":
		return "Returns the current time of the controller in RFC 3339, to show a tool without arguments."
	}
	return ""
}

// Invoke runs a tool. The SDK has already checked the tool against the whitelist and the catalogue and has made sure
// the grant is still valid and the Mcp is still served by this controller.
func (l localTools) Invoke(_ context.Context, call mcpsdk.Call) (mcpsdk.Outcome, error) {
	switch call.Tool {
	case "echo":
		// call.Arguments is nil when the caller sent no arguments, which is not the same as {}.
		var args struct {
			Message *string `json:"message"`
		}
		if call.Arguments == nil || json.Unmarshal(call.Arguments, &args) != nil || args.Message == nil {
			// A tool-level failure is a result with isError, not an RPC error and not a refusal.
			return mcpsdk.Result([]byte(`{"content":[{"type":"text","text":"echo needs a string argument \"message\""}],"isError":true}`)), nil
		}
		quoted, err := json.Marshal(*args.Message)
		if err != nil {
			return mcpsdk.Outcome{}, err
		}
		return mcpsdk.Result(fmt.Appendf(nil, `{"content":[{"type":"text","text":%s}],"structuredContent":{"message":%s}}`, quoted, quoted)), nil
	case "clock":
		text, _ := json.Marshal(l.now().UTC().Format(time.RFC3339))
		return mcpsdk.Result(fmt.Appendf(nil, `{"content":[{"type":"text","text":%s}]}`, text)), nil
	}
	// Unreachable for a catalogue that lists only the tools above; a native error of the protocol is the right answer
	// if the catalogue and the code ever disagree.
	return mcpsdk.RPCError(-32601, "unknown tool "+call.Tool, nil), nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := mcpsdk.Run(ctx, mcpsdk.Options{Implementation: localTools{now: time.Now}})
	switch {
	case err == nil:
	case errors.Is(err, mcpsdk.ErrInvalidConfiguration):
		slog.Error("invalid configuration", "error", err.Error())
		os.Exit(2)
	default:
		slog.Error("controller stopped", "error", err.Error())
		os.Exit(1)
	}
}
