// Package abi owns the egregon.tool_call.v1alpha1 wire contract as an MCP controller sees it: how a
// CallToolRequest is read out of a verified Envelope and how exactly one outcome of a call is written as a
// CallToolResponse. JSON texts travel as the exact bytes they arrived in; nothing here decodes them into Go
// values and encodes them again.
package abi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	messagingv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/messaging/v1alpha1"
	toolcallv1alpha1 "github.com/zefir01/ai-platform/services/egregon/proto/egregon/tool_call/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

var RequestTypeURL = "type.googleapis.com/" + string(proto.MessageName(&toolcallv1alpha1.CallToolRequest{}))

type SecretRef struct{ Namespace, Name string }

type Request struct {
	Arguments json.RawMessage
	Override  *SecretRef
}

// ViolationError says why a payload is not a valid CallToolRequest of its Envelope. It is the caller's
// error and is reported to the caller as a local refusal.
type ViolationError struct{ Problem string }

func (e *ViolationError) Error() string {
	return "tool_call request violates the contract: " + e.Problem
}

func violation(format string, args ...any) error {
	return &ViolationError{Problem: fmt.Sprintf(format, args...)}
}

// DecodeRequest reads the CallToolRequest of a verified command. The tool name is Envelope.verb and is not
// repeated in the payload; credentials_binding is resolved against Envelope.resources and must name a Secret.
func DecodeRequest(env *messagingv1alpha1.Envelope) (Request, error) {
	payload := env.GetPayload()
	if payload.GetTypeUrl() != RequestTypeURL {
		return Request{}, violation("payload type_url is %q, want %q", payload.GetTypeUrl(), RequestTypeURL)
	}
	var wire toolcallv1alpha1.CallToolRequest
	if err := proto.Unmarshal(payload.GetValue(), &wire); err != nil {
		return Request{}, violation("payload is not a CallToolRequest: %v", err)
	}
	if len(wire.ProtoReflect().GetUnknown()) != 0 {
		return Request{}, violation("payload carries fields this contract version does not define")
	}
	var out Request
	if wire.ArgumentsJson != nil {
		text := []byte(wire.GetArgumentsJson())
		if err := requireJSONObject(text); err != nil {
			return Request{}, violation("arguments_json: %v", err)
		}
		out.Arguments = text
	}
	if wire.CredentialsBinding != nil {
		binding := wire.GetCredentialsBinding()
		if binding == "" {
			return Request{}, violation("credentials_binding is present and empty")
		}
		ref, ok := env.GetResources()[binding]
		if !ok {
			return Request{}, violation("credentials_binding %q is not a binding of Envelope.resources", binding)
		}
		secret := ref.GetSecret()
		if secret == nil || secret.GetNamespace() == "" || secret.GetName() == "" {
			return Request{}, violation("binding %q does not name a Secret with namespace and name", binding)
		}
		out.Override = &SecretRef{Namespace: secret.GetNamespace(), Name: secret.GetName()}
	}
	return out, nil
}

// requireJSONObject accepts exactly one JSON object text; {} is an object, null, arrays and scalars are not.
func requireJSONObject(text []byte) error {
	if !utf8.Valid(text) {
		return errors.New("not valid UTF-8")
	}
	if !json.Valid(text) {
		return errors.New("not valid JSON")
	}
	if trimmed := bytes.TrimLeft(text, " \t\r\n"); len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("not a JSON object")
	}
	return nil
}

// ValidateResult checks that text is a complete CallToolResult object: a JSON object that is not the outer
// JSON-RPC wrapper. It does not judge the members of the result, which belong to MCP and the tool.
func ValidateResult(text []byte) error {
	if err := requireJSONObject(text); err != nil {
		return err
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(text, &members); err != nil {
		return err
	}
	if _, wrapped := members["jsonrpc"]; wrapped {
		return errors.New("has a jsonrpc member: the outer JSON-RPC wrapper must not be part of result_json")
	}
	return nil
}

func ValidateRPCData(text []byte) error {
	if !utf8.Valid(text) || !json.Valid(text) {
		return errors.New("not valid JSON")
	}
	return nil
}

func IsErrorResult(text []byte) bool {
	var probe struct {
		IsError bool `json:"isError"`
	}
	return json.Unmarshal(text, &probe) == nil && probe.IsError
}

func ResultPayload(resultJSON []byte) (*anypb.Any, error) {
	return anypb.New(&toolcallv1alpha1.CallToolResponse{
		Outcome: &toolcallv1alpha1.CallToolResponse_ResultJson{ResultJson: string(resultJSON)},
	})
}

// RPCErrorPayload packs a CallToolResponse whose outcome is an McpRpcError. data is the error.data JSON
// text; nil means the member is absent, which is not the text "null".
func RPCErrorPayload(code int64, message string, data []byte) (*anypb.Any, error) {
	rpc := &toolcallv1alpha1.McpRpcError{Code: &code, Message: message}
	if data != nil {
		text := string(data)
		rpc.DataJson = &text
	}
	return anypb.New(&toolcallv1alpha1.CallToolResponse{
		Outcome: &toolcallv1alpha1.CallToolResponse_RpcError{RpcError: rpc},
	})
}

// ValidateProgressParams checks the params of an MCP notifications/progress: a JSON object text, which is all the
// contract requires (ToolProgress.params_json); its members belong to MCP and the tool.
func ValidateProgressParams(text []byte) error { return requireJSONObject(text) }

func ProgressPayload(paramsJSON []byte) (*anypb.Any, error) {
	return anypb.New(&toolcallv1alpha1.ToolProgress{ParamsJson: string(paramsJSON)})
}

var ProgressTypeURL = "type.googleapis.com/" + string(proto.MessageName(&toolcallv1alpha1.ToolProgress{}))
