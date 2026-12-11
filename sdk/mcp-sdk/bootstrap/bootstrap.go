// Package bootstrap owns the bootstrap document that the Egregon hosting operator writes for a hosted MCP
// controller and that the controller process reads: the one JSON file named by the environment variable
// EGREGON_BOOTSTRAP_FILE. The document tells the process which instance, Workspace, McpController and
// kcp ServiceAccount it is, where the messaging transport and the operation-JWT trust are, and where its
// rotating kcp credentials are. It carries no secret: credentials are referenced by file path only.
//
// This package is the single owner of the schema: the operator produces the file with Document.Marshal and the
// process consumes it with Load, so a document that one side writes is by construction one the other accepts.
package bootstrap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"strings"
	"time"
)

// Version is the only supported value of Document.Version.
const Version = "v1"

// EnvironmentVariable names the environment variable that holds the path of the bootstrap file.
const EnvironmentVariable = "EGREGON_BOOTSTRAP_FILE"

// InboxPrefix is the NATS inbox prefix that is reserved for one McpController lifetime. It is derived from the
// controller UID, so that a new lifetime of the same name never shares an inbox namespace with an old one.
func InboxPrefix(controllerUID string) string { return "_INBOX_mcpc_" + controllerUID }

// StatusLeaseName is the name of the Lease through which the replicas of one McpController lifetime elect the one that
// writes the shared Mcp status. The SDK creates and renews it, under the identity of the controller, in the namespace of
// the McpController; the hosting operator, which releases the hold on it when the lifetime is cleaned up, finds it by
// this name. The UID is what makes the Lease that lifetime's.
func StatusLeaseName(controllerUID string) string { return "egregon-mcp-status-" + controllerUID }

// AssignmentConsumerName is the name of the durable pull consumer that the hosting operator creates on the
// instance stream for one assignment: one Mcp lifetime served by one McpController lifetime of one Tenant. The
// form is mcpa_<tenantSlug>_<mcpUID>_<controllerUID>. '_' is the separator because it occurs in no kube name
// and no UID, so the stream's subject transform can split the name into the tokens
// mcpa.<tenantSlug>.<mcpUID>.<controllerUID> and a Tenant is told apart by one token. The name holds no '.', '*'
// or '>' and is a single NATS subject token. The operator creates and deletes the consumer; AuthServer grants the
// controller the exact JetStream API subjects of this name, so a new Mcp UID or a new controller UID is a
// different consumer that never receives the backlog of the previous one.
//
// tenantSlug must be the canonical Tenant slug of the Workspace, taken from protected platform state (the slug of
// the subjects egregon.<instance>.tenant.<slug>.>), never from a field a user can write. A missing or malformed
// part is an error: no name is made from it.
func AssignmentConsumerName(tenantSlug, mcpUID, controllerUID string) (string, error) {
	for _, part := range []struct{ field, value string }{
		{"tenant slug", tenantSlug}, {"Mcp UID", mcpUID}, {"McpController UID", controllerUID},
	} {
		if err := checkNamePart(part.value); err != nil {
			return "", fmt.Errorf("assignment consumer name: %s %q: %w", part.field, part.value, err)
		}
	}
	return "mcpa_" + tenantSlug + "_" + mcpUID + "_" + controllerUID, nil
}

// checkNamePart accepts what is one subject token that holds no '_': letters, digits and '-'. That is the form
// in which a tenant slug and a kube UID are also written into subjects, so the part is the same token there.
func checkNamePart(value string) error {
	if value == "" {
		return errors.New("is required")
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-') {
			return fmt.Errorf("holds %q; only letters, digits and '-' are allowed", string(c))
		}
	}
	return nil
}

// ProducerReplyConsumerName is the name of the one durable pull consumer through which a producer client reads
// the replies addressed to one of its senders. The sender UID is a kube UID, so the name is a single NATS subject
// token. AuthServer grants the producer the exact JetStream API subjects of this name (create in the filtered
// form on the sender subject, info, next, ack, delete) and no other consumer name; the producer program creates
// and deletes the consumer, so only one run per sender can use it at a time.
func ProducerReplyConsumerName(senderUID string) string { return "reply-" + senderUID }

// Document is the bootstrap document, version v1.
type Document struct {
	Version        string         `json:"version"`
	Instance       string         `json:"instance"`
	Workspace      Workspace      `json:"workspace"`
	Controller     Object         `json:"controller"`
	ServiceAccount Object         `json:"serviceAccount"`
	NATS           NATS           `json:"nats"`
	OperationTrust OperationTrust `json:"operationTrust"`
	KCP            KCP            `json:"kcp"`
	AuthServer     AuthServer     `json:"authServer"`
}

// Workspace identifies the customer Workspace of the process.
type Workspace struct {
	// Path is the logical path of the Workspace, e.g. root:acme.
	Path string `json:"path"`
	// LogicalCluster is the kcp logical cluster name of the Workspace.
	LogicalCluster string `json:"logicalCluster"`
	// TenantSlug is the canonical slug of the Tenant that owns the Workspace, used in NATS subjects.
	TenantSlug string `json:"tenantSlug"`
}

// Object is a namespaced kcp object together with the UID of the lifetime it identifies.
type Object struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

// NATS is the messaging transport of the instance.
type NATS struct {
	URL    string `json:"url"`
	Stream string `json:"stream"`
	// StreamMaxAge is the max_age of Stream: how long the broker keeps a message. The owner of the stream states it
	// once; a command is not executed past its storage time plus this.
	StreamMaxAge Duration `json:"streamMaxAge"`
	// InboxPrefix must equal InboxPrefix(Controller.UID).
	InboxPrefix string `json:"inboxPrefix"`
}

// Duration is a JSON string in the syntax of time.ParseDuration.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(raw []byte) error {
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return errors.New("a duration is a string such as \"24h\"")
	}
	parsed, err := time.ParseDuration(text)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

// OperationTrust is the trusted profile of operation JWTs: where their issuer is and how its keys are fetched.
type OperationTrust struct {
	Issuer   string `json:"issuer"`
	Audience string `json:"audience"`
	JWKSURL  string `json:"jwksURL"`
	// CAFile is the path of the PEM CA bundle that verifies the issuer and JWKS endpoint.
	CAFile string `json:"caFile"`
}

// KCP is where and how the process reaches its Workspace in kcp.
type KCP struct {
	// Server is the kcp URL including the /clusters/<path> of the Workspace.
	Server string `json:"server"`
	// CAFile is the path of the PEM CA bundle of the kcp server.
	CAFile string `json:"caFile"`
	// TokenFile is the path of the kcp ServiceAccount token. The file is replaced as the token rotates, so it
	// must be read again rather than cached for the life of the process.
	TokenFile string `json:"tokenFile"`
}

// AuthServer is where the process obtains reply tokens: it presents
// its workload token over HTTPS and receives a token that binds the exact bytes of a reply to its identity.
type AuthServer struct {
	// URL is the https URL of the instance AuthServer, without a path.
	URL string `json:"url"`
	// CAFile is the path of the PEM CA bundle that verifies AuthServer.
	CAFile string `json:"caFile"`
}

// Error lists every violated rule of a document, each naming its field.
type Error struct{ Problems []string }

func (e *Error) Error() string {
	return "invalid bootstrap document:\n  " + strings.Join(e.Problems, "\n  ")
}

// Load reads and validates the bootstrap file at path. A file that cannot be read is returned as the
// operating-system error, so a missing or unreadable file stays distinguishable from a document that is read
// but not acceptable, which is an *Error.
func Load(path string) (*Document, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read bootstrap file: %w", err)
	}
	return Parse(raw)
}

// Parse decodes and validates a bootstrap document. Unknown fields and data after the JSON object are errors.
func Parse(raw []byte) (*Document, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var doc Document
	if err := decoder.Decode(&doc); err != nil {
		return nil, &Error{Problems: []string{"document is not valid: " + err.Error()}}
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, &Error{Problems: []string{"document: data after the JSON object"}}
	}
	if err := doc.Validate(); err != nil {
		return nil, err
	}
	return &doc, nil
}

// Marshal validates the document and encodes it in the form Load reads.
func (d Document) Marshal() ([]byte, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return json.MarshalIndent(d, "", "  ")
}

// Validate returns an *Error that lists every violated rule, or nil.
func (d Document) Validate() error {
	var problems []string
	need := func(field, value string) {
		if strings.TrimSpace(value) == "" {
			problems = append(problems, field+" is required")
		}
	}
	httpsURL := func(field, value string, serverOnly bool) {
		u, err := url.Parse(value)
		switch {
		case value == "":
			problems = append(problems, field+" is required")
		case err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Fragment != "":
			problems = append(problems, field+" must be an https URL with a host")
		case serverOnly && ((u.Path != "" && u.Path != "/") || u.RawQuery != ""):
			problems = append(problems, field+" must be the server only: no path or query")
		}
	}
	absolute := func(field, value string) {
		switch {
		case value == "":
			problems = append(problems, field+" is required")
		case !path.IsAbs(value):
			problems = append(problems, field+" must be an absolute path")
		}
	}
	if d.Version != Version {
		problems = append(problems, fmt.Sprintf("version is %q, only %q is supported", d.Version, Version))
	}
	need("instance", d.Instance)
	need("workspace.path", d.Workspace.Path)
	need("workspace.logicalCluster", d.Workspace.LogicalCluster)
	need("workspace.tenantSlug", d.Workspace.TenantSlug)
	if d.Workspace.TenantSlug != "" {
		if err := checkNamePart(d.Workspace.TenantSlug); err != nil {
			problems = append(problems, "workspace.tenantSlug: "+err.Error()+" (it is a part of the assignment consumer name)")
		}
	}
	for _, ref := range []struct {
		field  string
		object Object
	}{{"controller", d.Controller}, {"serviceAccount", d.ServiceAccount}} {
		need(ref.field+".namespace", ref.object.Namespace)
		need(ref.field+".name", ref.object.Name)
		need(ref.field+".uid", ref.object.UID)
	}
	if d.Controller.UID != "" {
		if err := checkNamePart(d.Controller.UID); err != nil {
			problems = append(problems, "controller.uid: "+err.Error()+" (it is a part of the assignment consumer name)")
		}
	}
	need("nats.url", d.NATS.URL)
	need("nats.stream", d.NATS.Stream)
	if d.NATS.StreamMaxAge <= 0 {
		problems = append(problems, "nats.streamMaxAge is required and must be positive")
	}
	switch {
	case d.NATS.InboxPrefix == "":
		problems = append(problems, "nats.inboxPrefix is required")
	case d.Controller.UID != "" && d.NATS.InboxPrefix != InboxPrefix(d.Controller.UID):
		problems = append(problems, fmt.Sprintf("nats.inboxPrefix is %q, want %q for controller.uid", d.NATS.InboxPrefix, InboxPrefix(d.Controller.UID)))
	}
	need("operationTrust.issuer", d.OperationTrust.Issuer)
	need("operationTrust.audience", d.OperationTrust.Audience)
	httpsURL("operationTrust.jwksURL", d.OperationTrust.JWKSURL, false)
	absolute("operationTrust.caFile", d.OperationTrust.CAFile)
	httpsURL("kcp.server", d.KCP.Server, false)
	absolute("kcp.caFile", d.KCP.CAFile)
	absolute("kcp.tokenFile", d.KCP.TokenFile)
	httpsURL("authServer.url", d.AuthServer.URL, true)
	absolute("authServer.caFile", d.AuthServer.CAFile)
	if len(problems) > 0 {
		return &Error{Problems: problems}
	}
	return nil
}
