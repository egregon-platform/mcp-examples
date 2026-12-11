package agentprincipal

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	executionNamespaceSeparator = "--"
	maxServiceAccountNameLength = 253
)

// EnvSandboxAgentKind is addressing configuration, not a grant.
const EnvSandboxAgentKind = "EGREGON_SANDBOX_AGENT_KIND"

type Kind string

const (
	KindAgent        Kind = "Agent"
	KindClusterAgent Kind = "ClusterAgent"
)

var serviceAccountPrefixes = map[Kind]string{
	KindAgent:        "agent-",
	KindClusterAgent: "clusteragent-",
}

func ParseKind(value string) (Kind, error) {
	kind := Kind(value)
	if _, ok := serviceAccountPrefixes[kind]; !ok {
		return "", fmt.Errorf("agentprincipal.ParseKind: agent kind must be %q or %q, got %q", KindAgent, KindClusterAgent, value)
	}
	return kind, nil
}

const maxLabelLength = 63

var (
	labelRE     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	subdomainRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

func isLabel(s string) bool { return len(s) <= maxLabelLength && labelRE.MatchString(s) }

type Layout string

const (
	LayoutLegacy Layout = "legacy"
	LayoutV1     Layout = "v1"
)

const (
	EnvInstance               = "EGREGON_INSTANCE"
	EnvSandboxNamespaceLayout = "EGREGON_SANDBOX_NAMESPACE_LAYOUT"

	legacyPrefix                = "sandboxes-"
	v1Prefix                    = "sb-"
	maxExecutionNamespaceLength = maxLabelLength
)

func ParseLayout(value string) (Layout, error) {
	switch layout := Layout(value); layout {
	case LayoutLegacy, LayoutV1:
		return layout, nil
	}
	return "", fmt.Errorf("agentprincipal.ParseLayout: sandbox namespace layout must be %q or %q, got %q", LayoutLegacy, LayoutV1, value)
}

// The zero Naming is invalid: every method returns an error until it comes from NewNaming or NamingFromEnvironment, so a consumer without a
// policy cannot silently use a layout.
type Naming struct {
	instance string
	layout   Layout
}

func NewNaming(instance string, layout Layout) (Naming, error) {
	if _, err := ParseLayout(string(layout)); err != nil {
		return Naming{}, err
	}
	if !isLabel(instance) {
		return Naming{}, fmt.Errorf("agentprincipal.NewNaming: instance must be a DNS-1123 label (^[a-z0-9]([-a-z0-9]*[a-z0-9])?$, <=63 chars), got %q", instance)
	}
	if layout == LayoutV1 && strings.Contains(instance, executionNamespaceSeparator) {
		return Naming{}, fmt.Errorf("agentprincipal.NewNaming: instance must not contain %q for layout %q, got %q", executionNamespaceSeparator, layout, instance)
	}
	return Naming{instance: instance, layout: layout}, nil
}

func NamingFromEnvironment(lookup func(string) (string, bool)) (Naming, error) {
	instance, ok := lookup(EnvInstance)
	if !ok || instance == "" {
		return Naming{}, fmt.Errorf("agentprincipal.NamingFromEnvironment: environment variable %s is required", EnvInstance)
	}
	value, ok := lookup(EnvSandboxNamespaceLayout)
	if !ok || value == "" {
		return Naming{}, fmt.Errorf("agentprincipal.NamingFromEnvironment: environment variable %s is required (%q or %q)", EnvSandboxNamespaceLayout, LayoutLegacy, LayoutV1)
	}
	layout, err := ParseLayout(value)
	if err != nil {
		return Naming{}, fmt.Errorf("agentprincipal.NamingFromEnvironment: %s: %w", EnvSandboxNamespaceLayout, err)
	}
	return NewNaming(instance, layout)
}

func (n Naming) CheckInstance(configured string) error {
	if err := n.check("CheckInstance"); err != nil {
		return err
	}
	if n.instance != configured {
		return fmt.Errorf("agentprincipal.Naming.CheckInstance: configured instance %q differs from the naming policy instance %q (environment %s)", configured, n.instance, EnvInstance)
	}
	return nil
}

func (n Naming) Instance() string { return n.instance }

func (n Naming) Layout() Layout { return n.layout }

func (n Naming) IsSet() bool { return n.layout != "" }

func (n Naming) Policy() string { return n.instance + "/" + string(n.layout) }

func (n Naming) check(operation string) error {
	if !n.IsSet() {
		return fmt.Errorf("agentprincipal.Naming.%s: naming policy (instance and sandbox namespace layout) is not set", operation)
	}
	return nil
}

func (n Naming) prefix() string {
	if n.layout == LayoutV1 {
		return v1Prefix + n.instance + executionNamespaceSeparator
	}
	return legacyPrefix
}

// The whole name must be a DNS-1123 label, at most 63 chars in both layouts (for v1 the fixed overhead is 7, so instance+slug+namespace <= 56);
// it is never truncated or hashed. The encoding is injective inside one layout and instance: slug contains no "--" and cannot end with "-",
// so the first "--" after the prefix is the separator. "sb-" is not a valid start of any legacy name ("sandboxes-"), so the two layouts never collide.
func (n Naming) ExecutionNamespace(workspacePath, namespace string) (string, error) {
	if err := n.check("ExecutionNamespace"); err != nil {
		return "", err
	}
	slug, found := strings.CutPrefix(workspacePath, "root:")
	if !found || !isLabel(slug) || strings.Contains(slug, executionNamespaceSeparator) {
		return "", fmt.Errorf("agentprincipal.Naming.ExecutionNamespace: workspacePath must be \"root:<slug>\" with slug a DNS-1123 label (^[a-z0-9]([-a-z0-9]*[a-z0-9])?$, <=63 chars) without %q, got %q", executionNamespaceSeparator, workspacePath)
	}
	if !isLabel(namespace) {
		return "", fmt.Errorf("agentprincipal.Naming.ExecutionNamespace: namespace must be a DNS-1123 label (^[a-z0-9]([-a-z0-9]*[a-z0-9])?$, <=63 chars), got %q", namespace)
	}
	result := n.prefix() + slug + executionNamespaceSeparator + namespace
	if len(result) > maxExecutionNamespaceLength {
		budget := maxExecutionNamespaceLength - len(n.prefix()) - len(executionNamespaceSeparator)
		return "", fmt.Errorf("agentprincipal.Naming.ExecutionNamespace: layout %q result %q is %d chars, over the %d-char limit; len(slug)+len(namespace) must be <=%d, got %d+%d", n.layout, result, len(result), maxExecutionNamespaceLength, budget, len(slug), len(namespace))
	}
	return result, nil
}

func (n Naming) ParseExecutionNamespace(physical string) (workspacePath, namespace string, err error) {
	if err := n.check("ParseExecutionNamespace"); err != nil {
		return "", "", err
	}
	rest, found := strings.CutPrefix(physical, n.prefix())
	if !found {
		return "", "", fmt.Errorf("agentprincipal.Naming.ParseExecutionNamespace: %q is not an execution namespace of policy %s (prefix %q)", physical, n.Policy(), n.prefix())
	}
	slug, namespace, found := strings.Cut(rest, executionNamespaceSeparator)
	if !found {
		return "", "", fmt.Errorf("agentprincipal.Naming.ParseExecutionNamespace: %q has no %q between Workspace slug and namespace", physical, executionNamespaceSeparator)
	}
	workspacePath = "root:" + slug
	back, err := n.ExecutionNamespace(workspacePath, namespace)
	if err != nil {
		return "", "", fmt.Errorf("agentprincipal.Naming.ParseExecutionNamespace: %q: %w", physical, err)
	}
	if back != physical {
		return "", "", fmt.Errorf("agentprincipal.Naming.ParseExecutionNamespace: %q does not round-trip (policy %s yields %q)", physical, n.Policy(), back)
	}
	return workspacePath, namespace, nil
}

func (n Naming) IsExecutionNamespace(physical string) bool {
	_, _, err := n.ParseExecutionNamespace(physical)
	return err == nil
}

func (n Naming) ServiceAccountPrincipal(workspacePath, namespace string, kind Kind, agentName string) (string, error) {
	physical, err := n.ExecutionNamespace(workspacePath, namespace)
	if err != nil {
		return "", err
	}
	serviceAccount, err := ServiceAccountNameFor(kind, agentName)
	if err != nil {
		return "", err
	}
	return "system:serviceaccount:" + physical + ":" + serviceAccount, nil
}

// The result is at most 253 chars (247 for an Agent name, 240 for a ClusterAgent name); it is never truncated or hashed. The distinct
// prefixes keep an Agent and a ClusterAgent of the same name apart in one physical namespace.
func ServiceAccountNameFor(kind Kind, agentName string) (string, error) {
	prefix, ok := serviceAccountPrefixes[kind]
	if !ok {
		return "", fmt.Errorf("agentprincipal.ServiceAccountName: agent kind must be %q or %q, got %q", KindAgent, KindClusterAgent, kind)
	}
	maxName := maxServiceAccountNameLength - len(prefix)
	if len(agentName) < 1 || len(agentName) > maxName || !subdomainRE.MatchString(agentName) {
		return "", fmt.Errorf("agentprincipal.ServiceAccountName: %s name must be a DNS-1123 subdomain of 1..%d chars (ServiceAccount %q + name within %d), got %d chars %q", kind, maxName, prefix, maxServiceAccountNameLength, len(agentName), agentName)
	}
	return prefix + agentName, nil
}
