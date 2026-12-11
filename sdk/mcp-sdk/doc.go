// Package mcpsdk lets a customer's MCP controller process serve the incoming, authorized tool calls that are
// addressed to the Mcp objects bound to its McpController, in one Egregon Workspace.
//
// The process is started by the hosting operator, which writes a bootstrap document (package bootstrap) and
// keeps a rotating kcp ServiceAccount token on disk. The author supplies an Implementation (tool discovery and
// tool invocation) and calls Run. The SDK owns everything around it: which Mcp objects this controller
// lifetime serves, the NATS session, command admission through the Core library, the ACK and redelivery
// contract, replies, the catalogue in Mcp.status, the call history in Events, and coordination of several
// replicas. The author owns the tool logic, its schemas and its effects.
//
// Tool help. Every tool answers a call whose arguments are exactly {"help":true} with its full original declaration
// (core/toolhelp.Result), and Mcp.status.tools carries only the short catalogue entry. The help is answered by the SDK
// itself, without Implementation.Invoke and without asking the upstream anything, from the declaration cached by the
// credential-specific discovery: the credential context is selected exactly as for a normal call (an override only when
// the Mcp allows it, otherwise default_secret_name, otherwise anonymous), the catalogue of that context is the one cache
// (Mcp lifetime and generation, Secret namespace, name and resourceVersion, override), and a refused or unreadable
// Secret, an unavailable discovery, a tool that is absent from, filtered in or not whitelisted for that context fail the
// help exactly as they fail a normal call. No other context is searched and nothing is answered from the catalogue of
// another one.
//
// This version is server-only: it receives calls and answers them. It has no client for calling other services,
// and the replies it sends are not new calls.
//
// kcp rights. In the controller's own namespace: McpController `get`, `list` and `watch` with resourceNames limited to
// the controller itself (kcp authorizes `list` and `watch` with resourceNames only for requests with the field selector
// metadata.name=<name>, which the SDK sends; an unfiltered list stays refused), and Lease `get`, `create`, `update`.
// Secret `get` is in the namespace of each Mcp (its default Secret) and in the namespace of each Secret reference a
// caller may select (an override). Across all namespaces of the one Workspace (a ClusterRole bound in it): Mcp `get`,
// `list`, `watch`, `mcps/status` `patch`, Event `create`, `patch`. With McpController `get` only, Run does not start
// serving: it waits for the McpController watch before it dials NATS, the HTTP probes of the author's process stay
// green, and the log says "cannot watch the McpController; retrying".
package mcpsdk
