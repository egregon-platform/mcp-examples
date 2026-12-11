# Write a controller that wraps an HTTP MCP server

This example shows the native `Implementation` behind an HTTP integration. It is **not** a ProtocolAdapter and is not just a registration for a hidden pre-installed controller: the Go source and Dockerfile are here.

## Read the implementation

Start with `adapter.go`:

- `Discover` obtains the upstream tool declarations for the addressed Mcp and selected credential context.
- `targetOf` derives the destination from `Mcp.spec.url`, not from tool arguments. It creates separate session identities for the Mcp lifetime and credential version.
- `headersOf` defines this implementation's Secret contract: **each key is an HTTP header and each value is the complete header value**. No implicit Bearer prefix is added. Invalid/empty headers and protocol-owned headers are rejected.
- `Invoke` forwards the exact arguments and preserves results, RPC errors and the distinction between an effect-free refusal and an unknown outcome. It does not blindly retry a timed-out write.
- `forwardProgress` forwards upstream progress without treating it as final business completion.

The reusable Streamable HTTP transport is in the SDK snapshot. Modify the adapter's catalogue, request transformation or credential interpretation to integrate your own service; do not rewrite native admission or silently discard unknown outcomes.

## Build and configure

```sh
# Repository root:
docker build -f http-mcp/Dockerfile -t YOUR_REGISTRY/my-http-mcp:YOUR_VERSION .
docker push YOUR_REGISTRY/my-http-mcp:YOUR_VERSION
cp http-mcp/deployment.yaml http-mcp/deployment.local.yaml
```

Replace the image, namespace/names, `issues.example.org`, `spec.url` and whitelist with your actual Streamable HTTP MCP server. Its declared tool names and schemas are authoritative: `get_issue` and `search_issues` in the manifest are examples, not an assumption about every server.

Prepare the Secret shown by `secret.example.yaml` through your trusted credential process. The default sample uses `Authorization: Bearer …`. Store the exact header value without a trailing newline. Do not supply a refresh-token store or unrelated Secret keys: this implementation interprets every key as a header. Missing declared credentials never fall back to anonymous access.

The deployment gives the SDK account access to that one Secret and restricts egress to the configured HTTPS host. `spec.url` does not itself grant network access. Configure additional destinations only when the chosen server actually needs them.

Apply the configured manifest and the intended caller binding as explained in the root README, then inspect the catalogue:

```sh
egregon --help
egregon help mcp/integrations/example-http-mcp/get_issue
# Use the real help's argument schema to make a read-only first call.
```

`allow_secret_override: false` keeps the example on its selected account. Supporting override requires both the corresponding Mcp setting and explicit access to the permitted Secrets; it must not become a way for arbitrary arguments to select another account.

The health listener is on 8080. It is not the public MCP API. A healthy listener alone does not establish upstream discovery or a successful tool call.

## Cleanup

Delete your configured deployment and caller binding through the native API; remove the example Secret only if it is unshared. This does not undo effects already performed by the upstream server.
