# Write your first native MCP tools

Read `main.go` from top to bottom. There is no remote HTTP server, database, URL or application Secret in this example.

## Where to change the behavior

1. `tools` contains the actual MCP declarations. `echo` accepts a required string and returns text plus structured content; `clock` accepts an empty object and returns the current time.
2. `Discover` returns the declarations. The SDK applies the addressed Mcp's whitelist and credential context.
3. `Summary` provides one authored purpose sentence for each native tool.
4. `Invoke` validates arguments and performs the operation. Absent arguments are not the same as `{}`. A tool-level failure is returned with `isError`; an unknown method uses a native RPC error.
5. `main` supplies the implementation to `mcpsdk.Run`. Hosting, native authorization and the wire protocol remain SDK responsibilities.

Add a third declaration and handler to make this your own controller. Keep the schema and implementation consistent; a schema is not a reason to omit validation in the handler. The reserved `{ "help": true }` request is handled by the SDK and must not become a business argument.

## Build and deploy

From the repository root:

```sh
go build -o bin/local-tools ./local-tools
docker build -f local-tools/Dockerfile -t YOUR_REGISTRY/my-local-tools:YOUR_VERSION .
docker push YOUR_REGISTRY/my-local-tools:YOUR_VERSION
cp local-tools/deployment.yaml local-tools/deployment.local.yaml
```

Edit the local deployment's image, namespace and names. It includes the native service-account roles needed by the SDK, then McpController and Mcp. Its external network rules are empty because these functions need no external service. Platform-required connections are supplied by Egregon.

Follow the root README to apply it and bind `caller-rbac.example.yaml` to your intended caller. After the Mcp catalogue is available:

```sh
egregon help mcp/integrations/example-local-tools/echo
egregon mcp/integrations/example-local-tools/echo --args '{"message":"Hello from my own MCP"}'
egregon mcp/integrations/example-local-tools/clock --args '{}'
```

Use your actual namespace/name if changed. The process is a native Egregon controller, not a web server accepting these calls on a public port.

## Cleanup

Delete the configured deployment and caller-grant files with the native kubeconfig. They contain no namespace or shared installation resources. Do not remove finalizers or delete a shared namespace.
