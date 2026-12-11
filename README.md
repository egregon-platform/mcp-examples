# Egregon MCP examples

Learn to **write your own tools and controllers**, not just connect a pre-installed integration. Start with [local-tools](local-tools/): its one source file declares the tools and implements their behavior.

| Example | Author-controlled code | What it teaches |
| --- | --- | --- |
| [Local tools](local-tools/) | `local-tools/main.go` | Tool schemas, discovery, short help, argument validation, results and errors. |
| [HTTP MCP](http-mcp/) | `http-mcp/adapter.go` | Implementing a native controller that wraps an existing Streamable HTTP MCP server. |
| [PostgreSQL query](postgres-query/) | `postgres-query/main.go` | Your own parameterized business operation over an ordinary database driver. |
| [MongoDB facade](mongodb-facade/) | `facade.go`, `tools.go`, `profile.go` | A native facade around an unchanged upstream server in the same Pod; credential-specific sessions and a controlled public tool surface. |

More examples can be added as independent directories. Database integrations in this collection are **MCP tools**, not ProtocolAdapters. See [protocol-adapter-examples](https://github.com/egregon-platform/protocol-adapter-examples) for raw network connections and [template-examples](https://github.com/egregon-platform/template-examples) for agents, teams and workflows.

## What you write, what the SDK does

You implement `Discover` and `Invoke`, declare tool schemas, validate business arguments and own the operation's effects. Native tools also implement `Summary`. The SDK handles the Egregon transport, native admission, controller/resource lifetimes, selected credentials, catalogue/help and replies. An MCP result with `isError` is not the same as an RPC error or a refusal before execution.

The [sdk/](sdk/) directory is a pinned source snapshot of the SDK and its necessary library dependencies. The original owners remain in the platform; this is not a second handwritten transport implementation. Root `go.mod` uses local replacements, so **the examples build without access to the private monorepository**. Public Go dependencies are pinned by `go.mod`/`go.sum`.

## Build from this repository's root

Go 1.27 or the supplied Go 1.27.2 Docker builder is required.

```sh
go build ./local-tools ./http-mcp ./postgres-query ./mongodb-facade

docker build -f local-tools/Dockerfile \
  -t YOUR_REGISTRY/my-local-tools:YOUR_VERSION .
docker push YOUR_REGISTRY/my-local-tools:YOUR_VERSION
```

Use a registry your Egregon installation can pull from. Each example has its own Dockerfile; MongoDB also has `upstream.Dockerfile`, which preserves the official server's files and changes only its numeric container user.

Running a native controller with `go run` without its hosting bootstrap is not a standalone HTTP-server mode. Egregon's hosting operator supplies that bootstrap and the rotating service-account credential when it starts an `McpController`.

## Install one example

Read the selected directory first. Each contains an explicit `deployment.yaml`: service-account permissions, McpController, and Mcp. There is no generated installer. Copy it to `deployment.local.yaml` and edit the image, names, namespace and connection settings. Use an existing suitable namespace or create a fresh one; do not apply an example over somebody else's controller.

```sh
kubectl apply -f local-tools/deployment.local.yaml
kubectl -n integrations get mcpcontroller example-local-tools -o yaml
kubectl -n integrations get mcp example-local-tools -o yaml
```

Use a native Workspace kubeconfig, not the physical cluster API. Installing the shown cluster-scoped SDK roles requires suitable administrative permissions in that Workspace. The SDK service account watches MCP resources across the Workspace, but receives Secret reads only for the explicitly named example login. These are implementation permissions, not the caller's rights.

`caller-rbac.example.yaml` is separate. Replace its `REPLACE_WITH_NATIVE_CALLER_USERNAME` with the **actual native principal**, or supply your normal group binding. A display name or email is not automatically that principal. For the identity of the current native kubeconfig:

```sh
kubectl create -f - -o jsonpath='{.status.userInfo.username}{"\n"}' <<'EOF'
apiVersion: authentication.k8s.io/v1
kind: SelfSubjectReview
EOF
```

Bind only the intended functions. A whitelist limits the published tool surface; it does not replace caller RBAC. The example grants do not give the caller access to database passwords or HTTP tokens.

## Extend an example

Change its tool declarations and handlers, build a new image, and update that example's McpController. For a new example, add a directory containing its code, Dockerfile, explicit deployment, credential shape if needed and README, then add a row to this page. Do not make a new example depend on starting every other example.

Keep installation-specific credentials in Secrets, never in arguments, returned results or source control. Use `*.local.yaml` for configured manifests. Neither SDK delivery nor a handler's return gives arbitrary external effects an exactly-once guarantee. A lost response may require checking the effect before retrying.

When finished, delete only the configured deployment/caller manifests you created and any unshared example Secrets. Preserve shared namespaces and let native finalizers finish normally.

## Provenance

The local-tools, HTTP-MCP and MongoDB facade sources and SDK snapshot come from `zefir01/ai-platform@140dc52569a2efa32374283c96556a7989476589`. The PostgreSQL business tool is a small teaching example using the same SDK. Service-account RBAC follows the existing bootstrap consumer contract. Runtime hosting requires a compatible Egregon installation; compilation alone does not certify every upstream database, credential type or platform release.
