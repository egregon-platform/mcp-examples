# Build a native facade around the MongoDB MCP server

This is the more advanced database example: keep the upstream server unchanged and write an Egregon-native facade around it. The source is included so an author can inspect and adapt the connection policy, credential handling and exposed tools.

## Read these files

- `profile.go`: the trusted seed hosts, authentication database, timeout and TLS settings. URI components are encoded; credentials cannot add another destination. TLS verification is always enabled.
- `facade.go`: selected credentials produce a private session-bound connection. The internal `connect` returns a connection ID which the facade inserts itself, not a value chosen by the caller. Errors from connection setup are redacted.
- `tools.go`: the author-owned tool allowlist and removal of the internal `connectionId` parameter. Connection-management, Atlas and other non-public tools are not exposed.
- `redact.go`: credential redaction for upstream errors.
- `main.go` / `probes.go`: lifecycle and the health listener.

The included deployment narrows the published surface further to `list-databases`, `list-collections` and `find`. The underlying facade can expose other explicitly supported tools if you deliberately extend the Mcp whitelist and caller grants. Database account privileges remain an independent boundary.

## Build both images

From the repository root:

```sh
docker build -f mongodb-facade/Dockerfile -t YOUR_REGISTRY/my-mongodb-facade:YOUR_VERSION .
docker build -f mongodb-facade/upstream.Dockerfile -t YOUR_REGISTRY/my-mongodb-server:YOUR_VERSION .
docker push YOUR_REGISTRY/my-mongodb-facade:YOUR_VERSION
docker push YOUR_REGISTRY/my-mongodb-server:YOUR_VERSION
```

`upstream.Dockerfile` pins the official MongoDB MCP server v3.4.0 by image digest. It changes only `USER` to that image's existing numeric UID/GID, so Egregon's non-root hosting can verify it. It is not a fork of the upstream program. The facade expects that server's catalogue; do not switch upstream versions without checking their contract.

## Configure a connection

Copy `deployment.yaml` to `deployment.local.yaml`. Set both images, namespace/names, `MONGODB_SEED_HOSTS`, authentication source and the matching egress rules. Include each required replica-set member in the allowed destinations. If needed, add `MONGODB_REPLICA_SET`.

Prepare the default login Secret using `secret.example.yaml`. Username/password are selected by the SDK for each credential context, not accepted as tool arguments. Start with a read-only account. This example disables credential override; enabling it requires deliberate Secret grants as well as the Mcp setting.

The official server is an `upstream` container on **127.0.0.1:3000** in the same Pod. It uses session-scoped connections, no preconfigured connection string and disabled loggers/telemetry so the hidden credential-bearing connect is not logged. Do not expose that loopback endpoint as a public unauthenticated service. The facade health port is not an upstream tool endpoint.

System certificate roots are used by default. For a private CA, add a public CA ConfigMap volume, mount it in `spec.upstream.volume_mounts`, and set `MONGODB_TLS_CA_FILE` in the facade environment to the same absolute path. Do not turn TLS verification off.

Apply the configured deployment and the caller binding from the root instructions. After discovery:

```sh
egregon help mcp/integrations/example-mongodb/list-databases
egregon mcp/integrations/example-mongodb/list-databases --args '{}'
egregon help mcp/integrations/example-mongodb/find
```

Use `find` only with the actual help's schema and a collection your account may read. The caller cannot submit `connectionId`, `connectionString` or `uri` to change the configured connection.

## Updating and cleanup

Connections are keyed by the Mcp lifetime/generation and selected Secret version. This is not an exactly-once layer for arbitrary database writes. Do not add blind retry after an uncertain effect.

Remove your configured deployment/caller binding and unshared login Secret when finished. The example does not create or drop a database and cleanup must not remove user data.
