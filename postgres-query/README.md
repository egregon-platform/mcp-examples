# Write a business MCP tool over PostgreSQL

A database need not implement MCP. This example combines an ordinary PostgreSQL driver with a native Egregon tool. The only tool is `get_item`: it accepts a business key and reads one value from a configured table. It does not expose arbitrary SQL, a connection string or a password to the caller.

## Authoring points

Read `main.go`:

- `itemTool` is the public schema. Extend it when you change the business operation.
- `Invoke` validates the key, obtains the **SDK-selected** login, executes the operation and distinguishes a missing row from a database failure.
- `databaseLookup` contains the SQL you own. It binds `$1` rather than concatenating user input.
- The non-secret target is fixed in `DB_HOST`, `DB_PORT` and `DB_NAME`. A tool argument cannot redirect the connection.
- The Secret contains only the chosen `username` and `password`. Connections are made per call in this teaching example, so one caller's credential cannot leak through a global connection pool. A production pool must preserve the SDK's credential-context boundaries.
- TLS uses `verify-full`. Database-driver errors are not returned or logged verbatim because they may contain connection details.

This is a deliberately small business tool, not a general SQL console. To support another database, change the driver and query while preserving the separation between trusted connection settings, selected credentials and tool arguments.

## Prepare a disposable database

Run `schema.sql` as the owner of a database you control. It creates an `example_items` table and one synthetic `release → ready` item. Give a dedicated application login SELECT on that table only; use that login in the example Secret.

Use a server certificate trusted by the image's system roots. For a private CA, mount a public CA ConfigMap on the controller and set `DB_SSL_ROOT_CERT` to its mounted `ca.crt` file. Do not disable verification. The configured host must match the certificate.

## Build and connect

```sh
# Repository root:
go build -o bin/postgres-query ./postgres-query
docker build -f postgres-query/Dockerfile -t YOUR_REGISTRY/my-postgres-tools:YOUR_VERSION .
docker push YOUR_REGISTRY/my-postgres-tools:YOUR_VERSION
cp postgres-query/deployment.yaml postgres-query/deployment.local.yaml
```

Edit the image, names/namespace, database profile and matching egress host/port. Prepare the Secret shape from `secret.example.yaml`; do not apply placeholder credentials. The SDK account's Secret read is explicit in the deployment. Apply the deployment and configure the intended caller's binding as described in the root README.

```sh
egregon help mcp/integrations/example-postgres/get_item
egregon mcp/integrations/example-postgres/get_item --args '{"key":"release"}'
```

The structured result distinguishes `found: false` from an error. Credential absence is a local refusal; a failed database query is not falsely described as a missing item.

## Cleanup

Remove only your configured native deployment/caller binding and unshared example Secret. Drop the synthetic table/database through your own database administration process if it was created solely for this exercise. Never run cleanup against a shared production database.
