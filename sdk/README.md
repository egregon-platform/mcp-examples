# SDK snapshot used by these examples

This directory is a **pinned build dependency**, not another implementation of Egregon's protocol and not the source of truth for the platform SDK.

Source: `zefir01/ai-platform`, commit `140dc52569a2efa32374283c96556a7989476589`, under `services/egregon/`.

It contains the non-test Go source packages in the dependency closure of the local-tools, HTTP-MCP and MongoDB-facade examples, plus their Go module files. The included modules are `mcp-sdk`, `core`, `core/kcpanswer`, `core/lifecycle`, `core/telemetrysdk`, and `proto`. Deployment configuration, credentials, fixture state, platform service implementations and compiled binaries are not included.

The original module names are preserved. The repository-root `go.mod` replaces them with these local directories. **Build the examples from the repository root.** No private GitHub access or `GOPRIVATE` setup is needed to resolve these modules. Public third-party Go dependencies are still downloaded normally.

The author writes `Discover`, `Invoke`, tool declarations and the operation's logic. The SDK retains native identity/lifetime admission, credential selection, catalogue/help, transport, replies and replica coordination. Do not remove those checks to make a sample appear to work. See `mcp-sdk/doc.go` and `mcp-sdk/api.go` for the actual API.

An Egregon installation compatible with this snapshot is required for hosted execution. A local `go build` validates compilation, not compatibility with every deployed version. The hosting operator supplies `EGREGON_BOOTSTRAP_FILE` and the referenced service-account/token files; an empty hand-written bootstrap is not a standalone server mode.

Maintainers update this snapshot from the owning platform revision: collect the Go dependency closure for every example, copy the required non-test source packages/module files without changing their runtime logic, update this provenance and rebuild all examples. Do not copy an entire installation or silently maintain a divergent SDK in this directory. New examples belong outside `sdk/`.
