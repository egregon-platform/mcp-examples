# The official MongoDB MCP server v3.4.0 (mongodb-js/mongodb-mcp-server commit 1832d8ba5b16bf80dd098224da6e8758d336660f).
# The digest is the published multi-platform image mongodb/mongodb-mcp-server:3.4.0; its SLSA provenance attestation names that
# commit and the GitHub Actions run that built it. The only change is the numeric user: the image's own USER is the name `mcp`
# (uid 100, gid 101), which a Pod with runAsNonRoot cannot start because the kubelet cannot prove a name is not root.
# Everything else (files, ENTRYPOINT, WORKDIR, ENV) is the published image's.
FROM mongodb/mongodb-mcp-server@sha256:6fd4f816eecf984047c7fbaa5be6724000fc76ed82828277e0973b29acafddb1
USER 100:101
