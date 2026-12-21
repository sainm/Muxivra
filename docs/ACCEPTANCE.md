# Standalone acceptance checklist

The CI fixtures validate protocol behavior, not actual vendor products. Before
shipping a release tag, qualify the packaged native binary with the actual
Windows installation and approved MCP registrations. Never point an automated
write-tool test at a production environment.

## Automated acceptance

```shell
cargo test --locked --all-targets
cargo build --locked --release
python tests/smoke.py target/release/muxivra
python tests/phase_smoke.py target/release/muxivra
```

On Windows use `target/release/muxivra.exe` and run
`python tests/windows_cleanup.py target/release/muxivra.exe`. This test checks
that closing an active MCP session or terminating the gateway releases the
local fixture process tree and inherited gateway log handles. The Windows
test requires a real Windows runner.

The fixture suite exercises 501
tools (pagination, searchable exposure, direct/hybrid policy), two independent
downstream sessions, stdio and authenticated Streamable HTTP upstreams,
HTTP and stdio downstreams, active and periodic health, tool inventory,
list_changed, denied tool invocation, JSON Schema validation, Resource/Prompt
routing, lifecycle generation cancellation, unavailable and recovered servers,
config compare-and-swap, import, live session policy and event API, cached discovery without process startup, and session-local large-result paging. It never makes
production tool calls. Browser CI exercises the Hisha mockup independently.

## VS Code / Copilot acceptance (real desktop)

1. Extract the correct verified CI distribution. Copy gateway.example.yaml to
   gateway.yaml. Set a random MUXIVRA_ADMIN_TOKEN and a distinct
   MUXIVRA_DATA_TOKEN. Run the binary with --check and then --config gateway.yaml.
2. Register approved actual stdio or Streamable HTTP servers. Check each
   through POST /api/v1/servers/{name}/check. Confirm status, observation time,
   tool count and inventory. Start an isolated test service; stop and restart
   it through the lifecycle API, confirming an old client session cannot invoke it.
3. In VS Code, configure one MCP server pointing to the Gateway /mcp. Disable
   individual upstream registrations for this test to avoid duplicate tools.
   Configure Search exposure; the gateway should list exactly three meta-tools.
   Compare Copilot's available tool count (it also has its own built-in tools).
4. Register actual upstream MCPs with more than the desired client tool budget.
   Use search_tools, get_tool and call_tool for an approved read-only operation
   that is not directly exposed. Confirm no "too many tools" error and accurate
   output. Test hybrid pinned operations and direct mode overflow.
5. Enable default-deny phase control and apply a restrictive policy through
   PUT /api/v1/sessions/{id}/policy from the trusted controller. Check that only
   authorized tools can be called and another session remains unaffected. Keep
   an invocation queued behind an in-flight call, change the phase, and confirm
   that the queued call does not reach the upstream. An operation already
   dispatched cannot be rolled back by changing the policy.
6. Run approved stateful cases on two independent test sessions with dedicated
   upstream browser instances. A generic MCP allowlist cannot identify which
   underlying browser a shared service will use. Verify cancellation and
   timeout handling. For an expired HTTP session, confirm that the failed
   operation is not replayed; a later stateless request may reconnect, but a
   stateful session must be opened explicitly. On Windows, verify that stopping
   the gateway releases fixture processes and temporary files.
7. For Claude Code and Codex, generate their respective client config exports,
   integrate only the gateway entry, restart/reconnect the client and repeat
   safe read-only discovery and invocation.

## Authentication acceptance

Use a non-production test provider to validate HTTPS and the client-credentials
grant. Verify bad credentials return an appropriate unavailable status and
no raw tokens in audit events. For user-delegated authorization, provide a valid
externally acquired bearer token via its environment variable. Browser-based
OAuth authorization-code enrollment, refresh-token renewal inside an existing
session, and arbitrary HTTP headers are not supported. Native inputs are
trusted administrator data; do not expose management to remote/untrusted users.

## Release criterion

Both OS jobs and the prototype browser test must pass before the
publication job runs. CI verifies each ZIP against its SHA-256 sidecar and
runs integration tests against the extracted executable, including the
Windows-only process-tree test. The exact Cargo.lock must be committed,
and the real-client checks above still require deployment-owner sign-off.
Tag only the accepted commit. The workflow publishes Windows/Linux ZIPs and
SHA-256 sidecars for v* tags.
