# Muxivra Management API v1

Default management URL: `http://127.0.0.1:8080`. MCP endpoint: `/mcp`.
Only loopback listener addresses are accepted. All management endpoints except
`/healthz` require an administrator bearer token sourced from the configured
environment variable (default `MUXIVRA_ADMIN_TOKEN`, at least 24 characters).
The management API rejects Origin-bearing requests and non-loopback Host values.
Use the VS Code Extension **host**, not the Workbench webview, to call it.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | /healthz | Process liveness; no backend availability claim |
| GET | /api/v1/config | Current persisted configuration and SHA-256 revision |
| GET | /api/v1/servers | Registered backend states, including disabled and unchecked |
| GET | /api/v1/servers/{name} | One backend state |
| POST | /api/v1/servers/{name}/check | Active initialize + tools/list probe |
| PUT | /api/v1/servers/{name} | Register or replace backend configuration |
| DELETE | /api/v1/servers/{name} | Remove backend and its pinned tools |
| PUT | /api/v1/exposure | Change exposure mode, limit and pins |

Mutations require an exact quoted `If-Match: "<revision>"` from GET config.
HTTP 428 means missing revision; 409 means stale revision/external edit; 400 means
invalid config; 401 means invalid/missing token; 403 means nonlocal browser request;
404 means unknown backend; 503 means management disabled; 500 means persistence
failure. Axum may return its standard HTTP 422/400 when JSON cannot be decoded.

## Register an MCP server

PUT /api/v1/servers/knowledge
Content-Type: application/json

```json
{
  "name": "knowledge",
  "enabled": true,
  "allowed_tools": ["search_documents", "get_document"],
  "connection": {
    "transport": "http",
    "url": "http://127.0.0.1:8001/mcp"
  }
}
```

For stdio replace connection with:

```json
{"transport":"stdio","command":"C:\\Hisha\\tools\\knowledge-mcp.exe","args":[],"inherit_env":[]}
```

Omitting the allowed list denies all. `allow_all_tools: true` is an explicit
alternative for trusted servers. For authenticated HTTP backends use
`bearer_token_env` (name of an environment variable; HTTPS required except loopback).
Process `env` values are saved in the local config: prefer `inherit_env` for credentials.

Registration itself does not execute the command; enabled HTTP backends may be checked by scheduled polling.
The client can now POST the check endpoint. Use GET to poll/check the result.

## Status response

Illustrative response (not measured values):

```json
{
  "revision": "current-configuration-revision",
  "server": {
    "name": "knowledge",
    "transport": "http",
    "enabled": true,
    "status": "available",
    "checked_at_ms": 1797854400000,
    "latency_ms": 210,
    "total_tools": 60,
    "permitted_tools": 2,
    "error_code": null,
    "source": "probe"
  }
}
```

States: disabled (configured off), unchecked (no result yet), checking (probe in
progress), available (MCP initialization and tools/list (when advertised) succeeded), unavailable
(connect/discovery/timeout/closed-session observation). A tool returning a
business failure is not proof the MCP server is down. An available status is
last-observed, not guaranteed current. Zero permitted tools is valid and shown
separately. The active probe creates a temporary connection; never calls business
tools. It may start a configured stdio process, so use on demand rather than
aggressively polling. GET does not launch MCP processes. Error codes intentionally
omit URLs, arguments, and backend credentials. A bounded recent-event log is available via GET /api/v1/events.

## Change semantics

Writes validate and atomically replace YAML, check on-disk revision for external
edits, and return a new revision. Make one write at a time. New sessions see the
new registry/exposure. Existing sessions receive live allowlist and exposure changes for unchanged transports.
Removed, disabled, changed-connection, or revoked tools become unavailable on subsequent requests; in-flight calls are not rolled back. Reconnect for added or replaced backend transports. Availability observations are preserved for unchanged backends and reset for modified or restarted backends. HTTP/stdio deployment settings
are startup settings and cannot be changed through these endpoints.

## Operational endpoints (v0.2)
| Method | Path | Behavior |
|---|---|---|
| POST | /api/v1/servers/check-all | Probe enabled backends with concurrency four; returns states |
| GET | /api/v1/servers/{name}/tools?offset=0&limit=50 | Last observed tool inventory, full schemas and permitted flag, max 100 per page |
| POST | /api/v1/servers/{name}/lifecycle/start | Persist enabled=true and probe; returns resulting status |
| POST | /api/v1/servers/{name}/lifecycle/stop | Persist enabled=false; cancel old processes and connections |
| POST | /api/v1/servers/{name}/lifecycle/restart | Rotate runtime generation, cancel old connections, probe |
| GET | /api/v1/events?after=0&limit=100 | Bounded in-memory sanitized event history |
| POST | /api/v1/import/preview | Convert VS Code/Claude JSON or Codex TOML to disabled registrations |
| POST | /api/v1/import/apply | Atomically register reviewed disabled entries; If-Match required |
| GET | /api/v1/config/export/{format} | Generate a single gateway registration for vscode, claude, codex |
| PUT | /api/v1/policy | Atomic exposure + server tool allowlists |
Lifecycle and policy writes require If-Match. Restart does not change the YAML
revision. All three operations require a fresh downstream session to obtain new
connections. A successful start can return an unavailable health result: the
registration is enabled but its MCP is not usable yet. Stop does not stop a
remotely hosted MCP process. Individual stdio child cleanup is managed by the
SDK; arbitrary external descendants or remote side effects are not guaranteed
to be terminated. There is no automatic replay of a business tool.

Bulk checks can take multiple connect-timeout intervals. Use status polling for
the result of long checks. Health data is a snapshot; tools are cached after
successful discovery, and cleared on failed observations. The default scheduled
check interval is 60 seconds, only HTTP unless probe_stdio is true; 0 disables it.
The gateway data token is optional but recommended for untrusted local clients:
set gateway.data_token_env and a distinct environment value (24+ characters).
MCP requests also reject nonlocal Host/Origin requests. Management token never
grants MCP data access automatically.

### Atomic workflow policy
```json
{
  "exposure": {"mode":"hybrid","max_visible_tools":8,"pinned_tools":["knowledge__search_documents"]},
  "server_tools": {"knowledge":["search_documents","get_document"],"graph":["query"],"playwright":[]}
}
```
The listed server allowlists fully replace their previous lists. Unlisted
servers remain unchanged. Include all servers for a restrictive stage policy.
Use a fresh downstream session after applying. This is not a per-user/session
authorization mechanism.

### Configuration import
```json
{"format":"vscode","content":"{"servers":{"sample":{"type":"stdio","command":"sample-mcp"}}}"}
```
Returns `servers`, `warnings`, `skipped`, and `preview_only`. Review entries before POST /api/v1/import/apply with body {"servers":[...]} (or PUT each server), set explicit allowed tools, then enable it. Apply rejects duplicate IDs and enabled/permitted entries.
Deprecated SSE entries are skipped; arbitrary headers and inline env values
are intentionally omitted. Client-specific placeholders require manual review.
Codex export contains TOML in content; other export formats are JSON.

### Resources, prompts and OAuth
Exact resource URIs in allowed_resources and prompt names in allowed_prompts
are permitted; default empty denies both. Resource list/read and prompt list/get
proxy those items from live independent upstream sessions. No template or
subscription/interactive continuation support.
HTTP connections optionally accept OAuth client credentials configuration:
```json
{"transport":"http","url":"https://mcp.example.com/mcp","oauth":{"token_url":"https://auth.example.com/token","client_id_env":"MCP_CLIENT_ID","client_secret_env":"MCP_CLIENT_SECRET","scope":"mcp:read","resource":"https://mcp.example.com/mcp"}}
```
Requires HTTPS. Credentials come from environment; each fresh connection uses
a client_credentials grant, with optional scope/resource. Authorization-code
login, dynamic client registration and live token refresh are not in this version;
use externally acquired bearer tokens when a server requires user authorization.

Stable health error codes can include STDIO_SPAWN_FAILED, TOKEN_ENV_MISSING,
OAUTH_CLIENT_ID_MISSING, OAUTH_CLIENT_SECRET_MISSING, OAUTH_TOKEN_REQUEST_FAILED,
OAUTH_TOKEN_REJECTED, MCP_INITIALIZE_FAILED, MCP_DISCOVERY_TIMEOUT,
MCP_TOOL_LIST_FAILED, MCP_DISCOVERY_FAILED, MCP_LIST_FAILED, MCP_SESSION_CLOSED,
and MCP_CALL_TIMEOUT. A health check does not expose the underlying credential
or upstream response body.

## Live policy and session isolation

HTTP defaults to a separate `MUXIVRA_DATA_TOKEN` (24+ characters). Existing
unauthenticated loopback deployments must explicitly set both
`data_token_env: null` and `allow_unauthenticated_local: true`.
Stdio does not require a data-plane token. The HTTP data bearer is shared
across this local gateway and does not authenticate separate principals. Only
share it within one trusted deployment; a phase binding narrows operations, not
who can use a transport session.

`GET /api/v1/sessions` returns gateway session IDs, `policy_version`,
`strict`, optional `binding` and `policy`, and last-observed upstream
connection states. A session ID is also returned in
`search_tools.structuredContent.gateway_session_id` and initialization instructions.
Server health observations are independent from those connection states; a successful
probe does not prove a stateful session is alive.

`PUT /api/v1/sessions/{id}/policy` requires the admin bearer and stores a
runtime-only restriction. The persistent config revision does not apply. For
a compatibility session, an alias-based restriction still works:

```json
{"tools":["knowledge__search_documents"],"resources":[],"prompts":[]}
```

For task/phase isolation set `gateway.default_session_deny: true` and restart
Muxivra before starting client sessions. Strict mode requires the administrator
bearer at startup; HTTP frontends additionally require the separate data bearer.
A new session starts at version 0 with no backend access. Have a
trusted application bind the session via the admin API before dispatching work:

```json
{
  "expected_version": 0,
  "binding": {
    "task_id": "RUN-42",
    "phase": "execute",
    "upstreams": ["test-browser"],
    "tool_grants": [
      {
        "backend": "test-browser",
        "name": "perform_approved_step",
        "required_arguments": {"browser_id": "test-browser-42"}
      }
    ]
  }
}
```

Names in `tool_grants` are the stable backend registration name and original
tool name. Alias-based `tools` must be omitted or empty in strict mode.
`resources` and `prompts` are exact namespaced identifiers, denied when
omitted, and accessible only on assigned upstreams. All grants intersect
global permissions. Strict mode rejects a missing `expected_version` (428), a
stale version or task reassignment (409), or a missing/invalid binding (400).
The response includes the new `policy_version`; use it for the next phase.
Compatibility clients may also pass an expected version. Open a new session
for each task. Use an empty `upstreams` array to revoke all access.

The gateway serializes admission to the upstream SDK queue with phase
updates. An old request not yet admitted is rejected, even if the next phase
grants the same tool. Once admitted, a request is in flight: a phase update
does not undo it or guarantee when the remote server receives it. A successful
strict-mode result is gated again on the active phase before publication.
When the phase has moved on, tool output is withheld with an explicit
potentially-executed message; resource and prompt output is also withheld.
Previously retained pages cannot be read in a new strict phase. Do not
automatically retry a call whose outcome is unknown. Global policy changes
take effect for subsequent requests without
dropping unchanged connections. Transport replacement, stop and restart
revoke the old generation.

`required_arguments` matches exact JSON values at the top level of the
validated input, but it is not a sandbox. An upstream that ignores the
parameter, runs arbitrary code, or lets a tool select a browser through
another route is not isolated by this setting. Use a dedicated test backend
bound to the assigned browser and expose only the operations that backend
actually constrains. Keep upstream credentials and admin bearer out of
argument restrictions; the management API returns the configured binding.

Search mode lists only three gateway tools without starting backends. A search
can use a previously probed catalog without opening a session connection; an
uncached backend must be discovered. Tools are revalidated against the actual
upstream catalog on first connection. Stateful backends remain manual-recovery
by default; `reconnect_stateless: true` allows later calls to reconnect with
exponential delay (2–64 seconds), never replaying a call.

Tool results over 32 KiB in search/hybrid mode are retained as serialized JSON
in the originating session (maximum 4 MiB per result, 8 MiB total, 8 results).
Read using get_tool with {"result_id":1,"offset":0}, then follow next_offset
until null. Chunks are UTF-8-safe byte slices; concatenate json_chunk and parse
JSON. Revoked tools cannot retrieve retained results. Direct mode returns an
explicit oversize error instead of truncating data. Individual tool definitions
are limited to 64 KiB; direct/hybrid visible definitions have a 256 KiB total budget.

Set MUXIVRA_AUDIT_PATH to enable optional sanitized JSONL events, rotating at 1 MiB with one previous file. The API recent-event ring is still runtime-only; inspect the files for prior runs. Persistence is best effort, not a durable compliance audit.

For client-credentials backends, when the provider returns numeric
`expires_in`, the gateway tracks a conservative expiry time. A stateless
connection can be re-established with freshly acquired credentials before a
subsequent operation; a stateful connection requires an explicit new session
rather than losing upstream state silently. External bearer tokens are read
when connecting. A transport failure or timeout can invalidate an opted-in
stateless connection, but the failed request is never replayed.

For dispatched upstream operations, the gateway reports a sanitized
`failure_kind` in a tool result's `structuredContent` (with `isError` set)
or in JSON-RPC error `data` for resource/prompt calls:

| Value | Meaning |
|---|---|
| `upstream_rejected` | The upstream returned an explicit JSON-RPC error. It does not invalidate an otherwise live connection. |
| `upstream_session_expired` | The HTTP session expired. Stateful upstreams require a fresh client session; a later stateless request can reconnect after backoff. |
| `upstream_transport_failed` | The transport failed. The operation's outcome may be unknown. |
| `upstream_timeout` | The gateway or SDK timed out waiting. The operation's outcome may be unknown. |
| `upstream_protocol_failed` | The upstream response did not satisfy the expected protocol. The operation's outcome may be unknown. |

Raw upstream error text and data are not forwarded. These classifications are
not instructions to retry a business write. Catalog refresh can also discover
session expiry; it invalidates the old connection, but does not retry the
operation that encountered expiry.
