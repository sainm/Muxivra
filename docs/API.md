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

Registration does not execute the command or test its availability automatically.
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
progress), available (MCP initialization and tools/list succeeded), unavailable
(connect/discovery/timeout/closed-session observation). A tool returning a
business failure is not proof the MCP server is down. An available status is
last-observed, not guaranteed current. Zero permitted tools is valid and shown
separately. The active probe creates a temporary connection; never calls business
tools. It may start a configured stdio process, so use on demand rather than
aggressively polling. GET does not launch MCP processes. Error codes intentionally
omit URLs, arguments, and backend credentials. Detailed error tracing is future work.

## Change semantics

Writes validate and atomically replace YAML, check on-disk revision for external
edits, and return a new revision. Make one write at a time. New sessions see the
new registry/exposure. Existing sessions do not silently reconnect or gain new
permissions. Removed, disabled, changed-connection, or revoked tools become
unavailable to existing sessions on subsequent requests; in-flight calls are not
rolled back. Reconnect the MCP client after changes to see additions. Availability
observations reset when the configuration changes. HTTP/stdio deployment settings
are startup settings and cannot be changed through these endpoints.
