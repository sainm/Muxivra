# Architecture / implementation status

Muxivra is an independent local-first Rust MCP gateway, not a model or agent
harness. The official rmcp SDK handles stdio and Streamable HTTP, including SSE
responses on the latter. Legacy standalone HTTP+SSE is explicitly not supported.
The frontend uses legacy session-mode Streamable HTTP (2025-03-26 through
2025-11-25) so independent clients keep independent backend sessions.

- **config/store**: strict YAML, bounded config, compare-and-swap persisted updates.
- **gateway/backend**: one upstream connection per backend per downstream session,
  capped discovery fanout, per-backend serialized tool calls, no application replay.
- **catalog**: allowlist and safe aliases, BM25 over tool definitions with CJK
  unigram/bigram tokenization, direct/search/hybrid, schema validation.
- **health**: registered server state and active protocol-level probes.
- **management**: local token-protected HTTP API consumed by Hisha Extension.
- **Hisha adapter**: TypeScript example, not a VS Code plugin patch.

No shared upstream browser session between downstream clients is implemented by
Muxivra itself. External remote servers may have their own global state; verify
their behavior before sharing. SDK timeouts/cancellation are best-effort and
cannot undo side effects. Do not retry uncertain writes automatically.

The current version supports exact allowlisted resources and prompts with
namespaced identifiers; no resource templates/subscriptions, sampling, elicitation,
interactive continuations, legacy SSE, persistent sessions, or multi-user
remote gateway. OAuth client-credentials acquisition is optional; general
interactive authorization-code/PKCE enrollment and refresh are not implemented.
Per-client sessions remain separate. Start enables and probes a service; stop
disables the registration and cancels tracked connections; restart rotates the
generation and probes, preserving configuration. New client sessions connect
on demand. Do not silently reconnect a stateful backend or replay uncertain writes.
HTTP clients do not automatically send a failed operation to a replacement session.
Stdio backend stderr is drained separately, not inherited or logged, to avoid
retaining the gateway's log handle or logging untrusted backend diagnostics.
The catalog refreshes on notification or a configurable TTL; upstream tool-list
notifications are forwarded to downstream. Known tool lookups and calls check
the catalog generation and don't use a stale definition if a refresh fails. Background polling is configurable,
enabled for HTTP by default, opt-in for stdio. Management reports last-observed
availability and schema inventory, not a guarantee of tool correctness. Direct exposure fails if over budget instead
of silently dropping tools. The client's built-in tools also count toward its
own quota, so configure a smaller gateway budget.

Localhost is not an authentication boundary for untrusted local programs.
The MCP data endpoint is local-only and requires its own distinct bearer token by default; it never uses the management token automatically; grant only needed backend operations. For deployment with
untrusted users/processes or remote access add authenticating data-plane policy,
identity isolation, and review the threat model first. The admin token is
privileged (can configure local subprocess commands); keep it private.

## Runtime and policy
- Lifecycle generation tokens are tied to each registered backend. Transport or enabled-state changes cancel old connections and probes; live authorization changes do not. Restart rotates
  the generation without altering persisted configuration revision.
- A management probe is an isolated connection and does not execute business
  tools. Stopping a remote server disconnects Muxivra; it cannot shut down the
  independently hosted server. SDK cancellation and process cleanup are
  best-effort; external side effects and separately spawned process trees cannot
  be guaranteed reversible.
- Atomic policy updates set exposure and explicit per-server tool allowlists.
  Per-session restrictions intersect global permission and take effect on the next request. No phase orchestration or AI required inside Muxivra. A client may store its own reusable policies.
- Recent audit events contain only event kind, backend name, time and outcome;
  no tool arguments/results/credentials. In-memory ring retains 1024 events; optional rotating sanitized JSONL files persist events.
- Client config preview never enables a backend or copies inline environment/
  HTTP header credentials; review the output before registration. Export registers
  only Muxivra, not individual upstreams.

Names beginning with an underscore now use the namespaced fallback alias, so
aliases remain unambiguous for backend names ending with an underscore. Review
and reselect affected hybrid pins and compatibility-session alias allowlists
using the current tool inventory. Strict tool grants use stable backend and
original tool names and do not depend on public alias spelling.
