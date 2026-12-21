# Architecture / implementation status

Muxivra is an independent local-first Rust MCP gateway, not a model or agent
harness. The official rmcp SDK handles stdio and Streamable HTTP, including SSE
responses on the latter. Legacy standalone HTTP+SSE is explicitly not supported.
The frontend uses legacy session-mode Streamable HTTP (2025-03-26 through
2025-11-25) so independent clients keep independent backend sessions.

- **config/store**: strict YAML, bounded config, compare-and-swap persisted updates.
- **gateway/backend**: one upstream connection per backend per downstream session,
  capped discovery fanout, session-serialized calls, no application replay.
- **catalog**: allowlist and safe aliases, BM25 over tool definitions with CJK
  unigram/bigram tokenization, direct/search/hybrid, schema validation.
- **health**: registered server state and active protocol-level probes.
- **management**: local token-protected HTTP API consumed by Hisha Extension.
- **Hisha adapter**: TypeScript example, not a VS Code plugin patch.

No shared upstream browser session between downstream clients is implemented by
Muxivra itself. External remote servers may have their own global state; verify
their behavior before sharing. SDK timeouts/cancellation are best-effort and
cannot undo side effects. Do not retry uncertain writes automatically.

First version handles tools only; no resources/prompt proxying, sampling,
elicitation, task continuations, legacy SSE, persistent session recovery,
OAuth enrollment, or multi-user remote gateway. No automatic backend restart
inside an existing session; open a fresh one after failure. Catalog refresh
occurs on list/search/call after 30 seconds for existing connections; no push
list_changed bridging yet. The management API shows last-observed availability;
no background polling by default. Direct exposure fails if over budget instead
of silently dropping tools. The client's built-in tools also count toward its
own quota, so configure a smaller gateway budget.

Localhost is not an authentication boundary for untrusted local programs.
The MCP data endpoint is local-only and intentionally not protected by the
management token; grant only needed backend operations. For deployment with
untrusted users/processes or remote access add authenticating data-plane policy,
identity isolation, and review the threat model first. The admin token is
privileged (can configure local subprocess commands); keep it private.
