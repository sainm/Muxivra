# Muxivra

Universal MCP Gateway — one gateway, every tool.

A local-first Rust gateway intended to let Hisha, Copilot, Claude Code, Codex,
and custom harnesses use multiple MCP servers without exposing every tool at
once. **v0.2.0 is a standalone development release candidate**. Production acceptance requires real-client and deployment testing.

## Build

Stable Rust and Cargo are needed to build from source. Cargo.lock pins the CI-tested dependency set; the declared minimum Rust version has not been independently verified. On Windows, build a native `target\release\muxivra.exe` (MSVC toolchain).
The packaged executable does not require Rust on the target PC. Backend
executables/runtimes (e.g. Node.js for Playwright MCP) remain separate dependencies.

```bash
cargo build --locked --release
cargo test --locked
```

## Run

Linux/macOS: copy `configs/gateway.example.yaml` to `gateway.yaml`;
set a random admin token (at least 24 characters), edit the configuration,
then run:

```bash
cp configs/gateway.example.yaml gateway.yaml
export MUXIVRA_ADMIN_TOKEN="$(openssl rand -hex 32)"
export MUXIVRA_DATA_TOKEN="$(openssl rand -hex 32)"
./target/release/muxivra --config gateway.yaml --check
./target/release/muxivra --config gateway.yaml
```

Windows PowerShell:

```powershell
Copy-Item configs/gateway.example.yaml gateway.yaml
$bytes = [byte[]]::new(32)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
$env:MUXIVRA_ADMIN_TOKEN = [Convert]::ToHexString($bytes)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
$env:MUXIVRA_DATA_TOKEN = [Convert]::ToHexString($bytes)
.\target\release\muxivra.exe --config gateway.yaml --check
.\target\release\muxivra.exe --config gateway.yaml
```

The example disables all placeholder backends. Register and check your actual
servers through the protected management API or edit the YAML before launch.

- MCP: `http://127.0.0.1:8080/mcp`
- Liveness: `GET /healthz`
- Inventory: `GET /api/v1/servers`
- Active check: `POST /api/v1/servers/{name}/check`
- Config: `GET /api/v1/config`
- Register/update: `PUT /api/v1/servers/{name}`
- Delete: `DELETE /api/v1/servers/{name}`
- Exposure configuration: `PUT /api/v1/exposure`
- Inventory schemas: `GET /api/v1/servers/{name}/tools`
- Bulk health: `POST /api/v1/servers/check-all`
- Lifecycle: `POST /api/v1/servers/{name}/lifecycle/{start|stop|restart}`
- Runtime events: `GET /api/v1/events`
- Policy: `PUT /api/v1/policy`
- Configuration conversion: import preview and client export
- MCP data-plane bearer token required by default, independent of administration
- Session inventory: `GET /api/v1/sessions`
- Live per-session restrictions: `PUT /api/v1/sessions/{id}/policy`

Read [Management API](docs/API.md) and [OpenAPI contract](docs/openapi.yaml) for authentication and revision-based updates.

## Hisha integration prototype

Distribute the pinned native binary alongside Hisha; the VS Code extension host
starts and stops its own process, selects a free loopback port before startup,
supplies a per-process management token, and polls the API. Do not expose the
admin token to a webview or model. The extension should manage its own child
process lifecycle and open a fresh MCP session after transport changes. Live
policy changes do not require reconnecting. To enforce workflow phases, keep the
phase controller in the extension host or Runner, use the gateway's
default-deny session mode, and assign each run only its approved backends and
tools. Strict phase mode requires the management token at startup. A phase
change blocks requests not yet admitted to the upstream queue and withholds
results of older in-flight requests; it cannot undo an operation already
admitted. Use a dedicated upstream registration or isolated instance for a
browser assignment: Muxivra does not infer a browser target from arbitrary
tool arguments.
The gateway also supports a stdio frontend through configuration; the admin API
still listens on the configured loopback port. The sample
[TypeScript client](https://github.com/sainm/Muxivra/blob/main/examples/hisha-client.ts) illustrates config and health calls.

## Tool exposure

- Direct: expose permitted original tools using collision-checked aliases.
- Search: expose only search_tools / get_tool / call_tool.
- Hybrid: expose those three plus configured permitted pinned tools.

A visible limit of 32 leaves room for the client's own built-in tools.
Use [VS Code configuration](https://github.com/sainm/Muxivra/blob/main/examples/vscode.mcp.json) to register the Gateway
rather than separately registering the same backends again.

## Releases
GitHub Actions runs unit and protocol smoke tests on Windows and Linux, builds
native binaries, packages zip files with SHA-256 checksums, and publishes
a GitHub Release only for a successfully tested `v*` tag. Create and push the desired version tag after acceptance to publish; ordinary main pushes produce downloadable CI artifacts without publishing a release.
The hosted CI tests use deterministic MCP fixtures; actual Copilot quota behavior,
real OAuth providers, actual Playwright, and native VS Code extension packaging
require independent acceptance testing. See [acceptance checklist](docs/ACCEPTANCE.md).

## Scope

See [architecture/limitations](docs/ARCHITECTURE.md). First version supports
stdio and Streamable HTTP, **not** legacy standalone SSE. A healthy MCP status
means initialize + tools/list succeeded; it is not a guarantee of tool/business
success. Do not expose the local MCP endpoint to remote or untrusted clients.

## Hisha screen prototype
Open [Hisha MCP Workbench](https://github.com/sainm/Muxivra/blob/main/examples/Hisha-MCP-Workbench.html) locally in a
browser. This self-contained Japanese UI prototype uses only in-memory demo
data and makes no network requests. It demonstrates registry, health, lifecycle,
tool/schema permissions, phase policy, import/export and event history.
No Hisha extension source or packaging is changed.

## Japanese documentation

- [利用ガイド](docs/USER_GUIDE.ja.md): インストールから MCP クライアント接続まで
- [詳細アーキテクチャ](docs/DETAILED_ARCHITECTURE.ja.md): 構成、認可、工程切替、復旧の設計
- [運用手順書](docs/OPERATIONS_RUNBOOK.ja.md): 変更、障害切り分け、受入れとリリース
