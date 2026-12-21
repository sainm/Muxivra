# Muxivra

Universal MCP Gateway — one gateway, every tool.

A local-first Rust gateway intended to let Hisha, Copilot, Claude Code, Codex,
and custom harnesses use multiple MCP servers without exposing every tool at
once. **v0.1.0 is a development MVP**, not a production release.

## Build

Rust 1.88+ and Cargo are needed to build from source; the current CI uses stable
Rust. On Windows, build a native `target\release\muxivra.exe` (MSVC toolchain).
The packaged executable does not require Rust on the target PC. Backend
executables/runtimes (e.g. Node.js for Playwright MCP) remain separate dependencies.

```bash
cargo build --release
cargo test
```

## Run

Linux/macOS: copy `configs/gateway.example.yaml` to `gateway.yaml`;
set a random admin token (at least 24 characters), edit the configuration,
then run:

```bash
cp configs/gateway.example.yaml gateway.yaml
export MUXIVRA_ADMIN_TOKEN="$(openssl rand -hex 32)"
./target/release/muxivra --config gateway.yaml --check
./target/release/muxivra --config gateway.yaml
```

Windows PowerShell:

```powershell
Copy-Item configs/gateway.example.yaml gateway.yaml
$bytes = [byte[]]::new(32)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
$env:MUXIVRA_ADMIN_TOKEN = [Convert]::ToHexString($bytes)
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

Read [Management API](docs/API.md) for authentication and revision-based updates.

## Hisha integration

Distribute the pinned native binary alongside Hisha; the VS Code extension host
starts and stops its own process, selects a free loopback port before startup,
supplies a per-process management token, and polls the API. Do not expose the
admin token to a webview or model. The extension should manage its own child
process lifecycle and open a fresh MCP session after configuration changes.
The gateway also supports a stdio frontend through configuration; the admin API
still listens on the configured loopback port. The sample
[TypeScript client](examples/hisha-client.ts) illustrates config and health calls.

## Tool exposure

- Direct: expose permitted original tools using collision-checked aliases.
- Search: expose only search_tools / get_tool / call_tool.
- Hybrid: expose those three plus configured permitted pinned tools.

A visible limit of 32 leaves room for the client's own built-in tools.
Use [VS Code configuration](examples/vscode.mcp.json) to register the Gateway
rather than separately registering the same backends again.

## Scope

See [architecture/limitations](docs/ARCHITECTURE.md). First version supports
stdio and Streamable HTTP, **not** legacy standalone SSE. A healthy MCP status
means initialize + tools/list succeeded; it is not a guarantee of tool/business
success. Do not expose the local MCP endpoint to remote or untrusted clients.
