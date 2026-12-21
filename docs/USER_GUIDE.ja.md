# Muxivra 利用ガイド

対象は、ローカル端末で Muxivra を起動し、複数の MCP サーバーを一つの入口にまとめる利用者です。まず検証用の読み取りツール一つで接続を確認し、必要なツールだけを追加します。

- [運用・障害対応手順書](OPERATIONS_RUNBOOK.ja.md)
- [詳細アーキテクチャ](DETAILED_ARCHITECTURE.ja.md)
- [管理 API リファレンス](API.md)

## 1. 事前準備

| 用意するもの | 確認事項 |
| --- | --- |
| 実行ファイル | 配布物は Windows x64 / Linux x64。配布先に Rust は不要。ソースからビルドする場合のみ Rust stable と Cargo が必要 |
| 上流 MCP | 起動可能な stdio の実行ファイル、または到達可能な Streamable HTTP URL。上流に Node.js 等が必要なら別途用意する |
| MCP クライアント | Muxivra に接続するクライアントの実行環境から、同じループバックアドレスに到達できること |
| テスト条件 | 検証用の接続先と、実行を許可された読み取り専用ツール。初回接続で本番の登録・更新は行わない |

たとえば VS Code が WSL、SSH またはコンテナー側で MCP クライアントを実行する場合、クライアント側の `127.0.0.1` は手元の Windows 端末を指すとは限りません。両者を同じ実行環境で起動してください。ゲートウェイを外部公開して解決しないでください。

### 1.1 配布物から導入

[Releases](https://github.com/sainm/Muxivra/releases) または対象コミットの [Actions](https://github.com/sainm/Muxivra/actions) から、同じ版の ZIP と SHA-256 ファイルを取得します。Actions の成果物を取得した場合は、外側の成果物 ZIP からこの二つを取り出します。チェックサムで転送時の破損を確認し、取得元・対象コミットも照合します。main への push だけでは正式リリースになりません。

**Windows PowerShell**

```powershell
$zip = './muxivra-windows-x64.zip'
$expected = ((Get-Content "$zip.sha256" -Raw).Trim() -split '\s+')[0]
$actual = (Get-FileHash $zip -Algorithm SHA256).Hash
if ($expected -ne $actual) { throw '配布物の SHA-256 が一致しません' }
Expand-Archive -Path $zip -DestinationPath './muxivra-install'
Set-Location './muxivra-install'
Copy-Item './configs/gateway.example.yaml' './gateway.yaml'
.\muxivra.exe --version
```

**Linux**

```bash
sha256sum -c muxivra-linux-x64.zip.sha256
# 上のコマンドが成功した場合だけ展開する
unzip muxivra-linux-x64.zip -d muxivra-install
cd muxivra-install
cp configs/gateway.example.yaml gateway.yaml
./muxivra --version
```

### 1.2 ソースから導入する場合

リポジトリを取得して検証済みのタグまたはコミットを選び、リポジトリ直下で実行します。Windows は Rust の MSVC ツールチェーンと対応する C++ ビルドツールを使用してください。

```bash
cargo test --locked --all-targets
cargo build --locked --release
```

実行ファイルは Linux では `target/release/muxivra`、Windows では `target\release\muxivra.exe` にあります。設定のひな形は `configs/gateway.example.yaml` です。以下は配布物のディレクトリーで実行する例です。ソースからビルドした場合は実行ファイルのパスを読み替えてください。

## 2. トークンを設定して起動する

管理トークンは上流の実行・停止や権限変更に使います。MCP データ用トークンはクライアントが `/mcp` へ接続するときに使います。**それぞれ別の乱数から生成**し、設定ファイル、チャット、コミット、画面の Webview に値を載せないでください。既定の名前は `MUXIVRA_ADMIN_TOKEN` と `MUXIVRA_DATA_TOKEN` で、どちらも最低 24 文字です。継続運用では運用担当者が承認した秘密情報の保管手段を使ってください。

**Windows PowerShell**

```powershell
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $bytes = New-Object byte[] 32
    $rng.GetBytes($bytes)
    $env:MUXIVRA_ADMIN_TOKEN = [BitConverter]::ToString($bytes).Replace('-', '')
    $rng.GetBytes($bytes)
    $env:MUXIVRA_DATA_TOKEN = [BitConverter]::ToString($bytes).Replace('-', '')
} finally {
    $rng.Dispose()
}
.\muxivra.exe --config gateway.yaml --check
if ($LASTEXITCODE -ne 0) { throw '設定の検証に失敗しました' }
.\muxivra.exe --config gateway.yaml
```

**Linux**

```bash
export MUXIVRA_ADMIN_TOKEN="$(openssl rand -hex 32)"
export MUXIVRA_DATA_TOKEN="$(openssl rand -hex 32)"
./muxivra --config gateway.yaml --check &&
  ./muxivra --config gateway.yaml
```

`--check` は設定ファイルを検証するだけです。上流への接続、トークンの実際の値、待ち受けポートの使用可否は起動後に確認します。別のシェルやクライアントに環境変数が自動で渡るわけではありません。運用担当者は同じ管理トークンを管理用プロセスへ、MCP データ用トークンだけをクライアントへ、承認済みの方法で渡してください。

- 管理用 URL: `http://127.0.0.1:8080`。疎通確認は `GET /healthz`（認証不要）。
- MCP 接続先: `http://127.0.0.1:8080/mcp`。クライアントの transport は Streamable HTTP。
- ポートが既に使われている場合は、停止して `gateway.listen` のポートを変更し、クライアント側のポートも揃えます。
- 手元で停止する場合は、クライアントセッションを閉じ、実行中の操作結果を記録してから、起動した端末で終了します。

## 3. 上流サーバーを一つずつ登録する

サンプル設定の上流は無効です。実際の接続先と実際のツール名を確認してから設定します。登録時は `enabled: false` とし、管理者がレビューしてから明示的に有効化します。`enabled` を省略すると既定で有効になる点に注意してください。

### stdio 上流

```yaml
servers:
  - name: knowledge
    enabled: false
    allowed_tools: [search_documents]
    connection:
      transport: stdio
      command: '/opt/mcp/bin/knowledge-mcp'
      args: []
      inherit_env: []
```

`command` は実行ファイル、`args` は引数を一つずつ指定します。パスに空白があっても YAML の値として一つにまとめ、実行ファイルと引数を一つの文字列にしないでください。Windows なら `'C:\Tools\knowledge-mcp.exe'` のように絶対パスを指定します。実行ディレクトリーが必要なら `connection.cwd` を明示します。資格情報は `env` に直書きせず、上流が必要とする変数名だけを `inherit_env` に指定してください。上流の標準出力は MCP 用です。

### Streamable HTTP 上流

```yaml
servers:
  - name: knowledge
    enabled: false
    allowed_tools: [search_documents]
    reconnect_stateless: false
    connection:
      transport: http
      url: 'https://knowledge.example.com/mcp'
      bearer_token_env: KNOWLEDGE_MCP_TOKEN
```

上の URL と `search_documents` は説明用です。承認済みの URL とツール名に置き換えてください。Bearer を使う上流はループバック以外で HTTPS が必須です。OAuth の client credentials を使う場合は `bearer_token_env` と併用せず `connection.oauth` を設定します（[設定例](API.md#resources-prompts-and-oauth)）。対話型ログイン、任意の転送ヘッダー、旧式の単独 HTTP+SSE 接続は対象外です。

設定ファイルを手動で更新する場合は Muxivra を停止してから変更し、`--check` 後に再起動します。稼働中に追加する場合は管理 API を使います。[運用手順](OPERATIONS_RUNBOOK.ja.md)の登録・疎通確認へ進み、`available` と許可済みツールを確認してください。

## 4. MCP クライアントを登録する

対象の上流をクライアント側に個別登録したままゲートウェイも追加すると、重複表示や意図しない直接接続につながります。検証用プロファイルでは、対象の上流接続は Muxivra 一つにまとめます。管理トークンはクライアント設定に入れません。

| クライアント | 登録内容と注意点 |
| --- | --- |
| VS Code のエディター管理 MCP | `GET /api/v1/config/export/vscode` は [設定例](https://github.com/sainm/Muxivra/blob/main/examples/vscode.mcp.json) と同じエディター管理形式です。ワークスペースの `.vscode/mcp.json` または利用するプロファイルで確認します。パスワード入力には MCP データ用トークンを指定します。 |
| Copilot のネイティブハーネス | エディター管理形式とネイティブの `.mcp.json` は別です。VS Code の `${input:...}` を使う Bearer ヘッダーはネイティブ側へそのまま渡りません。実際の Copilot 実行方式と認証設定を [VS Code の公式リファレンス](https://code.visualstudio.com/docs/agents/reference/mcp-configuration)で確認し、認証付き接続を実機で検証してください。接続できない場合も、認証を無効にして回避しないでください。 |
| Claude Code | `GET /api/v1/config/export/claude` は `mcpServers` を含む JSON を生成します。例の環境変数参照を解決できるよう、Claude Code の起動環境に MCP データ用トークンを渡します。対象の設定スコープは [Claude Code の MCP 公式ガイド](https://code.claude.com/docs/en/mcp)で確認してください。 |
| Codex | `GET /api/v1/config/export/codex` の `content` が TOML です。その部分を Codex の `config.toml` に取り込み、Codex の起動環境に `bearer_token_env_var` が指す変数を設定します。設定範囲は [Codex の設定リファレンス](https://developers.openai.com/ja-JP/docs/config-file/config-reference)を参照してください。 |
| Hisha | `examples/Hisha-MCP-Workbench.html` はリポジトリ内の画面確認用プロトタイプで、実ゲートウェイには接続しません。`examples/hisha-client.ts` は拡張機能のホスト側で管理 API を呼ぶ実装例です。このリポジトリは Hisha 拡張本体を変更しません。 |

エクスポートは Muxivra を HTTP フロントエンドで起動している場合のみ利用できます。stdio フロントエンドを選ぶ場合は `gateway.transport: stdio` を設定し、クライアントに Muxivra の実行ファイルと `--config` の引数を登録します。この場合、MCP プロトコルには標準入出力を使い、管理 API だけがループバック HTTP に残ります。同じ設定・ポートで別の Muxivra を同時起動しないでください。

### 最初の読み取り操作

既定の `search` モードでは、クライアントが見る入口は次の三つです。

1. `search_tools` に `{"query":"設計書","server":"knowledge","limit":5}` を渡し、候補を確認する。
2. 候補から取得した**公開エイリアス**を `get_tool` の `name` に渡し、入力スキーマを確認する。
3. `call_tool` に `{"name":"<取得したエイリアス>","arguments":{...}}` を渡し、承認済みの読み取りのみを実行する。引数はそのツールのスキーマを使用する。

候補が出ないときは、上流の許可リスト・セッションの権限・上流の稼働状態を確認します。大きい結果で `result_id` が返った場合は、`get_tool` に `{"result_id":1,"offset":0}` の形式で実際の ID を渡し、`next_offset` が `null` になるまで続けます。JSON 断片を順に連結します。**結果取得のために上流ツールを再実行してはいけません。** 元の応答の `isError` も確認してください。

`direct` は許可した上流ツールを直接表示し、`hybrid` は検索用の三つと固定ツールを表示します。固定ツールは管理 API の一覧で確認したエイリアスを設定します。表示数の設定は Muxivra の上限であり、AI クライアント全体の上限や対応可否を保証しません。

## 5. タスクとフェーズを分離する

調査・計画・実行・レビューでツールを切り替える場合は、設定に `gateway.default_session_deny: true` を指定して再起動します。以降、新しいセッションは割り当てを受けるまで上流を使えません。信頼済みの Runner または拡張ホストがタスクごとに別セッションを開き、管理 API からフェーズを割り当てます。AI が管理 API を直接呼んで自分で権限を変更する構成にしないでください。

- 実行前に、登録済み上流・元のツール名・必要な引数を確認する。
- 実行フェーズを許可する前に、承認済みの計画と対象環境を確認する。
- レビューへ進む前に、新規書き込みを止め、実行中の操作の結果を確認する。
- 割り当てと停止の API 例は [運用・障害対応手順書](OPERATIONS_RUNBOOK.ja.md)を参照する。

実クライアントの接続、実 OAuth プロバイダー、Playwright の実機動作は、ローカルの模擬上流テストとは別に確認が必要です。
