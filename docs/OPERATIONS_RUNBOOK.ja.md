# Muxivra 運用・障害対応手順書

この手順書は、ローカルの Muxivra を管理する運用担当者向けです。未導入の場合は [利用ガイド](USER_GUIDE.ja.md)から始めてください。API の入出力は [管理 API リファレンス](API.md) と [OpenAPI](openapi.yaml) を参照してください。

## 1. 運用前の確認

1. 配布版と対象コミット、構成ファイル、運用担当者を記録する。
2. 設定とバックアップを、当該運用担当者だけが読める場所に置く。トークンの値は記録に残さず、保管先の参照情報のみを記録する。
3. ループバック待ち受けと管理・MCP データ用トークンの分離を確認する。共有データ用トークンは利用者別の認証ではないため、管理外の利用者や端末に渡さない。
4. 上流のコマンド、引数、作業ディレクトリー、接続先と許可リストを確認する。ブラウザーやシステムに対する書き込みは、検証環境かつ承認済みの範囲に限る。
5. 起動後、`/healthz` に続けて上流の個別チェックを実行する。プロセス起動と上流の利用可否を別々に記録する。

## 2. 管理 API と構成変更

管理 API はブラウザーからではなく、シェル、管理ツール、または拡張ホストから呼び出します。以下では管理用プロセスに `MUXIVRA_ADMIN_TOKEN` が設定済みとします。トレース、端末の画面共有、デバッグ出力にヘッダー値を出さないでください。

### 2.1 疎通と一覧

**Linux**

```bash
base=http://127.0.0.1:8080
curl --fail-with-body -sS "$base/healthz"
admin() {
  printf 'header = "Authorization: Bearer %s"\n' "$MUXIVRA_ADMIN_TOKEN" |
    curl --fail-with-body -sS --config - "$@"
}
admin "$base/api/v1/servers"
```

**Windows PowerShell**

```powershell
$base = 'http://127.0.0.1:8080'
$admin = @{ Authorization = "Bearer $env:MUXIVRA_ADMIN_TOKEN" }
Invoke-RestMethod "$base/healthz"
Invoke-RestMethod -Uri "$base/api/v1/servers" -Headers $admin
```

`/healthz` はゲートウェイ起動のみ確認します。`GET /api/v1/servers` は保存済み設定と直近の観測結果を参照します。個別の `POST /api/v1/servers/{name}/check` は一時接続を作って初期化とツール一覧取得を試しますが、業務ツールは実行しません。stdio ではプロセスの起動自体が副作用を持つことがあるので、必要なときにだけ実施します。

### 2.2 登録、開始、停止

例として、`knowledge` サーバーを無効の状態で追加します。以下の内容を `knowledge.json` に保存し、接続先と許可済みツール名を実環境に合わせて変更してください。

```json
{
  "name": "knowledge",
  "enabled": false,
  "allowed_tools": ["search_documents"],
  "connection": {
    "transport": "http",
    "url": "https://knowledge.example.com/mcp",
    "bearer_token_env": "KNOWLEDGE_MCP_TOKEN"
  }
}
```

管理 API で YAML を変更するときは、直前に取得したリビジョンを二重引用符付きの `If-Match` として渡します。古いリビジョンでの上書きは行わないでください。

**Linux（JSON 処理に jq を使用）**

```bash
revision=$(admin "$base/api/v1/config" | jq -er .revision)
admin -X PUT -H "If-Match: \"$revision\"" -H 'Content-Type: application/json' \
  --data-binary @knowledge.json "$base/api/v1/servers/knowledge"

revision=$(admin "$base/api/v1/config" | jq -er .revision)
admin -X POST -H "If-Match: \"$revision\"" \
  "$base/api/v1/servers/knowledge/lifecycle/start"
admin -X POST "$base/api/v1/servers/knowledge/check"
admin "$base/api/v1/servers/knowledge/tools?offset=0&limit=50"
```

**Windows PowerShell**

```powershell
$revision = (Invoke-RestMethod -Uri "$base/api/v1/config" -Headers $admin).revision
$writeHeaders = $admin.Clone()
$writeHeaders['If-Match'] = '"' + $revision + '"'
Invoke-RestMethod -Method Put -Uri "$base/api/v1/servers/knowledge" `
    -Headers $writeHeaders -ContentType 'application/json' -InFile './knowledge.json'

$revision = (Invoke-RestMethod -Uri "$base/api/v1/config" -Headers $admin).revision
$writeHeaders['If-Match'] = '"' + $revision + '"'
Invoke-RestMethod -Method Post -Uri "$base/api/v1/servers/knowledge/lifecycle/start" -Headers $writeHeaders
Invoke-RestMethod -Method Post -Uri "$base/api/v1/servers/knowledge/check" -Headers $admin
Invoke-RestMethod -Uri "$base/api/v1/servers/knowledge/tools?offset=0&limit=50" -Headers $admin
```

開始 API が成功しても、応答の `server.status` が `unavailable` なら上流は利用できません。手動チェックは再確認が必要な場合に実行します。ツール一覧は `next_offset` を見てページを送ります。

- 停止: 同じ `If-Match` 手順で `POST .../lifecycle/stop`。無効化し、既存の接続を取り消します。外部で起動している HTTP 上流のプロセス自体は停止しません。
- 再起動: 同様に `POST .../lifecycle/restart`。稼働世代を更新し、上流に再接続して確認します。YAML リビジョンが変わらない場合があります。
- 削除: `DELETE /api/v1/servers/{name}` にリビジョンを渡します。関連する固定ツールも外れます。一時停止したいだけなら削除しないでください。
- 接続を変更・開始・再起動した後は、新しい下流セッションを開いて読み取り操作を再確認します。
- 自動ヘルスチェックは既定で 60 秒間隔、HTTP 上流のみ。stdio を含めるのは `probe_stdio: true` の場合のみです。`health_interval_secs: 0` で停止します。

### 2.3 既存 MCP 設定の取り込み

1. `POST /api/v1/import/preview` に `format`（`vscode`、`claude`、`codex`）と設定ファイルの**文字列**を `content` として渡す。秘密値が含まれる元ファイルは、送信前に内容を確認する。
2. `warnings`、`skipped`、変数参照、コマンド、URL を確認する。任意ヘッダーや一部の環境設定は取り込まれない。
3. レビュー済みの無効・未許可サーバーだけを、最新の `If-Match` 付き `POST /api/v1/import/apply` の `{"servers":[...]}` に渡す。
4. 必要なツールを個別に許可し、一つずつ開始する。旧式 SSE は Streamable HTTP の正しい URL へ置き換えるか、対応した stdio 上流を別途用意する。

## 3. フェーズ切り替えの運用

構成のリビジョン（`If-Match`）とセッションの `policy_version` は別です。厳格フェーズモードは、管理トークンを設定し `gateway.default_session_deny: true` で起動した場合に使えます。HTTP では別のデータ用トークンも必須です。

| フェーズ例 | 想定する許可 |
| --- | --- |
| 調査 | コード・設計書の検索と参照。外部登録やブラウザー更新は不可 |
| 計画 | 資料確認と計画の下書き。業務データ書き込みは不可 |
| 実行 | 承認済みの操作だけ、割り当て済みの検証用上流で許可 |
| レビュー | 実行記録・証跡の参照のみ。再送や業務更新は許可しない |

フェーズ名は管理側が決める識別子であり、Muxivra が業務上の遷移を自動管理するものではありません。以下は実際の API 手順です。

1. Runner はタスク専用の MCP セッションを新規に開く。管理 API の `GET /api/v1/sessions` で、クライアントの初期化情報または `search_tools` が返すゲートウェイセッション ID と照合する。新しい厳格セッションの初期バージョンは `0`。
2. 信頼済みの管理クライアントで `PUT /api/v1/sessions/{id}/policy` を呼ぶ。例の `knowledge` とツール名は稼働中の許可済み登録に置き換える。

```json
{
  "expected_version": 0,
  "binding": {
    "task_id": "RUN-42",
    "phase": "investigate",
    "upstreams": ["knowledge"],
    "tool_grants": [
      {
        "backend": "knowledge",
        "name": "search_documents",
        "required_arguments": {"query": "設計書"}
      }
    ]
  }
}
```

3. 応答の `policy_version` を保存し、許可した操作と禁止した操作を検証環境で一度ずつ確認する。次回の `expected_version` は応答値と一致させる。厳格モードでは公開エイリアスの `tools` リストを渡さない。
4. 次のフェーズでは同じ `task_id` を使用し、許可内容を置き換える。別タスクは新しい MCP セッションを開く。すべて拒否する場合は `upstreams: []` と `tool_grants: []` の新バージョンを適用する。
5. 移行後は、古いフェーズで上流 SDK にまだ受理されていない要求は拒否される。**受理済みの要求は取り消されたとは限らない**。古いフェーズの出力が返らない場合も、操作が未実行とは扱わず、監査記録や対象システム側で確認する。古いフェーズの分割結果は新しいフェーズから読めない。

`required_arguments` はトップレベル引数の値を完全一致で制限します。ブラウザーの分離やファイルアクセスの制限を自動で提供するものではありません。ブラウザー操作には、割り当て先を上流でも固定する専用インスタンスを使います。

## 4. 障害の切り分け

| 症状・応答 | 確認と対応 |
| --- | --- |
| `/healthz` に接続不可 | 起動ログ、待ち受けアドレス、対象 OS での実行可否、ポート競合を確認。クライアントが WSL 等の別環境なら実行場所を揃える |
| 管理 API / MCP が 401 | 管理用と MCP データ用トークンの取り違え、起動プロセスが受け取った環境変数を確認。値はログに出さない |
| 403 | ループバックの Host を使い、ブラウザー由来の Origin を付けない。Webview から管理 API を呼ばない |
| 管理 API が 503 | 管理トークンを設定してゲートウェイを起動し直す。厳格モードは管理トークンなしでは起動できない |
| 428 / 409 | 構成 API では `If-Match`、厳格セッションでは `expected_version` を確認。最新状態を読み直し、他者の変更・タスク割り当てを確認してから再適用 |
| 上流が `disabled` / `unchecked` | 前者は設定上無効、後者は観測なし。確認済みの上流だけ開始し、必要なら個別チェック |
| 上流が `unavailable` | `error_code`、実行ファイルの絶対パス、上流 URL、上流用環境変数、TLS、タイムアウトを確認。旧式 SSE URL と取り違えていないか確認 |
| `available` でもツールが見えない | 観測時点の疎通は成功。許可リスト、現在のポリシーバージョン、検索／固定表示の別、エイリアスを確認。ツール名の先頭がアンダースコアの旧エイリアスは再取得 |
| 追加したツールが一覧に反映しない | 上流の通知とカタログ有効期限、ツール定義の更新を確認。古いクライアント一覧は再取得または再接続する |
| 分割結果を読み出せない | ID、オフセット、元のセッション、現在の厳格フェーズを確認。キャッシュが失効した場合、元の操作を再実行するのではなく上流の履歴や証跡を確認 |
| タイムアウト・通信断・フェーズ変更で結果不明 | 上流で実行済みの可能性がある。対象の業務 ID と読み取り専用の履歴照会で照合し、未実行を確認できた場合のみ承認を得て再実行 |
| HTTP 上流セッションが失効 | 状態を持つ上流は新しいセッションを明示的に開く。無状態として設定した上流だけは、間隔を置いた**次の要求**で再接続できる。失敗した要求は自動再送されない |

`GET /api/v1/events?after=0&limit=100` は直近の運用イベント、`GET /api/v1/sessions` はセッションごとの接続状態です。`MUXIVRA_AUDIT_PATH` を設定するとローカルに JSONL を保存できますが、保存はベストエフォートです。業務上の証跡は別途保管し、入力値、トークン、上流の機密内容をログへ追加しないでください。

## 5. 更新・切り戻し

1. 新規タスクの投入を止める。書き込み中のタスクを確認し、結果不明の操作を再実行しない。
2. 既存セッションを閉じる。必要なら管理 API で上流を停止してから、対象ゲートウェイを終了する。
3. 設定ファイルをアクセス制御された場所にバックアップし、既知の正常な実行ファイルと設定版を保存する。
4. 新版の配布物のチェックサムと由来を確認し、設定を `--check` で検証してから起動する。
5. `/healthz`、上流個別チェック、認証付き接続、許可された読み取り、許可外呼び出しの拒否を確認する。Windows では停止後に子プロセスとログファイルの解放も確認する。
6. 切り戻す場合は新版を停止し、**旧版のバイナリと、その版で使っていた構成**をセットで復元する。旧セッションは引き継がず、新しいセッションで確認する。トークンが漏れた場合は旧値を復元せず、再発行する。

信頼済みの処理結果を復元しても、外部システムへ既に確定した業務操作が元に戻るわけではありません。業務上の訂正は対象システムの定める手順で行ってください。

## 6. リリース判定

- Linux / Windows の CI でパッケージのチェックサム・展開後の実行・統合試験が通り、Hisha 画面プロトタイプのブラウザーテストも通ること。
- 代表的な実クライアント、実際の認証方式、許可／拒否、接続復旧、結果不明時の業務照合を対象環境で確認すること。模擬上流テストだけでは判断しないこと。
- [受入チェックリスト](ACCEPTANCE.md)に担当者がサインオフしてからタグを作成すること。main の成果物は検証用であり、正式リリースと区別すること。
