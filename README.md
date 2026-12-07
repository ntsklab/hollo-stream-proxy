# Hollo Stream Proxy

[Hollo](https://github.com/fedify-dev/hollo) 用の Streaming / WebSocket & WebPush を代替するProxy実装

Push 通知および Streaming 非対応の Hollo で、擬似リアルタイム通知とTL更新を実現します。
また Instance API の補完（`urls.streaming_api` 注入）と Filters エンドポイントも提供します。

## 機能

| 機能 | エンドポイント | 説明 |
|---|---|---|
| WebSocket Streaming | `GET /api/v1/streaming` | Mastodon 互換ストリーミング API。`access_token` 認証 |
| WebPush Subscription | `/api/v1/push/subscription` | Mastodon 互換プッシュ通知購読 API（CRUD） |
| Instance API | `/api/v1/instance`, `/api/v2/instance` | Hollo のインスタンス情報をプロキシし `urls.streaming_api` を注入 |
| Filters | `/api/v1/filters`, `/api/v2/filters` | 空配列 `[]` を返す（Hollo 非対応のため） |

- 認証: 各クライアントが自身の `access_token` を使用
- 通知取得: 各クライアントのトークンで Hollo REST API をポーリング
- プッシュ通知: `web-push` ライブラリで VAPID 署名 + 送信
- 購読情報: PVC 上の JSON ファイルで永続化管理

## 環境変数

| 変数 | 必須 | デフォルト | 説明 |
|---|---|---|---|
| `HOLLO_URL` | **必須** | — | Hollo の公開 URL |
| `HOLLO_INTERNAL_URL` | | `HOLLO_URL` | Hollo の内部 URL（K8s Service DNS 等） |
| `PORT` | | `3001` | リッスンポート |
| `POLL_INTERVAL` | | `5000` | ポーリング間隔（ミリ秒） |
| `DATA_DIR` | | `/data` | 購読データの保存先（アクセストークンを含むため要保護、下記参照） |
| `VAPID_PUBLIC_KEY` | | — | WebPush VAPID 公開鍵 |
| `VAPID_PRIVATE_KEY` | | — | WebPush VAPID 秘密鍵（未設定時はプッシュ配信無効） |
| `VAPID_SUBJECT` | | `https://example.com` | VAPID subject |
| `PUBLIC_URL` | | — | 公開 URL（例: `https://hollo.example.com`）。設定時は instance API の `streaming` URL 等に使用し、`Host` ヘッダを無視する。未設定時は `Host` ヘッダを使用する |
| `ALLOWED_ORIGINS` | | — (全許可) | CORS で許可する Origin のカンマ区切りリスト（例: `https://app.example.com`）。未設定時は `*` |
| `WS_MAX_PAYLOAD` | | `65536` | WebSocket 受信メッセージ上限 (バイト) |
| `WS_MAX_CONNECTIONS` | | `1000` | WebSocket 同時接続上限 (超過時は 503) |
| `WS_MAX_MESSAGES_PER_MINUTE` | | `60` | 接続あたりの受信メッセージ上限 (超過時は切断) |
| `MAX_BODY_BYTES` | | `65536` | Push API リクエストボディ上限 (バイト、超過時は 413) |
| `TOKEN_CACHE_MAX_ENTRIES` | | `1000` | トークン検証キャッシュの上限エントリ数 |

## ヘルスチェック

`GET /health` — `200 OK`

## セキュリティ

- `DATA_DIR/push_subscriptions.json` はクライアントの `access_token` を平文で含む。ファイルパーミッションは `0600` で作成されるが、ボリューム・バックアップのアクセス管理を行うこと
- Push subscription の `endpoint` は `https:` のみ許可し、プライベート IP・解決失敗ドメインは拒否する
- WebSocket の `subscribe` メッセージは stream 名ホワイトリストで検証し、不正な stream には Mastodon 互換のエラー応答（`{"error": "Unknown stream type", "status": 400}`）を返す
- 認証トークンの伝達は `Authorization: Bearer` ヘッダ（WebSocket では `Sec-WebSocket-Protocol` ヘッダも可）を推奨する。`access_token` クエリパラメータは Mastodon 互換のレガシー手段としてのみ残しており、新規クライアントでの使用は非推奨（クエリはアクセスログ等に残る恐れがあるため）
- Push 配信ペイロードの `access_token` は Mastodon 本家仕様（`Web::NotificationSerializer`）との互換に必須のため保持する。ペイロード自体は Web Push 暗号化（aes128gcm）されるため、push サービス等の第三者に開示されることはない
- 本プロキシの前段にリバースプロキシを置き、TLS 終端・レート制限・リクエストサイズ制限を行うこと。本プロキシ自体はセキュリティヘッダを付与しないため、前段で `X-Content-Type-Options: nosniff` 等を付与すること（Nginx 例を参照）

## コンテナイメージ

```
ghcr.io/ntsklab/hollo-stream-proxy:0.13.10
```

## デプロイ

### 1. VAPID 鍵生成

```bash
node gen-vapid-keys.mjs
```

### 2. マニフェスト準備

```bash
cp hollo-stream-proxy.yaml.sample hollo-stream-proxy.yaml
```

`<NAMESPACE>` を置換し、`HOLLO_URL`、VAPID 鍵を設定。

### 3. デプロイ

```bash
kubectl apply -f hollo-stream-proxy.yaml
```

### 4. HAProxy 設定

`haproxy.conf.sample` を参照し、instance / filters / streaming / push を本プロキシに振り分け。

## API リファレンス

### WebSocket Streaming

```
GET /api/v1/streaming?stream=user
Authorization: Bearer <access_token>
```

| パラメータ | 説明 |
|---|---|
| `access_token` | アクセストークン。`Authorization: Bearer` ヘッダ（WebSocket では `Sec-WebSocket-Protocol` ヘッダも可）での伝達を推奨。`?access_token=` クエリは Mastodon 互換のレガシー手段（非推奨） |
| `stream` | ストリーム種別（`user`, `user:notification`, `public`, `public:local`, `public:remote`, `hashtag`, `hashtag:local`, `list`, `direct`） |

> `direct` は Mastodon 互換のため受諾しますが、Hollo に DM 一覧 API（`/api/v1/conversations` 相当）が存在しないため、現状イベントは配信されません（Hollo の home タイムライン自体が DM を除外する仕様のため合成も不可）。

### WebPush Subscription

```
POST   /api/v1/push/subscription  — 購読登録
GET    /api/v1/push/subscription  — 購読情報取得
PUT    /api/v1/push/subscription  — アラート設定更新
DELETE /api/v1/push/subscription  — 購読解除
```

`Authorization: Bearer <access_token>` 必須。

購読時の `data.alerts` で以下の通知種別を制御できます。未指定の場合は `true`（有効）として扱われます。

- `mention`, `status`, `reblog`, `favourite`, `follow`, `follow_request`, `poll`, `update`
- `admin_sign_up`, `admin_report`, `severed_relationships`
- `reaction`（Hollo の `emoji_reaction` 用）

Hollo の `emoji_reaction` 通知は `reaction` または `favourite` が有効な場合に配信されます。
配信ペイロードは `{ access_token, notification_id, notification_type, icon, title, body, notification }` の JSON 形式です（Mastodon 互換。`access_token` は通知の取得・アカウント紐付けにクライアントが使用する）。

登録時の endpoint 検証（https 限定・プライベート IP 拒否・DNS 解決確認）に加え、配信直前にも DNS を再解決してプライベート IP を指す endpoint への送信をスキップします（DNS リバインディング対策）。

### Instance API

```
GET /api/v1/instance  — Mastodon v1 Instance API
GET /api/v2/instance  — Mastodon v2 Instance API
```

### Filters

```
GET /api/v1/filters  — 空配列
GET /api/v2/filters  — 空配列
```

## アーキテクチャ

各クライアントは自身の `access_token` を使用して接続し、Proxy はそのトークンで Hollo API をポーリングします。複数の Hollo アカウントを持つユーザーも、各アカウントのトークンで個別にポーリングされるため、すべて利用可能です。

```mermaid
sequenceDiagram
    actor User
    participant Proxy
    participant Hollo

    Note over User,Hollo: ① クライアント接続（各クライアントの token で）
    User->>Proxy: WS connect (クライアントの token)
    Proxy->>Hollo: GET verify_credentials
    Hollo-->>Proxy: 200 OK / 401 Unauthorized
    alt 成功
        Proxy-->>User: WS 接続確立
    else 失敗
        Proxy-->>User: WS close
    end

    Note over User,Hollo: ② ポーリング（各クライアントの token で定期実行）
    loop
        Proxy->>Hollo: GET /notifications (client token)
        Hollo-->>Proxy: JSON
        Proxy->>Hollo: GET /timelines/home (client token)
        Hollo-->>Proxy: JSON
    end
    Proxy-->>User: イベント配信
    Proxy-->>Push: WebPush
```

## フロントエンド設定

### HAProxy

`haproxy.conf.sample` を参照。要点:

- Instance API / Filters / Streaming / Push を本プロキシに振り分け
- WebSocket 用バックエンドは `timeout tunnel 24h` を設定
- ヘルスチェックは `/health`

### Nginx（代替）

```nginx
location /api/v1/instance { proxy_pass http://hollo-stream-proxy.NAMESPACE:3001; }
location /api/v2/instance { proxy_pass http://hollo-stream-proxy.NAMESPACE:3001; }
location /api/v1/filters  { proxy_pass http://hollo-stream-proxy.NAMESPACE:3001; }

location /api/v1/streaming {
    proxy_pass http://hollo-stream-proxy.NAMESPACE:3001;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_read_timeout 86400s;
    add_header X-Content-Type-Options "nosniff" always;
}

location /api/v1/push/subscription {
    proxy_pass http://hollo-stream-proxy.NAMESPACE:3001;
    add_header X-Content-Type-Options "nosniff" always;
    add_header Referrer-Policy "no-referrer" always;
}
```

## ファイル構成

```
.
├── index.js                        # メインアプリケーション
├── package.json
├── Dockerfile
├── gen-vapid-keys.mjs              # VAPID 鍵生成
├── hollo-stream-proxy.yaml.sample  # K8s マニフェスト
├── haproxy.conf.sample             # HAProxy 設定
└── README.md
```
