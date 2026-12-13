# jobworkerp-client

[English](README.md)

[jobworkerp-rs](https://github.com/jobworkerp-rs/jobworkerp-rs) の gRPC API を使うコマンドラインクライアントと Rust ライブラリです。
runner・worker・function・function set の管理、job の投入、結果の取得ができます。

## インストール

ビルド済みのバイナリを [GitHub Release](https://github.com/jobworkerp-rs/jobworkerp-client-rs/releases) に添付しています。

| プラットフォーム | asset | 動作要件 |
|---|---|---|
| Linux x86_64 | `jobworkerp-client-x86_64-unknown-linux-musl.tar.gz` | ディストリビューションを問わない (静的リンク) |
| Linux aarch64 | `jobworkerp-client-aarch64-unknown-linux-musl.tar.gz` | ディストリビューションを問わない (静的リンク) |
| macOS (Apple Silicon) | `jobworkerp-client-aarch64-apple-darwin.tar.gz` | macOS 11.0 以降 |

各 archive には `jobworkerp-client` バイナリ、`LICENSE`、`THIRD-PARTY-LICENSES.txt`、この README が入っています。
asset 名に版を含めないため、`releases/latest/download/<asset>` は常に最新のリリースを指します。

```sh
asset=jobworkerp-client-x86_64-unknown-linux-musl.tar.gz
base=https://github.com/jobworkerp-rs/jobworkerp-client-rs/releases/latest/download
curl -fLO "${base}/${asset}"
curl -fLO "${base}/SHA256SUMS"
grep "  ${asset}\$" SHA256SUMS | sha256sum -c -   # macOS: shasum -a 256 -c -
tar -xzf "${asset}"
install -m 755 "${asset%.tar.gz}/jobworkerp-client" ~/.local/bin/
jobworkerp-client --version
```

各 archive には build provenance attestation があり、このリポジトリのリリース workflow でビルドされたことを確認できます。

```sh
gh attestation verify "${asset}" --repo jobworkerp-rs/jobworkerp-client-rs
```

macOS では、Web ブラウザでダウンロードしたファイルに隔離属性が付きます。実行前に `xattr -d com.apple.quarantine jobworkerp-client` で外してください。

### ソースからのビルド

stable の Rust ツールチェインと `protoc` (Protocol Buffers コンパイラ) が必要です。

```sh
git clone --recurse-submodules https://github.com/jobworkerp-rs/jobworkerp-client-rs.git
cd jobworkerp-client-rs
cargo build --release --locked
./target/release/jobworkerp-client --version
```

## 使い方

```sh
jobworkerp-client [--address <URL>] [--timeout <ミリ秒>] <COMMAND>
```

- `--address` は jobworkerp の gRPC エンドポイント (既定値 `http://localhost:9000`)。`https://` の URL なら TLS で接続します
- コマンド: `runner`、`worker`、`function`、`function-set`、`job`、`job-result`、`job-status`、`worker-instance`、`manifest`、`plugin`。サブコマンドとオプションは `jobworkerp-client <COMMAND> --help` で確認できます
- 一覧・検索系のコマンドは `--format table|card|json` (既定値 `table`) を受け付けます

例:

```sh
# 利用できる runner の一覧
jobworkerp-client runner list

# COMMAND runner (runner id 1) の worker を作って job を実行する。
# response type が DIRECT なら、結果は enqueue コマンドに返る
jobworkerp-client worker create --name "EchoWorker" --description "" \
  --runner-id 1 --settings '' --response-type DIRECT
jobworkerp-client job enqueue --worker "EchoWorker" \
  --args '{"command":"echo","args":["Hello","World"]}'

# job をバックグラウンドで実行し、後から結果を待ち受ける
jobworkerp-client worker create --name "SleepWorker" --description "" \
  --runner-id 1 --settings '' --response-type NO_RESULT \
  --broadcast-results --store-success --store-failure
jobworkerp-client job enqueue --worker "SleepWorker" --args '{"command":"sleep","args":["10"]}'
jobworkerp-client job-result listen --job-id <JOB_ID> --worker "SleepWorker" --timeout 20000
```

### 環境

- `SESSION_ID` と `USER_ID` は、すべてのリクエストに metadata として付きます (`SESSION_ID` が無ければ新しく生成し、`USER_ID` の既定値は `unknown`)
- `AUTH_TOKEN` を設定すると、すべてのリクエストに `jobworkerp-auth` metadata として付きます (`AUTH_TOKEN` を設定したサーバー向け)。空の値でも付けます (そうしたサーバーは空のヘッダーを求めます)。TLS (`https://`) を使わなければ、token は平文で流れます
- 起動時に作業ディレクトリの `.env` を読み込みます
- 実行ごとに、作業ディレクトリに `jobworkerp-client_<suffix>.log` という名前のログファイルを書きます

### YAML による定義

- [docs/worker-yaml.md](docs/worker-yaml.md): YAML ファイルから worker を登録する
- [docs/function-set-yaml.md](docs/function-set-yaml.md): YAML ファイルから function set を登録する
- [docs/manifest-yaml.md](docs/manifest-yaml.md): 1 つの YAML manifest から worker と function set を登録する

### プラグインのインストール

- [docs/plugin-install.md](docs/plugin-install.md): 動いているサーバーにプラグインのライブラリをインストールする (`plugin` コマンドとライブラリの API)

## ライブラリ

crate `jobworkerp-client` は、コマンドが使う gRPC クライアント (`JobworkerpClient`) と helper を、他の Rust プログラムからも使えるように提供します。
`AUTH_TOKEN` を設定したサーバーには、`JobworkerpClient::with_auth_token` で接続に token を設定します。

## ライセンス

MIT License ([LICENSE](LICENSE))。バイナリにリンクしているサードパーティソフトウェアのライセンスは、各リリース archive の `THIRD-PARTY-LICENSES.txt` に記載しています。
