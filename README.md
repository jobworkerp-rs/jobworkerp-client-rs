# jobworkerp-client

[日本語](README_ja.md)

A command-line client and Rust library for the gRPC API of
[jobworkerp-rs](https://github.com/jobworkerp-rs/jobworkerp-rs): manage runners,
workers, functions and function sets, enqueue jobs and read their results.

## Install

Prebuilt binaries are attached to every
[GitHub Release](https://github.com/jobworkerp-rs/jobworkerp-client-rs/releases).

| Platform | Asset | Requirements |
|---|---|---|
| Linux x86_64 | `jobworkerp-client-x86_64-unknown-linux-musl.tar.gz` | Any distribution (statically linked) |
| Linux aarch64 | `jobworkerp-client-aarch64-unknown-linux-musl.tar.gz` | Any distribution (statically linked) |
| macOS (Apple Silicon) | `jobworkerp-client-aarch64-apple-darwin.tar.gz` | macOS 11.0 or later |

Each archive contains the `jobworkerp-client` binary, `LICENSE`,
`THIRD-PARTY-LICENSES.txt` and these READMEs. The asset names carry no version,
so `releases/latest/download/<asset>` always points at the latest release:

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

Every archive also has a build provenance attestation, which shows that it was
built by this repository's release workflow:

```sh
gh attestation verify "${asset}" --repo jobworkerp-rs/jobworkerp-client-rs
```

On macOS, a file downloaded with a web browser is quarantined; remove the
attribute with `xattr -d com.apple.quarantine jobworkerp-client` before running it.

### Build from source

Requires the stable Rust toolchain and `protoc` (the Protocol Buffers compiler).

```sh
git clone --recurse-submodules https://github.com/jobworkerp-rs/jobworkerp-client-rs.git
cd jobworkerp-client-rs
cargo build --release --locked
./target/release/jobworkerp-client --version
```

## Usage

```sh
jobworkerp-client [--address <URL>] [--timeout <MILLISECONDS>] <COMMAND>
```

- `--address` is the jobworkerp gRPC endpoint (default `http://localhost:9000`).
  An `https://` URL connects over TLS.
- Commands: `runner`, `worker`, `function`, `function-set`, `job`, `job-result`,
  `job-status`, `worker-instance`, `manifest` and `plugin`. Run
  `jobworkerp-client <COMMAND> --help` for their subcommands and options.
- List and find commands take `--format table|card|json` (default `table`).

Examples:

```sh
# List the available runners
jobworkerp-client runner list

# Create a worker of the COMMAND runner (runner id 1) and run a job on it;
# with the DIRECT response type the result is returned to the enqueue command
jobworkerp-client worker create --name "EchoWorker" --description "" \
  --runner-id 1 --settings '' --response-type DIRECT
jobworkerp-client job enqueue --worker "EchoWorker" \
  --args '{"command":"echo","args":["Hello","World"]}'

# Run a job in the background and listen for its result later
jobworkerp-client worker create --name "SleepWorker" --description "" \
  --runner-id 1 --settings '' --response-type NO_RESULT \
  --broadcast-results --store-success --store-failure
jobworkerp-client job enqueue --worker "SleepWorker" --args '{"command":"sleep","args":["10"]}'
jobworkerp-client job-result listen --job-id <JOB_ID> --worker "SleepWorker" --timeout 20000
```

### Environment

- `SESSION_ID` and `USER_ID` are sent with every request as metadata (a new
  session id is generated when `SESSION_ID` is not set; `USER_ID` defaults to
  `unknown`).
- `AUTH_TOKEN`, when set, is sent with every request as the `jobworkerp-auth`
  metadata, for a server that sets `AUTH_TOKEN`. It is sent even when empty,
  as such a server expects. Without TLS (`https://`) the token travels in
  plain text.
- A `.env` file in the working directory is loaded at startup.
- Each run writes a log file named `jobworkerp-client_<suffix>.log` to the
  working directory.

### YAML definitions

- [docs/worker-yaml.md](docs/worker-yaml.md): register workers from YAML files
- [docs/function-set-yaml.md](docs/function-set-yaml.md): register function sets from YAML files
- [docs/manifest-yaml.md](docs/manifest-yaml.md): register workers and function sets from one YAML manifest

### Plugin installs

- [docs/plugin-install.md](docs/plugin-install.md): install plugin libraries on a running server (`plugin` command and library API)

## Library

The crate `jobworkerp-client` also provides the gRPC client (`JobworkerpClient`)
and helpers used by the command, for use from other Rust programs.
For a server that sets `AUTH_TOKEN`, set the token on the connection with
`JobworkerpClient::with_auth_token`.

## License

MIT License (see [LICENSE](LICENSE)). The licenses of the third-party software
linked into the binaries are listed in `THIRD-PARTY-LICENSES.txt` in each
release archive.
