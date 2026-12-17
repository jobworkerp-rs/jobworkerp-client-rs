# Plugin installs (`PluginService`)

jobworkerp 0.27.0 and later can receive a plugin library from a client and register it as a runner, without placing the file on the host and restarting the server. This client supports it through the `plugin` command and the `jobworkerp_client::client::plugin` module.

The server's manual (*Installing plugins over gRPC*) is the reference for the service: how to enable it, the dedicated install directory, which plugins it accepts and how updates behave. This page covers the client only.

## Server requirements

- `PLUGIN_INSTALL_ENABLED=true` and `PLUGIN_INSTALL_DIR` are set on the server. Installs are disabled by default.
- The server uses the Standalone storage (`STORAGE_TYPE=Standalone`). In the Scalable configuration every call but `capabilities` is refused.
- The client connects over plain gRPC. The service is not served over gRPC-Web.
- Only V2 plugins (built with `register_plugin_v2!`) for the server's target and plugin ABI can be installed.

Loading a plugin runs its code inside the server, with the server's privileges. Anyone who can call the service can run code on the host, so the server should set `AUTH_TOKEN`.

## Authentication

When the `AUTH_TOKEN` environment variable is set, the command sends it with every request (of every command, not only `plugin`) as the `jobworkerp-auth` metadata. An empty value is sent too: a server started with `AUTH_TOKEN=` expects an empty header. Without TLS (an `https://` address, usually through a proxy in front of the server) the token travels in plain text.

Library users set the token on the connection with `JobworkerpClient::with_auth_token`; every service client of that `JobworkerpClient`, and every helper using it, then sends it.

## Command

```sh
# What the server accepts: whether installs are enabled (and why not),
# target triple, plugin ABI version, size limit, free space, the x86-64
# level of its CPU and the CUDA libraries it can load (jobworkerp 0.28.0 or later)
jobworkerp-client plugin capabilities

# Install a plugin, or switch an installed plugin to another version
jobworkerp-client plugin install \
  --file target/release/libplugin_runner_hello.so \
  --plugin-id hello --runner-name HelloPlugin \
  --version 1.0.0 --variant cpu --description "Hello plugin 1.0.0"

# Plugins installed through the service, with their state
jobworkerp-client plugin list

# Remove the plugin's runner and files
jobworkerp-client plugin uninstall --plugin-id hello [--force]
```

`install`:

- Asks the server for its capabilities first. It stops before sending the file when installs are not available, when the file is larger than the server's limit, or when the server has less free space than the file needs.
- `--file-name` is the name the file is installed as. It defaults to the name of `--file`. Keep it the same for one build: the server refuses the same content under another name.
- `--timeout-sec` bounds the install. The default is 60 seconds plus 1 second per started MiB. The global `--timeout` applies to every call, so a shorter one cuts the install at that time; the command warns about it.
- Prints the installed plugin, whether an existing runner was switched to the new file (`updated`), and the version it used before (`previous_*`).

`uninstall` without `--force` fails with `IN_USE` when workers or function sets use the runner. The error lists them.

`capabilities`, `list` and `install` take `--format table|card|json`. In JSON, timestamps are Unix milliseconds and the ABI version is an object.

In `capabilities`, `x86_64_level` (1 to 4) is `null` on other architectures and on servers before 0.28.0. `cuda_libraries` lists the sonames (in a table, joined with `, `). It is `null` when the server did not probe (installs unavailable, not Linux, or before 0.28.0); an empty list (an empty string in a table) means it probed and found none.

When a call fails, the command prints the reason and exits with status 1.

## Errors

The server attaches a reason to most errors. The command prints it first, for example `RUNNER_NAME_TAKEN (FailedPrecondition): ...`. The reasons and their meaning are listed in the server's manual.

- **Call cut off without an answer** (expired, cancelled or disconnected). This is not a failure: once the server has received the file, it finishes the install even if the client gives up. Check with `plugin list`, or send the same install again (resending is safe). For an uninstall, check or run it again.
- **`UNAUTHENTICATED`.** The server sets `AUTH_TOKEN`: set the same value in the environment.
- **Server older than 0.27.0.** The call fails as unimplemented.

## Library

`jobworkerp_client::client::plugin` provides the calls on a `JobworkerpClient`, each taking the request metadata:

| Function | Call |
|---|---|
| `get_capabilities` | `GetCapabilities` |
| `find_installed_list` | `FindInstalledList`, read to the end. An error in the middle of the stream fails the call |
| `uninstall` | `Uninstall` |
| `install_file`, `install_bytes` | `Install` of a file or of bytes in memory |
| `install_from_reader` | `Install` from any `AsyncRead`, with the size and SHA-256 computed beforehand (`ArtifactDigest::of_file` / `of_bytes`) |
| `check_capabilities` | No call: refuses, from `GetCapabilities` and the file size, an install the server would refuse, with an `InstallRefusal` (`Disabled`, `Scalable`, `Unavailable`, `TooLarge`, `NoSpace`) |

Install details:

- The size and lowercase hex SHA-256 in the header are computed from the content.
- The file is sent in chunks of `PLUGIN_INSTALL_CHUNK_SIZE` (1 MiB).
- An empty file is refused locally.
- A failure to read the content is returned as `PluginServiceError::Io`, rather than as the size mismatch the server then reports.
- The optional timeout bounds the call locally, and is also sent to the server as `grpc-timeout`. A shorter `request_timeout` of the `JobworkerpClient` still cuts the call at that time. `default_install_timeout(size)` gives the deadline the command uses.
- `install_file` reads the file twice, to hash it and then to send it. A file that changes in between is refused with `SIZE_MISMATCH` or `SHA256_MISMATCH`.

Errors are `PluginServiceError`:

| Variant | Meaning |
|---|---|
| `Rejected { code, reason, message }` | The server gave a reason (`google.rpc.ErrorInfo` with domain `jobworkerp.plugin_install`). `PluginInstallErrorReason::InUse` carries the worker and function set names (up to 20 each) and counts. A reason this client does not know is kept as `Unknown(String)` |
| `Unsupported` | The server does not have the service (older than 0.27.0) |
| `Client { code, error }` | Any other gRPC error, such as `UNAUTHENTICATED` or an internal error |
| `Io`, `InvalidInput` | Local failures: reading the file, an empty file, invalid metadata |

`PluginServiceError::outcome_may_have_completed()` tells whether the server may still have carried out the call. This is the case for a call cut off without an answer: expired, cancelled, or disconnected (`UNAVAILABLE`, `UNKNOWN`).

The error enums, `InstallRefusal` and `PluginUsage` are `#[non_exhaustive]`: match them with a wildcard arm, so that reasons added later do not break the build.
