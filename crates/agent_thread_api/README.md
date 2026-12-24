# agent_thread_api

Zed-side generic local Agent Thread API protocol. Roost-agnostic and UI-agnostic; the host adapter lives in `crates/agent_ui/src/agent_thread_api.rs`.

See [API.md](API.md) for the full wire protocol, method payloads, event shapes, discovery file schema, and a client example.

## Surface

- Transport: newline-delimited JSON request/response over a Unix domain socket on Unix by default, or loopback TCP on Windows (`agent.thread_api.bind_address` defaults to `127.0.0.1:0`). On Unix, setting `bind_address` opts into TCP instead, which also allows WSL clients to reach a Zed instance running on the Windows host.
- Discovery: a JSON file (mode `0600` on Unix) at `<workspace>/.zed/agent-thread-api.json` by default, or the path configured in `agent.thread_api.discovery_path`. It contains `transport` (`unix_socket` or `tcp`), `endpoint`, the request token, PID, protocol version, instance id, and workspace root. `socket_path` is also present for Unix socket listeners. For a WSL workspace in Zed on Windows the file is written through `\\wsl.localhost\<distro>\...` so the WSL-side client reads it at the usual `<workspace>/.zed/` path; other remote connections need `discovery_path` set explicitly.
- Cross-host TCP: when binding `0.0.0.0:0`, set `agent.thread_api.advertise_host` to the host address clients should use (for example the Windows host IP reachable from WSL). The discovery `endpoint` becomes `<advertise_host>:<port>`.
- Auth: the token from the discovery file is required on every request. On Unix the socket is also mode `0600`.
- Disabled by default: set `agent.thread_api.enabled` to `true` in settings. `agent.thread_api.socket_path`, `bind_address`, `advertise_host`, and `discovery_path` are optional overrides.

## Methods

| Method              | Params                                                     | Purpose                                                                                                                                                     |
| ------------------- | ---------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `instance.info`     | `{}`                                                       | Protocol version, instance/epoch ids, workspace, capabilities                                                                                               |
| `threads.list`      | `{}`                                                       | Live and persisted threads for the workspace with state and last event sequence                                                                             |
| `threads.get`       | `{thread_id}`                                              | One thread's current state (live or closed)                                                                                                                 |
| `threads.create`    | `{title?, agent?, model?, instructions?, initial_prompt?}` | Create a native Zed Agent thread; `initial_prompt` is auto-submitted                                                                                        |
| `threads.prompt`    | `{thread_id, text}`                                        | Submit a prompt; returns `accepted` (with the started `turn_id`) or `queued` (busy agents queue rather than concurrent prompts). Idempotent per request id. |
| `threads.interrupt` | `{thread_id}`                                              | Request cancellation of the active turn                                                                                                                     |
| `threads.archive`   | `{thread_id}`                                              | Archive the thread metadata (never deletes the transcript)                                                                                                  |
| `events.subscribe`  | `{after_sequence?, thread_id?, limit?}`                    | Pull ordered thread events after a cursor; response carries `resync_required` on cursor gaps                                                                |

Requests are `{version, token, request_id, method, params}`; responses are `{version, request_id, result? , error?}` with `error: {code, message}`.

Thread ids are Zed's persisted `ThreadId` keys. MCP tool calls from a thread carry `_meta["zed/thread_id"]` with the same id so Control Tower's actor resolver can identify the caller without explicit agent arguments.

## Limitations (prototype slice)

- `events.subscribe` is cursor-based polling, not a streaming socket subscription.
- Single-root workspaces only; multi-root projects are skipped. Remote workspaces are supported; WSL remotes get the default discovery file path, other remotes need `agent.thread_api.discovery_path`.
- Per-thread instructions are seeded into the composer/first prompt rather than stored as a separate thread setting.
- TCP is unencrypted; the bearer token provides authentication. Bind to loopback unless the listener is only reachable on a trusted private network.
