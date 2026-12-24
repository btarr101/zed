# agent_thread_api

Zed-side generic local Agent Thread API protocol. Roost-agnostic and UI-agnostic; the host adapter lives in `crates/agent_ui/src/agent_thread_api.rs`.

## Surface

- Transport: newline-delimited JSON request/response over a private Unix domain socket. (Windows named pipe transport is not implemented yet.)
- Discovery: a mode `0600` JSON file at `<workspace>/.zed/agent-thread-api.json` by default, or the path configured in `agent.thread_api.discovery_path`. It contains the socket path, request token, PID, protocol version, instance id, and workspace root.
- Auth: the token from the discovery file is required on every request. The socket is also mode `0600`.
- Disabled by default: set `agent.thread_api.enabled` to `true` in settings. `agent.thread_api.socket_path` and `agent.thread_api.discovery_path` are optional overrides.

## Methods

| Method | Params | Purpose |
| --- | --- | --- |
| `instance.info` | `{}` | Protocol version, instance/epoch ids, workspace, capabilities |
| `threads.list` | `{}` | Live and persisted threads for the workspace with state and last event sequence |
| `threads.get` | `{thread_id}` | One thread's current state (live or closed) |
| `threads.create` | `{title?, agent?, model?, instructions?, initial_prompt?}` | Create a native Zed Agent thread; `initial_prompt` is auto-submitted |
| `threads.prompt` | `{thread_id, text}` | Submit a prompt; returns `accepted` or `queued` (busy agents queue rather than concurrent prompts). Idempotent per request id. |
| `threads.interrupt` | `{thread_id}` | Request cancellation of the active turn |
| `threads.archive` | `{thread_id}` | Archive the thread metadata (never deletes the transcript) |
| `events.subscribe` | `{after_sequence?, thread_id?, limit?}` | Pull ordered thread events after a cursor; response carries `resync_required` on cursor gaps |

Requests are `{version, token, request_id, method, params}`; responses are `{version, request_id, result? , error?}` with `error: {code, message}`.

Thread ids are Zed's persisted `ThreadId` keys. MCP tool calls from a thread carry `_meta["zed/thread_id"]` with the same id so Control Tower's actor resolver can identify the caller without explicit agent arguments.

## Limitations (prototype slice)

- `events.subscribe` is cursor-based polling, not a streaming socket subscription.
- Native single-local-root workspaces only; multi-root/remote projects are skipped.
- Per-thread instructions are seeded into the composer/first prompt rather than stored as a separate thread setting.
- Only Unix domain sockets are implemented; Windows named pipes are a follow-up.
