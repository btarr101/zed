# Agent Thread API reference

Detailed reference for the generic local Agent Thread API exposed by Zed. The protocol crate is `crates/agent_thread_api`; the Zed host adapter lives in `crates/agent_ui/src/agent_thread_api.rs`. The API exposes thread lifecycle control and status only — model execution, tools, permissions, context windows, and persistence stay inside Zed. It has no Roost or orchestration concepts.

Protocol version: `1`.

## Configuration

Settings live under `agent.thread_api`:

| Key | Default | Purpose |
| --- | --- | --- |
| `enabled` | `false` | Must be `true` for any listener to start. |
| `socket_path` | derived | Unix socket path override (Unix only). |
| `discovery_path` | `<workspace>/.zed/agent-thread-api.json` | Discovery file override. Required for remote workspaces that are not WSL. |
| `bind_address` | `127.0.0.1:0` on Windows, Unix socket on Unix | Setting it on Unix opts into TCP instead of a Unix socket. |
| `advertise_host` | none | Host name/IP written into the TCP discovery `endpoint` instead of the bind address. |

- On Windows the listener is always TCP. `0.0.0.0:0` binds all interfaces on an ephemeral port; `advertise_host` (for example the Windows host IP reachable from WSL) tells clients which address to dial.
- On Unix the default socket is `$XDG_RUNTIME_DIR/zed-agent-thread-api-<pid>-<hash>.sock` (mode `0600`). If `bind_address` is set, TCP is used instead.
- The API starts per workspace window with a single root. Multi-root workspaces are skipped.
- Remote workspaces are supported. A WSL workspace in Zed on Windows writes the discovery file through `\\wsl.localhost\<distro>\...`, which the WSL client reads at the normal `<workspace>/.zed/agent-thread-api.json` path. Other remote connections require `agent.thread_api.discovery_path`.

Cross-host example for Zed on Windows with a WSL client:

```json
{
  "agent": {
    "thread_api": {
      "enabled": true,
      "bind_address": "0.0.0.0:0",
      "advertise_host": "172.17.0.1"
    }
  }
}
```

`172.17.0.1` is the Windows host's WSL adapter address in the default NAT setup (the WSL default gateway). The Windows Firewall / Hyper-V firewall must allow inbound TCP to the ephemeral listener. TCP is unencrypted; the bearer token is the only auth, so bind to a trusted private network.

## Discovery file

Written atomically (temp file + rename) when the listener starts, mode `0600` on Unix, and removed when the workspace/window goes away (a crash can leave a stale file).

```json
{
  "version": 1,
  "protocol_version": 1,
  "transport": "tcp",
  "endpoint": "172.17.0.1:53557",
  "token": "83c6d3ee625c40d4a8873a78f4d1911a",
  "pid": 7988,
  "instance_id": "df96a6a4-36ef-417b-842d-074ebebafa4b",
  "workspace": "/home/btarr/dev/mono"
}
```

| Field | Meaning |
| --- | --- |
| `version` | Discovery file format version (`1`). |
| `protocol_version` | Wire protocol version (`1`). |
| `transport` | `unix_socket` or `tcp`. |
| `endpoint` | Unix socket path, or `host:port` for TCP. |
| `socket_path` | Present for Unix socket listeners (same as `endpoint`). |
| `token` | Bearer token required on every request. Rotated each time the listener starts. |
| `pid` | Zed process id. |
| `instance_id` | Random UUID for this listener. |
| `workspace` | Workspace root path as seen by clients (remote path for WSL projects). |

`instance.info` returns `instance_id`, `epoch`, and protocol details; use it to confirm a discovery file still points at a live instance.

## Wire protocol

Newline-delimited JSON over the socket/TCP connection:

1. Client opens a connection and sends one request line terminated by `\n`.
2. Zed reads at most `2 MiB` (`MAX_REQUEST_BYTES`) and replies with one response line terminated by `\n`.
3. The connection closes; reconnect for the next request.

Request:

```json
{
  "version": 1,
  "token": "<token from discovery file>",
  "request_id": "req-1",
  "method": "threads.list",
  "params": {}
}
```

- `version` must equal `1`.
- `request_id` is required, non-empty, up to 128 bytes, and echoed in the response.
- `method` is required, non-empty, up to 128 bytes.
- `token` must be non-empty and match the instance token; max 256 bytes.
- `params` must be a JSON object (use `{}` for methods without parameters).

Response:

```json
{
  "version": 1,
  "request_id": "req-1",
  "result": {}
}
```

or

```json
{
  "version": 1,
  "request_id": "req-1",
  "error": { "code": "THREAD_NOT_FOUND", "message": "THREAD_NOT_FOUND" }
}
```

`result` and `error` are mutually exclusive and omitted when absent. For framing failures (`INVALID_REQUEST`, `PAYLOAD_TOO_LARGE`) the response `request_id` may be empty.

### Error codes

| Code | Meaning |
| --- | --- |
| `INVALID_REQUEST` | Malformed JSON/envelope, bad params, or invalid field value. |
| `UNAUTHORIZED` | Missing or wrong token. |
| `PAYLOAD_TOO_LARGE` | Request line exceeds `2 MiB`. |
| `UNSUPPORTED_CAPABILITY` | Unknown `method`. |
| `INSTANCE_UNAVAILABLE` | The workspace/window/panel is not available, or the request timed out waiting for the UI. |
| `RATE_LIMITED` | Server command queue is full, or the prompt-idempotency ledger is full. |
| `THREAD_NOT_FOUND` | No live or persisted thread matches the id (get/interrupt/archive). |
| `THREAD_UNAVAILABLE` | Prompt target is not a live thread. |
| `THREAD_ARCHIVED` | Prompt target is archived. |
| `REQUEST_CONFLICT` | Same `request_id` reused with different `threads.prompt` params. |

`thread_id` parameters accept either the persisted Zed thread id (`thread_id`) or the thread's `session_id`.

## Thread info

`ThreadInfo` objects are returned by `threads.list` and `threads.get`:

| Field | Meaning |
| --- | --- |
| `thread_id` | Persisted Zed `ThreadId` key string. Stable; used by all methods and by MCP metadata. |
| `session_id` | Agent session id, when known. |
| `title` | Thread title, when known. |
| `state` | `idle`, `running`, `awaiting_confirmation`, `failed`, `closed`, or `unconfirmed`. |
| `turn_id` | Active turn id, when the thread is running. |
| `archived` | Whether thread metadata is archived. |
| `agent` | Agent id (for example `Zed Agent`) when known. |
| `entry_count` | Message/entry count for live threads; omitted for closed persisted threads. |
| `last_sequence` | Last event sequence recorded by this API instance. |

Live threads report state from the live `AcpThread`/`ThreadView`; persisted threads that are not open report `state: "closed"`.

## Methods

All methods require the `token` and a unique `request_id` in the envelope. `params` shown as `{}` must be an empty object.

### `instance.info`

Params: `{}`

Result:

```json
{
  "instance_id": "df96a6a4-36ef-417b-842d-074ebebafa4b",
  "epoch": "a1e76170-e3fc-46a9-a629-f53451649e75",
  "protocol_version": 1,
  "pid": 7988,
  "workspace": "/home/btarr/dev/mono",
  "capabilities": [
    "instance.info",
    "threads.list",
    "threads.get",
    "threads.create",
    "threads.prompt",
    "threads.interrupt",
    "threads.archive",
    "events.subscribe"
  ]
}
```

### `threads.list`

Params: `{}`

Result:

```json
{
  "instance_id": "df96a6a4-36ef-417b-842d-074ebebafa4b",
  "epoch": "a1e76170-e3fc-46a9-a629-f53451649e75",
  "threads": [ /* ThreadInfo */ ]
}
```

Returns persisted threads whose folder paths reference the workspace root, merged with live threads in the Agent Panel. Sorted by `thread_id`.

### `threads.get`

Params: `{ "thread_id": "..." }`

Result: `{ "instance_id": "...", "epoch": "...", "thread": { /* ThreadInfo */ } }`

Looks up live threads first, then persisted thread metadata. Returns `THREAD_NOT_FOUND` if neither matches.

### `threads.create`

Params (all optional):

```json
{
  "title": "My thread",
  "agent": "Zed Agent",
  "model": "deepseek-flash",
  "instructions": "Optional charter text",
  "initial_prompt": "Optional first user message"
}
```

Result:

```json
{ "thread_id": "6996cdc9-99cd-468a-9156-8bd7652c02d9", "outcome": "created" }
```

- Creates a native Zed Agent Panel thread in the workspace. `agent` defaults to `Zed Agent`; an external agent id must be known to the workspace's agent server store, otherwise `INVALID_REQUEST`.
- `instructions` (max 64 KiB) and `initial_prompt` (max 256 KiB) are joined with a blank line and seeded as the first content block. When `initial_prompt` is present it is auto-submitted.
- `title` is capped at 200 bytes; `model` is passed through when non-empty.
- Errors: `INVALID_REQUEST`, `INSTANCE_UNAVAILABLE`.

### `threads.prompt`

Params: `{ "thread_id": "...", "text": "..." }`

Result:

```json
{
  "thread_id": "2976cb96-5ada-4c39-a15b-a7979785f9e1",
  "outcome": "accepted",
  "queued": false,
  "turn_id": 1
}
```

- `text` is trimmed, must be non-empty, and is capped at 256 KiB.
- If the thread is idle with no queued messages or loading contents, the prompt is submitted immediately (`outcome: "accepted"`, `queued: false`). The response waits up to 2 seconds for the turn to start so `turn_id` is the started turn id; if the turn does not start in time, `turn_id` may be `null` (watch `thread.state_changed` events instead).
- If the thread is busy, the prompt is queued (`outcome: "queued"`, `queued: true`, `turn_id: null`); the Agent Panel sends it after the current turn finishes.
- Idempotent per `request_id`: re-sending the same `request_id` and params returns the recorded response without prompting again. Reusing a `request_id` with different params returns `REQUEST_CONFLICT`. The ledger keeps the last 256 prompt requests.
- Errors: `INVALID_REQUEST`, `RATE_LIMITED`, `THREAD_UNAVAILABLE`, `THREAD_ARCHIVED`, `REQUEST_CONFLICT`, `INSTANCE_UNAVAILABLE`.

### `threads.interrupt`

Params: `{ "thread_id": "..." }`

Result:

```json
{ "thread_id": "2976cb96-5ada-4c39-a15b-a7979785f9e1", "outcome": "interrupt_requested" }
```

Requests cancellation of the live thread's active turn. Cancellation is asynchronous; observe `turn.cancelled` / `thread.state_changed` events. Returns `THREAD_NOT_FOUND` when the thread is not live in the Agent Panel.

### `threads.archive`

Params: `{ "thread_id": "..." }`

Result: `{ "thread_id": "...", "archived": true }`

Archives the thread's metadata; the transcript is never deleted. Works for live and persisted threads. Archived threads report `archived: true` and `state: "closed"`; prompting one returns `THREAD_ARCHIVED`. Returns `THREAD_NOT_FOUND` if the thread is unknown.

### `events.subscribe`

Params (all optional):

```json
{ "after_sequence": 0, "thread_id": "...", "limit": 200 }
```

- `after_sequence`: return events with `sequence > after_sequence` (default `0`).
- `thread_id`: filter to one thread.
- `limit`: 1..=512, default 200.

Result:

```json
{
  "instance_id": "df96a6a4-36ef-417b-842d-074ebebafa4b",
  "epoch": "a1e76170-e3fc-46a9-a629-f53451649e75",
  "last_sequence": 6,
  "resync_required": false,
  "events": [
    {
      "kind": "thread.state_changed",
      "thread_id": "2976cb96-5ada-4c39-a15b-a7979785f9e1",
      "state": "running",
      "turn_id": 1,
      "timestamp_ms": 1798090619105,
      "sequence": 4
    }
  ]
}
```

The event log is an in-memory ring buffer of the last 512 records (since the listener started). `resync_required` is `true` when `after_sequence` is ahead of `last_sequence` or the requested cursor fell off the front of the buffer; re-read `threads.list` to resync and continue from `last_sequence`.

Event kinds:

| `kind` | Extra fields | When |
| --- | --- | --- |
| `thread.created` | — | A live thread is first observed, or created via the API. |
| `thread.state_changed` | — | Thread state transition (running/idle/etc.). |
| `turn.completed` | `stop_reason` | Turn ended normally or hit limits (`end_turn`, `max_tokens`, `max_turn_requests`, `other`, `unknown`). |
| `turn.cancelled` | `stop_reason: "cancelled"` | Turn was interrupted. |
| `turn.failed` | `stop_reason` | Turn ended with an error or refusal (`error`, `refusal`). |
| `thread.closed` | — | Agent connection to the thread was lost. |

Every event carries `sequence`, `kind`, `thread_id`, `state`, `turn_id` (when a turn is active), and `timestamp_ms` (Unix epoch milliseconds).

## MCP tool-call metadata

MCP tool calls initiated from an agent thread include `_meta` with:

```json
{ "zed/thread_id": "<thread_id>" }
```

Zed maintains a session-id → thread-id alias map (`crates/agent/src/thread_alias.rs`) so a tool server such as Control Tower can resolve the calling thread/actor without explicit arguments.

## Minimal client example

```python
import json, socket

discovery_path = "/home/btarr/dev/mono/.zed/agent-thread-api.json"
with open(discovery_path, encoding="utf-8") as f:
    discovery = json.load(f)

def call(method, params, request_id):
    host, port = discovery["endpoint"].rsplit(":", 1)
    request = {
        "version": discovery["protocol_version"],
        "token": discovery["token"],
        "request_id": request_id,
        "method": method,
        "params": params,
    }
    with socket.create_connection((host, int(port)), timeout=10) as sock:
        sock.sendall((json.dumps(request) + "\n").encode())
        return json.loads(sock.makefile("rb").readline())

print(call("instance.info", {}, "req-1"))
print(call("threads.list", {}, "req-2"))
```

## Limitations and operational notes

- `events.subscribe` is cursor-based polling over one-shot connections, not a streaming subscription.
- One listener per single-root workspace window; multi-root projects are skipped.
- Only live threads can be prompted or interrupted; persisted/closed threads can be listed, fetched, and archived.
- Prompt idempotency and the event log are in memory and reset when Zed restarts or the workspace listener restarts; `instance_id`/`epoch` change with each listener.
- TCP is unencrypted. The token is the only authentication; do not expose the listener beyond a trusted private network.
- Concurrent prompts for the same thread are serialized by the Agent Panel's queue rather than running turns concurrently.
