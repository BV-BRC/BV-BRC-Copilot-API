# BV-BRC Copilot API

The gateway between the BV-BRC website's Copilot chat and the Copilot
orchestrator. It is a Node.js / Express service that:

- checks the user's BV-BRC token and that the chat session is theirs,
- sends each chat turn to the Python orchestrator
  ([bvbrc-agents](https://github.com/cucinellclark/bvbrc-agents)) and streams
  the answer back to the browser as server-sent events (SSE),
- stores sessions and messages in MongoDB,
- watches submitted GoWe jobs and adds a message to the chat when one finishes.

The gateway does not call tools or run an agent loop itself. The orchestrator
does that; the gateway makes only one kind of model call of its own, to write
chat titles.

## Changes from the earlier version

This version replaces the earlier gateway. A deployment of the earlier one
cannot be updated in place:

- **Removed routes:** `/copilot`, `/chat`, `/chat-only`, `/rag`, `/rag/stream`,
  `/chat-image`, `/demo`, `/copilot-stream`, `/setup-copilot-stream`, and the
  separate plan routes. All chat goes through `POST /copilot-agent`.
- **Removed parts:** the `utilities/` Flask server, the gateway's own MCP
  client, Chroma / FAISS retrieval, and the Bull queue for chat turns.
- **New requirements:** a running orchestrator, a secret shared with it, Redis,
  and (for job monitoring) a GoWe server.
- **Streaming only:** `POST /copilot-agent` with `stream: false` returns 400.

## Requirements

- Node.js 18 or newer
- MongoDB
- Redis (Stop flags, the limit on concurrent chats, the job monitor's queue)
- The Copilot orchestrator, reachable from the gateway
- A GoWe server, when the job monitor is on

## Set up

```bash
git clone https://github.com/BV-BRC/BV-BRC-Copilot-API.git
cd BV-BRC-Copilot-API
npm ci

cp config.example.json config.json
cp mongodb_config.example.json mongodb_config.json
# edit both (see Configuration), then:
chmod 600 config.json mongodb_config.json

node bin/launch-copilot
```

Both config files are gitignored. The gateway refuses to start without
`orchestrator.url`, and without `workflow_monitor.gowe_url` unless the monitor
is turned off.

Check that it is up:

```bash
curl -s http://127.0.0.1:<http_port>/copilot-api/health/ready
```

### Under pm2

`copilot.ecosystem.config.js` starts one process named `copilot-gateway`.
`COPILOT_HOME` is the folder that holds `BV-BRC-Copilot-API/` and `logs/`.

```bash
COPILOT_HOME=/path/to/home pm2 start copilot.ecosystem.config.js
```

Run a single process. Out-of-band SSE pushes and the job monitor are kept in
the process's memory, so several instances would split them.

## Configuration

### `config.json`

| Key | Meaning |
|---|---|
| `http_port` | Port to listen on (default 7032). |
| `api_url` | Address to listen on (default every interface). |
| `deployment` | Optional name of this deployment, used to pick rows from `modelList` (see Models). |
| `signingSubjectURL` | Where BV-BRC token signing keys are fetched. |
| `orchestrator.enabled` | Must be `true`. |
| `orchestrator.url` | The orchestrator's address. Required. |
| `orchestrator.timeout_ms` | Longest a turn may take (default 600000). |
| `orchestrator.internal_key_file` | File holding the secret shared with the orchestrator (see below). |
| `redis.host`, `.port`, `.db`, `.password` | Redis connection. |
| `admission.max_chats` | Chat turns that may run at once (default 8). |
| `admission.wait_ms` | How long a turn waits for a free place (default 300000). |
| `admission.slot_ttl_seconds` | When a place held by a crashed turn frees itself (default 600). |
| `admission.max_waiting_chats` | Turns allowed to wait; beyond this the gateway answers 429 (default 32). |
| `workflow_monitor.enabled` | Job monitor on or off (default on). |
| `workflow_monitor.gowe_url` | The GoWe server to poll. It must be the one the orchestrator submits to. |
| `workflow_monitor.poll_interval_ms` | How often jobs are polled (default 60000). |
| `workflow_monitor.max_watch_age_hours` | When an unfinished watch is given up (default 72). |

### `mongodb_config.json`

`mongoDBUrl`, `database` and `connectionOptions`. Collections used:
`chat_sessions`, `workflow_watches`, `modelList`.

### The shared secret

Every request to the orchestrator carries the header `X-Copilot-Internal-Key`.
The gateway reads the key from, in order:

1. the environment variable `COPILOT_INTERNAL_KEY`,
2. the file named by `COPILOT_INTERNAL_KEY_FILE`,
3. the file named by `orchestrator.internal_key_file`,
4. `~/.copilot_internal_key`.

The orchestrator must read the same key. Create one with
`openssl rand -hex 32` and make the file readable by the service account only.

### Models

The model menu and every turn read the `modelList` collection. A row is listed
when `active` is `true`. When several deployments share one collection, a row
can carry `deployments: ["<name>"]` (listed only on gateways with that
`deployment`, whatever `active` says) and `default_for: ["<name>"]` (the model
that deployment starts on). Details: `services/modelSelection.js`.

The browser receives display fields only. Endpoints and API keys stay on the
server; the gateway looks the model up again by name on each turn. The model
server's host must also be allowed by the orchestrator (`llm_allowed_hosts`).

### Allowed sites

The sites that may call the gateway from a browser are listed in `index.js`
(`corsOptions`). Add a new site there.

## Routes

Every route except the health checks needs a BV-BRC token in the
`Authorization` header. Routes that take a session id also check that the
session belongs to the caller (403 otherwise).

### Chat: `/copilot-api/chatbrc`

| Method | Path | Purpose |
|---|---|---|
| POST | `/copilot-agent` | Run one chat turn; the answer streams back as SSE. Plan actions and answers to question cards are turns on this route too. |
| POST | `/job/:jobId/abort` | Stop a running turn. |
| POST | `/session/:sessionId/stop` | Stop a session's turn when its job id is not known yet. |
| GET | `/start-chat` | Get a new session id. |
| POST | `/register-session` | Create the session's record. |
| GET | `/get-session-messages` | A session's messages. |
| GET | `/get-session-title` | A session's title. |
| GET | `/get-all-sessions` | The caller's sessions. |
| POST | `/update-session-title` | Rename a session. |
| POST | `/generate-title-from-messages` | Write a title from the first messages. |
| POST | `/delete-session` | Archive a session. |
| POST | `/update-session-execution-mode` | Set a session to Plan or Execute mode. |
| POST | `/execution-question/answer` | Record a No on a job or group question. |
| POST | `/plan/:planId/edit` | Edit a stored plan. |
| POST | `/rate-conversation`, `/rate-message` | Feedback. |
| POST | `/get-path-state` | Turn a website URL into page context for the agents. |
| POST | `/add-workflow-to-session` | Attach a job to a session. |
| GET | `/get-user-workflows` | The caller's jobs. |
| GET | `/workflow-watch/:submissionId/status` | State of one watched job. |
| GET | `/session/:sessionId/workflow-watches` | A session's watched jobs. |

`POST /copilot-agent` accepts text plus up to three attachments in total
(images, PDFs and text files, 10 MB per document). At most one turn runs per
session; a second gets `409 TURN_IN_FLIGHT`.

### Models: `/copilot-api/db`

| Method | Path | Purpose |
|---|---|---|
| POST | `/get-model-list` | The models this deployment lists. |

### Health: `/copilot-api/health`

| Path | Checks |
|---|---|
| `/live` | The process answers. |
| `/ready` | MongoDB is reachable. |
| `/startup`, `/status` | Start-up state and a fuller report. |
| `/mongodb` | MongoDB only. |
| `/orchestrator` | The orchestrator and its agents. |

## Plan and Execute mode

Each session is in Plan mode (the default) or Execute mode. In Plan mode an
agent that wants to submit a job or create a group is stopped, and the user
gets a Yes / No question card instead. A Yes replays exactly the actions shown
on the card. The gateway accepts a replay only when it matches a card stored
in that session, and each question can be answered once. The mode is stored on
the session and read from MongoDB on every turn.

## Stopping and limits

- **Stop** sets a flag in Redis that the running turn checks every second. The
  part of the answer already written is kept.
- **Closing the page** does not stop a turn. It finishes and is saved.
- **Busy system:** when every place is taken, a turn waits (the stream opens
  with a `queued` event) for up to `admission.wait_ms`.

## Job monitoring

When a turn submits GoWe jobs, the gateway records a watch for each one. A
poller checks GoWe every minute, writes a "job finished" message into the
session and pushes it to the browser if a stream is open. Watches drop the
user's token as soon as the job ends.

## Tests

```bash
npm test
```

Jest, no network or database needed.

## Layout

| Path | Contents |
|---|---|
| `bin/launch-copilot` | Entry point: config checks, MongoDB, start-up maintenance, listen. |
| `index.js` | Express app, allowed sites, route mounting. |
| `routes/` | Chat, model list and health routes. |
| `middleware/` | Token check and session ownership. |
| `services/` | The chat runner, orchestrator client, job monitor and helpers; see `services/README.md`. |
| `tests/` | Jest tests. |
