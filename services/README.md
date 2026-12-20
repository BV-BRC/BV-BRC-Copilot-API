# Gateway services

Chat turns run in-request (`chatRunner.js`) and go to the Python orchestrator
(`orchestratorClient.js`); the gateway no longer runs an agent loop or calls
MCP servers itself. Rewritten on 2026-10-27 when the legacy chat, RAG and MCP
modules were removed (`current_plans/dead_code_cleanup.md` in the workspace).

| File | Purpose |
|---|---|
| `chatRunner.js` | In-request SSE runner for the chat routes; cancel flags, chat-slot queue, `active_job_id` |
| `orchestratorClient.js` | Calls the orchestrator, maps its events to SSE, persists the turn's messages |
| `storedMessage.js` | What an assistant message may carry into MongoDB (1 MB cap) |
| `planSteps.js` | Plan step updates stored on the plan message |
| `replayActions.js` | Checks Yes / Other answers against the stored job / group question card |
| `sessionTurnLock.js` | One turn at a time per session |
| `sessionStreamRegistry.js` | In-memory session → open SSE streams, for out-of-band pushes |
| `workflowMonitorService.js` | Bull poller for submitted GoWe jobs; completion messages |
| `startupMaintenance.js` | Indexes, stale busy flags, watch-token cleanup (startup + every 5 min) |
| `pathStateService.js` | Browser URL → page context for the agents |
| `memory/conversationContextService.js` | Recent messages and history sent with each turn |
| `chatService.js`, `llmServices.js` | Direct model calls the gateway makes itself (session titles) |
| `database.js`, `dbUtils.js` | MongoDB connection pool and queries |
| `internalKey.js` | Shared secret for the orchestrator |
| `queueRedisConfig.js` | Redis settings for the Bull queues |
| `sseUtils.js`, `fileUtils.js`, `logger.js` | Helpers |
