# Deploys keep agent sessions running

A shared server updates itself on every merge (`taskdesk-update.timer`). Before this change each restart of
`taskdesk.service` waited up to 120 s for every session to finish its tool call, ended it, and started it again with
`--resume`: a busy day with many merges meant many cut-off turns, lost tool calls and a slow restart.

Claude Code already runs in its own unit per task (`td-task-<id>`, started by the run-as wrapper), so it does not have
to die with the service. What dies is the pipe: the Agent SDK in the service owns Claude Code's stdin and stdout.

## Design

- **Relay in the unit.** The wrapper's `start … --relay` runs `deploy/taskdesk-relay.mjs serve` in the unit, as the
  person, with Claude Code as its child. The relay owns the child's stdin and stdout, keeps the stdout lines with their
  byte offsets (up to 64 MB; the service acks what it has, so it is freed early) and listens on
  `/run/taskdesk-relay/<unit>/sock` (the unit's `RuntimeDirectory`, 0700, the socket 0600).
- **Attach process.** The service never opens the socket itself: it runs `taskdesk-as attach <unit> <offset>`, which
  checks the unit and its user and runs `taskdesk-relay.mjs attach` as that person. The attach process is a plain pipe:
  stdout lines go to the SDK, NUL-prefixed frames carry stderr, the exit code and "gone". `server/relaychild.ts` turns it
  into the SDK's `SpawnedProcess`.
- **Detach on SIGTERM.** `drain` no longer waits for tool calls of these sessions. It holds the stream, waits up to 15 s
  for open control requests (in-process MCP calls, hooks) to be answered and then for 300 ms of quiet, stores the turn's
  state, the offset and still open requests in `Task.relay`, and ends only the attach process. Claude Code keeps working;
  a tool call that runs meanwhile finishes.
- **Reattach on start.** `recover()` starts a new `query()` with the same options and a spawner that attaches from the
  offset. Open requests are replayed first, then everything Claude Code wrote meanwhile follows from the relay. The new
  SDK's `initialize` is answered inside `RelayChild` with Claude Code's first answer: Claude Code treats a second
  `initialize` as a reconnect and denies a hook that is still waiting ("The SDK host reconnected before its PreToolUse
  hook answered"), so it must never see one. Hook callback ids are deterministic for the same hooks config, so the new
  SDK answers the old ids.
- **Scheduled runs.** `Task.relay.run.jobId` lets a reattached turn update the original job's result and failure count.

## Codex and Antigravity

Both run one CLI per turn in the task's unit, as the owner. The wrapper's `--relay` takes the modes `codex` and `agy`
too, so their turns outlive a restart the same way; what differs is the protocol on stdio.

- **Codex** (`codex exec --experimental-json`): the prompt on stdin up to its end, then one JSON event per line, no
  requests back. The Codex SDK starts its CLI itself, so `codexas.ts` (its `codexPathOverride`) runs it under the relay
  when `TASKDESK_CODEX_RELAY=1` (`RelayChild` with `proto: 'lines'`; the SDK's end of stdin becomes the relay's eof).
  The service counts the lines it handled. A detach stops handling events, stores that count and sends codexas SIGUSR2,
  which lets go of the attach without ending the unit (SIGTERM, the stop button, still ends it). `codexReattach` attaches
  from offset 0 (no acks for these sessions, so the relay keeps everything up to its 64 MB), skips the counted lines and
  handles the rest like a turn, until the CLI's exit code arrives.
- **Antigravity** (`agy acp`, JSON-RPC 2.0): `RelayChild` with `proto: 'jsonrpc'` keeps the agent's requests (method and
  id) open until the client answers them. A turn can be let go once its `session/prompt` is out: the snapshot keeps the
  session id, the prompt's request id, the next id and the text not in the chat yet. `agyReattach` attaches from the
  offset, replays the agent's open requests and waits for the answer to the same prompt (`Acp.adopt`).
- **Taskdesk's MCP endpoint.** Both reach the taskdesk tools and the task's connectors over HTTP (`/mcp/<task>`), with
  the task's token. The token lives only in memory, so the snapshot keeps it (`Task.relay.token`) and `recover()` puts it
  back (`restoreMcpToken`); the reattach registers the connectors again. agy's stdio bridge tries a call again for up to
  60 s when the connection is refused or the answer is 404/502/503, so a tool call during the restart waits for the new
  service. Codex calls the endpoint itself: a call that falls into the restart fails and the agent sees the error.

## Trade-offs

- **Scope.** Claude Code, Codex and Antigravity sessions on a shared server (they have a unit). Incognito boxes, other
  places and the Mac keep the old drain and resume. Incognito stays out on purpose: the relay would need a socket shared
  between the box and the server and an attach process running as the box's user outside the box, which weakens what the
  box is for; incognito tasks are rare. An agy turn before its prompt is out (start-up, resume) is drained the old way. A crash of the service (no detach) also resumes as before; the
  relay ends a child nobody attached for 30 min and exits 10 min after its child ended.
- **Fallback.** A relay that is gone or no longer has the offset (exit 75), or a snapshot older than 30 min, falls back
  to the old "service restarted" resume. `TASKDESK_RELAY=off` turns the relay off for new sessions.
- **Codex output kept whole.** Without acks the relay holds a Codex turn's whole output; past 64 MB its start is gone
  and the reattach falls back to the resume.
- **Requests answered twice.** An MCP call or hook the old service got but had not answered within 15 s is replayed to
  the new service, so its side effect may run twice. Rare: drain waits for them first.
- **Hooks changed by the deploy.** If a deploy changes the hooks config, the callback ids may no longer match; the call
  is then answered with an error and the agent retries. The session itself goes on.
- **Memory.** About 40 MB of node per working session for the relay, plus what it keeps of stdout until acked.
- **Security.** The relay runs as the person inside the sandboxed unit; the socket is reachable only by the person
  (directory 0700) and the attach goes through the wrapper as that person. Root never follows a path the person owns.
