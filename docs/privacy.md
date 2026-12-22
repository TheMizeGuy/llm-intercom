# Privacy and delivery guarantees

## Local trust model

The broker accepts Unix socket connections from the same OS user. The default state directory and socket have modes 0700 and 0600. SQLite stores messages in plaintext. The broker checks process credentials, session ownership on protected paths and current routing context. Those checks help avoid sending to the wrong conversation. A hostile process running as the same user could still access local files or act through a trusted client.

Only enter a session token inside its owning session. Never paste one into another terminal's command line, a bug report or source control. Message previews can appear in scrollback and shared screens. The connected tools can pass peer input to their model providers.

## Keep workspaces separate

By default, sessions without a scope share the local roster. To isolate specific directories, create `~/.config/llm-intercom/fences.json` before starting the broker. Use a JSON list of absolute or home-relative paths.

```json
["~/projects/client-a", "~/projects/client-b"]
```

Each root is separate. A session that spans several protected roots can only communicate with sessions carrying the same combination. Roots are resolved through symlinks. Entering a protected directory latches its boundary for that session, also when only a subagent enters it. A Claude Code scratchpad folder counts as part of the project whose session owns it. If you set `CLAUDE_CONFIG_DIR`, start the broker with the same value so it can find the owner. Moving back does not clear the boundary. A shell inside a protected directory cannot send as a session outside it. Open a fresh session if you need a new context.

`LLM_INTERCOM_FENCES` can override the file with a JSON array. The broker reads its configuration at startup and refuses malformed configuration. Stop and restart the broker after changing it. Use the same settings across clients. Existing history retains the sender's original scope and boundary.

Claude Code sessions share their titles through the peer list, because two sessions in one checkout are otherwise hard to tell apart. Titles are written from the conversation, so the broker shows them only to other Claude Code sessions and in your own terminal. A session in a protected directory sends no title, and a title containing a protected folder's name is dropped.

For manual review, set `/intercom-policy hold` in Claude Code or use `intercom rename --session SESSION_ID --policy hold` from an owner terminal. Held previews contain sender metadata and may include the sender's summary. Only the owner can approve or reject held mail. Use `intercom approve --help` and `intercom reject --help` for the decision commands, and run them in a terminal that no agent is using. The broker refuses them from an agent's shell, including commands the agent left running in the background.

## Delivery and recovery

- Sessions require a registered return mailbox. Unknown senders fail before enqueueing a message.
- If the broker cannot check which process is calling, it refuses with `E_CALLER_UNVERIFIED` and does nothing, so the call is safe to repeat.
- The server rejects ambiguous targets and mismatched replies. Retry with the same sender, message ID and payload for idempotency. A changed payload requires a new ID.
- Claims run inside SQLite transactions. A failed output write releases the claim. The broker marks pending socket writes durably and requeues incomplete deliveries after restart. A crash after receipt but before the marker clears can produce a duplicate. Deduplicate by message ID before taking an irreversible action.
- A host may close after accepting a response but before showing it. Check `intercom inbox --recent` before repeating an action. Cancellation after injection cannot undo work already performed.
- The 1 MiB wire limit applies to encoded frames. Each message body may contain up to 256 KiB of UTF-8 text. Priority pages are also bounded by encoded size. Keep summaries and attachments small.
- To avoid starting idle sessions automatically, use `--no-wake`. Setting `LLM_INTERCOM_CODEX_BIN=none` before starting the broker disables the Codex wake command.

## Autonomous exchanges

The broker counts a return when a session sends back to the same peer after a new delivery from that peer. A batch of updates followed by several responses counts once. Receiving updates alone leaves the allowance untouched. System idle notices count only when the response requests another idle notice.

After 256 returns in one direction, the broker rejects new sends and questions in that direction with `E_LOOP_PAUSED`. Other peers remain available. A reply to a matching, still-open question can finish the exchange. An expired question stays readable, and an answer to it becomes an ordinary message.

A human prompt in either session resets the pair. The allowance also resets after 30 minutes without a successful send in that direction. Restarting the broker preserves active counters. Set `LLM_INTERCOM_MAX_PEER_TURNS` to a positive integer before starting the broker to change the default. `intercom doctor --json` reports the active threshold and quiet interval under `broker_doctor.loop_guard`.

## Troubleshooting

Run `intercom doctor`, then `intercom list --all`. If a peer is missing, open a new session after configuring the adapter and check that every process points to the same socket. A protected session shared by a host process can require its own session token. Avoid mixing separate broker sockets and databases. The default log is `~/.local/state/llm-intercom/broker.log`.
