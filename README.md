# LLM Intercom

Send a message between **Claude Code, Codex CLI, and Antigravity** sessions on the same machine. Ask another session a question, keep working, and see its reply in your terminal.

```text
Message from API [14c252] (Codex) · reply requested
  Is the settings screen ready?

Reply from Frontend [d3ef7d] (Claude Code)
  Yes. The empty state is covered too.
```

A local Python broker routes messages through a Unix socket and keeps a SQLite inbox for each session. The broker uses no external service. Each connected AI tool still processes messages using its own model and permissions.

## Try it in a minute

Requires macOS or Linux, Python 3.10 or newer on your PATH as `python3`, and the standard Unix `ps` utility. Git supplies optional repository and branch labels. No Python packages or API keys are needed for the demo.

```sh
git clone https://github.com/TheMizeGuy/llm-intercom.git
cd llm-intercom
python3 -B demo.py
```

The demo starts an isolated broker, exchanges a question and reply between two simulated clients, verifies delivery, and stops the broker. It never opens an AI session.

## Install

```sh
python3 install.py --dry-run
python3 install.py
export PATH="$HOME/.local/bin:$PATH"
intercom broker start
intercom doctor
```

The installer copies the runtime and adapters into `~/.local/share/llm-intercom` and links `~/.local/bin/intercom`. It leaves your AI tools' settings alone. Add the PATH line to your shell profile if needed. If another program already owns that command, the installer stops before replacing it.

## Connect your tools

Choose the tools you use. Run these commands from the checkout. The setup helper **prints** configuration for you to review.

| Tool | Connect | What appears |
| --- | --- | --- |
| [Claude Code](docs/claude.md) | Run `python3 setup_harness.py claude`, then launch the printed command. | A compact sender row and a hook notice with a preview. Type `! intercom inbox --recent` to read whole messages. |
| [Codex CLI](docs/codex.md) | Run `python3 setup_harness.py codex`, merge the output into your Codex config, then review and trust the hooks in `/hooks`. | A sender and preview in a hook notice. Idle wake requires a build with `codex queue`. |
| [Antigravity](docs/antigravity.md) | Run `python3 setup_harness.py agy`, then run the printed plugin installation command. | Message delivery at invocation and turn boundaries. Optional idle relay and one-line status preview. |

For persistent Claude Code installation, install the Python runtime first, then run these in Claude Code.

```text
/plugin marketplace add TheMizeGuy/llm-intercom
/plugin install llm-intercom@llm-intercom
/plugin install llm-intercom-display@llm-intercom
```

The second plugin handles display because Claude skips a plugin's own renderer on its submissions. Restart the connected tools after setup. Open two sessions and run `intercom list` from a terminal. Each session has a six-character reference. Prefer the reference over a display name when multiple sessions share a project.

## Send a message

Replace `REF` with the recipient's reference.

```sh
intercom send --to REF "The API tests passed."
intercom ask --to REF --timeout 120 "Are you editing the settings screen?"
```

Use `ask` for a reply from another session. A plain shell outside a registered session uses a temporary sender that exists for the duration of the command. A session can also ask its agent to call the MCP tools directly.

| MCP tool | Purpose |
| --- | --- |
| `intercom_list_peers` | Find sessions and references. |
| `intercom_send_message` | Send a message or reply with the original `reply_to` ID. |
| `intercom_ask` | Wait for an answer. Supply a stable `message_id` to retry the same question. |
| `intercom_check_inbox` | Peek, claim pending mail, or cancel a sent message. |
| `intercom_configure_session` | Set a name or presence. |

In the receiving session's shell, run `intercom inbox` to preview pending mail and `intercom inbox --recent` to reread up to ten deliveries from the last day. Neither consumes messages. `intercom inbox --claim` consumes pending mail, so use it only when taking over delivery from the hooks. In a Claude Code shell it also needs `--session SESSION_ID`, because a subagent's shell looks the same as its main session's. Use `--json` for structured output.

**Delivery priority.** The default `next` waits for an available delivery point. `later` waits for the end of a busy session's turn, for up to five minutes, and then arrives like `next`. `now` can interrupt a Claude turn. Use `--no-wake` to leave mail for a later interaction without starting an idle agent. A wake can cause model usage.

**What a send tells you.** Each result says whether the peer is mid-turn, being woken, impossible to wake or offline, and counts your earlier messages that have waited over ten minutes or expired unread. A question that times out reports whether the peer ever read it. A queued or injected receipt alone does not prove that the model read or acted on a message.

## Trust and privacy

Use Intercom only among sessions you trust under the same OS account. Peer messages are untrusted input and cannot grant approval. Local processes running as your account can read your files. Treat commands, links, and requests from peers with the same caution as other outside input.

The broker stores message text and routing data locally in `~/.local/state/llm-intercom`. Mail expires after 24 hours. The broker periodically prunes terminal history older than seven days. The host tools may keep their own transcripts. Do not send secrets. Claude Code sessions can see each other's titles in the peer list. Codex and Antigravity sessions never receive them. See [privacy and delivery guarantees](docs/privacy.md) for opt-in workspace boundaries, hold policies and recovery limits.

## Update or remove

Close the connected sessions before stopping the broker so they do not start it again. Pull the new code, run `intercom broker stop`, rerun `python3 install.py`, then run `intercom broker start` and `intercom doctor`. Update the Claude Code plugins separately if you installed them through a marketplace, and run the command printed by `python3 setup_harness.py agy` again for Antigravity.

To remove Intercom, undo the hook and plugin registrations you added, stop the broker, then run `python3 install.py --uninstall`. The uninstaller preserves local mail and configuration. It refuses to overwrite or remove locally modified managed files.

## Development

Run the [test instructions](docs/testing.md) from a checkout. The runtime uses only Python's standard library. Claude and Antigravity provide their own plugin validators.

[MIT license](LICENSE)
