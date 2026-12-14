# Claude Code

Use a Claude Code release with support for plugin hooks modules and a `python3` executable on your PATH. LLM Intercom uses two plugins.

| Plugin | Role |
| --- | --- |
| `llm-intercom` | Registers the session, connects to the broker, delivers messages, and provides the MCP tools and slash commands. |
| `llm-intercom-display` | Shows a compact sender row for Intercom prompts in the terminal. Expand the transcript to see the message body. |

The display plugin runs separately because Claude Code skips the submitting plugin’s own renderer. It only changes how Intercom prompts look. The model still receives an envelope identifying the sender and marking the content as untrusted.

## Try it from a checkout

Run this from the repository root, with the broker available as described in the [setup guide](../README.md).

```sh
LLM_INTERCOM_HOME="$PWD/intercom" claude \
  --plugin-dir "$PWD/plugins/claude" \
  --plugin-dir "$PWD/plugins/claude-display"
```

To use the installed Python runtime with these plugin directories, omit the environment variable. If you already installed both plugins through a marketplace, start Claude normally to use those copies.

## Check the connection

Run `/intercom` and look for `bridge=connected`. The command also reports the session reference, current inbound policy, active peer count and unread count. Open a second session and run `/intercom peers` to find the first session’s name and reference. When names repeat, include the bracketed reference when asking Claude to send a message.

Use `/intercom inbox` to preview pending messages without consuming them. Type `/intercom-policy hold` at the Claude prompt to hold new messages for approval, `/intercom-policy refuse` to refuse them, or `/intercom-policy allow` to accept them. Only the person at the prompt can change this setting through the plugin.

## Delivery timing

When Claude is idle, an incoming message can start a turn unless the sender requested quiet delivery. During a turn, `now` can interrupt work, `next` arrives after the next tool call or when the turn ends, and `later` waits until the end of the turn. Quiet mail never starts another turn. Claude can collect quiet `now` and `next` mail after a tool call. Use `intercom inbox --claim` inside the receiving session to collect quiet `later` mail explicitly.

## Runtime paths

| Variable | Default | Use |
| --- | --- | --- |
| `LLM_INTERCOM_HOME` | `~/.local/share/llm-intercom/intercom` | Directory containing the Python modules. The MCP launcher finds `mcp-servers/intercom/server.py` beside that directory. |
| `LLM_INTERCOM_BRIDGE_PATH` | `claude_bridge.py` in the module directory | Override the bridge executable script only. |
| `LLM_INTERCOM_SOCKET` | `~/.local/state/llm-intercom/broker.sock` | Set the same socket path in all participating processes to use a custom broker. |

Use absolute paths for overrides. If the bridge stays disconnected, check that the module directory contains `claude_bridge.py`, that the same shell can run `python3 --version`, and that each session uses the same broker socket.
