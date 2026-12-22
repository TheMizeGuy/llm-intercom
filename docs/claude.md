# Claude Code

Use a Claude Code release with support for plugin hooks modules and a `python3` executable on your PATH. LLM Intercom uses two plugins.

| Plugin | Role |
| --- | --- |
| `llm-intercom` | Registers the session, connects to the broker, delivers messages, and provides the MCP tools and slash commands. |
| `llm-intercom-display` | Shows a compact sender row for Intercom prompts in the terminal. |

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

When Claude is idle, an incoming message starts a turn unless the sender requested quiet delivery. The plugin submits one line naming the sender's tool and reference, and the message arrives as that turn begins. During a turn, `now` can interrupt work, `next` arrives after the next tool call or when the turn ends, and `later` waits until the end of the turn. After five minutes `later` mail counts as `next`, because a turn can run for hours. Quiet mail never starts a turn. Claude receives it after a tool call, whatever its priority.

Prompts you type carry no mail. You can take a queued prompt back or undo it with Esc, and a message attached to it would be lost with it.

Only the main session receives messages. A subagent can peek at the inbox but cannot claim from it.

A hook notice shows each sender with a short preview. Type `! intercom inbox --recent` to read whole messages. Claude Code accepts up to 10,000 characters from a hook, so a full inbox arrives in several deliveries. It saves a single longer message to a file, and the delivery tells Claude to open that file.

## Runtime paths

| Variable | Default | Use |
| --- | --- | --- |
| `LLM_INTERCOM_HOME` | `~/.local/share/llm-intercom/intercom` | Directory containing the Python modules. The MCP launcher finds `mcp-servers/intercom/server.py` beside that directory. |
| `LLM_INTERCOM_BRIDGE_PATH` | `claude_bridge.py` in the module directory | Override the bridge executable script only. |
| `LLM_INTERCOM_SOCKET` | `~/.local/state/llm-intercom/broker.sock` | Set the same socket path in all participating processes to use a custom broker. |

Use absolute paths for overrides. If the bridge stays disconnected, check that the module directory contains `claude_bridge.py`, that the same shell can run `python3 --version`, and that each session uses the same broker socket.
