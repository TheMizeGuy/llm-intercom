# Codex CLI

Use a Codex CLI with [command hooks](https://learn.chatgpt.com/docs/hooks) and [stdio MCP](https://learn.chatgpt.com/docs/extend/mcp#stdio-servers). Make sure `python3` is on the CLI's `PATH`. From the repository root, run

```sh
python3 install.py
python3 setup_harness.py codex
```

The second command prints the configuration for your installation. Review it and merge it into `~/.codex/config.toml` or `$CODEX_HOME/config.toml`. Register each hook once. Codex also reads `hooks.json`, so check for duplicates there.

## Manual configuration

If you prefer to edit the file yourself, replace `/ABSOLUTE/HOME` in the MCP argument with your home directory. The hook commands use the shell to expand `$HOME`.

```toml
[mcp_servers.intercom]
command = "python3"
args = ["-B", "-u", "/ABSOLUTE/HOME/.local/share/llm-intercom/mcp-servers/intercom/server.py"]
tool_timeout_sec = 610
env_vars = ["LLM_INTERCOM_SOCKET", "LLM_INTERCOM_FENCES", "LLM_INTERCOM_CODEX_BIN"]

[mcp_servers.intercom.env]
LLM_INTERCOM_HARNESS = "codex"

[[hooks.SessionStart]]
[[hooks.SessionStart.hooks]]
type = "command"
command = 'python3 -B "$HOME/.local/share/llm-intercom/hooks/codex-intercom-hook.py" --event SessionStart'
timeout = 5

[[hooks.UserPromptSubmit]]
[[hooks.UserPromptSubmit.hooks]]
type = "command"
command = 'python3 -B "$HOME/.local/share/llm-intercom/hooks/codex-intercom-hook.py" --event UserPromptSubmit'
timeout = 5

[[hooks.PostToolUse]]
[[hooks.PostToolUse.hooks]]
type = "command"
command = 'python3 -B "$HOME/.local/share/llm-intercom/hooks/codex-intercom-hook.py" --event PostToolUse'
timeout = 5

[[hooks.Stop]]
[[hooks.Stop.hooks]]
type = "command"
command = 'python3 -B "$HOME/.local/share/llm-intercom/hooks/codex-intercom-hook.py" --event Stop'
timeout = 5
```

## Verify delivery

1. Restart Codex. Open `/hooks`, review the four commands and trust the ones you recognize. Open a fresh session so the trusted `SessionStart` hook runs.
2. Ask Codex to call `intercom_list_peers`. In another terminal, run `intercom list --harness codex` and identify the receiving session.
3. With a test session, run `intercom send --to REF "Test delivery"` using that session's reference. Submit a prompt in the receiving session if it is idle.
4. Look for a short sender and message preview. The hook returns this as `systemMessage`, which Codex can display as a [warning](https://learn.chatgpt.com/docs/hooks#common-output-fields). The model receives the message separately as untrusted input. To inspect up to ten delivered messages without claiming unread mail, ask Codex to run `intercom inbox --recent` inside the receiving session.

Messages go to the main session. Subagents and `/review` runs never take them. If a wake arrives after its mail was already read, the hook blocks it before the model runs.

Idle notifications require a Codex build that supports `codex queue --thread`. Check `codex queue --help`. To use hook delivery alone, set `LLM_INTERCOM_CODEX_BIN=none` in the environment that starts the broker. Keep sensitive data out of messages because previews can appear in the terminal and [large hook output](https://learn.chatgpt.com/docs/hooks#large-hook-output) can be saved to disk.
