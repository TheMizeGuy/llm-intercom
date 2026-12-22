# Antigravity

Install the LLM Intercom runtime first. From the repository root, run
`python3 setup_harness.py agy` and follow the printed plugin installation
command. Start a fresh Antigravity conversation and check `/mcp` for Intercom.
The plugin includes its own [MCP server definition](https://antigravity.google/docs/cli/mcp/),
so you can leave your global MCP settings alone.

The hooks run `python3` from your PATH. They look for the runtime in
`~/.local/share/llm-intercom/intercom` and the broker at
`~/.local/state/llm-intercom/broker.sock`. For a custom install, set
`LLM_INTERCOM_HOME` to the directory containing `cli.py` and
`LLM_INTERCOM_SOCKET` to the broker socket before starting Antigravity.
The MCP server lives at `../mcp-servers/intercom/server.py` relative to that
runtime directory.

## Delivery

The root conversation registers at startup. Messages arrive before model
invocations and at the end of a turn. An optional idle relay starts when
Antigravity supplies the local language server environment to the hooks.
Run `intercom relay status` in the conversation's shell to check. If needed,
run `intercom relay start` there and use `intercom relay stop` to disable it.
The wake command carries a notification. The hook reads the message locally.

Without the relay, nothing can wake an idle conversation. `intercom ask` then
refuses at once instead of waiting for a reply that cannot come. An ordinary
message waits for the next turn, and the sender is told so. One-shot
`agy --print` runs do not appear in the peer list.

A wake or end-of-turn check leaves quiet mail for a regular invocation. If
two consecutive conversation responses exceed 8 MiB, the relay backs off
and falls back to hook delivery. A later invocation can start a new relay.

## Compact preview

Run `intercom inbox --recent --brief` from inside the receiving conversation
to inspect the latest delivery from the past minute. For a one-line preview,
merge this [status line](https://antigravity.google/docs/cli/statusline/) setting into your Antigravity CLI settings if you have no custom command.

```json
{
  "statusLine": {
    "type": "command",
    "command": "python3 -B \"$HOME/.local/share/llm-intercom/plugins/agy/scripts/statusline.py\"",
    "stack_with_default": true
  }
}
```

The helper reads the session ID from the status line input or the environment
and prints up to 120 characters. It stays silent when no recent delivery is
available or when access is unavailable. It does not claim mail or start the
broker. A preview may display message text on screen, so enable it only where
that is appropriate.

## Verify

Run `agy plugin validate --strict --json ./plugins/agy` in an environment
with Antigravity CLI. To check the hooks using a temporary broker without
the host, run the following from the repository root.

```sh
python3 -B plugins/agy/tests/test_agy_hooks.py StaticPluginTests LiveBrokerHookTests FailOpenTests
```
