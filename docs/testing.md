# Test a checkout

Use Python 3.10 or newer on macOS or Linux. Run each command from the root of the repository. The tests use temporary homes, sockets, SQLite databases and synthetic peers.

```sh
python3 -B demo.py
python3 -B -m unittest discover -s tests
python3 -B -m unittest discover -s intercom
python3 -B -m unittest discover -s mcp-servers/intercom
python3 -B plugins/agy/tests/test_agy_hooks.py StaticPluginTests LiveBrokerHookTests FailOpenTests
```

The demo exercises the real broker with two local clients. The suites exercise concurrent claims, interruption and recovery, message ordering, malformed frames, cancellation, shared MCP processes and isolated installs.

## Optional host checks

Run the following with the corresponding host CLIs installed.

```sh
claude plugin validate --strict .claude-plugin/marketplace.json
claude plugin validate --strict plugins/claude
claude plugin validate --strict plugins/claude-display
claude plugin test plugins/claude
claude plugin test plugins/claude-display
python3 -B plugins/agy/tests/test_agy_hooks.py NativePluginTests
```

For an interactive smoke test, start two throwaway sessions, use `intercom list` to identify each peer and ask one to send a harmless question to the other. Check the recipient's sender label, read the message with `intercom inbox --recent`, then reply. Verify the reply arrives in the originating session. Leave real work and credentials out of the test.

If reporting a problem, include the host version, OS, Python version, the failing operation and the error code. Redact project paths, names, messages, authentication material and session identifiers.
