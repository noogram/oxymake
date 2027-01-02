# ox serve

Start the MCP server for AI agent integration.

`ox serve --mcp` speaks the [Model Context
Protocol](https://modelcontextprotocol.io/) over stdio: it reads JSON-RPC
requests on stdin and writes responses on stdout, one JSON object per line.
Diagnostics go to stderr, so stdout carries nothing but protocol traffic. The
server runs until its stdin closes.

It exposes the engine's inspection commands as tools, so an agent can plan,
inspect and explain a workflow without being given a shell.

## Usage

```bash
ox serve --mcp                          # Serve the workflow in the current directory
ox serve --mcp --workdir ../analysis    # Resolve the Oxymakefile elsewhere
ox serve --mcp --log-level debug        # More stderr diagnostics
```

`--mcp` is required. Without it the command prints `ox serve requires --mcp
flag. Usage: ox serve --mcp` and exits `1`; no server is started and no
transport other than stdio exists.

## Options

| Flag | Description |
|------|-------------|
| `--mcp` | Start the MCP server over stdio (required) |
| `--workdir <WORKDIR>` | Directory used to resolve `Oxymakefile.toml` and `.oxymake/` (default: the current directory) |
| `--log-level <LOG_LEVEL>` | Log level for the stderr diagnostics (default: `info`) |

## Tools

Eight tools, each mapping to an `ox` command. `tools/list` returns them with a
JSON Schema for their arguments; every schema refuses unknown properties.

| Tool | Command | Arguments |
|------|---------|-----------|
| `ox_status` | [`ox status`](../commands.md#ox-status) | `group_by`: `rule` or `stage` |
| `ox_plan` | [`ox plan`](../commands.md#ox-plan) | `targets` (array), `rule` (exact name or `/regex/`) |
| `ox_dag` | [`ox dag`](../commands.md#ox-dag) | `format`: `json` (default) or `dot` |
| `ox_logs` | [`ox logs`](../commands.md#ox-logs) | `job_id`, `failed` (bool), `tail` (default 50) |
| `ox_history` | [`ox history`](../commands.md#ox-history) | `limit` (default 20) |
| `ox_lint` | [`ox lint`](../commands.md#ox-lint) | `file` (default `Oxymakefile.toml`) |
| `ox_explain` | [`ox explain`](../commands.md#ox-explain) | `target` (required) |
| `ox_clean` | [`ox clean`](../commands.md#ox-clean) | `what`: `cache`, `logs` or `all` (default `all`) |

**`ox_clean` is the one tool that writes.** It removes the files under
`.oxymake/logs/` and the orphan entries of the cache — not valid entries, and
not outputs — and reports how many of each it removed; a `what` outside the
three values is refused. The other seven read: they resolve the workflow, read
`.oxymake/state.db` and read log files, and they create no `.oxymake/` in a
project that never ran. An agent that should not delete anything must be given
a server it cannot call `ox_clean` on — there is no flag that disables it.

No tool starts a run, approves a gate, cancels a job, writes a snapshot or
edits the Oxymakefile. Those stay on the CLI.

## What it does not do

- It does not listen on a socket or a port. There is no HTTP or SSE transport;
  for a browser view use [`ox dashboard`](dashboard.md).
- It does not execute anything. `ox_plan` reads the cache read-only and reports
  what a run would do.
- It does not create a project. Serving a directory with no `Oxymakefile.toml`
  leaves the directory untouched; a tool that needs the workflow answers with
  `{"error": {"code": "OXYMAKEFILE_NOT_FOUND", …}}` in its result content,
  not with a JSON-RPC error.

## Example

```bash
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}' \
  | ox serve --mcp
```

```json
{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"tools":{"list_changed":false}},"protocolVersion":"2024-11-05","serverInfo":{"name":"ox-mcp","version":"0.11.1"}}}
```

The second response lists the eight tools above.

## Exit codes

- `0` -- stdin closed and the server stopped
- `1` -- `--mcp` was omitted, or the server could not start

## See Also

- [Agent-Driven Workflows](../../cookbook/agent-workflows.md) -- using `ox` from an agent
- [ox dashboard](dashboard.md) -- web view of the same state
