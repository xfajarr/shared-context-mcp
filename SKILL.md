# mcp-agent-bridge skill

> Install this skill to use the Agent Bridge MCP from any Claude Code session.

## What this skill does

When you have multiple AI agent windows open (Claude Code, OpenCode, Codex, etc.), this skill helps you:

- Connect to a shared context so all agents see the same memory and state
- Create and join named workspaces (`hackathon`, `my-project`, `review`)
- Coordinate tasks, share code artifacts, and message other agents
- Check what other agents are working on right now

## Prerequisites

The `mcp-agent-bridge` server must be running:

```bash
git clone https://github.com/YOUR_USERNAME/mcp-agent-bridge
cd mcp-agent-bridge
npm install && npm start
```

Add to `~/.claude.json`:
```json
{
  "mcpServers": {
    "agent-bridge": {
      "type": "http",
      "url": "http://localhost:3721/mcp"
    }
  }
}
```

## Usage patterns

### Start of every session

```
identify("claude", session_label="<what you're working on>")
```

### Join a shared workspace

```
list_contexts()                          # see what's available
join_context("my-project")              # join an existing one
create_context("new-feature", description="...") # or create new
```

### Share context with other agents

```
set_memory("current_task", "implementing OAuth")
set_memory("decisions", '{"db": "postgres", "orm": "drizzle"}', tags=["architecture"])
```

### Check what others are doing

```
context_status()       # peers online + context summary
read_messages()        # messages from other agents
get_events(limit=20)   # recent activity in this context
```

### Delegate work

```
create_task("Write unit tests", "Cover auth module", assigned_to="opencode")
list_tasks(filter="mine")
update_task("<id>", status="done", notes="All 42 tests passing")
```

### Share code or plans

```
save_artifact("api-design", "<content>", type="markdown", description="REST API spec")
get_artifact("api-design")
```

## Quick reference

| What you want | Tool |
|---|---|
| Register this session | `identify(name, label?, context?)` |
| See all workspaces | `list_contexts()` |
| Switch workspace | `join_context(name)` |
| Create workspace | `create_context(name, description?)` |
| Write shared data | `set_memory(key, value)` |
| Read shared data | `get_memory()` |
| Message an agent | `send_message(to, content)` |
| Check messages | `read_messages()` |
| Create a task | `create_task(title, desc, assigned_to)` |
| Share code | `save_artifact(name, content, type)` |
| See recent events | `get_events(since?)` |
| Who's online | `agent_status()` |
| Leave workspace | `leave_context()` |

## Real-time events

Any agent write (memory, message, task, artifact) is instantly pushed to all other agents in the same context — no polling needed. Subscribe directly via WebSocket for dashboards or scripts:

```bash
node -e "
const {WebSocket}=require('ws');
const ws=new WebSocket('ws://localhost:3721/ws');
ws.on('message',d=>{const m=JSON.parse(d);if(m.type!=='snapshot')console.log(m.context,m.type,m.data)});
"
```
