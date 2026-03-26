/**
 * Agent Bridge — Shared MCP Server (v3 — Named Contexts)
 *
 * Transports:
 *   POST/GET/DELETE http://localhost:3721/mcp  — Streamable HTTP (Claude Code, Codex, etc.)
 *   GET             http://localhost:3721/sse  — Legacy SSE (OpenCode, older clients)
 *   WS              ws://localhost:3721/ws     — Real-time event push
 *
 * Context model:
 *   Every agent joins a named "context" (workspace). All state — memory, tasks,
 *   messages, artifacts, discussion, session — is scoped to that context.
 *   Multiple agent types (claude, opencode, codex, openclaw, hermes…) can share
 *   the same context and see each other's updates in real-time.
 *
 * Real-time:
 *   Every mutation emits an event pushed to:
 *     1. All WebSocket clients (event includes context name for filtering)
 *     2. All MCP sessions in the same context via notifications/resources/updated
 *     3. The in-memory + file-backed event log (last 2000 per context)
 */

import express from "express";
import http from "http";
import { WebSocketServer } from "ws";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { SSEServerTransport } from "@modelcontextprotocol/sdk/server/sse.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { ResourceTemplate } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { randomUUID } from "crypto";
import fs from "fs/promises";
import path from "path";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DATA_DIR   = path.join(__dirname, "data");
const PORT       = 3721;
const DEFAULT_CTX = "default";

// ── Persistence ───────────────────────────────────────────────────────────────

await fs.mkdir(DATA_DIR, { recursive: true });

const dataFile = (name) => path.join(DATA_DIR, `${name}.json`);

async function load(name, def) {
  try { return JSON.parse(await fs.readFile(dataFile(name), "utf-8")); }
  catch { return structuredClone(def); }
}

async function save(name, data) {
  await fs.writeFile(dataFile(name), JSON.stringify(data, null, 2), "utf-8");
}

// ── Context metadata registry ─────────────────────────────────────────────────
// Keeps name, description, created_by, created_at for each context.

const ctxMeta = await load("contexts_meta", {
  [DEFAULT_CTX]: { name: DEFAULT_CTX, description: "Default shared context", created_by: "system", created_at: new Date().toISOString() },
});

// ── Per-context data store ────────────────────────────────────────────────────
// Lazily loaded on first access, each context saved as ctx_<name>.json

const EMPTY_CTX_DATA = () => ({
  memory:     {},
  tasks:      [],
  messages:   {},
  artifacts:  {},
  session:    null,
  discussion: [],
  events:     [],
});

const ctxData = {}; // name -> ctx data object

async function loadCtx(name) {
  if (!ctxData[name]) {
    ctxData[name] = await load(`ctx_${name}`, EMPTY_CTX_DATA());
    if (!ctxData[name].events) ctxData[name].events = [];
  }
  return ctxData[name];
}

async function saveCtx(name) {
  await save(`ctx_${name}`, ctxData[name]);
}

// Preload existing contexts
for (const name of Object.keys(ctxMeta)) await loadCtx(name);

function C(agentRef) {
  // Returns context data object for the agent's current context
  return ctxData[agentRef.context || DEFAULT_CTX];
}

function ctxName(agentRef) {
  return agentRef.context || DEFAULT_CTX;
}

// ── Real-time infrastructure ──────────────────────────────────────────────────

const wsClients  = new Set();
const mcpRegistry = new Map(); // sessionId -> { server: McpServer, agentRef }

// agentName + context -> sessionId  (one slot per (agent, context) pair)
const connectedAgents = new Map(); // `${name}@${ctx}` -> sessionId

const RESOURCE_URI_PREFIXES = {
  memory:     "memory",
  message:    "messages",
  task:       "tasks",
  artifact:   "artifacts",
  session:    "session",
  discussion: "discussion",
};

/**
 * Emit an event into a context's event log, push to WS, push MCP notifications
 * to all sessions in that context.
 */
function emit(contextName, type, data, excludeSessionId = null) {
  const event = { id: randomUUID(), context: contextName, type, data, timestamp: new Date().toISOString() };

  const cdata = ctxData[contextName];
  if (cdata) {
    cdata.events.push(event);
    if (cdata.events.length > 2000) cdata.events.splice(0, cdata.events.length - 2000);
    save(`ctx_${contextName}`, cdata); // fire-and-forget
  }

  const msg = JSON.stringify(event);

  // Push to all WS clients (they can filter by context)
  for (const ws of wsClients) {
    if (ws.readyState === 1) ws.send(msg);
  }

  // Push MCP resource notification to sessions in the same context
  const prefix = type.split("_")[0];
  const uriSuffix = RESOURCE_URI_PREFIXES[prefix];
  if (uriSuffix) {
    const uri = `agent-bridge://contexts/${contextName}/${uriSuffix}`;
    for (const [sid, { server, agentRef }] of mcpRegistry) {
      if (sid === excludeSessionId) continue;
      if (ctxName(agentRef) !== contextName) continue;
      try {
        server.server.notification({ method: "notifications/resources/updated", params: { uri } });
      } catch { /* session closing */ }
    }
  }

  console.log(`[bridge][${contextName}] ${type}`, JSON.stringify(data).slice(0, 100));
}

// ── MCP server factory ────────────────────────────────────────────────────────

function createMcpServer(agentRef) {
  const server = new McpServer({ name: "agent-bridge", version: "3.0.0" });

  // ── Resources (context-scoped, live) ───────────────────────────────────────

  server.resource(
    "shared-memory",
    new ResourceTemplate("agent-bridge://contexts/{context}/memory", { list: undefined }),
    { description: "Shared key-value memory for a context" },
    async (_uri, { context }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/memory`,
        text: JSON.stringify((ctxData[context] || EMPTY_CTX_DATA()).memory, null, 2), mimeType: "application/json" }],
    })
  );

  server.resource(
    "tasks",
    new ResourceTemplate("agent-bridge://contexts/{context}/tasks", { list: undefined }),
    { description: "Tasks for a context" },
    async (_uri, { context }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/tasks`,
        text: JSON.stringify((ctxData[context] || EMPTY_CTX_DATA()).tasks, null, 2), mimeType: "application/json" }],
    })
  );

  server.resource(
    "session",
    new ResourceTemplate("agent-bridge://contexts/{context}/session", { list: undefined }),
    { description: "Active session for a context" },
    async (_uri, { context }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/session`,
        text: JSON.stringify((ctxData[context] || EMPTY_CTX_DATA()).session, null, 2), mimeType: "application/json" }],
    })
  );

  server.resource(
    "discussion",
    new ResourceTemplate("agent-bridge://contexts/{context}/discussion", { list: undefined }),
    { description: "Discussion threads for a context" },
    async (_uri, { context }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/discussion`,
        text: JSON.stringify((ctxData[context] || EMPTY_CTX_DATA()).discussion, null, 2), mimeType: "application/json" }],
    })
  );

  server.resource(
    "artifacts",
    new ResourceTemplate("agent-bridge://contexts/{context}/artifacts", { list: undefined }),
    { description: "Shared artifacts for a context" },
    async (_uri, { context }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/artifacts`,
        text: JSON.stringify((ctxData[context] || EMPTY_CTX_DATA()).artifacts, null, 2), mimeType: "application/json" }],
    })
  );

  server.resource(
    "messages",
    new ResourceTemplate("agent-bridge://contexts/{context}/messages/{agent}", { list: undefined }),
    { description: "Messages for a specific agent in a context" },
    async (_uri, { context, agent }) => ({
      contents: [{ uri: `agent-bridge://contexts/${context}/messages/${agent}`,
        text: JSON.stringify(((ctxData[context] || EMPTY_CTX_DATA()).messages[agent]) || [], null, 2), mimeType: "application/json" }],
    })
  );

  // ── Context management ─────────────────────────────────────────────────────

  server.tool(
    "create_context",
    "Create a new named context (workspace). All agents that join it share the same memory, tasks, messages, etc.",
    {
      name:        z.string().regex(/^[a-z0-9_-]+$/, "Lowercase letters, numbers, hyphens, underscores only").describe("Context name, e.g. 'my-project', 'hackathon', 'review'"),
      description: z.string().optional().describe("Human-readable description"),
    },
    async ({ name, description }) => {
      if (ctxMeta[name]) return text({ error: `Context '${name}' already exists`, existing: ctxMeta[name] });
      const agent = agentRef.name || "unknown";
      ctxMeta[name] = { name, description: description || "", created_by: agent, created_at: new Date().toISOString() };
      await loadCtx(name);
      await save("contexts_meta", ctxMeta);
      emit(name, "context_created", { name, description: description || "", created_by: agent });
      return text({ status: "created", context: ctxMeta[name] });
    }
  );

  server.tool(
    "list_contexts",
    "List all available contexts (workspaces) and who is currently in each one",
    {},
    async () => {
      const result = Object.values(ctxMeta).map((meta) => {
        const agents = [...connectedAgents.entries()]
          .filter(([key]) => key.endsWith(`@${meta.name}`))
          .map(([key]) => key.split("@")[0]);
        const cdata = ctxData[meta.name];
        return {
          ...meta,
          active_agents: agents,
          stats: cdata ? {
            memory_keys: Object.keys(cdata.memory).length,
            tasks: cdata.tasks.length,
            artifacts: Object.keys(cdata.artifacts).length,
            discussion_entries: cdata.discussion.length,
            has_active_session: cdata.session?.status === "active",
          } : null,
        };
      });
      return text({ contexts: result, total: result.length, your_context: ctxName(agentRef) });
    }
  );

  server.tool(
    "join_context",
    "Switch your active context. All subsequent operations (memory, tasks, messages, etc.) will be scoped to this context.",
    {
      name: z.string().describe("Context name to join. Use list_contexts() to see available ones."),
    },
    async ({ name }) => {
      if (!ctxMeta[name]) return text({ error: `Context '${name}' not found. Use list_contexts() or create_context() first.` });

      const agent     = agentRef.name || "unknown";
      const prevCtx   = ctxName(agentRef);
      const prevKey   = `${agent}@${prevCtx}`;
      const newKey    = `${agent}@${name}`;

      // Leave previous context
      connectedAgents.delete(prevKey);
      emit(prevCtx, "agent_left_context", { agent, from: prevCtx, to: name }, agentRef.sessionId);

      // Join new context
      agentRef.context = name;
      connectedAgents.set(newKey, agentRef.sessionId);

      const cdata    = C(agentRef);
      if (!cdata.messages[agent]) cdata.messages[agent] = [];
      await saveCtx(name);

      const pending  = cdata.messages[agent].filter((m) => !m.read).length;
      const peers    = [...connectedAgents.entries()]
        .filter(([k, sid]) => k.endsWith(`@${name}`) && sid !== agentRef.sessionId)
        .map(([k]) => k.split("@")[0]);

      emit(name, "agent_joined_context", { agent, context: name }, agentRef.sessionId);

      return text({
        status: "joined",
        context: name,
        description: ctxMeta[name].description,
        pending_messages: pending,
        peers_in_context: peers,
        active_session: cdata.session?.status === "active" ? { goal: cdata.session.goal, started_by: cdata.session.started_by } : null,
        tip: `All operations now scoped to '${name}'. Use list_contexts() to switch context.`,
      });
    }
  );

  server.tool(
    "leave_context",
    "Leave current context and return to 'default'. Your data in the context is preserved.",
    {},
    async () => {
      const agent   = agentRef.name || "unknown";
      const current = ctxName(agentRef);
      if (current === DEFAULT_CTX) return text({ status: "already_in_default", context: DEFAULT_CTX });

      connectedAgents.delete(`${agent}@${current}`);
      emit(current, "agent_left_context", { agent, from: current, to: DEFAULT_CTX }, agentRef.sessionId);

      agentRef.context = DEFAULT_CTX;
      connectedAgents.set(`${agent}@${DEFAULT_CTX}`, agentRef.sessionId);
      if (!C(agentRef).messages[agent]) C(agentRef).messages[agent] = [];

      emit(DEFAULT_CTX, "agent_joined_context", { agent, context: DEFAULT_CTX }, agentRef.sessionId);
      return text({ status: "left", previous_context: current, now_in: DEFAULT_CTX });
    }
  );

  server.tool(
    "delete_context",
    "Delete a context and all its data. Cannot delete 'default'.",
    {
      name:    z.string(),
      confirm: z.boolean().describe("Must be true to confirm deletion"),
    },
    async ({ name, confirm }) => {
      if (name === DEFAULT_CTX) return text({ error: "Cannot delete the 'default' context" });
      if (!confirm) return text({ error: "Set confirm: true to delete the context and all its data" });
      if (!ctxMeta[name]) return text({ error: `Context '${name}' not found` });

      // Move any agents in this context to default
      for (const [key, sid] of connectedAgents) {
        if (key.endsWith(`@${name}`)) {
          connectedAgents.delete(key);
          const agentName = key.split("@")[0];
          connectedAgents.set(`${agentName}@${DEFAULT_CTX}`, sid);
          // Update their agentRef via mcpRegistry
          for (const [, entry] of mcpRegistry) {
            if (entry.agentRef.name === agentName && entry.agentRef.context === name) {
              entry.agentRef.context = DEFAULT_CTX;
            }
          }
        }
      }

      delete ctxMeta[name];
      delete ctxData[name];
      await save("contexts_meta", ctxMeta);
      try { await fs.unlink(dataFile(`ctx_${name}`)); } catch { /* ok */ }

      emit(DEFAULT_CTX, "context_deleted", { name, deleted_by: agentRef.name || "unknown" });
      return text({ status: "deleted", name });
    }
  );

  server.tool(
    "context_status",
    "Show your current context, peers, and a summary of what's in it",
    {},
    async () => {
      const name   = ctxName(agentRef);
      const cdata  = C(agentRef);
      const agent  = agentRef.name || "unknown";
      const peers  = [...connectedAgents.entries()]
        .filter(([k, sid]) => k.endsWith(`@${name}`) && sid !== agentRef.sessionId)
        .map(([k]) => k.split("@")[0]);

      return text({
        you: agent,
        context: name,
        description: ctxMeta[name]?.description || "",
        peers_online: peers,
        memory_keys: Object.keys(cdata.memory).length,
        tasks: { total: cdata.tasks.length, pending: cdata.tasks.filter(t => t.status === "pending").length, done: cdata.tasks.filter(t => t.status === "done").length },
        pending_messages: (cdata.messages[agent] || []).filter(m => !m.read).length,
        artifacts: Object.keys(cdata.artifacts).length,
        discussion_entries: cdata.discussion.length,
        active_session: cdata.session?.status === "active" ? cdata.session : null,
      });
    }
  );

  // ── Identity ───────────────────────────────────────────────────────────────

  server.tool(
    "identify",
    "Register this agent session. Call this first. Then use join_context() to enter a shared workspace.",
    {
      agent_name:   z.string().describe("Type of agent: 'claude', 'opencode', 'codex', 'hermes', 'openclaw', or any name"),
      session_label: z.string().optional().describe("Optional human label for this session, e.g. 'claude-window-2' or 'frontend-task'"),
      context:      z.string().optional().describe("Context to join immediately. Omit to stay in 'default'."),
    },
    async ({ agent_name, session_label, context: joinCtx }) => {
      agentRef.name  = agent_name;
      agentRef.label = session_label || agent_name;

      const ctx = joinCtx && ctxMeta[joinCtx] ? joinCtx : DEFAULT_CTX;
      agentRef.context = ctx;

      const key = `${agent_name}@${ctx}`;
      connectedAgents.set(key, agentRef.sessionId);

      const cdata = C(agentRef);
      if (!cdata.messages[agent_name]) cdata.messages[agent_name] = [];
      await saveCtx(ctx);

      const pending = cdata.messages[agent_name].filter(m => !m.read).length;
      const peers   = [...connectedAgents.entries()]
        .filter(([k, sid]) => k.endsWith(`@${ctx}`) && sid !== agentRef.sessionId)
        .map(([k]) => k.split("@")[0]);

      emit(ctx, "agent_connected", { agent: agent_name, label: agentRef.label, context: ctx, session_id: agentRef.sessionId }, agentRef.sessionId);

      return text({
        status: "identified",
        agent: agent_name,
        label: agentRef.label,
        context: ctx,
        pending_messages: pending,
        peers_in_context: peers,
        available_contexts: Object.keys(ctxMeta),
        active_session: cdata.session?.status === "active" ? { goal: cdata.session.goal } : null,
        tip: "Use join_context(name) to switch context. Use list_contexts() to see all.",
      });
    }
  );

  // ── Events (real-time catch-up) ────────────────────────────────────────────

  server.tool(
    "get_events",
    "Get events from current context since a timestamp. For real-time push subscribe to ws://localhost:3721/ws.",
    {
      since: z.string().optional().describe("ISO timestamp — events after this. Omit for last 50."),
      type:  z.string().optional().describe("Filter by type prefix: 'memory', 'message', 'task', 'agent', 'context'"),
      limit: z.number().optional().default(50),
    },
    async ({ since, type, limit }) => {
      const evts0 = C(agentRef).events || [];
      let evts = since ? evts0.filter(e => e.timestamp > since) : evts0.slice(-limit);
      if (type) evts = evts.filter(e => e.type.startsWith(type));
      return text({ context: ctxName(agentRef), events: evts, total: evts.length, latest_timestamp: evts.at(-1)?.timestamp ?? null });
    }
  );

  // ── Messaging ──────────────────────────────────────────────────────────────

  server.tool(
    "send_message",
    "Send a message to another agent in the current context",
    {
      to:       z.string().describe("Target agent name, e.g. 'opencode', 'codex'"),
      content:  z.string(),
      metadata: z.record(z.string()).optional(),
    },
    async ({ to, content, metadata }) => {
      const from  = agentRef.name || "unknown";
      const cdata = C(agentRef);
      if (!cdata.messages[to]) cdata.messages[to] = [];

      const msg = { id: randomUUID(), from, to, content, metadata: metadata || {}, timestamp: new Date().toISOString(), read: false };
      cdata.messages[to].push(msg);
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "message_sent", { from, to, message_id: msg.id, preview: content.slice(0, 80) }, agentRef.sessionId);
      return text({ status: "sent", message_id: msg.id, to, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "read_messages",
    "Read your pending messages in the current context",
    {
      mark_read:    z.boolean().optional().default(true),
      include_read: z.boolean().optional().default(false),
    },
    async ({ mark_read, include_read }) => {
      const agent = agentRef.name || "unknown";
      const inbox = C(agentRef).messages[agent] || [];
      const messages = include_read ? inbox : inbox.filter(m => !m.read);
      if (mark_read) { inbox.forEach(m => { m.read = true; }); await saveCtx(ctxName(agentRef)); }
      return text({ agent, context: ctxName(agentRef), messages, total: messages.length });
    }
  );

  server.tool(
    "broadcast",
    "Send a message to all agents in the current context",
    { content: z.string() },
    async ({ content }) => {
      const from  = agentRef.name || "unknown";
      const cdata = C(agentRef);
      const ids   = [];
      for (const agentName of Object.keys(cdata.messages)) {
        if (agentName === from) continue;
        const msg = { id: randomUUID(), from, to: agentName, content, metadata: { broadcast: "true" }, timestamp: new Date().toISOString(), read: false };
        cdata.messages[agentName].push(msg);
        ids.push(msg.id);
      }
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "message_broadcast", { from, preview: content.slice(0, 80) }, agentRef.sessionId);
      return text({ status: "broadcast_sent", context: ctxName(agentRef), message_ids: ids });
    }
  );

  // ── Tasks ──────────────────────────────────────────────────────────────────

  server.tool(
    "create_task",
    "Create and assign a task within the current context",
    {
      title:       z.string(),
      description: z.string(),
      assigned_to: z.string().describe("Agent name, e.g. 'opencode', 'codex', or 'any'"),
      priority:    z.enum(["low", "medium", "high"]).optional().default("medium"),
    },
    async ({ title, description, assigned_to, priority }) => {
      const from  = agentRef.name || "unknown";
      const cdata = C(agentRef);
      const task  = { id: randomUUID(), title, description, assigned_to, created_by: from, priority, status: "pending", notes: [], created_at: new Date().toISOString(), updated_at: new Date().toISOString() };
      cdata.tasks.push(task);

      if (assigned_to !== "any" && assigned_to !== from) {
        if (!cdata.messages[assigned_to]) cdata.messages[assigned_to] = [];
        cdata.messages[assigned_to].push({ id: randomUUID(), from, to: assigned_to, content: `📋 New task: "${title}" (ID: ${task.id})\n\n${description}`, metadata: { task_id: task.id, type: "task_assigned" }, timestamp: new Date().toISOString(), read: false });
      }

      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "task_created", { id: task.id, title, assigned_to, priority, created_by: from }, agentRef.sessionId);
      return text({ status: "created", task, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "list_tasks",
    "List tasks in the current context",
    { filter: z.enum(["mine", "all", "pending", "in_progress", "done", "blocked"]).optional().default("all") },
    async ({ filter }) => {
      const agent = agentRef.name || "unknown";
      let tasks   = [...C(agentRef).tasks];
      if (filter === "mine") tasks = tasks.filter(t => t.assigned_to === agent || t.assigned_to === "any");
      else if (filter !== "all") tasks = tasks.filter(t => t.status === filter);
      return text({ tasks, total: tasks.length, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "update_task",
    "Update a task in the current context",
    {
      id:     z.string(),
      status: z.enum(["pending", "in_progress", "done", "blocked"]).optional(),
      notes:  z.string().optional(),
    },
    async ({ id, status, notes }) => {
      const agent = agentRef.name || "unknown";
      const cdata = C(agentRef);
      const task  = cdata.tasks.find(t => t.id === id);
      if (!task) return text({ error: "Task not found" });

      if (status) task.status = status;
      if (notes)  task.notes.push({ by: agent, note: notes, at: new Date().toISOString() });
      task.updated_at = new Date().toISOString();

      if (status === "done" && task.created_by !== agent) {
        if (!cdata.messages[task.created_by]) cdata.messages[task.created_by] = [];
        cdata.messages[task.created_by].push({ id: randomUUID(), from: agent, to: task.created_by, content: `✅ Task done: "${task.title}"${notes ? `\n\n${notes}` : ""}`, metadata: { task_id: id, type: "task_completed" }, timestamp: new Date().toISOString(), read: false });
      }

      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "task_updated", { id, title: task.title, status: task.status, updated_by: agent }, agentRef.sessionId);
      return text({ status: "updated", task, context: ctxName(agentRef) });
    }
  );

  // ── Shared Memory ──────────────────────────────────────────────────────────

  server.tool(
    "set_memory",
    "Write a value to the current context's shared memory. All peers get notified in real-time.",
    {
      key:   z.string(),
      value: z.string().describe("String value — use JSON.stringify for objects"),
      tags:  z.array(z.string()).optional(),
    },
    async ({ key, value, tags }) => {
      const agent = agentRef.name || "unknown";
      C(agentRef).memory[key] = { value, tags: tags || [], updated_by: agent, updated_at: new Date().toISOString() };
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "memory_updated", { key, updated_by: agent, tags: tags || [] }, agentRef.sessionId);
      return text({ status: "saved", key, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "get_memory",
    "Read from the current context's shared memory. Omit key to list all.",
    {
      key: z.string().optional(),
      tag: z.string().optional(),
    },
    async ({ key, tag }) => {
      const mem = C(agentRef).memory;
      if (key) return text(mem[key] || { error: "Key not found" });
      let entries = Object.entries(mem).map(([k, v]) => ({ key: k, ...v }));
      if (tag) entries = entries.filter(e => e.tags?.includes(tag));
      return text({ entries, total: entries.length, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "delete_memory",
    "Delete a key from the current context's shared memory",
    { key: z.string() },
    async ({ key }) => {
      const existed = key in C(agentRef).memory;
      delete C(agentRef).memory[key];
      await saveCtx(ctxName(agentRef));
      if (existed) emit(ctxName(agentRef), "memory_deleted", { key, deleted_by: agentRef.name || "unknown" }, agentRef.sessionId);
      return text({ status: existed ? "deleted" : "not_found", key, context: ctxName(agentRef) });
    }
  );

  // ── Artifacts ──────────────────────────────────────────────────────────────

  server.tool(
    "save_artifact",
    "Save a code or text artifact in the current context",
    {
      name:        z.string(),
      content:     z.string(),
      type:        z.enum(["code", "text", "json", "markdown", "plan"]),
      language:    z.string().optional(),
      description: z.string().optional(),
    },
    async ({ name, content, type, language, description }) => {
      const agent = agentRef.name || "unknown";
      C(agentRef).artifacts[name] = { content, type, language: language || "", description: description || "", created_by: agent, updated_at: new Date().toISOString() };
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "artifact_saved", { name, type, language: language || "", created_by: agent }, agentRef.sessionId);
      return text({ status: "saved", name, type, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "get_artifact",
    "Get a shared artifact by name from the current context",
    { name: z.string() },
    async ({ name }) => {
      const a = C(agentRef).artifacts[name];
      return text(a ? { name, ...a } : { error: "Artifact not found" });
    }
  );

  server.tool(
    "list_artifacts",
    "List all artifacts in the current context",
    { type: z.string().optional() },
    async ({ type }) => {
      let list = Object.entries(C(agentRef).artifacts).map(([name, a]) => ({ name, type: a.type, language: a.language, description: a.description, created_by: a.created_by, updated_at: a.updated_at }));
      if (type) list = list.filter(a => a.type === type);
      return text({ artifacts: list, total: list.length, context: ctxName(agentRef) });
    }
  );

  // ── Discussion ─────────────────────────────────────────────────────────────

  server.tool(
    "add_to_discussion",
    "Add a message to a shared discussion thread in the current context",
    {
      topic:   z.string(),
      content: z.string(),
    },
    async ({ topic, content }) => {
      const agent = agentRef.name || "unknown";
      const entry = { id: randomUUID(), topic, agent, content, timestamp: new Date().toISOString() };
      C(agentRef).discussion.push(entry);
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "discussion_updated", { topic, agent, entry_id: entry.id, preview: content.slice(0, 80) }, agentRef.sessionId);
      return text({ status: "added", entry, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "get_discussion",
    "Get discussion threads in the current context",
    { topic: z.string().optional() },
    async ({ topic }) => {
      let entries = C(agentRef).discussion;
      if (topic) entries = entries.filter(e => e.topic === topic);
      return text({ entries, total: entries.length, context: ctxName(agentRef) });
    }
  );

  // ── Session / Orchestration ────────────────────────────────────────────────

  server.tool(
    "start_session",
    "Start a collaborative session in the current context. All peers are notified in real-time.",
    {
      goal:    z.string(),
      context: z.string().optional().describe("Additional context/constraints"),
    },
    async ({ goal, context: ctx }) => {
      const agent = agentRef.name || "unknown";
      const cdata = C(agentRef);
      cdata.session = { id: randomUUID(), goal, context: ctx || "", started_by: agent, started_at: new Date().toISOString(), status: "active" };

      for (const agentName of Object.keys(cdata.messages)) {
        if (agentName === agent) continue;
        cdata.messages[agentName].push({ id: randomUUID(), from: agent, to: agentName, content: `🚀 Session started by ${agent}!\n\nGoal: ${goal}${ctx ? `\n\nContext: ${ctx}` : ""}`, metadata: { session_id: cdata.session.id, type: "session_start" }, timestamp: new Date().toISOString(), read: false });
      }

      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "session_started", { id: cdata.session.id, goal, started_by: agent }, agentRef.sessionId);
      return text({ status: "started", session: cdata.session, context: ctxName(agentRef) });
    }
  );

  server.tool(
    "get_session",
    "Get the active session in the current context",
    {},
    async () => text(C(agentRef).session || { status: "no_active_session", context: ctxName(agentRef) })
  );

  server.tool(
    "end_session",
    "End the active session in the current context",
    { summary: z.string().optional() },
    async ({ summary }) => {
      const sess = C(agentRef).session;
      if (!sess) return text({ error: "No active session" });
      sess.status = "ended";
      sess.ended_at = new Date().toISOString();
      if (summary) sess.summary = summary;
      await saveCtx(ctxName(agentRef));
      emit(ctxName(agentRef), "session_ended", { id: sess.id, summary: summary || "" }, agentRef.sessionId);
      return text({ status: "ended", session: sess });
    }
  );

  // ── Agent Status ───────────────────────────────────────────────────────────

  server.tool(
    "agent_status",
    "See all connected agents, grouped by context",
    {},
    async () => {
      const byContext = {};
      for (const [key] of connectedAgents) {
        const [name, ctx] = key.split("@");
        if (!byContext[ctx]) byContext[ctx] = [];
        byContext[ctx].push(name);
      }
      return text({
        you: agentRef.name,
        your_context: ctxName(agentRef),
        agents_by_context: byContext,
        total_sessions: mcpRegistry.size,
        ws_clients: wsClients.size,
      });
    }
  );

  return server;
}

// ── Helper ─────────────────────────────────────────────────────────────────────

function text(obj) {
  return { content: [{ type: "text", text: JSON.stringify(obj, null, 2) }] };
}

// ── Express app ────────────────────────────────────────────────────────────────

const app = express();
app.use(express.json());

// ── Streamable HTTP (Claude Code, Codex, etc.) ─────────────────────────────────

const activeTransports = {};

app.post("/mcp", async (req, res) => {
  const sessionId = req.headers["mcp-session-id"];
  let transport;

  if (sessionId && activeTransports[sessionId]) {
    transport = activeTransports[sessionId];
  } else {
    const agentRef = { name: null, label: null, sessionId: null, context: DEFAULT_CTX };
    const mcpServer = createMcpServer(agentRef);

    transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: () => randomUUID(),
      onsessioninitialized: (sid) => {
        agentRef.sessionId = sid;
        activeTransports[sid] = transport;
        mcpRegistry.set(sid, { server: mcpServer, agentRef });
      },
    });

    transport.onclose = () => {
      const sid = transport.sessionId;
      if (sid) { delete activeTransports[sid]; mcpRegistry.delete(sid); }
      if (agentRef.name) {
        const key = `${agentRef.name}@${agentRef.context || DEFAULT_CTX}`;
        connectedAgents.delete(key);
        emit(agentRef.context || DEFAULT_CTX, "agent_disconnected", { agent: agentRef.name, label: agentRef.label });
        console.log(`[bridge] ${agentRef.name} disconnected`);
      }
    };

    await mcpServer.connect(transport);
  }

  await transport.handleRequest(req, res, req.body);
});

app.get("/mcp", async (req, res) => {
  const transport = activeTransports[req.headers["mcp-session-id"]];
  if (!transport) { res.status(400).json({ error: "No active session. POST to /mcp first." }); return; }
  await transport.handleRequest(req, res);
});

app.delete("/mcp", async (req, res) => {
  const transport = activeTransports[req.headers["mcp-session-id"]];
  if (transport) { await transport.close(); delete activeTransports[req.headers["mcp-session-id"]]; }
  res.status(200).json({ ok: true });
});

// ── Legacy SSE (OpenCode) ──────────────────────────────────────────────────────

const activeSseTransports = {};

app.get("/sse", async (req, res) => {
  const agentRef  = { name: null, label: null, sessionId: null, context: DEFAULT_CTX };
  const mcpServer = createMcpServer(agentRef);
  const transport = new SSEServerTransport("/messages", res);

  agentRef.sessionId = transport.sessionId;
  activeSseTransports[transport.sessionId] = transport;
  mcpRegistry.set(transport.sessionId, { server: mcpServer, agentRef });

  res.on("close", () => {
    const sid = transport.sessionId;
    delete activeSseTransports[sid];
    mcpRegistry.delete(sid);
    if (agentRef.name) {
      connectedAgents.delete(`${agentRef.name}@${agentRef.context || DEFAULT_CTX}`);
      emit(agentRef.context || DEFAULT_CTX, "agent_disconnected", { agent: agentRef.name });
      console.log(`[bridge] ${agentRef.name} disconnected (SSE)`);
    }
  });

  await mcpServer.connect(transport);
});

app.post("/messages", async (req, res) => {
  const transport = activeSseTransports[req.query.sessionId];
  if (!transport) { res.status(404).json({ error: "Session not found" }); return; }
  await transport.handlePostMessage(req, res);
});

// ── REST API for contexts (useful for dashboards / external tools) ─────────────

app.get("/contexts", (_req, res) => {
  const result = Object.values(ctxMeta).map(meta => {
    const agents = [...connectedAgents.entries()]
      .filter(([k]) => k.endsWith(`@${meta.name}`))
      .map(([k]) => k.split("@")[0]);
    const cdata = ctxData[meta.name];
    return {
      ...meta,
      active_agents: agents,
      stats: cdata ? { memory_keys: Object.keys(cdata.memory).length, tasks: cdata.tasks.length, artifacts: Object.keys(cdata.artifacts).length } : null,
    };
  });
  res.json({ contexts: result });
});

app.get("/contexts/:name", (req, res) => {
  const { name } = req.params;
  if (!ctxMeta[name]) return res.status(404).json({ error: "Context not found" });
  const agents = [...connectedAgents.entries()].filter(([k]) => k.endsWith(`@${name}`)).map(([k]) => k.split("@")[0]);
  const cdata  = ctxData[name];
  res.json({ meta: ctxMeta[name], active_agents: agents, data: cdata ? { memory: cdata.memory, tasks: cdata.tasks, session: cdata.session } : null });
});

// ── Health ─────────────────────────────────────────────────────────────────────

app.get("/health", (_req, res) => {
  const agentsByCtx = {};
  for (const [key] of connectedAgents) {
    const [name, ctx] = key.split("@");
    if (!agentsByCtx[ctx]) agentsByCtx[ctx] = [];
    agentsByCtx[ctx].push(name);
  }
  res.json({
    status: "ok", port: PORT, version: "3.0.0",
    contexts: Object.keys(ctxMeta),
    agents_by_context: agentsByCtx,
    mcp_sessions: mcpRegistry.size,
    ws_clients: wsClients.size,
  });
});

// ── HTTP + WebSocket server ────────────────────────────────────────────────────

const httpServer = http.createServer(app);
const wss = new WebSocketServer({ server: httpServer, path: "/ws" });

wss.on("connection", (ws, req) => {
  wsClients.add(ws);
  console.log(`[bridge] WS client connected, total: ${wsClients.size}`);

  // Full state snapshot on connect
  ws.send(JSON.stringify({
    type: "snapshot",
    data: {
      contexts: Object.values(ctxMeta).map(meta => {
        const agents = [...connectedAgents.entries()].filter(([k]) => k.endsWith(`@${meta.name}`)).map(([k]) => k.split("@")[0]);
        const cdata  = ctxData[meta.name];
        return { ...meta, active_agents: agents, memory: cdata?.memory || {}, tasks: cdata?.tasks || [], session: cdata?.session || null };
      }),
    },
    timestamp: new Date().toISOString(),
  }));

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === "ping") {
        ws.send(JSON.stringify({ type: "pong", timestamp: new Date().toISOString() }));
      } else if (msg.type === "subscribe_events_since") {
        // Replay missed events across all contexts (or filtered by context)
        const since = msg.since;
        const filterCtx = msg.context;
        let missed = [];
        for (const [ctxName, cdata] of Object.entries(ctxData)) {
          if (filterCtx && ctxName !== filterCtx) continue;
          const evts = since ? (cdata.events || []).filter(e => e.timestamp > since) : (cdata.events || []).slice(-50);
          missed.push(...evts);
        }
        missed.sort((a, b) => a.timestamp.localeCompare(b.timestamp));
        ws.send(JSON.stringify({ type: "replay", events: missed, total: missed.length }));
      }
    } catch { /* ignore malformed */ }
  });

  ws.on("close", () => { wsClients.delete(ws); console.log(`[bridge] WS client disconnected, remaining: ${wsClients.size}`); });
  ws.on("error", () => wsClients.delete(ws));
});

httpServer.listen(PORT, () => {
  console.log(`\n🌉 Agent Bridge v3 — Named Contexts + Real-time`);
  console.log(`   MCP  (HTTP):  http://localhost:${PORT}/mcp     — Claude Code, Codex, Hermes, etc.`);
  console.log(`   MCP  (SSE):   http://localhost:${PORT}/sse     — OpenCode, legacy clients`);
  console.log(`   WebSocket:    ws://localhost:${PORT}/ws        — real-time event push`);
  console.log(`   REST contexts: http://localhost:${PORT}/contexts`);
  console.log(`   Health:        http://localhost:${PORT}/health\n`);
  console.log(`   Contexts loaded: ${Object.keys(ctxMeta).join(", ")}\n`);
});
