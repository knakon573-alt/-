import crypto from "node:crypto";
import express from "express";
import { z } from "zod";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";

const app = express();
app.use(express.json({ limit: "2mb" }));

const pendingQueues = new Map();
const inflightCommands = new Map();

function getQueue(channelId) {
  if (!pendingQueues.has(channelId)) {
    pendingQueues.set(channelId, []);
  }
  return pendingQueues.get(channelId);
}

function dispatchToGame(channelId, payload, timeoutMs = 25000) {
  return new Promise((resolve) => {
    const commandId = crypto.randomUUID();
    const entry = { commandId, ...payload, createdAt: Date.now() };

    const timer = setTimeout(() => {
      inflightCommands.delete(commandId);
      resolve({
        ok: false,
        error: "Timed out waiting for game client. Check channelId and executor loop."
      });
    }, timeoutMs);

    inflightCommands.set(commandId, {
      resolve: (result) => {
        clearTimeout(timer);
        inflightCommands.delete(commandId);
        resolve(result);
      }
    });

    getQueue(channelId).push(entry);
  });
}

app.get("/api/poll", (req, res) => {
  const channelId = String(req.query.channelId || "").trim();
  if (!channelId) {
    return res.status(400).json({ ok: false, error: "Missing channelId" });
  }

  const queue = getQueue(channelId);
  const command = queue.shift() || null;
  return res.json({ ok: true, command });
});

app.post("/api/result", (req, res) => {
  const { commandId, result } = req.body || {};
  if (!commandId) {
    return res.status(400).json({ ok: false, error: "Missing commandId" });
  }

  const waiter = inflightCommands.get(commandId);
  if (waiter) {
    waiter.resolve(result ?? { ok: true });
  }
  return res.json({ ok: true });
});

const mcpServer = new McpServer({
  name: "roblox-relay-mcp",
  version: "1.0.0"
});

mcpServer.tool(
  "list_instances",
  "Inspect child instances under a Roblox path for a given channelId",
  {
    channel_id: z.string().min(8),
    path_parts: z.array(z.string()).default(["Workspace"]),
    depth: z.number().int().min(1).max(4).default(2)
  },
  async ({ channel_id, path_parts, depth }) => {
    const response = await dispatchToGame(channel_id, {
      type: "get_children",
      pathParts: path_parts,
      depth
    });

    return {
      content: [
        {
          type: "text",
          text: JSON.stringify(response, null, 2)
        }
      ]
    };
  }
);

mcpServer.tool(
  "run_luau",
  "Execute a Luau snippet inside the connected Roblox session and return output",
  {
    channel_id: z.string().min(8),
    code: z.string().min(1).max(20000)
  },
  async ({ channel_id, code }) => {
    const response = await dispatchToGame(channel_id, {
      type: "run_code",
      code
    });

    return {
      content: [
        {
          type: "text",
          text: JSON.stringify(response, null, 2)
        }
      ]
    };
  }
);

app.post("/mcp", async (req, res) => {
  try {
    const transport = new StreamableHTTPServerTransport({
      sessionIdGenerator: undefined,
      enableJsonResponse: true
    });
    res.on("close", () => transport.close());
    await mcpServer.connect(transport);
    await transport.handleRequest(req, res, req.body);
  } catch (err) {
    console.error("MCP error:", err);
    if (!res.headersSent) {
      res.status(500).json({ error: "MCP transport error" });
    }
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Relay + MCP server listening on port ${PORT}`);
});
