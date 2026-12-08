import { createServer } from "node:http";

const effects = new Map<string, { body: string; count: number }>();
const dropped = new Set<string>();
const server = createServer(async (req, res) => {
  const url = new URL(req.url ?? "/", "http://local");
  const match = /^\/effects\/([0-9a-f-]{36})$/.exec(url.pathname);
  if (req.method === "GET" && url.pathname === "/counts") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify([...effects.values()].map(({ count }) => count)));
  } else if (match?.[1]) {
    const id = match[1];
    if (req.method === "POST") {
      let body = "";
      for await (const chunk of req) body += chunk.toString("utf8");
      const count = (effects.get(id)?.count ?? 0) + 1;
      effects.set(id, { body, count });
      if (!dropped.has(id)) {
        dropped.add(id);
        res.destroy();
      } else {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ evidence: "Mock accepted a repeated request" }));
      }
    } else if (effects.has(id)) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ outcome: "applied", evidence: "Mock provider found the original execution" }));
    } else {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ outcome: "not_observed", evidence: "Mock provider has not seen this key" }));
    }
  } else {
    res.writeHead(404);
    res.end();
  }
});
server.listen(0, "127.0.0.1", () => {
  const address = server.address();
  if (address && typeof address === "object") console.log(`Mock provider is listening on ${address.port}`);
});
