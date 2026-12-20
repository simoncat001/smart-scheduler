import { createServer } from "vite";
import { randomUUID } from "node:crypto";
import { BrowserFixture, ellipsometerGraph } from "./fixtures/workflow-browser.js";

// This explicit test preview intercepts every API request; it never forwards to production.
const fixture = new BrowserFixture();
fixture.mode = "workflow";
const ellipsometer = process.env.WORKFLOW_PREVIEW_FLOW === "ellipsometer";
if (ellipsometer) {
  fixture.graph = ellipsometerGraph();
  fixture.payload = { experiment_round_index: 1, experiment_batch_id: "ELLIP-PREVIEW-R01", sample_id: "ELLIP-PREVIEW", single_run: true, test_flow: "ellipsometer" };
  fixture.schedule.payload = fixture.payload;
  fixture.states = { experiment: { status: "waiting_dependencies", attempt: 0 }, parse: { status: "waiting_dependencies", attempt: 0 } };
}
fixture.schedule.name = ellipsometer ? "[隔离预览] 椭偏仪单次测试" : "[隔离预览] TiZrNbV";
fixture.drafts.push({ id: randomUUID(), name: fixture.schedule.name, revision: 1, graph: fixture.graph });

const server = await createServer({
  cacheDir: "node_modules/.vite-workflow-preview",
  server: { host: "127.0.0.1", port: Number(process.env.WORKFLOW_PREVIEW_PORT || 5175), strictPort: true },
  plugins: [{ name: "isolated-workflow-preview", configureServer(server) {
    server.middlewares.use(async (req, res, next) => {
      if (!req.url.startsWith("/api/")) return next();
      res.setHeader("X-Smart-Scheduler-Preview", "isolated-in-memory");
      try {
        const chunks = []; let length = 0;
        for await (const chunk of req) {
          length += chunk.length;
          if (length > 1_000_000) throw new Error("preview request exceeds 1 MB");
          chunks.push(chunk);
        }
        const raw = Buffer.concat(chunks).toString("utf8"); const body = raw ? JSON.parse(raw) : null;
        await fixture.handle({ request: () => ({ url: () => `http://127.0.0.1${req.url}`, method: () => req.method, postDataJSON: () => body }),
          fulfill: async ({ status = 200, json, body = "" }) => {
            res.statusCode = status; res.setHeader("Content-Type", "application/json; charset=utf-8"); res.end(json === undefined ? body : JSON.stringify(json));
          },
        });
      } catch (error) { res.statusCode = 400; res.end(JSON.stringify({ detail: error.message })); }
    });
  } }],
});
await server.listen(); server.printUrls();
console.log("Isolated workflow preview: simulated in-memory APIs only; no MySQL, Kafka or device requests.");
for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, async () => { await server.close(); process.exit(0); });
