import { once } from "node:events";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

export interface Call {
  step: string;
  key: string;
  attempt: number;
}

/**
 * Stands for the systems outside of Estafet. It honours idempotency keys: every call is counted, but only the first call
 * with a certain key has an effect.
 */
export class World {
  readonly calls: Call[] = [];
  readonly effects = new Map<string, Call>();

  private constructor(private readonly server: Server) {}

  static async create(): Promise<World> {
    const server = createServer((request, response) => {
      let body = "";
      request.setEncoding("utf8").on("data", (chunk: string) => (body += chunk));
      request.on("end", () => {
        const call = JSON.parse(body) as Call;
        world.calls.push(call);
        if (!world.effects.has(call.key)) world.effects.set(call.key, call);
        response.end(JSON.stringify({ receipt: `${call.step}-receipt` }));
      });
    });
    const world = new World(server);
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    return world;
  }

  get url(): string {
    return `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }

  callsOf(runId: string): Call[] {
    return this.calls.filter((c) => c.key.startsWith(`${runId}:`));
  }

  effectsOf(runId: string): Call[] {
    return [...this.effects.values()].filter((c) => c.key.startsWith(`${runId}:`));
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    this.server.close();
    await once(this.server, "close");
  }
}
