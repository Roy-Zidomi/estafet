import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";

import pg from "pg";
import { inject } from "vitest";

import { Client } from "../../src/index.js";

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
const API_KEY = "test-key";

/** A process that writes JSON log lines. Its output is shown when a test fails. */
export class Process {
  readonly output: string[] = [];
  readonly exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;

  constructor(
    readonly name: string,
    readonly child: ChildProcess,
  ) {
    for (const stream of [child.stdout, child.stderr]) {
      stream?.setEncoding("utf8").on("data", (chunk: string) => this.output.push(chunk));
    }
    this.exited = once(child, "exit").then(([code, signal]) => ({
      code: code as number | null,
      signal: signal as NodeJS.Signals | null,
    }));
  }

  get running(): boolean {
    return this.child.exitCode === null && this.child.signalCode === null;
  }

  /** Sends SIGKILL and waits until the process is gone. No clean-up code runs in it. */
  async kill(): Promise<void> {
    if (this.running) this.child.kill("SIGKILL");
    await this.exited;
  }

  async stop(): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
    if (this.running) this.child.kill("SIGTERM");
    return this.exited;
  }
}

export interface ServerOptions {
  /** Short leases and scans, so that tests do not wait long for a takeover. */
  env?: Record<string, string>;
}

/** A database with any number of servers and workers, each in a process of its own. */
export class Cluster {
  readonly servers: Process[] = [];
  readonly #processes: Process[] = [];
  readonly #ports: number[] = [];
  #client: Client | undefined;

  private constructor(
    readonly databaseUrl: string,
    readonly db: pg.Pool,
    readonly options: ServerOptions,
  ) {}

  static async create(servers = 1, options: ServerOptions = {}): Promise<Cluster> {
    const admin = inject("postgresUrl");
    const name = `e2e_${randomBytes(8).toString("hex")}`;
    const connection = new pg.Client({ connectionString: admin });
    await connection.connect();
    await connection.query(`CREATE DATABASE ${name}`);
    await connection.end();
    const url = new URL(admin);
    url.pathname = `/${name}`;
    const db = new pg.Pool({ connectionString: url.toString(), max: 5 });
    db.on("error", () => undefined); // the server may be stopped while the pool is idle
    const cluster = new Cluster(url.toString(), db, options);
    await Promise.all(Array.from({ length: servers }, async () => cluster.startServer()));
    return cluster;
  }

  /** Where the servers are, in the notation of gRPC. */
  get address(): string {
    return `ipv4:${this.#ports.map((port) => `127.0.0.1:${port}`).join(",")}`;
  }

  get client(): Client {
    this.#client ??= new Client({ address: this.address, apiKey: API_KEY });
    return this.#client;
  }

  /** Starts a server. Pass the index of a stopped server to start it again on its old port. */
  async startServer(index = this.servers.length, env: Record<string, string> = {}): Promise<Process> {
    const binary = `${ROOT}/bin/estafet`;
    if (!existsSync(binary)) throw new Error(`${binary} is missing: run "make build" first`);
    const port = this.#ports[index] ?? (await freePort());
    this.#ports[index] = port;
    const server = this.#spawn(`server ${index}`, binary, ["serve"], {
      ESTAFET_DATABASE_URL: this.databaseUrl,
      ESTAFET_API_KEYS: API_KEY,
      ESTAFET_LISTEN: `127.0.0.1:${port}`,
      ESTAFET_WORKFLOW_TASK_LEASE: "1s",
      ESTAFET_SCAN_INTERVAL: "50ms",
      ...this.options.env,
      ...env,
    });
    this.servers[index] = server;
    await this.#waitForOutput(server, "estafet is ready");
    return server;
  }

  /** Starts a worker from a file in test/fixtures. */
  startWorker(fixture: string, env: Record<string, string> = {}): Process {
    const file = fileURLToPath(new URL(`../fixtures/${fixture}`, import.meta.url));
    return this.#spawn(`worker ${fixture}`, process.execPath, [file], {
      ESTAFET_ADDRESS: this.address,
      ESTAFET_API_KEY: API_KEY,
      ...env,
    });
  }

  #spawn(name: string, command: string, args: string[], env: Record<string, string>): Process {
    const child = spawn(command, args, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    const wrapped = new Process(name, child);
    this.#processes.push(wrapped);
    return wrapped;
  }

  async #waitForOutput(process: Process, text: string): Promise<void> {
    const deadline = Date.now() + 20_000;
    while (!process.output.join("").includes(text)) {
      if (!process.running || Date.now() > deadline)
        throw new Error(`${process.name} did not start:\n${process.output.join("")}`);
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
  }

  /** The log of all processes, for error messages. */
  log(): string {
    return this.#processes.map((p) => `--- ${p.name} (pid ${p.child.pid})\n${p.output.join("")}`).join("\n");
  }

  async destroy(): Promise<void> {
    this.#client?.close();
    await Promise.all(this.#processes.map((p) => p.kill()));
    await this.db.end();
    const connection = new pg.Client({ connectionString: inject("postgresUrl") });
    await connection.connect();
    await connection.query(`DROP DATABASE ${new URL(this.databaseUrl).pathname.slice(1)} WITH (FORCE)`);
    await connection.end();
  }
}

async function freePort(): Promise<number> {
  const server = createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;
  server.close();
  await once(server, "close");
  return port;
}
