import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { createServer } from "node:net";
import { fileURLToPath } from "node:url";

import pg from "pg";

import { Client, Worker, type Logger, type WorkerOptions } from "../../src/index.js";

const ROOT = fileURLToPath(new URL("../../..", import.meta.url));
export const API_KEY = "test-key";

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
  async kill(): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
    if (this.running) this.child.kill("SIGKILL");
    return this.exited;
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
  readonly #servers = new Map<number, Process>();
  readonly #processes: Process[] = [];
  readonly #workers: { worker: Worker; ended: Promise<void> }[] = [];
  readonly #workerLog: string[] = [];
  readonly #ports = new Map<number, { api: number; metrics: number }>();
  #client: Client | undefined;

  private constructor(
    readonly databaseUrl: string,
    readonly db: pg.Pool,
    readonly options: ServerOptions,
  ) {}

  static async create(servers = 1, options: ServerOptions = {}): Promise<Cluster> {
    const admin = postgresUrl();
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
    await Promise.all(Array.from({ length: servers }, async (_, index) => cluster.startServer(index)));
    return cluster;
  }

  /** Where the servers are, in the notation of gRPC. */
  get address(): string {
    return `ipv4:${[...this.#ports.values()].map(({ api }) => `127.0.0.1:${api}`).join(",")}`;
  }

  get servers(): Process[] {
    return [...this.#servers.values()];
  }

  /** Throws if there is no such server, so that no test can believe it has killed one that did not exist. */
  server(index: number): Process {
    const server = this.#servers.get(index);
    if (!server) throw new Error(`There is no server ${index}`);
    return server;
  }

  /** Reads a metric of one server. Adds up its label combinations. */
  async metric(index: number, name: string): Promise<number> {
    const response = await fetch(`http://127.0.0.1:${this.#ports.get(index)?.metrics}/metrics`);
    const lines = (await response.text())
      .split("\n")
      .filter((line) => line.startsWith(`${name}{`) || line.startsWith(`${name} `));
    if (lines.length === 0) throw new Error(`Server ${index} has no metric ${name}`);
    return lines.reduce((sum, line) => sum + Number(line.slice(line.lastIndexOf(" ") + 1)), 0);
  }

  get client(): Client {
    this.#client ??= new Client({ address: this.address, apiKey: API_KEY });
    return this.#client;
  }

  /** Starts a server. Pass the index of a stopped server to start it again on its old port. */
  async startServer(index: number, env: Record<string, string> = {}): Promise<Process> {
    if (this.#servers.get(index)?.running) throw new Error(`Server ${index} is already running`);
    const binary = `${ROOT}/bin/estafet`;
    if (!existsSync(binary)) throw new Error(`${binary} is missing: run "make build" first`);
    const ports = this.#ports.get(index) ?? { api: await freePort(), metrics: await freePort() };
    this.#ports.set(index, ports);
    const server = this.#spawn(`server ${index}`, binary, ["serve"], {
      ESTAFET_DATABASE_URL: this.databaseUrl,
      ESTAFET_API_KEYS: API_KEY,
      ESTAFET_LISTEN: `127.0.0.1:${ports.api}`,
      ESTAFET_METRICS_LISTEN: `127.0.0.1:${ports.metrics}`,
      ESTAFET_WORKFLOW_TASK_LEASE: "1s",
      ESTAFET_SCAN_INTERVAL: "50ms",
      ...this.options.env,
      ...env,
    });
    this.#servers.set(index, server);
    await waitForOutput(server, "estafet is ready");
    return server;
  }

  /** Starts a worker from a file in test/fixtures. */
  startWorker(fixture: string, env: Record<string, string> = {}): Process {
    return this.startNode(`worker ${fixture}`, fileURLToPath(new URL(`../fixtures/${fixture}`, import.meta.url)), env);
  }

  /** Starts a TypeScript file as a process that knows how to reach the servers. */
  startNode(name: string, file: string, env: Record<string, string> = {}): Process {
    return this.#spawn(name, process.execPath, [file], {
      ESTAFET_ADDRESS: this.address,
      ESTAFET_API_KEY: API_KEY,
      ...env,
    });
  }

  /** Runs a worker inside the test process. The returned function stops it and waits until it has finished. */
  runWorker(options: Omit<WorkerOptions, "address" | "apiKey">): () => Promise<void> {
    const write = (message: string, fields?: Record<string, unknown>): void => {
      this.#workerLog.push(`${message} ${JSON.stringify(fields ?? {})}`);
    };
    const logger: Logger = { info: write, warn: write, error: write };
    const worker = new Worker({ address: this.address, apiKey: API_KEY, handleSignals: false, logger, ...options });
    const ended = worker.run();
    this.#workers.push({ worker, ended });
    return async () => {
      worker.shutdown();
      await ended;
    };
  }

  #spawn(name: string, command: string, args: string[], env: Record<string, string>): Process {
    const child = spawn(command, args, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
    const wrapped = new Process(name, child);
    this.#processes.push(wrapped);
    return wrapped;
  }

  /** The log of all processes, for error messages. */
  log(): string {
    const processes = this.#processes.map((p) => `--- ${p.name} (pid ${p.child.pid})\n${p.output.join("")}`);
    return [...processes, `--- workers in the test process\n${this.#workerLog.join("\n")}`].join("\n");
  }

  async destroy(): Promise<void> {
    for (const { worker } of this.#workers) worker.shutdown();
    await Promise.all(this.#workers.map((w) => w.ended));
    this.#client?.close();
    await Promise.all(this.#processes.map((p) => p.kill()));
    await this.db.end();
    const connection = new pg.Client({ connectionString: postgresUrl() });
    await connection.connect();
    await connection.query(`DROP DATABASE ${new URL(this.databaseUrl).pathname.slice(1)} WITH (FORCE)`);
    await connection.end();
  }
}

/** Set by postgres.ts, or by a developer who has a server for tests. */
function postgresUrl(): string {
  const url = process.env.ESTAFET_TEST_DATABASE_URL;
  if (!url) throw new Error("ESTAFET_TEST_DATABASE_URL is not set: the global setup of the tests did not run");
  return url;
}

/** Waits until a process has written this text. */
export async function waitForOutput(process: Process, text: string): Promise<void> {
  const deadline = Date.now() + 20_000;
  while (!process.output.join("").includes(text)) {
    if (!process.running || Date.now() > deadline) {
      throw new Error(`${process.name} did not start:\n${process.output.join("")}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

// Below the ports that the system hands out for outgoing connections. Otherwise somebody could take the port of a server
// while it is down. Every test suite has its own first port, and the processes of a test runner are numbered.
let nextPort =
  Number(process.env.ESTAFET_TEST_FIRST_PORT ?? 10_000) +
  500 * Number(process.env.VITEST_POOL_ID ?? process.env.TEST_PARALLEL_INDEX ?? 0);

export async function freePort(): Promise<number> {
  for (;;) {
    const port = nextPort++;
    const probe = createServer();
    const free = await new Promise<boolean>((resolve) => {
      probe.once("error", () => resolve(false));
      probe.listen(port, "127.0.0.1", () => probe.close(() => resolve(true)));
    });
    if (free) return port;
  }
}
