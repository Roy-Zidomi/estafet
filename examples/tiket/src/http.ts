// Just enough HTTP for the example: JSON in, JSON out.
import { once } from "node:events";
import { createServer, type IncomingHttpHeaders, type Server } from "node:http";

export interface Permintaan {
  /** The parts of the path that a route leaves open, for example ":nomor". */
  params: Record<string, string>;
  query: URLSearchParams;
  headers: IncomingHttpHeaders;
  isi: unknown;
}

/** An answer with an error status. */
export class HttpError extends Error {
  readonly status: number;
  readonly jenis: string;
  constructor(status: number, jenis: string, message: string) {
    super(message);
    this.status = status;
    this.jenis = jenis;
  }
}

/** Closes the connection instead of answering. */
export class TanpaJawaban extends Error {}

/** Handlers by method and path, for example "GET /pesanan/:nomor". */
export type Rute = Record<string, (permintaan: Permintaan) => Promise<unknown>>;

export async function layani(port: number, rute: Rute): Promise<Server> {
  const daftar = Object.entries(rute).map(([kunci, handler]) => {
    const [method = "", path = ""] = kunci.split(" ");
    return { method, pola: new RegExp(`^${path.replaceAll(/:(\w+)/g, "(?<$1>[^/]+)")}$`), handler };
  });
  const server = createServer((request, response) => {
    const jawab = (status: number, isi: unknown): void => {
      response.writeHead(status, { "content-type": "application/json" });
      response.end(JSON.stringify(isi ?? {}));
    };
    const potongan: Buffer[] = [];
    request.on("data", (chunk: Buffer) => potongan.push(chunk));
    request.on("end", () => {
      const url = new URL(request.url ?? "/", "http://localhost");
      const cocok = daftar.find((r) => r.method === request.method && r.pola.test(url.pathname));
      const params = { ...cocok?.pola.exec(url.pathname)?.groups };
      const proses = async (): Promise<unknown> => {
        if (!cocok) throw new HttpError(404, "TidakDitemukan", `${request.method} ${url.pathname} tidak ada`);
        const teks = Buffer.concat(potongan).toString("utf8");
        const isi = teks === "" ? {} : (JSON.parse(teks) as unknown);
        return cocok.handler({ params, query: url.searchParams, headers: request.headers, isi });
      };
      proses().then(
        (isi) => jawab(200, isi),
        (error: unknown) => {
          if (error instanceof TanpaJawaban) request.socket.destroy();
          else if (error instanceof HttpError) jawab(error.status, { jenis: error.jenis, pesan: error.message });
          else jawab(500, { jenis: "Kesalahan", pesan: String(error) });
        },
      );
    });
  });
  server.listen(port);
  await once(server, "listening");
  return server;
}
