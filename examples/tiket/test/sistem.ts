import { fileURLToPath } from "node:url";

import { expect, vi } from "vitest";

import { Cluster, freePort, waitForOutput, type Process } from "../../../sdk-ts/test/support/cluster.ts";
import type { HasilPesanan, Pembayaran, Pesanan } from "../src/workflow.ts";

interface Status {
  status: "running" | "completed" | "failed" | "cancelled";
  hasil?: HasilPesanan;
  kesalahan?: { jenis: string; pesan: string };
}

interface Catatan {
  operasi: string;
  kunci: string;
  isi: { pesanan: string; pembayaran?: string };
}

const berkas = (nama: string): string => fileURLToPath(new URL(`../src/${nama}.ts`, import.meta.url));

async function kirim(method: string, url: string, isi?: object, headers: Record<string, string> = {}): Promise<unknown> {
  const response = await fetch(url, {
    method,
    headers: { "content-type": "application/json", ...headers },
    ...(isi ? { body: JSON.stringify(isi) } : {}),
  });
  const jawaban = await response.json();
  if (!response.ok) throw new Error(`${method} ${url}: ${response.status} ${JSON.stringify(jawaban)}`);
  return jawaban;
}

/** The whole example as real processes: servers, workers, the shop and the services. */
export class Sistem {
  readonly workers: Process[] = [];

  private constructor(
    readonly cluster: Cluster,
    readonly toko: string,
    readonly layanan: string,
  ) {}

  static async mulai(): Promise<Sistem> {
    const cluster = await Cluster.create(2);
    const [toko, layanan] = [await freePort(), await freePort()];
    const sistem = new Sistem(cluster, `http://127.0.0.1:${toko}`, `http://127.0.0.1:${layanan}`);
    await Promise.all([
      waitForOutput(cluster.startNode("toko", berkas("toko"), { PORT: String(toko) }), "toko siap"),
      waitForOutput(
        cluster.startNode("layanan", berkas("layanan"), {
          PORT: String(layanan),
          WEBHOOK_URL: `${sistem.toko}/webhook/pembayaran`,
        }),
        "layanan siap",
      ),
    ]);
    for (let i = 0; i < 2; i++) sistem.mulaiWorker();
    return sistem;
  }

  mulaiWorker(): void {
    this.workers.push(this.cluster.startNode("worker", berkas("worker"), { LAYANAN_URL: `${this.layanan}/` }));
  }

  async pesan(nomor: string, isi: Partial<Pesanan> = {}): Promise<void> {
    await kirim("POST", `${this.toko}/pesanan`, {
      nomor,
      perjalanan: "Jakarta-Semarang",
      kursi: nomor,
      telepon: "0812",
      batasBayar: "60s",
      ...isi,
    });
  }

  async perilaku(nomor: string, perilaku: object): Promise<void> {
    await kirim("PUT", `${this.layanan}/perilaku/${nomor}`, perilaku);
  }

  /** Waits for the bill and pays it. */
  async bayar(nomor: string): Promise<Pembayaran> {
    await this.tunggu(async () => expect(await this.efek(nomor)).toContain("pembayaran/tagihan"));
    return this.bayarLangsung(nomor);
  }

  async bayarLangsung(nomor: string): Promise<Pembayaran> {
    const kunci = { "idempotency-key": crypto.randomUUID() };
    return (await kirim("POST", `${this.layanan}/pembayaran/bayar`, { pesanan: nomor }, kunci)) as Pembayaran;
  }

  /** Reports a payment to the shop, as the payment service does. */
  async laporkan(pembayaran: Pembayaran): Promise<void> {
    await kirim("POST", `${this.toko}/webhook/pembayaran`, pembayaran);
  }

  async status(nomor: string): Promise<Status> {
    return (await kirim("GET", `${this.toko}/pesanan/${nomor}`)) as Status;
  }

  async selesai(nomor: string): Promise<Status> {
    return this.tunggu(async () => {
      const status = await this.status(nomor);
      expect(status.status).not.toBe("running");
      return status;
    });
  }

  async catatan(nomor: string): Promise<{ panggilan: Catatan[]; efek: Catatan[] }> {
    return (await kirim("GET", `${this.layanan}/catatan?pesanan=${nomor}`)) as { panggilan: Catatan[]; efek: Catatan[] };
  }

  /** What really happened for an order, in order. */
  async efek(nomor: string): Promise<string[]> {
    return (await this.catatan(nomor)).efek.map((c) => c.operasi);
  }

  async panggilan(nomor: string, operasi: string): Promise<number> {
    return (await this.catatan(nomor)).panggilan.filter((c) => c.operasi === operasi).length;
  }

  async tunggu<T>(syarat: () => Promise<T>): Promise<T> {
    return vi.waitFor(syarat, { timeout: 30_000, interval: 50 });
  }
}
