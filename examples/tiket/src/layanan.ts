// The outside world: seats, payments, tickets, WhatsApp and SMS. None of it is real.
//
// The services honour idempotency keys, as a good payment provider does. They keep two logs, one for every call that
// comes in and one for every effect, so that repeated calls can be counted. Services can be told to misbehave.
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, mkdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { setTimeout as jeda } from "node:timers/promises";

import { HttpError, layani, TanpaJawaban } from "./http.ts";
import type { Pembayaran } from "./workflow.ts";

interface Isi {
  pesanan: string;
  perjalanan?: string;
  kursi?: string;
  jumlah?: number;
  pembayaran?: string;
}

/** One line of a log. */
interface Catatan {
  waktu: string;
  operasi: string;
  kunci: string;
  isi: Isi;
  /** Only in the log of effects. */
  jawaban?: object;
}

/** What goes wrong for one order. */
interface Perilaku {
  /** "ditolak": no ticket for this order, ever. "lambat": the ticket is issued, but the answer takes three seconds. */
  tiket?: "ditolak" | "lambat";
  /** "mati": every message fails. */
  whatsapp?: "mati";
  /** "ganda": the payment is reported twice. */
  webhook?: "ganda";
}

/** What goes wrong by chance, for all calls. Probabilities from 0 to 1. */
interface Gangguan {
  /** The call fails before it has an effect. */
  gagal: number;
  /** The call has its effect, but the answer gets lost. */
  hilang: number;
  /** The answer takes `lambatMs`. */
  lambat: number;
  lambatMs: number;
  seed: number;
}

const env = process.env;
const folder = env.CATATAN_DIR;
const webhookUrl = env.WEBHOOK_URL ?? "http://127.0.0.1:7281/webhook/pembayaran";

const panggilan: Catatan[] = [];
const efek: Catatan[] = [];
/** Counters, by name. */
const jumlah = new Map<string, number>();
/** The answers that were given, by operation and key. A repeated call gets the same answer and has no effect. */
const jawaban = new Map<string, { nilai: object } | { tolak: HttpError }>();
const perilaku = new Map<string, Perilaku>();

const kursiTerkunci = new Map<string, string>();
/** Orders that gave their seat back. A lock request that was delayed somewhere must not take the seat again. */
const kursiDilepas = new Set<string>();
const tagihan = new Map<string, number>();
let webhookTertunda = 0;

let gangguan: Gangguan = { gagal: 0, hilang: 0, lambat: 0, lambatMs: 1_000, seed: 1, ...parse(env.GANGGUAN) };

const tolak = (jenis: string, pesan: string): never => {
  throw new HttpError(409, jenis, pesan);
};
const hitung = (nama: string): number => {
  const n = (jumlah.get(nama) ?? 0) + 1;
  jumlah.set(nama, n);
  return n;
};
const nomorBaru = (awalan: string): string => `${awalan}-${String(hitung(awalan)).padStart(5, "0")}`;

/** Changes the state and returns the answer, or refuses. Never does anything halfway. */
const operasi: Record<string, (isi: Isi) => object> = {
  "kursi/kunci": ({ pesanan, perjalanan, kursi }) => {
    const tempat = `${perjalanan} ${kursi}`;
    if (kursiDilepas.has(pesanan)) tolak("PesananSudahDilepas", `Pesanan ${pesanan} sudah melepas kursinya`);
    const pemegang = kursiTerkunci.get(tempat);
    if (pemegang !== undefined && pemegang !== pesanan) tolak("KursiTerisi", `Kursi ${kursi} sudah dipesan`);
    kursiTerkunci.set(tempat, pesanan);
    return { kursi };
  },
  "kursi/lepas": ({ pesanan }) => {
    for (const [tempat, pemegang] of kursiTerkunci) if (pemegang === pesanan) kursiTerkunci.delete(tempat);
    kursiDilepas.add(pesanan);
    return {};
  },
  "pembayaran/tagihan": ({ pesanan, jumlah }) => {
    tagihan.set(pesanan, jumlah ?? 0);
    return { nomor: nomorBaru("TAG") };
  },
  "pembayaran/bayar": ({ pesanan }) => {
    const harga = tagihan.get(pesanan);
    if (harga === undefined) return tolak("TagihanTidakAda", `Pesanan ${pesanan} belum punya tagihan`);
    return { id: nomorBaru("BYR"), pesanan, jumlah: harga } satisfies Pembayaran;
  },
  "pembayaran/refund": ({ pembayaran }) => ({ pembayaran }),
  "tiket/terbitkan": ({ pesanan, kursi }) => {
    if (perilaku.get(pesanan)?.tiket === "ditolak") tolak("TiketDitolak", `Tiket untuk pesanan ${pesanan} ditolak`);
    return { nomor: nomorBaru("TKT"), pesanan, kursi };
  },
  "whatsapp/kirim": () => ({}),
  "sms/kirim": () => ({}),
};

function catat(buku: Catatan[], berkas: string, baris: Catatan): void {
  buku.push(baris);
  simpan(berkas, baris);
}

function simpan(berkas: string, baris: unknown): void {
  if (folder) appendFileSync(join(folder, berkas), JSON.stringify(baris) + "\n");
}

async function panggil(nama: string, kunci: string, isi: Isi): Promise<object> {
  const waktu = new Date().toISOString();
  catat(panggilan, "panggilan.jsonl", { waktu, operasi: nama, kunci, isi });
  const khusus = perilaku.get(isi.pesanan);
  if (nama === "whatsapp/kirim" && khusus?.whatsapp === "mati") {
    throw new HttpError(503, "WhatsAppMati", "WhatsApp tidak menjawab");
  }
  const [nasib, lambat] = undian(`${nama} ${isi.pesanan} ${isi.pembayaran}`);
  if (nasib < gangguan.gagal) throw new HttpError(503, "GangguanLayanan", `${nama} sedang terganggu`);

  let hasil = jawaban.get(`${nama} ${kunci}`);
  if (!hasil) {
    hasil = jalankan(nama, isi);
    jawaban.set(`${nama} ${kunci}`, hasil);
    if ("nilai" in hasil) {
      catat(efek, "efek.jsonl", { waktu, operasi: nama, kunci, isi, jawaban: hasil.nilai });
      if (nama === "pembayaran/bayar") kabarkan(hasil.nilai as Pembayaran);
    }
  }
  if (lambat < gangguan.lambat) await jeda(gangguan.lambatMs);
  if (nama === "tiket/terbitkan" && khusus?.tiket === "lambat") await jeda(3_000);
  if (nasib > 1 - gangguan.hilang) throw new TanpaJawaban();
  if ("tolak" in hasil) throw hasil.tolak;
  return hasil.nilai;
}

function jalankan(nama: string, isi: Isi): { nilai: object } | { tolak: HttpError } {
  try {
    return { nilai: operasi[nama]?.(isi) ?? {} };
  } catch (error) {
    if (error instanceof HttpError) return { tolak: error };
    throw error;
  }
}

/** Tells the shop about a payment until it confirms. So the shop can get the same message more than once. */
function kabarkan(pembayaran: Pembayaran): void {
  const kirim = async (): Promise<void> => {
    webhookTertunda++;
    for (let ulang = 0; ; ulang++) {
      try {
        const response = await fetch(webhookUrl, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(pembayaran),
          signal: AbortSignal.timeout(15_000),
        });
        await response.arrayBuffer();
        if (response.ok) break;
      } catch {
        // The shop does not answer. Try again.
      }
      await jeda(Math.min(2_000, 100 * 2 ** ulang));
    }
    webhookTertunda--;
  };
  void kirim();
  if (perilaku.get(pembayaran.pesanan)?.webhook === "ganda") void kirim();
}

function parse(teks: string | undefined): Partial<Gangguan> {
  return teks ? (JSON.parse(teks) as Partial<Gangguan>) : {};
}

/**
 * Two random numbers from 0 to 1. They depend on the seed, on the step, and on how often it was called before, but not on
 * what other orders do at the same time. So the same seed gives every order the same trouble.
 */
function undian(langkah: string): [number, number] {
  const hash = createHash("sha256")
    .update(`${gangguan.seed} ${langkah} ${hitung(langkah)}`)
    .digest();
  return [hash.readUInt32LE(0) / 2 ** 32, hash.readUInt32LE(4) / 2 ** 32];
}

/** Reads the logs after a restart. The services know everything again, and report all payments once more. */
function pulihkan(dari: string): void {
  const baca = <T>(berkas: string): T[] =>
    existsSync(join(dari, berkas))
      ? readFileSync(join(dari, berkas), "utf8")
          .split("\n")
          .filter((baris) => baris !== "")
          .map((baris) => JSON.parse(baris) as T)
      : [];
  mkdirSync(dari, { recursive: true });
  for (const [pesanan, isi] of baca<[string, Perilaku]>("perilaku.jsonl")) perilaku.set(pesanan, isi);
  panggilan.push(...baca<Catatan>("panggilan.jsonl"));
  for (const baris of baca<Catatan>("efek.jsonl")) {
    operasi[baris.operasi]?.(baris.isi);
    jawaban.set(`${baris.operasi} ${baris.kunci}`, { nilai: baris.jawaban ?? {} });
    efek.push(baris);
    if (baris.operasi === "pembayaran/bayar") kabarkan(baris.jawaban as Pembayaran);
  }
}

if (folder) pulihkan(folder);
const port = Number(env.PORT ?? 7282);
await layani(port, {
  ...Object.fromEntries(
    Object.keys(operasi).map((nama) => [
      `POST /${nama}`,
      async ({ headers, isi }) => {
        const kunci = headers["idempotency-key"];
        if (typeof kunci !== "string" || kunci === "") throw new HttpError(400, "KunciTidakAda", "idempotency-key wajib diisi");
        return panggil(nama, kunci, isi as Isi);
      },
    ]),
  ),
  "PUT /perilaku/:pesanan": async ({ params, isi }) => {
    const { pesanan = "" } = params;
    perilaku.set(pesanan, isi as Perilaku);
    simpan("perilaku.jsonl", [pesanan, isi]);
  },
  "PUT /gangguan": async ({ isi }) => {
    gangguan = { ...gangguan, ...(isi as Partial<Gangguan>) };
  },
  "GET /catatan": async ({ query }) => {
    const pesanan = query.get("pesanan");
    const pilih = (buku: Catatan[]): Catatan[] => (pesanan ? buku.filter((c) => c.isi.pesanan === pesanan) : buku);
    return { panggilan: pilih(panggilan), efek: pilih(efek), webhookTertunda };
  },
  "GET /siap": async () => ({}),
});
console.log(JSON.stringify({ msg: "layanan siap", port }));
