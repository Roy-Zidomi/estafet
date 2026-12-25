// Plays the cases of the example against the running system, and tells what has happened.
//
//   node src/demo.ts            six cases at the same time, about 15 seconds
//   node src/demo.ts order      orders and pays one ticket, and returns while the ticket is being issued
//   node src/demo.ts watch NO   waits for the end of an order
import { randomBytes } from "node:crypto";
import { setTimeout as jeda } from "node:timers/promises";

import type { HasilPesanan, Pembayaran, Pesanan } from "./workflow.ts";

const TOKO = process.env.TOKO_URL ?? "http://127.0.0.1:7281";
const LAYANAN = process.env.LAYANAN_URL ?? "http://127.0.0.1:7282";

interface Status {
  status: "running" | "completed" | "failed" | "cancelled";
  hasil?: HasilPesanan;
  kesalahan?: { jenis: string; pesan: string };
}

interface Catatan {
  operasi: string;
}

/** What the effects mean, in the order of the log. */
const ARTI: Record<string, string> = {
  "kursi/kunci": "seat locked",
  "kursi/lepas": "seat released",
  "pembayaran/tagihan": "bill",
  "pembayaran/bayar": "payment",
  "pembayaran/refund": "refund",
  "tiket/terbitkan": "ticket",
  "whatsapp/kirim": "WhatsApp",
  "sms/kirim": "SMS",
};

async function minta<T>(method: string, url: string, isi?: object): Promise<T> {
  const response = await fetch(url, {
    method,
    headers: { "content-type": "application/json", "idempotency-key": randomBytes(12).toString("hex") },
    ...(isi ? { body: JSON.stringify(isi) } : {}),
  });
  const jawaban = (await response.json()) as T;
  if (!response.ok) throw new Error(`${method} ${url}: ${response.status} ${JSON.stringify(jawaban)}`);
  return jawaban;
}

async function pesan(isi: Partial<Pesanan> = {}): Promise<string> {
  const nomor = `BUS-${randomBytes(3).toString("hex")}`;
  const { nomor: dipesan } = await minta<{ nomor: string }>("POST", `${TOKO}/pesanan`, {
    nomor,
    perjalanan: "Jakarta-Semarang",
    kursi: nomor.slice(4),
    telepon: "0812-0000-0000",
    ...isi,
  });
  return dipesan;
}

const perilaku = async (nomor: string, isi: object): Promise<void> => minta("PUT", `${LAYANAN}/perilaku/${nomor}`, isi);

const catatan = async (nomor: string): Promise<{ panggilan: Catatan[]; efek: Catatan[] }> =>
  minta("GET", `${LAYANAN}/catatan?pesanan=${nomor}`);

async function tunggu(nomor: string, syarat: (efek: string[]) => boolean): Promise<void> {
  while (!syarat((await catatan(nomor)).efek.map((c) => c.operasi))) await jeda(100);
}

async function bayar(nomor: string): Promise<Pembayaran> {
  await tunggu(nomor, (efek) => efek.includes("pembayaran/tagihan"));
  return minta("POST", `${LAYANAN}/pembayaran/bayar`, { pesanan: nomor });
}

async function selesai(nomor: string): Promise<Status> {
  for (;;) {
    const status = await minta<Status>("GET", `${TOKO}/pesanan/${nomor}`);
    if (status.status !== "running") return status;
    await jeda(200);
  }
}

function jelaskan({ hasil, kesalahan, status }: Status): string {
  if (hasil?.status === "terbit") return `ticket ${hasil.tiket.nomor} issued, sent by ${hasil.dikirimLewat}`;
  if (hasil) return "order expired";
  return `order ${status}: ${kesalahan?.pesan}`;
}

const banyak = (n: number, benda: string): string => `${n} ${benda}${n === 1 ? "" : "s"}`;

/** The effects, and the steps that were called more often than they had an effect. */
async function laporkan(nomor: string): Promise<string> {
  const { panggilan, efek } = await catatan(nomor);
  const jumlah = (daftar: Catatan[], operasi: string): number => daftar.filter((c) => c.operasi === operasi).length;
  const ulang = [...new Set(panggilan.map((c) => c.operasi))]
    .filter((operasi) => jumlah(panggilan, operasi) > jumlah(efek, operasi))
    .map(
      (operasi) => `${ARTI[operasi]}: ${banyak(jumlah(panggilan, operasi), "call")}, ${banyak(jumlah(efek, operasi), "effect")}`,
    );
  return [`effects: ${efek.map((c) => ARTI[c.operasi]).join(", ")}`, ...ulang].join("\n           ");
}

const KASUS: Record<string, () => Promise<string>> = {
  "The customer pays": async () => {
    const nomor = await pesan();
    await bayar(nomor);
    return nomor;
  },
  "The customer never pays": async () => pesan({ batasBayar: "8s" }),
  "The ticket cannot be issued": async () => {
    const nomor = await pesan();
    await perilaku(nomor, { tiket: "ditolak" });
    await bayar(nomor);
    return nomor;
  },
  "WhatsApp is down": async () => {
    const nomor = await pesan();
    await perilaku(nomor, { whatsapp: "mati" });
    await bayar(nomor);
    return nomor;
  },
  "The payment is reported twice": async () => {
    const nomor = await pesan();
    await perilaku(nomor, { webhook: "ganda" });
    await bayar(nomor);
    return nomor;
  },
  "The payment comes too late": async () => {
    const nomor = await pesan({ batasBayar: "1s" });
    await selesai(nomor);
    await bayar(nomor);
    await tunggu(nomor, (efek) => efek.includes("pembayaran/refund"));
    return nomor;
  },
};

const [perintah = "cases", nomor = ""] = process.argv.slice(2);
if (perintah === "order") {
  const baru = await pesan();
  // The ticket service takes three seconds to answer. That leaves time to kill something.
  await perilaku(baru, { tiket: "lambat" });
  await bayar(baru);
  await tunggu(baru, (efek) => efek.includes("tiket/terbitkan"));
  console.log(baru);
} else if (perintah === "watch") {
  const status = await selesai(nomor);
  console.log(`  ${nomor}: ${jelaskan(status)}\n           ${await laporkan(nomor)}`);
} else {
  await Promise.all(
    Object.entries(KASUS).map(async ([nama, mainkan]) => {
      const nomor = await mainkan();
      const status = await selesai(nomor);
      console.log(`${nama}\n  ${nomor}: ${jelaskan(status)}\n           ${await laporkan(nomor)}\n`);
    }),
  );
}
