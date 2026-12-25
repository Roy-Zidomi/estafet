// The steps that touch other systems. Each of them can run more than once, so each request carries an idempotency key.
import { activity, ActivityError, type ActivityContext } from "@estafet/sdk";

import type { Tiket } from "./workflow.ts";

// Long enough for a slow service. It is also how long it takes until a step is repeated after its worker has died.
const startToClose = "5s";
const retry = { initialInterval: "200ms", maxInterval: "10s" } as const;

export const kunciKursi = activity(
  "kunciKursi",
  { startToClose, retry: { ...retry, maxAttempts: 10 } },
  async (isi: { pesanan: string; perjalanan: string; kursi: string }, ctx): Promise<void> => {
    await panggil(ctx, "kursi/kunci", isi);
  },
);

export const buatTagihan = activity(
  "buatTagihan",
  { startToClose, retry: { ...retry, maxAttempts: 10 } },
  async (isi: { pesanan: string; jumlah: number }, ctx): Promise<void> => {
    await panggil(ctx, "pembayaran/tagihan", isi);
  },
);

export const terbitkanTiket = activity(
  "terbitkanTiket",
  { startToClose, retry },
  async (isi: { pesanan: string; kursi: string; pembayaran: string }, ctx): Promise<Tiket> => {
    return (await panggil(ctx, "tiket/terbitkan", isi)) as Tiket;
  },
);

// The two compensations have no limit of attempts. Giving up would mean a seat that nobody can buy, or money that is not
// ours. The dashboard and the metrics show steps that are repeated for a long time.

export const lepasKursi = activity(
  "lepasKursi",
  { startToClose, retry },
  async (isi: { pesanan: string }, ctx): Promise<void> => {
    await panggil(ctx, "kursi/lepas", isi);
  },
);

export const refund = activity(
  "refund",
  { startToClose, retry },
  async (isi: { pembayaran: string; pesanan: string; alasan: string }, ctx): Promise<void> => {
    // The key is the payment and not the step, because two different runs can end up refunding the same payment.
    await panggil(ctx, "pembayaran/refund", isi, `refund:${isi.pembayaran}`);
  },
);

interface Pesan {
  pesanan: string;
  telepon: string;
  tiket: string;
}

export const kirimWhatsApp = activity(
  "kirimWhatsApp",
  { startToClose, retry: { initialInterval: "200ms", maxInterval: "2s", maxAttempts: 4 } },
  async (isi: Pesan, ctx): Promise<void> => {
    await panggil(ctx, "whatsapp/kirim", isi);
  },
);

export const kirimSms = activity(
  "kirimSms",
  { startToClose, retry: { ...retry, maxAttempts: 10 } },
  async (isi: Pesan, ctx): Promise<void> => {
    await panggil(ctx, "sms/kirim", isi);
  },
);

export const activities = [kunciKursi, buatTagihan, terbitkanTiket, lepasKursi, refund, kirimWhatsApp, kirimSms];

/** Calls a service. A refusal (4xx) is final. Everything else may work the next time. */
async function panggil(ctx: ActivityContext, operasi: string, isi: object, kunci = ctx.idempotencyKey): Promise<unknown> {
  const url = new URL(operasi, process.env.LAYANAN_URL ?? "http://127.0.0.1:7282/");
  const response = await fetch(url, {
    method: "POST",
    headers: { "content-type": "application/json", "idempotency-key": kunci },
    body: JSON.stringify(isi),
    signal: ctx.signal,
  });
  const jawaban = (await response.json()) as { jenis?: string; pesan?: string };
  if (response.ok) return jawaban;
  throw new ActivityError(jawaban.pesan ?? `${operasi}: ${response.status}`, {
    type: jawaban.jenis ?? "GangguanLayanan",
    retryable: response.status >= 500,
  });
}
