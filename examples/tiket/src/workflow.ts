// How a bus ticket is sold. This file only decides the order of the steps; activities.ts talks to the other systems.
//
// pesanan = order, kursi = seat, tagihan = bill, pembayaran = payment, tiket = ticket, penumpang = passenger
import { signal, workflow, type Duration, type WorkflowContext } from "@estafet/sdk";

import { buatTagihan, kirimSms, kirimWhatsApp, kunciKursi, lepasKursi, refund, terbitkanTiket } from "./activities.ts";

export interface Pesanan {
  /** Also the workflow id: there is one open run per order. */
  nomor: string;
  perjalanan: string;
  kursi: string;
  /** In rupiah. */
  harga: number;
  telepon: string;
  /** How long the seat is kept without a payment. Part of the input, so that a new setting does not change open runs. */
  batasBayar: Duration;
}

export interface Pembayaran {
  id: string;
  pesanan: string;
  jumlah: number;
}

export interface Tiket {
  nomor: string;
  pesanan: string;
  kursi: string;
}

export type HasilPesanan =
  { status: "terbit"; tiket: Tiket; dikirimLewat: "whatsapp" | "sms" | "belum terkirim" } | { status: "kedaluwarsa" };

/** The payment service has received money for an order. The signal id is the id of the payment. */
export const pembayaranDiterima = signal<Pembayaran>("pembayaranDiterima");

export const pesanTiket = workflow("pesanTiket", async (ctx, pesanan: Pesanan): Promise<HasilPesanan> => {
  try {
    const tiket = await beliTiket(ctx, pesanan);
    if (!tiket) return { status: "kedaluwarsa" };
    // From here on the ticket is valid. This is outside of the saga, so trouble with the delivery cannot undo the sale.
    return { status: "terbit", tiket, dikirimLewat: await kirimTiket(ctx, pesanan, tiket) };
  } finally {
    await kembalikanPembayaranLain(ctx);
  }
});

/** Returns nothing if the order was not paid in time. If it returns or throws without a ticket, everything is undone. */
async function beliTiket(ctx: WorkflowContext, pesanan: Pesanan): Promise<Tiket | undefined> {
  const saga = ctx.saga();
  try {
    // Before the step, not after it: a request that got no answer may have locked the seat all the same.
    saga.add(() => ctx.activity(lepasKursi, { pesanan: pesanan.nomor }));
    await ctx.activity(kunciKursi, { pesanan: pesanan.nomor, perjalanan: pesanan.perjalanan, kursi: pesanan.kursi });
    await ctx.activity(buatTagihan, { pesanan: pesanan.nomor, jumlah: pesanan.harga });

    const bayar = await ctx.waitForSignal(pembayaranDiterima, { timeout: pesanan.batasBayar });
    if (!bayar) {
      await saga.compensate();
      return undefined;
    }
    saga.add(() => ctx.activity(refund, { pembayaran: bayar.id, pesanan: pesanan.nomor, alasan: "tiket tidak bisa terbit" }));

    // Shielded and without a limit of attempts. If we stopped after a request without an answer, there could be a ticket
    // and a refund. So this step only ends with a ticket, or with a clear refusal.
    return await ctx.shield(() =>
      ctx.activity(terbitkanTiket, { pesanan: pesanan.nomor, kursi: pesanan.kursi, pembayaran: bayar.id }),
    );
  } catch (error) {
    await saga.compensate();
    throw error;
  }
}

/** Tries WhatsApp first and then SMS. Never throws. */
async function kirimTiket(ctx: WorkflowContext, pesanan: Pesanan, tiket: Tiket): Promise<"whatsapp" | "sms" | "belum terkirim"> {
  return ctx.shield(async () => {
    const pesan = { pesanan: pesanan.nomor, telepon: pesanan.telepon, tiket: tiket.nomor };
    for (const [saluran, kirim] of [["whatsapp", kirimWhatsApp] as const, ["sms", kirimSms] as const]) {
      try {
        await ctx.activity(kirim, pesan);
        return saluran;
      } catch {
        // The next channel. The history has the reason.
      }
    }
    return "belum terkirim";
  });
}

/**
 * Refunds payments that nobody was waiting for: they came too late, or somebody paid twice.
 *
 * It is the last thing that a run does. If another payment arrives after the last look, the server does not let the run
 * close, and this code looks again.
 */
async function kembalikanPembayaranLain(ctx: WorkflowContext): Promise<void> {
  await ctx.shield(async () => {
    for (let p = ctx.pollSignal(pembayaranDiterima); p; p = ctx.pollSignal(pembayaranDiterima)) {
      await ctx.activity(refund, { pembayaran: p.id, pesanan: p.pesanan, alasan: "terlambat atau ganda" });
    }
  });
}

/** For a payment whose order is already closed. The workflow id is "refund-" and the id of the payment. */
export const refundTerlambat = workflow("refundTerlambat", async (ctx, p: Pembayaran): Promise<void> => {
  // Shielded: cancelling this run must not mean that we keep the money.
  await ctx.shield(() => ctx.activity(refund, { pembayaran: p.id, pesanan: p.pesanan, alasan: "pesanan sudah ditutup" }));
});
