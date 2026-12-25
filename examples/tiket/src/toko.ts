// The shop: takes orders, and receives the messages of the payment service. It keeps no state, all of it is in Estafet.
import { randomBytes } from "node:crypto";

import { Client, RunClosedError, RunNotFoundError, type Duration } from "@estafet/sdk";

import { koneksi, TASK_QUEUE } from "./config.ts";
import { HttpError, layani } from "./http.ts";
import { pembayaranDiterima, pesanTiket, refundTerlambat, type Pembayaran, type Pesanan } from "./workflow.ts";

const client = new Client(koneksi());
const batasBayar = (process.env.BATAS_BAYAR ?? "15m") as Duration;
/** A workflow id is only started once here. If a request comes again after the run has ended, it finds that run. */
const requestId = "sekali";

async function pesan(isi: Partial<Pesanan>): Promise<{ nomor: string; runId: string }> {
  const { perjalanan, kursi, telepon } = isi;
  if (!perjalanan || !kursi || !telepon) throw new HttpError(400, "TidakLengkap", "Isi perjalanan, kursi, dan telepon");
  const nomor = isi.nomor ?? `BUS-${randomBytes(4).toString("hex")}`;
  const run = await client.start(pesanTiket, {
    workflowId: nomor,
    requestId,
    taskQueue: TASK_QUEUE,
    input: { nomor, perjalanan, kursi, telepon, harga: isi.harga ?? 150_000, batasBayar: isi.batasBayar ?? batasBayar },
  });
  return { nomor, runId: run.runId };
}

/** The payment service repeats the message until this function has succeeded. */
async function terimaPembayaran(pembayaran: Pembayaran): Promise<void> {
  try {
    // The id of the payment is the id of the signal, so a repeated message changes nothing.
    await client.workflow(pembayaran.pesanan).signal(pembayaranDiterima, pembayaran, { signalId: pembayaran.id });
  } catch (error) {
    if (!(error instanceof RunClosedError || error instanceof RunNotFoundError)) throw error;
    // Too late: the order is closed. The money goes back in a run of its own.
    await client.start(refundTerlambat, {
      workflowId: `refund-${pembayaran.id}`,
      requestId,
      taskQueue: TASK_QUEUE,
      input: pembayaran,
    });
  }
}

const port = Number(process.env.PORT ?? 7281);
await layani(port, {
  "POST /pesanan": async ({ isi }) => pesan(isi as Partial<Pesanan>),
  "GET /pesanan/:nomor": async ({ params }) => {
    try {
      const { status, result, failure } = await client.workflow(params.nomor ?? "").describe();
      return { status, hasil: result, kesalahan: failure && { jenis: failure.type, pesan: failure.message } };
    } catch (error) {
      if (error instanceof RunNotFoundError) throw new HttpError(404, "TidakDitemukan", "Pesanan tidak ada");
      throw error;
    }
  },
  "POST /webhook/pembayaran": async ({ isi }) => terimaPembayaran(isi as Pembayaran),
  "GET /siap": async () => ({}),
});
console.log(JSON.stringify({ msg: "toko siap", port, batasBayar }));
