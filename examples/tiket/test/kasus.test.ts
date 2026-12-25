// The seven cases of the bus ticket example, with real processes and a real database.
import { afterAll, beforeAll, describe, expect, test } from "vitest";

import { TASK_QUEUE } from "../src/config.ts";
import { refundTerlambat } from "../src/workflow.ts";
import { Sistem } from "./sistem.ts";

describe.concurrent("the bus ticket example", () => {
  let sistem: Sistem;
  beforeAll(async () => {
    sistem = await Sistem.mulai();
  });
  afterAll(async () => {
    await sistem.cluster.destroy();
  });

  test("case 1: the payment arrives, the ticket is issued and delivered", async () => {
    await sistem.pesan("K1");
    await sistem.bayar("K1");
    expect(await sistem.selesai("K1")).toMatchObject({
      status: "completed",
      hasil: { status: "terbit", tiket: { pesanan: "K1" }, dikirimLewat: "whatsapp" },
    });
    expect(await sistem.efek("K1")).toEqual([
      "kursi/kunci",
      "pembayaran/tagihan",
      "pembayaran/bayar",
      "tiket/terbitkan",
      "whatsapp/kirim",
    ]);
  });

  test("case 2: nobody pays, the seat is released and can be sold again", async () => {
    await sistem.pesan("K2", { kursi: "2B", batasBayar: "1s" });
    expect(await sistem.selesai("K2")).toMatchObject({ status: "completed", hasil: { status: "kedaluwarsa" } });
    expect(await sistem.efek("K2")).toEqual(["kursi/kunci", "pembayaran/tagihan", "kursi/lepas"]);

    await sistem.pesan("K2-berikutnya", { kursi: "2B" });
    await sistem.bayar("K2-berikutnya");
    expect(await sistem.selesai("K2-berikutnya")).toMatchObject({ hasil: { status: "terbit" } });
  });

  test("case 3: the ticket cannot be issued, the money goes back and the seat is released", async () => {
    await sistem.perilaku("K3", { tiket: "ditolak" });
    await sistem.pesan("K3");
    const pembayaran = await sistem.bayar("K3");
    expect(await sistem.selesai("K3")).toMatchObject({ status: "failed", kesalahan: { jenis: "TiketDitolak" } });
    expect(await sistem.efek("K3")).toEqual([
      "kursi/kunci",
      "pembayaran/tagihan",
      "pembayaran/bayar",
      "pembayaran/refund",
      "kursi/lepas",
    ]);
    const refund = (await sistem.catatan("K3")).efek.find((c) => c.operasi === "pembayaran/refund");
    expect(refund).toMatchObject({ kunci: `refund:${pembayaran.id}`, isi: { pembayaran: pembayaran.id } });
  });

  test("case 4: WhatsApp keeps failing, the ticket is sent by SMS and stays valid", async () => {
    await sistem.perilaku("K4", { whatsapp: "mati" });
    await sistem.pesan("K4");
    await sistem.bayar("K4");
    expect(await sistem.selesai("K4")).toMatchObject({ status: "completed", hasil: { status: "terbit", dikirimLewat: "sms" } });
    expect(await sistem.panggilan("K4", "whatsapp/kirim")).toBe(4);
    const efek = await sistem.efek("K4");
    expect(efek.slice(3)).toEqual(["tiket/terbitkan", "sms/kirim"]);
  });

  test("case 5: the payment is reported three times, there is one ticket", async () => {
    await sistem.perilaku("K5", { webhook: "ganda" });
    await sistem.pesan("K5");
    await sistem.laporkan(await sistem.bayar("K5"));
    expect(await sistem.selesai("K5")).toMatchObject({ hasil: { status: "terbit" } });
    const efek = await sistem.efek("K5");
    expect(efek.filter((e) => e === "tiket/terbitkan")).toHaveLength(1);
    expect(efek).not.toContain("pembayaran/refund");
    const events = await sistem.cluster.client.workflow("K5").events();
    expect(events.filter((e) => e.type === "signalReceived")).toHaveLength(1);
  });

  test("case 7: the payment arrives after the order has expired, it is refunded once", async () => {
    await sistem.pesan("K7", { batasBayar: "1s" });
    await sistem.selesai("K7");
    const pembayaran = await sistem.bayarLangsung("K7");
    const refund = `refund-${pembayaran.id}`;
    await sistem.tunggu(async () => expect(await sistem.status(refund)).toMatchObject({ status: "completed" }));

    // The payment service did not get the answer and reports the payment again. The shop finds the refund that has ended.
    const { client } = sistem.cluster;
    await sistem.laporkan(pembayaran);
    expect((await client.list({ workflowId: refund })).runs).toHaveLength(1);

    // The refund service does not rely on that: a second refund run calls it again, and no money moves.
    const kedua = await client.start(refundTerlambat, { workflowId: refund, taskQueue: TASK_QUEUE, input: pembayaran });
    await kedua.result({ timeoutMs: 20_000 });
    expect((await client.list({ workflowId: refund })).runs).toHaveLength(2);
    expect(await sistem.panggilan("K7", "pembayaran/refund")).toBe(2);
    expect((await sistem.efek("K7")).filter((e) => e === "pembayaran/refund")).toHaveLength(1);
    expect(await sistem.efek("K7")).not.toContain("tiket/terbitkan");
  });

  test("an order that is sent again after its end is not carried out again", async () => {
    await sistem.pesan("K8", { batasBayar: "200ms" });
    await sistem.selesai("K8");
    const efek = await sistem.efek("K8");
    await sistem.pesan("K8", { batasBayar: "200ms" });
    expect(await sistem.status("K8")).toMatchObject({ status: "completed", hasil: { status: "kedaluwarsa" } });
    expect((await sistem.cluster.client.list({ workflowId: "K8" })).runs).toHaveLength(1);
    expect(await sistem.efek("K8")).toEqual(efek);
  });
});

describe("the bus ticket example without its servers and workers", () => {
  let sistem: Sistem;
  beforeAll(async () => {
    sistem = await Sistem.mulai();
  });
  afterAll(async () => {
    await sistem.cluster.destroy();
  });

  test("case 6: all servers and workers are killed after the payment, there is no second bill or ticket", async () => {
    await sistem.perilaku("K6", { tiket: "lambat" });
    await sistem.pesan("K6");
    await sistem.bayar("K6");
    // The worst moment: the ticket exists, but nobody in Estafet knows it yet.
    await sistem.tunggu(async () => expect(await sistem.efek("K6")).toContain("tiket/terbitkan"));
    const mati = await Promise.all([...sistem.cluster.servers, ...sistem.workers].map(async (p) => p.kill()));
    expect(mati).toEqual(Array(4).fill({ code: null, signal: "SIGKILL" }));

    await sistem.cluster.startServer(0);
    expect((await sistem.status("K6")).status).toBe("running");
    sistem.mulaiWorker();
    expect(await sistem.selesai("K6")).toMatchObject({ hasil: { status: "terbit", dikirimLewat: "whatsapp" } });

    expect(await sistem.panggilan("K6", "tiket/terbitkan"), "the call was repeated").toBe(2);
    const { panggilan } = await sistem.catatan("K6");
    const kunci = new Set(panggilan.filter((c) => c.operasi === "tiket/terbitkan").map((c) => c.kunci));
    expect(kunci.size, "with the same idempotency key").toBe(1);
    expect(await sistem.efek("K6")).toEqual([
      "kursi/kunci",
      "pembayaran/tagihan",
      "pembayaran/bayar",
      "tiket/terbitkan",
      "whatsapp/kirim",
    ]);
  });
});
