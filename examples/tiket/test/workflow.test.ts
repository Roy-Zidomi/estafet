// The rules of the ticket sale, without a server. Time is skipped, so 15 minutes take no time.
import { ActivityError, RunCancelledError, RunClosedError, RunFailedError } from "@estafet/sdk";
import { fake, startTestRun, type TestRun } from "@estafet/sdk/testing";
import { describe, expect, test } from "vitest";

import { buatTagihan, kirimSms, kirimWhatsApp, kunciKursi, lepasKursi, refund, terbitkanTiket } from "../src/activities.ts";
import {
  pembayaranDiterima,
  pesanTiket,
  refundTerlambat,
  type HasilPesanan,
  type Pembayaran,
  type Pesanan,
} from "../src/workflow.ts";

const pesanan: Pesanan = {
  nomor: "BUS-1",
  perjalanan: "Jakarta-Semarang",
  kursi: "7A",
  harga: 150_000,
  telepon: "0812",
  batasBayar: "15m",
};
const bayar = (id: string): Pembayaran => ({ id, pesanan: pesanan.nomor, jumlah: pesanan.harga });

/** Called before and after the effect of every attempt. An error after it means that the answer got lost. */
type Gangguan = (langkah: string, saat: "sebelum" | "sesudah") => void;

/** The outside world in memory. It honours idempotency keys and remembers what really happened. */
class Dunia {
  readonly efek: string[] = [];
  readonly #kunci = new Set<string>();
  readonly run: TestRun<HasilPesanan>;
  readonly #terlambat: (p: Pembayaran) => Promise<void>;

  constructor(gangguan: Gangguan = () => undefined) {
    const lakukan = (langkah: string, ctx: { idempotencyKey: string }, kunci = ctx.idempotencyKey): void => {
      gangguan(langkah, "sebelum");
      if (!this.#kunci.has(kunci)) this.efek.push(langkah);
      this.#kunci.add(kunci);
      gangguan(langkah, "sesudah");
    };
    const activities = [
      fake(kunciKursi, (_, ctx) => lakukan("kunci kursi", ctx)),
      fake(buatTagihan, (_, ctx) => lakukan("tagihan", ctx)),
      fake(terbitkanTiket, (isi, ctx) => {
        lakukan(`tiket untuk ${isi.pembayaran}`, ctx);
        return { nomor: "TKT-1", pesanan: isi.pesanan, kursi: isi.kursi };
      }),
      fake(lepasKursi, (_, ctx) => lakukan("lepas kursi", ctx)),
      fake(refund, (isi, ctx) => lakukan(`refund ${isi.pembayaran}`, ctx, `refund ${isi.pembayaran}`)),
      fake(kirimWhatsApp, (_, ctx) => lakukan("whatsapp", ctx)),
      fake(kirimSms, (_, ctx) => lakukan("sms", ctx)),
    ];
    this.run = startTestRun(pesanTiket, { input: pesanan, activities });
    this.#terlambat = async (p) => startTestRun(refundTerlambat, { input: p, activities }).result();
  }

  /** What the shop does when the payment service reports a payment. */
  async terimaPembayaran(p: Pembayaran): Promise<void> {
    try {
      this.run.signal(pembayaranDiterima, p, { signalId: p.id });
    } catch (error) {
      if (!(error instanceof RunClosedError)) throw error;
      await this.#terlambat(p);
    }
  }
}

const gagalTerus =
  (langkah: string, error: Error): Gangguan =>
  (l, saat) => {
    if (saat === "sebelum" && l.startsWith(langkah)) throw error;
  };
const ditolak = new ActivityError("ditolak", { type: "TiketDitolak", retryable: false });

describe("the seven cases", () => {
  test("1. a payment in time: the ticket is issued and delivered", async () => {
    const { run, efek } = new Dunia();
    await run.advance("14m");
    run.signal(pembayaranDiterima, bayar("p1"));
    expect(await run.result()).toMatchObject({ status: "terbit", dikirimLewat: "whatsapp" });
    expect(efek).toEqual(["kunci kursi", "tagihan", "tiket untuk p1", "whatsapp"]);
  });

  test("2. no payment for 15 minutes: the seat is released", async () => {
    const { run, efek } = new Dunia();
    expect(await run.result()).toEqual({ status: "kedaluwarsa" });
    expect(run.now.toISOString()).toBe("2026-01-01T00:15:00.000Z");
    expect(efek).toEqual(["kunci kursi", "tagihan", "lepas kursi"]);
  });

  test("3. no ticket can be issued: the money goes back first, then the seat is released", async () => {
    const { run, efek } = new Dunia(gagalTerus("tiket", ditolak));
    await run.settle();
    run.signal(pembayaranDiterima, bayar("p1"));
    await expect(run.result()).rejects.toMatchObject({ name: "RunFailedError", type: "TiketDitolak" });
    expect(efek).toEqual(["kunci kursi", "tagihan", "refund p1", "lepas kursi"]);
  });

  test("4. WhatsApp keeps failing: SMS is used, and the ticket stays valid", async () => {
    const { run, efek } = new Dunia(gagalTerus("whatsapp", new Error("mati")));
    await run.settle();
    run.signal(pembayaranDiterima, bayar("p1"));
    expect(await run.result()).toMatchObject({ status: "terbit", dikirimLewat: "sms" });
    expect(efek).toEqual(["kunci kursi", "tagihan", "tiket untuk p1", "sms"]);
  });

  test("4b. even if no message arrives, the ticket stays valid", async () => {
    const { run, efek } = new Dunia((l, saat) => {
      if (saat === "sebelum" && (l === "whatsapp" || l === "sms")) throw new Error("mati");
    });
    await run.settle();
    run.signal(pembayaranDiterima, bayar("p1"));
    expect(await run.result()).toMatchObject({ status: "terbit", dikirimLewat: "belum terkirim" });
    expect(efek).toEqual(["kunci kursi", "tagihan", "tiket untuk p1"]);
  });

  test("5. the same payment is reported twice: one ticket. A second payment is refunded", async () => {
    const dunia = new Dunia();
    await dunia.run.settle();
    for (const id of ["p1", "p1", "p2"]) await dunia.terimaPembayaran(bayar(id));
    expect(await dunia.run.result()).toMatchObject({ status: "terbit" });
    expect(dunia.efek).toEqual(["kunci kursi", "tagihan", "tiket untuk p1", "whatsapp", "refund p2"]);
  });

  test("7. a payment for a closed order goes back in a run of its own", async () => {
    const dunia = new Dunia();
    await dunia.run.result();
    await dunia.terimaPembayaran(bayar("p1"));
    expect(dunia.efek).toEqual(["kunci kursi", "tagihan", "lepas kursi", "refund p1"]);
  });
});

describe("cancelling an order", () => {
  test("before the payment: the seat is released", async () => {
    const { run, efek } = new Dunia();
    await run.advance("1m");
    run.cancel();
    await expect(run.result()).rejects.toBeInstanceOf(RunCancelledError);
    expect(efek).toEqual(["kunci kursi", "tagihan", "lepas kursi"]);
  });

  test("while the ticket is being issued: too late, the customer gets the ticket", async () => {
    const dunia: Dunia = new Dunia((langkah) => {
      if (langkah.startsWith("tiket")) dunia.run.cancel();
    });
    await dunia.run.settle();
    dunia.run.signal(pembayaranDiterima, bayar("p1"));
    expect(await dunia.run.result()).toMatchObject({ status: "terbit", dikirimLewat: "whatsapp" });
    expect(dunia.efek).not.toContain("refund p1");
  });
});

test("a seat that is already taken: the run fails with the reason", async () => {
  const { run, efek } = new Dunia(
    gagalTerus("kunci", new ActivityError("Kursi 7A sudah dipesan", { type: "KursiTerisi", retryable: false })),
  );
  await expect(run.result()).rejects.toMatchObject({ type: "KursiTerisi" });
  expect(efek).toEqual(["lepas kursi"]);
});

test("the answer to the seat request gets lost, and then the order is cancelled: the seat is released all the same", async () => {
  const dunia: Dunia = new Dunia((langkah, saat) => {
    if (langkah === "kunci kursi" && saat === "sesudah") {
      dunia.run.cancel();
      throw new Error("the connection broke");
    }
  });
  await expect(dunia.run.result()).rejects.toBeInstanceOf(RunCancelledError);
  expect(dunia.efek).toEqual(["kunci kursi", "lepas kursi"]);
});

test("whatever happens, and whenever: every payment ends as exactly one ticket or one refund", async () => {
  const akhir = { terbit: 0, kedaluwarsa: 0, gagal: 0, dibatalkan: 0, refund: 0 };
  for (let seed = 1; seed <= 3_000; seed++) {
    const acak = pengacak(seed);
    const peluang = { gagal: acak() * 0.4, sela: acak() * 0.3, tolak: acak() * 0.3 };
    const dibayar = new Set<string>();
    const tunggu: Promise<void>[] = [];
    // Payments and cancellations arrive in the middle of steps, too.
    const sela = (): void => {
      if (dunia.efek.includes("tagihan") && acak() < 0.7) {
        const id = `p${Math.ceil(acak() * 3)}`;
        dibayar.add(id);
        tunggu.push(dunia.terimaPembayaran(bayar(id)));
      } else if (acak() < 0.3 && dunia.run.status === "running") {
        dunia.run.cancel();
      }
    };
    const dunia: Dunia = new Dunia((langkah, saat) => {
      if (acak() < peluang.sela) sela();
      if (langkah.startsWith("tiket") && saat === "sebelum" && acak() < peluang.tolak && !dunia.efek.includes(langkah)) {
        throw ditolak;
      }
      if (acak() < peluang.gagal) throw new Error("gangguan");
    });
    for (let i = 0; i < 6; i++) {
      await dunia.run.advance(Math.floor(acak() * 300_000));
      if (acak() < 0.4) sela();
    }
    const hasil = await dunia.run.result().catch((error: unknown) => error);
    if (acak() < 0.3) sela(); // after the end
    // A step of a refund run can bring another payment, so the list can still grow.
    for (let t = tunggu.shift(); t; t = tunggu.shift()) await t;

    const jumlah = (awal: string): number => dunia.efek.filter((e) => e.startsWith(awal)).length;
    const catatan = `seed ${seed}: ${dunia.efek.join(", ")}`;
    for (const id of dibayar) expect(jumlah(`tiket untuk ${id}`) + jumlah(`refund ${id}`), catatan).toBe(1);
    expect(jumlah("tiket"), catatan).toBeLessThanOrEqual(1);
    expect(jumlah("lepas kursi"), catatan).toBe(1 - jumlah("tiket"));
    // Both messages are possible: the answer of WhatsApp can get lost every time.
    expect(jumlah("whatsapp"), catatan).toBeLessThanOrEqual(jumlah("tiket"));
    expect(jumlah("sms"), catatan).toBeLessThanOrEqual(jumlah("tiket"));

    akhir.refund += jumlah("refund");
    if (hasil instanceof RunCancelledError) akhir.dibatalkan++;
    else if (hasil instanceof RunFailedError) akhir.gagal++;
    else akhir[(hasil as HasilPesanan).status]++;
  }
  console.info(`3000 random orders: ${JSON.stringify(akhir)}`);
  for (const [nama, n] of Object.entries(akhir))
    expect(n, `"${nama}" happens often enough to mean something`).toBeGreaterThan(50);
});

/** Random numbers that are the same for the same seed (mulberry32). */
function pengacak(seed: number): () => number {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), a | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}
