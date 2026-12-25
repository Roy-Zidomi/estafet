# Catatan kemajuan

Berkas ini dibaca pertama kali bila pengerjaan terputus. Isinya: yang sudah selesai, hasil tes, dan langkah berikutnya.

| Tahap | Status | Gerbang |
| --- | --- | --- |
| 0. Rancangan | selesai | Setiap jaminan punya mekanisme dan rencana tes: [ARCHITECTURE.md](ARCHITECTURE.md), [REQUIREMENTS.md](REQUIREMENTS.md) |
| 1. Inti satu worker | selesai | Workflow lima langkah selesai walaupun worker di-SIGKILL di 33 titik berbeda: 33/33 lulus |
| 2. Banyak worker dan server | berikutnya | |
| 3. Timer, signal, pembatalan, kompensasi | | |
| 4. Tiket bus dan dashboard | | |
| 5. Kekacauan dan beban | | |
| 6. Siap portofolio | | |

## Lingkungan kerja

Semua build dan tes berjalan di dev container (`.devcontainer/Dockerfile`): Go 1.27, Node 24, make, gcc, dan Docker CLI.
Host hanya perlu Docker. PostgreSQL untuk tes dibuat oleh testcontainers.

## Tahap 0: Rancangan

Selesai:

- Diagram komponen, skema basis data, daftar event, status run, dan urutan satu workflow task.
- Analisis kegagalan sebelum dan sesudah commit untuk setiap transaksi.
- Enam ADR untuk keputusan yang tidak diatur di permintaan awal.

Temuan penting: aturan "tolak penutupan run bila ada event baru" belum cukup untuk melindungi signal. Batas setiap keputusan harus
ikut tercatat di riwayat. Alasannya ada di [ADR 0001](adr/0001-decision-boundaries.md).

## Tahap 1: Inti satu worker

Selesai:

- Kontrak gRPC lengkap untuk semua tahap di `proto/`, beserta kode Go dan TypeScript hasil generator.
- Penyimpanan (`server/store`), aturan run (`server/engine`), API gRPC (`server/api`), dan satu binary (`server/cmd/estafet`).
- SDK: `workflow`, `activity`, `Worker`, `Client`, replay, dan penjaga determinisme.
- Lint, format, dan Makefile.

Hasil tes (PostgreSQL asli lewat testcontainers):

| Tes | Hasil |
| --- | --- |
| Gerbang: SIGKILL di 33 titik (5 activity × 3 dan 6 workflow task × 3) | 33/33 lulus |
| Seluruh tes SDK | 78/78 lulus |
| `go test -race ./server/...` | lulus |

Yang dipelajari:

- Tes `TestM03_APollThatWasGivenUpDoesNotKeepATask` awalnya tetap lulus walaupun kode yang diujinya dimatikan. Tes itu ditulis
  ulang sampai benar-benar gagal pada kode yang salah. Sejak itu, setiap tes penting diperiksa dengan mematikan kode yang dijaganya.
- Setelah SIGKILL, activity yang sedang dipegang baru diulang ketika lease-nya habis. Batas `startToClose` jadi menentukan
  seberapa cepat sistem pulih, dan itu dicatat di dokumentasi opsinya.
- Worker yang berhenti dulu menunggu 10 detik penuh karena timer sisa. Setelah diperbaiki, tes gerbang turun dari 46,6 ke 6,9 detik.

Langkah berikutnya: Tahap 2, dimulai dari heartbeat, lalu uji mati di sekitar setiap commit.
