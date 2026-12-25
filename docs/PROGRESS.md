# Catatan kemajuan

Berkas ini dibaca pertama kali bila pengerjaan terputus. Isinya: yang sudah selesai, hasil tes, dan langkah berikutnya.

| Tahap | Status | Gerbang |
| --- | --- | --- |
| 0. Rancangan | selesai | Setiap jaminan punya mekanisme dan rencana tes: [ARCHITECTURE.md](ARCHITECTURE.md), [REQUIREMENTS.md](REQUIREMENTS.md) |
| 1. Inti satu worker | berikutnya | |
| 2. Banyak worker dan server | | |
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

Langkah berikutnya: Tahap 1, dimulai dari kontrak gRPC dan migrasi basis data.
