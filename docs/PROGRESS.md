# Catatan kemajuan

Berkas ini dibaca pertama kali bila pengerjaan terputus. Isinya: yang sudah selesai, hasil tes, dan langkah berikutnya.

| Tahap | Status | Gerbang |
| --- | --- | --- |
| 0. Rancangan | selesai | Setiap jaminan punya mekanisme dan rencana tes: [ARCHITECTURE.md](ARCHITECTURE.md), [REQUIREMENTS.md](REQUIREMENTS.md) |
| 1. Inti satu worker | selesai | Workflow lima langkah selesai walaupun worker di-SIGKILL di 33 titik berbeda: 33/33 lulus |
| 2. Banyak worker dan server | selesai | 3 server dan 10 worker: 900 activity, 0 hasil tercatat ganda, 212 hasil terlambat ditolak |
| 3. Timer, signal, pembatalan, kompensasi | selesai | 25 timer selamat dari matinya semua server; 60 balapan signal dan timer, masing-masing 1.000 replay, hasilnya selalu sama |
| 4. Tiket bus dan dashboard | berikutnya | |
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

## Tahap 2: Banyak worker dan server

Selesai:

- Heartbeat, batas antre-sampai-mulai, percobaan ulang, dan pemindai yang berjalan di semua server tanpa pemimpin
  ([ADR 0007](adr/0007-background-loops-without-a-leader.md), [ADR 0008](adr/0008-heartbeats-and-shutdown.md)).
- SDK: `ctx.heartbeat`, `ctx.signal`, `ctx.lastHeartbeat`, dan penghentian yang rapi saat SIGTERM.
- Metrik Prometheus di `/metrics` dan jejak OpenTelemetry. Satu run menjadi satu trace.

Hasil tes (PostgreSQL asli lewat testcontainers):

| Tes | Hasil |
| --- | --- |
| Gerbang: 3 server dan 10 worker, 2 server dan 2 worker di-SIGKILL di tengah jalan | 900 activity, 1.234 percobaan, 212 hasil terlambat ditolak, 0 tercatat ganda (lihat ralat) |
| Gerbang: hasil dari lease lama ditolak | `TestJ5_M04_*` lulus |
| Server di-SIGKILL tepat sebelum dan sesudah commit, lalu panggilan diulang | 26/26 titik lulus |
| Seluruh tes SDK | 84/84 lulus |
| `go test -race ./server/...` | lulus |

**Ralat (ditemukan di Tahap 3).** Gerbang ini awalnya lebih lemah daripada yang tertulis. Alat bantu tes memberi indeks yang sama ke tiga
server yang dimulai bersamaan, sehingga worker hanya mengenal satu server, dan perintah mematikan server kedua diam-diam tidak berbuat
apa-apa. Alat bantunya sudah diperbaiki: server yang tidak ada langsung menghasilkan error, dan tesnya memeriksa lewat metrik bahwa
ketiga server benar-benar membagikan task. Angka di tabel berasal dari versi yang sudah benar. Versi itu lulus di 8 kali
pengujian; satu kali lainnya tidak sempat mulai karena port tesnya bentrok, dan pemilihan port itu juga sudah diperbaiki.

Tes diuji balik dengan merusak kode di salinan terpisah. Dari 15 kerusakan, 14 tertangkap; tanpa fencing, misalnya, gerbang 2 langsung
gagal. Satu tidak tertangkap: kueri pemindai yang ikut memilih task yang sedang dipegang. Itu tidak berbahaya, karena engine memeriksa
ulang setiap baris di bawah kunci run.

Bug yang ditemukan:

- Worker yang semua slotnya terpakai tidak pernah memulai masa tenggang SIGTERM, karena loop polling menunggu slot kosong.
- Pengecekan ulang pada batas antre-sampai-mulai tidak dijaga tes apa pun. Tes balapannya ditambahkan.
- Tes heartbeat yang memakai jeda puluhan milidetik gagal saat mesin sibuk. Sekarang waktunya dimajukan lewat basis data.

## Tahap 3: Timer, signal, pembatalan, kompensasi

Selesai:

- Server: timer sebagai baris di PostgreSQL, signal dengan `signal_id`, dan pembatalan yang berhenti di titik aman.
- SDK: `ctx.sleep`, `ctx.waitForSignal`, `ctx.pollSignal`, `ctx.shield`, `ctx.saga`, `run.signal`, dan `run.cancel`.
- Alat uji `@estafet/sdk/testing`: menjalankan workflow di memori dengan waktu yang bisa dilompati, dan memutar ulang berkas riwayat.

Hasil tes (PostgreSQL asli lewat testcontainers):

| Tes | Hasil |
| --- | --- |
| Gerbang: 20 timer jatuh tempo saat ketiga server mati, 5 timer sesudahnya | 25/25 berbunyi satu kali setelah server menyala, tidak ada yang terlalu cepat |
| Gerbang: signal dan timer berebut tanpa worker, lalu riwayatnya diputar ulang 1.000 kali per run | 60/60 sama; di pengujian ini timer menang 11 kali dan signal 49 kali |
| Signal yang datang saat run ditutup | 395 signal terkonfirmasi, 125 penutupan ditolak, 0 signal hilang |
| Riwayat di memori dibandingkan dengan server asli | sama pada 4 skenario |
| Server di-SIGKILL tepat sebelum dan sesudah commit, lalu panggilan diulang | 34/34 titik lulus |
| Seluruh tes SDK | 126/126 lulus |
| `go test -race ./server/...` | lulus |

Diuji balik dengan 14 kerusakan di SDK: semuanya tertangkap. Di server, 8 dari 10 kerusakan tertangkap. Dua sisanya sama-sama melewatkan satu
dari dua pengecekan waktu timer; bila keduanya dimatikan, tes J-4 gagal karena timer berbunyi terlalu cepat.

Bug dan keterbatasan yang ditemukan:

- Workflow yang menangkap `CancelledError` di dalam loop dan terus memanggil `ctx` akan membekukan seluruh worker. SDK sekarang menghentikannya
  dengan pesan yang jelas.
- `TestRun` baru memproses signal setelah activity yang sedang berjalan selesai, tidak seperti server asli. Tes kesesuaian menemukannya.
- Run yang menerima signal lebih cepat daripada kemampuannya memutuskan tidak bisa ditutup, karena selalu ada signal yang belum dilihat. Itu
  akibat langsung dari aturan yang melindungi signal, dan dicatat sebagai keterbatasan di [ARCHITECTURE.md](ARCHITECTURE.md#limits).

Langkah berikutnya: Tahap 4, dimulai dari layanan tiruan dan workflow tiket di `examples/tiket`.
