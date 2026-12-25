# Belajar Estafet

Panduan ini menjelaskan bagian inti Estafet, letak kodenya, dan alasan di baliknya. Bacalah berurutan sambil membuka kodenya.
Di akhir ada 20 pertanyaan wawancara beserta jawabannya.

## 1. Gagasan intinya

Bayangkan proses tiket bus: kunci kursi, tunggu pembayaran, terbitkan tiket, kirim WhatsApp. Kalau prosesnya mati setelah pembayaran,
siapa yang tahu harus lanjut dari mana?

Estafet menjawabnya dengan satu aturan: **run adalah riwayatnya**. Setiap keputusan dan setiap hasil ditulis sebagai event di PostgreSQL.
Worker mana pun bisa membaca riwayat itu, menjalankan ulang fungsi workflow dari awal, dan memakai hasil yang sudah tercatat. Langkah yang
sudah selesai tidak dikerjakan lagi. Begitu kode sampai di langkah yang belum ada di riwayat, dari situlah ia melanjutkan.

Contoh riwayat run yang mati setelah kursi terkunci:

```text
1 RunStarted
2 WorkflowTaskCompleted   worker sudah melihat event 1, lalu memutuskan:
3 ActivityScheduled       kunciKursi
4 ActivityCompleted       kursi 12A
```

Worker baru menjalankan fungsinya dari baris pertama. `ctx.activity(kunciKursi, ...)` langsung memberi "kursi 12A" dari event 4, tanpa
memanggil layanan kursi. Baris berikutnya belum ada di riwayat, jadi menjadi perintah baru.

## 2. Peta kode

| Bagian | Yang dikerjakan | Mulai baca dari |
| --- | --- | --- |
| Kontrak | Pesan gRPC untuk klien dan worker | [proto/estafet/v1](../proto/estafet/v1) |
| Penyimpanan | Transaksi, kunci baris, SQL | [store.go](../server/store/store.go), fungsi `InRunTx` |
| Aturan run | Apa akibat setiap operasi terhadap run | [workflow_tasks.go](../server/engine/workflow_tasks.go), fungsi `CompleteWorkflowTask` |
| Activity | Hasil, percobaan ulang, heartbeat | [activity_tasks.go](../server/engine/activity_tasks.go) |
| Signal dan pembatalan | Pesan dari luar | [control.go](../server/engine/control.go) |
| Pekerjaan berkala | Timer jatuh tempo, lease habis | [background.go](../server/engine/background.go), [timer.go](../server/timer/timer.go) |
| Long polling | Membangunkan poller yang menunggu | [hub.go](../server/api/hub.go) |
| Replay | Menjalankan ulang kode dan mencocokkannya | [execution.ts](../sdk-ts/src/execution.ts), fungsi `decide` |
| Worker | Mengambil task, menjalankan, melapor | [worker.ts](../sdk-ts/src/worker.ts) |
| Penjaga determinisme | `Date.now`, `Math.random`, `setTimeout` | [guards.ts](../sdk-ts/src/guards.ts) |
| Contoh nyata | Workflow tiket bus | [workflow.ts](../examples/tiket/src/workflow.ts) |
| Uji kekacauan | Merusak semuanya, lalu memeriksa | [world.go](../chaos/world.go), [check.go](../chaos/check/check.go) |

## 3. Penyimpanan: satu transaksi, satu kunci lebih dulu

Setiap perubahan run melewati `InRunTx`. Urutannya selalu sama:

1. `SELECT ... FROM runs WHERE id = $1 FOR UPDATE`. Semua penulis untuk run yang sama jadi antre.
2. Baca jam PostgreSQL *setelah* kunci didapat, karena menunggu kunci bisa lama.
3. Kumpulkan perubahan: event, task, timer, nomor event berikutnya.
4. Tulis semuanya dan commit. Balasan sukses baru dikirim sesudah itu.

Karena kunci `runs` selalu diambil pertama, dua transaksi tidak mungkin saling menunggu secara melingkar. Karena nomor event dibagikan
di bawah kunci itu, tidak ada celah dan tidak ada duplikat.

## 4. Lease dan fencing

Task diambil dengan `FOR UPDATE SKIP LOCKED`: baris yang sedang dikunci dilewati, jadi poller tidak saling menunggu. Pengambilnya
mendapat *lease*: token acak dan batas waktu.

Bahayanya ada di worker yang membeku. Ia mengambil task, berhenti 10 detik, sementara worker lain mengambil alih. Lalu ia bangun dan
mengirim hasilnya. Fungsi `leasedTask` di [workflow_tasks.go](../server/engine/workflow_tasks.go) menolaknya: token harus cocok **dan**
belum kedaluwarsa menurut jam PostgreSQL. Pemeriksaan itu berjalan di transaksi yang sama dengan pencatatan hasil, jadi tidak ada sela di
antaranya. Inilah yang disebut *fencing*.

Untuk activity, lease sekaligus menjadi batas waktu. Dari luar, worker mati, worker membeku, dan jaringan putus terlihat sama: tidak ada
kabar sampai waktunya habis.

## 5. Workflow task dan replay

Sesuatu terjadi (activity selesai, timer berbunyi, signal masuk), lalu server membuat satu workflow task. Worker mengambilnya, memutar
ulang riwayat, dan mengirim perintah baru. Tiga hal yang perlu dipahami:

- **Pencocokan.** Setiap keputusan kode dibandingkan dengan riwayat. Bila berbeda, workflow task gagal dengan nomor event, yang diharapkan,
  dan yang ditemukan. Run tetap terbuka dan lanjut setelah kodenya diperbaiki.
- **Event yang belum terlihat.** Worker menyebut event terakhir yang ia lihat. Bila ada yang lebih baru, server menolak penutupan run.
- **Batas keputusan.** `WorkflowTaskCompleted` menyimpan `lastSeenEventId`. Tanpa itu, replay tidak tahu apa yang sudah terlihat saat
  keputusan dibuat, dan signal yang baru masuk bisa hilang. Ceritanya ada di [ADR 0001](adr/0001-decision-boundaries.md).

## 6. Timer, signal, dan pembatalan

Timer hanyalah baris di tabel. Semua server memindainya lima kali per detik. Yang menang adalah yang lebih dulu mendapat kunci run; yang
lain melihat timernya sudah tidak `pending`. Tidak ada pemimpin, jadi tidak ada yang perlu digantikan bila satu server mati.

Signal dan timer bisa datang bersamaan. Pemenangnya ditentukan nomor event di riwayat, jadi hasilnya sama di setiap replay.

Pembatalan tidak menghentikan kode di sembarang tempat. Kode mendapat `CancelledError` di titik `ctx` berikutnya, sehingga saga sempat
membatalkan langkah yang sudah terjadi.

## 7. Notifikasi

`LISTEN/NOTIFY` hanya mempercepat. Setiap poller juga melihat basis data sendiri sekali per detik. Karena aturan itu dipegang dari awal,
notifikasi bisa dipindahkan ke luar transaksi ketika terbukti menjadi hambatan terbesar. Baca [ADR 0010](adr/0010-notifications-after-the-commit.md)
dan [BENCHMARK.md](BENCHMARK.md): ini contoh terbaik di proyek ini tentang mengukur dulu, baru memperbaiki.

## 8. Coba sendiri

1. `make demo`, lalu `make demo-crash`. Perhatikan layanan tiket dipanggil dua kali, tetapi tiketnya satu.
2. Buka run itu di dashboard dan cocokkan garis waktunya dengan bagian 5.
3. Di `leasedTask`, hapus syarat `HeldUnder`, lalu jalankan `make chaos`. Pemeriksa harus menemukan pelanggaran. Kembalikan kodenya.
4. Tukar dua langkah di workflow tiket sementara ada run yang terbuka, dan baca pesan errornya.

## 9. Dua puluh pertanyaan wawancara

**1. Masalah apa yang diselesaikan proyek ini?**
Proses berlangkah banyak yang menyentuh beberapa sistem tidak bisa dibungkus satu transaksi basis data. Kalau programnya mati di tengah,
keadaannya menggantung. Estafet menyimpan kemajuan di setiap langkah, sehingga worker lain bisa melanjutkan.

**2. Apakah ini exactly-once?**
Tidak, dan tidak ada sistem yang bisa menjanjikannya untuk efek di luar. Worker bisa mati setelah memanggil API pembayaran dan sebelum
melapor. Activity dieksekusi minimal satu kali; yang dicatat paling banyak satu kali adalah *hasilnya*. Efek luar terjadi sekali hanya bila
layanan luarnya menghormati kunci idempotensi.

**3. Kunci idempotensinya apa, dan kenapa tidak dibuat acak di activity?**
`run_id:activity_id`. Nilainya sama di semua percobaan. Kunci acak yang dibuat di dalam activity akan berbeda di setiap percobaan, jadi
tidak berguna.

**4. Kenapa PostgreSQL dipakai sebagai antrean, bukan Kafka atau Redis?**
Karena perubahan run dan pembuatan task harus terjadi bersama atau tidak sama sekali. Dengan dua sistem, ada saat ketika event sudah
tersimpan tetapi task-nya belum dikirim. Harganya: throughput dibatasi satu basis data.

**5. Apa guna `SKIP LOCKED`?**
Tanpa itu, semua poller mengincar baris tertua dan saling menunggu. Dengan itu, masing-masing mengambil baris bebas berikutnya.

**6. Apa itu fencing, dan kenapa batas waktu saja tidak cukup?**
Worker yang membeku tidak tahu waktunya sudah habis. Jadi yang menolak harus penyimpanannya, saat hasil dicatat. Token lama ditolak.

**7. Kenapa hasil yang terlambat ditolak walaupun belum ada worker lain yang mengambil task itu?**
Supaya aturannya tidak bergantung pada ramainya antrean. Kerugiannya, kadang hasil yang benar dibuang. Lihat [ADR 0003](adr/0003-lease-semantics.md).

**8. Jam siapa yang dipakai?**
Jam PostgreSQL untuk semua lease dan timer. Jam server bisa berbeda-beda, dan satu server yang jamnya maju akan membuat timer berbunyi
terlalu cepat.

**9. Bagaimana deadlock dihindari?**
Setiap transaksi yang mengubah run mengunci baris `runs` lebih dulu. Pengambilan task tidak mengunci run dan tidak pernah menunggu.

**10. Apa yang terjadi bila server mati tepat setelah commit, sebelum membalas?**
Pemanggil melihat error dan mengulang. Setiap panggilan punya kunci alami: `request_id`, `signal_id`, atau `lease_token`. Server
mengenalinya dan menjawab sukses tanpa menulis lagi. Diuji dengan SIGKILL sebelum dan sesudah setiap commit.

**11. Kenapa workflow harus deterministik?**
Karena kodenya dijalankan ulang. Kalau ia mengambil cabang lain, riwayatnya tidak cocok lagi. Karena itu waktu, angka acak, dan UUID
diambil dari `ctx`.

**12. Seberapa kuat penjaga determinismenya?**
`Date.now`, `Math.random`, dan `setTimeout` dicegat selama kode workflow berjalan. Itu bukan sandbox: membaca berkas atau variabel global
masih mungkin. Pencocokan dengan riwayat menjadi jaring kedua. Lihat [ADR 0005](adr/0005-determinism-guards.md).

**13. Kenapa tidak cukup memutar event satu per satu?**
Karena signal bisa hilang. Saat run hendak ditutup dan pembayaran masuk, server menolak penutupan. Tanpa batas keputusan yang tercatat,
worker berikutnya akan sampai ke keputusan "tidak ada pembayaran" lagi, dan kali ini diterima.

**14. Bagaimana signal dan timer yang bersaing diputuskan?**
Oleh nomor event. Siapa pun yang lebih dulu mendapat kunci run mendapat nomor lebih kecil. Diuji dengan 60 balapan, masing-masing 1.000 replay.

**15. Bagaimana saga bekerja bila kompensasinya sendiri mati di tengah?**
Kompensasi juga activity. Kemajuannya tercatat, jadi worker berikutnya melanjutkan dari kompensasi yang belum selesai.

**16. Kenapa kompensasi didaftarkan sebelum langkahnya, bukan sesudahnya?**
Permintaan mengunci kursi bisa berhasil tetapi jawabannya hilang. Bila kompensasi baru didaftarkan setelah sukses, kursi itu terkunci
selamanya. Jadi pelepasan didaftarkan dulu, dan layanan kursi menerima pelepasan untuk kunci yang belum pernah ada.

**17. Kenapa WhatsApp yang gagal tidak membatalkan tiket?**
Tiketnya sudah sah. Pengiriman punya penanganan error sendiri dan beralih ke SMS, di luar jangkauan saga.

**18. Bagaimana kamu tahu tesnya benar-benar menguji sesuatu?**
Dengan merusak kodenya di salinan terpisah dan melihat apakah tes gagal. Pemeriksa uji kekacauan juga diuji begitu: pelanggaran ditanam
satu per satu, dan fencing dimatikan di branch terpisah.

**19. Apa hambatan performa terbesar yang kamu temukan?**
`NOTIFY` di dalam transaksi. PostgreSQL memegang satu kunci global sampai commit-nya sampai di disk, jadi semua commit antre. Buktinya dari
`pg_locks` dan `pg_stat_activity`. Notifikasi dipindah ke setelah commit. Angkanya ada di [BENCHMARK.md](BENCHMARK.md).

**20. Apa keterbatasannya, dan apa yang akan kamu kerjakan berikutnya?**
Satu basis data membatasi throughput. Setiap putaran memutar ulang seluruh riwayat, jadi run yang panjang makin mahal. Run yang menerima
signal lebih cepat daripada kemampuannya memutuskan tidak bisa ditutup. Langkah berikutnya: cache sticky di worker supaya replay penuh tidak
selalu perlu, lalu versi kode workflow.
