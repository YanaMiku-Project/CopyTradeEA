# YanaMiku MT5 Local Trade Copier — Panduan

Dua EA native MQL5, satu VPS, dua instalasi MT5, komunikasi hanya lewat `FILE_COMMON`.

| File | Dipasang di | Login | Peran |
|---|---|---|---|
| `SourceMonitor.mq5` | MT5 Source (Broker A) | Investor password | Read-only, menerbitkan snapshot/event/status |
| `TradeCopier.mq5` | MT5 Destination (Broker B) | Trading password | Membaca file, mengeksekusi, menyimpan mapping |

## 1. Cara kerja teknis (berurutan)

**Source (timer `InpScanIntervalMs` + `OnTradeTransaction`)**
1. Terminal terhubung? Jika tidak, **tidak memindai** dan hanya menerbitkan `status.dat` = `DISCONNECTED` (terminal offline tidak boleh terlihat seperti "semua posisi tertutup").
2. Memindai semua posisi (kunci: `POSITION_IDENTIFIER`) dan pending order (kunci: ticket). Scan dianggap tidak valid jika jumlah berubah di tengah pemindaian, lalu diulang.
3. Membandingkan dengan keadaan sebelumnya dan membuat event bernomor urut: `POS_OPEN`, `POS_CLOSE`, `POS_PARTIAL`, `POS_VOLUME`, `POS_MODIFY` (SL/TP), `ORD_OPEN`, `ORD_MODIFY`, `ORD_DELETE`, `ORD_FILLED`.
4. Posisi/order yang hilang **tidak langsung dianggap tertutup**. Harus dibuktikan lewat history deal/order, atau menunggu `InpMissingConfirmSec`.
5. Menulis berurutan: `events.dat` → `snapshot.dat` → `status.dat` (heartbeat). Semua tulis lewat file sementara `.tmp` lalu `FileMove` (atomic), dan setiap file punya baris `END|jumlah|checksum`.
6. Membaca `mapping.dat` dari Destination untuk mengetahui sequence terakhir yang sudah dikonfirmasi (ACK). Event hanya dibuang dari jurnal setelah di-ACK.
7. Saat restart, jurnal dan snapshot terakhir dipulihkan dari file, sehingga perubahan yang terjadi saat EA mati tetap menjadi event.

**Destination (timer `InpSyncIntervalMs`)**
1. Membaca `status.dat` → menentukan Source online/andal atau tidak (heartbeat lebih lama dari `InpSourceTimeoutSec` = offline).
2. Membaca `snapshot.dat` dan `events.dat` bila sequence berubah. File kosong/rusak/checksum salah/versi beda **ditolak**, data lama dipertahankan, dan tidak ada aksi yang disimpulkan.
3. Memproses event dengan sequence di atas ACK, berurutan. Status per event: `PENDING → PROCESSING → SUCCESS / FAILED`, disimpan di `mapping.dat`. Retry sampai `InpMaxRetry` dengan jeda `InpRetryIntervalMs`.
4. Anti-duplikat sebelum membuka transaksi, tiga lapis:
   - baris mapping (Source ID → ticket Destination) sudah ada;
   - posisi/order live di Destination dengan **tag** komentar `YMP<ident>` / `YMO<ticket>` dan magic `InpCopyMagicNumber`;
   - *write-ahead intent* di `mapping.dat` yang ditulis **sebelum** order dikirim. Jika crash terjadi setelah order terkirim, intent dicocokkan dengan posisi live dan history deal sebelum order apa pun dikirim ulang.
5. Rekonsiliasi tiap `InpReconcileIntervalSec`, **hanya jika** Source online, snapshot segar, dan tidak ada event tertunda. Isinya: membuka yang kurang, menyamakan volume dan SL/TP, memperbarui pending, menutup salinan yang Source-nya sudah tidak ada (jika `InpReconcileClose=true`).
6. Jika Source offline atau file tidak ada: **tidak ada penutupan massal**. Status menjadi `WAIT_SOURCE`, event tetap menunggu.
7. Posisi Destination yang ditutup sendiri (SL/TP/manual/stop-out) **tidak dibuka ulang**; baris mapping menjadi tombstone.

## 2. Struktur folder

```
<Common Data Folder>\Files\YanaMikuCopier\
    snapshot.dat      ditulis Source   (posisi + pending terkini)
    events.dat        ditulis Source   (jurnal event belum di-ACK)
    status.dat        ditulis Source   (heartbeat, status)
    mapping.dat       ditulis Destination (mapping, intent, status event, ACK)
    status_dest.dat   ditulis Destination (heartbeat Destination)
```

Common Data Folder (biasanya `C:\Users\<user>\AppData\Roaming\MetaQuotes\Terminal\Common`) dibagi bersama oleh semua instalasi MT5 pada Windows user yang sama. Setiap file hanya punya **satu penulis**, sehingga tidak ada rebutan tulis.

## 3. Instalasi di satu VPS

1. Pasang dua MT5 di folder berbeda, misalnya `C:\MT5_Source` dan `C:\MT5_Dest` (pakai *portable mode* atau installer terpisah). **Keduanya harus dijalankan oleh Windows user yang sama** agar Common folder sama.
2. Di MT5 Source: login akun Broker A dengan **Investor password**. Di MT5 Destination: login akun Broker B dengan **Trading password**.
3. Salin `SourceMonitor.mq5` ke `MQL5\Experts\` di MT5 Source, dan `TradeCopier.mq5` ke `MQL5\Experts\` di MT5 Destination. Buka masing-masing di MetaEditor, tekan **F7 (Compile)**.
4. Di Destination: *Tools → Options → Expert Advisors* → centang **Allow Algo Trading**, lalu pastikan tombol **Algo Trading** di toolbar hijau. Di Source, Algo Trading juga harus aktif agar EA berjalan (EA tidak mengirim order).
5. Di Market Watch Destination pastikan simbol yang akan di-copy tersedia (suffix/prefix broker benar).
6. Pasang **SourceMonitor** pada satu chart apa saja di Source, lalu **TradeCopier** pada satu chart di Destination. Jangan pasang EA ini lebih dari sekali per terminal.
7. Agar bertahan setelah VPS restart: set kedua MT5 start otomatis (Task Scheduler / Startup), dan aktifkan auto-login (*Save account information*).

## 4. Konfigurasi input

**TradeCopier**

| Input | Fungsi |
|---|---|
| `InpCopierEnabled` | `false` = jeda total (tidak ada eksekusi) |
| `InpLotMultiplier` | Lot Destination = lot Source × multiplier (dipakai jika `InpFixedLot=0`) |
| `InpFixedLot` | >0: lot tetap per posisi Source; saat partial close dihitung proporsional |
| `InpCopySL` / `InpCopyTP` | Salin SL / TP |
| `InpCopyPendingOrders` | Salin pending order |
| `InpCopyPartialClose` | Ikuti partial close Source |
| `InpCopyMarketPositions` | Salin posisi market |
| `InpCopyMagicNumber` | Magic untuk semua order Destination. **Harus unik**, jangan dipakai EA lain di akun Destination |
| `InpSourceMagicFilter` | 0 = semua; selain 0 = hanya magic Source itu |
| `InpSymbolPrefix` / `InpSymbolSuffix` | Ditambahkan ke nama simbol Destination, misalnya suffix `m` |
| `InpSourceStripPrefix` / `InpSourceStripSuffix` | Dibuang dari simbol Source sebelum prefix/suffix Destination ditambahkan (opsional) |
| `InpSyncIntervalMs` | Interval timer Destination |
| `InpRetryIntervalMs`, `InpMaxRetry` | Jeda dan jumlah retry |
| `InpMaxSlippagePoints` | Deviation order market |
| `InpMaxSpreadPoints` | Tolak entry market jika spread melebihi nilai ini (0 = nonaktif) |
| `InpSourceTimeoutSec` | Heartbeat Source lebih tua dari ini dianggap offline |
| `InpReconcileIntervalSec` | Interval rekonsiliasi |
| `InpReconcileClose` | Tutup salinan yang Source-nya sudah hilang (hanya saat Source andal) |
| `InpSyncExistingOnStart` | `true`: posisi yang sudah ada di Source saat start pertama ikut disalin. `false`: diabaikan, hanya transaksi baru |
| `InpResetOnSourceChange` | Izinkan ganti akun Source (mapping direset, tidak ada posisi ditutup) |
| `InpLogEnabled` | Log rinci di tab Experts |

**SourceMonitor**: `InpScanIntervalMs` (default 200), `InpHeartbeatMs`, `InpForceSnapshotSec`, `InpMissingConfirmSec`, `InpMaxJournalEvents`, `InpLogEnabled`.

Panduan awal: mulai dengan `InpLotMultiplier` kecil (misalnya 0.1) dan `InpSyncExistingOnStart=false` sampai Anda yakin.

## 5. Prosedur pengujian (gunakan akun demo dulu)

1. Pasang kedua EA. Di chart Source harus muncul `Communication Status: OK - destination RUNNING`. Di Destination, `Source Connection Status: ONLINE`.
2. **Open BUY/SELL** di Source → posisi muncul di Destination dengan lot sesuai, komentar `YMP<id>`.
3. **Modify SL/TP** di Source → ikut berubah di Destination.
4. **Partial close** → volume Destination turun proporsional.
5. **Full close** → posisi Destination tertutup.
6. **Pending order**: buat, ubah harga, hapus di Source → hal yang sama di Destination. Biarkan satu pending ter-trigger di Source: pending Destination yang belum ter-trigger akan diganti oleh posisi market.
7. **Restart Destination EA** saat ada posisi terbuka → tidak ada posisi ganda (periksa log `idempotent:`).
8. **Matikan SourceMonitor / MT5 Source** → Destination menampilkan OFFLINE dan **tidak menutup apa pun**. Hidupkan lagi → sinkron kembali.
9. **Ubah sesuatu di Source saat Destination mati**, lalu hidupkan Destination → rekonsiliasi menyamakan.
10. **Hapus `mapping.dat`** saat Destination mati lalu jalankan → mapping dibangun ulang dari tag di posisi live; tidak ada duplikat.
11. **Tutup posisi Destination secara manual** → tidak dibuka ulang oleh EA.
12. Uji simbol dengan suffix, lot di bawah minimum broker (log `SKIP`), dan spread tinggi (`InpMaxSpreadPoints`).

## 6. Hedging vs Netting

**Hedging**: setiap posisi Source punya posisi Destination sendiri. Identitas dipertahankan lewat tabel mapping, tag komentar, dan magic. Ini mode yang direkomendasikan.

**Netting** (satu posisi per simbol di Destination) — keterbatasan yang tidak bisa dihilangkan:
- Beberapa posisi Source pada simbol yang sama **otomatis tergabung** di Destination. Identitas per posisi tidak dapat dipertahankan; EA hanya menyamakan **volume neto** (jumlah BUY dikurangi SELL, setelah dikali multiplier). Peringatan ditampilkan jelas di chart (`NETTING ACCOUNT`, `Merged now`).
- SL/TP disalin hanya bila semua posisi Source pada simbol itu memiliki SL/TP sama; jika berbeda, SL/TP Destination tidak diubah.
- Pending order disalin satu-satu, tetapi saat terpicu akan ikut menggabung ke posisi neto.
- Posisi Source yang berlawanan arah akan saling mengurangi di Destination (hedge di Source menjadi flat di Destination).
- Pada Netting, penutupan manual di Destination dikoreksi kembali oleh rekonsiliasi ke volume neto Source.
- Jika Anda memerlukan identitas per posisi, gunakan akun Destination bertipe Hedging.

## 7. Batasan lain yang perlu diketahui

- **Tidak dapat dikompilasi/diuji di lingkungan ini.** MetaEditor tidak tersedia di sini, jadi target "0 error, 0 warning" belum terverifikasi oleh compiler. Saya memeriksa kurung/blok, signature API, dan konsistensi format file secara manual. Compile di MetaEditor lalu kirimkan pesan error/warning bila ada, dan saya perbaiki.
- Kopi bersifat *best-effort*: harga eksekusi, slippage, dan lot minimum berbeda antarbroker, sehingga hasil tidak identik dengan Source.
- Posisi yang volumenya setelah dikali multiplier lebih kecil dari lot minimum broker Destination **dilewati** (ada log `SKIP`), bukan dibulatkan naik.
- SL/TP yang melanggar stops level Destination saat entry: posisi dibuka tanpa SL/TP, lalu rekonsiliasi memasangnya ketika diizinkan.
- Timestamp memakai `TimeGMT()` di kedua sisi; jam VPS (Windows) harus akurat.
- Folder Common harus pada disk lokal yang sama; tidak untuk dua VPS terpisah.
- Jangan edit atau hapus file di `YanaMikuCopier\` secara manual saat EA berjalan.
