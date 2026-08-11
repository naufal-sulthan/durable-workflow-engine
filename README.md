# durable — Durable Workflow Engine

Engine orkestrasi proses bisnis panjang yang tahan restart. Kode workflow ditulis
sebagai fungsi Go biasa yang sekuensial dan *blocking*; engine menjamin setiap
langkah yang sudah selesai tidak pernah dijalankan ulang, meskipun prosesnya mati
di tengah jalan.

Nol dependency eksternal — hanya standard library. Satu binary, satu file WAL.

```
go test -race ./...      # 20 test, termasuk crash recovery & concurrent worker
go run ./cmd/orderdemo   # demo saga order fulfillment (CLI, log ke stdout)
go run ./cmd/webui       # dashboard web live di http://localhost:8080
```

## Masalah yang diselesaikan

Proses seperti `reserve → charge → tunggu konfirmasi gudang → kirim resi` biasanya
ditulis sebagai rantai cron + tabel status + retry manual. Yang rapuh bukan
langkah-langkahnya, tapi **posisi**: kalau server mati setelah `charge` tapi
sebelum status di-update, tidak ada yang tahu di mana proses berhenti.

Engine ini menghapus masalah itu dengan tidak pernah menyimpan posisi sama sekali.
Yang disimpan hanya *log kejadian*; posisi selalu diturunkan ulang dari log.

## Cara kerjanya

Fungsi workflow tidak pernah di-*resume* dari snapshot. Ia **dieksekusi ulang dari
awal** setiap kali engine punya informasi baru. Setiap panggilan keluar (activity,
timer, signal, side effect) mengonsumsi satu command ID deterministik yang
dicocokkan ke history:

| Kondisi di history | Yang terjadi |
|---|---|
| Hasil sudah ada | Langsung dikembalikan — *fast-forward*, activity tidak dijalankan lagi |
| Command ada, hasil belum | Workflow blokir |
| Command belum ada | Command di-*emit*, lalu workflow blokir |

Karena kode workflow deterministik, replay atas history yang sama selalu
menghasilkan urutan command ID yang sama, sehingga pencocokan ini stabil.

### Siklus satu workflow task

```
  poll workflow task
        │
        ▼
  load history ──────────────► maxSeq
        │
        ▼
  jalankan ulang fungsi workflow (coroutine)
        │  fast-forward lewat hasil yang sudah ada
        │  blokir di titik pertama yang belum ada hasilnya
        ▼
  kumpulkan commands
        │
        ▼
  COMMIT ATOMIK ── cek maxSeq masih sama? ──┬── ya  → tulis events + tasks
        │                                    └── tidak → tolak, ulangi replay
        ▼
  activity/timer task dikirim ke worker
```

`block()` diimplementasikan dengan coroutine: workflow berjalan di goroutine
sendiri dan menyerahkan kontrol ke dispatcher begitu tidak bisa lanjut. Dispatcher
lalu menutup channel `resume`, membuat coroutine panic dengan sentinel privat dan
*unwind* bersih — tidak ada goroutine tertinggal antar workflow task.

### Kenapa tidak ada lost update

Dua aktor bisa menulis ke history bersamaan: hasil activity dan signal dari luar.
Solusinya optimistic concurrency, bukan lock panjang di atas kode user:

- Workflow task mencatat `maxSeq` saat load history.
- Saat commit, store menolak kalau `maxSeq` sudah berubah (`ErrConcurrentModification`).
- Task dilepas dan di-replay ulang atas history terbaru.

ID workflow task diturunkan dari instance ID (`wf:<instance>`), sehingga
"bangunkan workflow" bersifat idempoten. Kombinasi keduanya menutup celah klasik
*lost wakeup*: signal yang datang saat workflow task sedang berjalan tidak hilang,
karena commit-nya akan ditolak dan di-replay.

## Aturan determinisme

Kode di dalam fungsi workflow **tidak boleh**:

- panggil `time.Now()`, `rand`, `uuid.New()` → pakai `ctx.Now()` atau `SideEffect`
- panggil HTTP/DB/file langsung → bungkus jadi activity
- iterasi `map` tanpa urutan → pakai slice terurut
- baca variabel global yang bisa berubah
- pakai `go`, `select`, `time.Sleep` bawaan → pakai `ctx.Sleep`, `ctx.Select()`

Pelanggaran struktural terdeteksi otomatis: mengubah kode sehingga command di
posisi yang sama berbeda dari history akan memicu `NondeterminismError`, dan
instance-nya dibekukan untuk retry — bukan diselesaikan dengan status salah.

## Klasifikasi kegagalan

Ini pembedaan yang paling sering keliru di engine buatan sendiri:

| Jenis | Contoh | Perlakuan |
|---|---|---|
| **Business failure** | workflow `return err` | Workflow FAILED, permanen |
| **Infrastructure failure** | panic, nondeterminism, handler belum terdaftar | Workflow task di-retry dengan backoff — memberi waktu deploy perbaikan |
| **Activity failure** | gateway timeout | Retry sesuai policy, lalu jadi error yang bisa ditangani workflow |
| **Non-retryable** | input invalid | Gagal di percobaan pertama, tanpa retry |

## API

```go
// Registrasi bertipe — generics yang mengurus JSON.
durable.RegisterWorkflow(reg, "OrderFulfillment", OrderFulfillment)
durable.RegisterActivity(reg, "ChargePayment", chargePayment)

func OrderFulfillment(ctx *durable.Ctx, order Order) (Result, error) {
    // Idempotency key dicatat sekali, dipakai ulang di setiap replay.
    key := durable.SideEffect(ctx, func() string { return uuid.NewString() })

    // Paralel: jadwalkan dua-duanya dulu, baru tunggu.
    fReserve := ctx.Activity("ReserveInventory", order)
    fFraud   := ctx.Activity("CheckFraud", order)
    reservation, err := durable.Get[Reservation](fReserve)
    fraud, err       := durable.Get[FraudScore](fFraud)

    // Retry policy per call site.
    charge, err := durable.Execute[Charge](ctx, "ChargePayment", order,
        durable.WithRetry(durable.RetryPolicy{MaxAttempts: 5}),
        durable.WithTimeout(2*time.Second))

    // Tunggu dunia luar, tapi tidak selamanya.
    ctx.Select().
        OnSignal("shipment_confirmed", func(raw json.RawMessage) { ... }).
        OnTimeout(24*time.Hour, func() { timedOut = true }).
        Wait()

    ctx.Sleep(3 * 24 * time.Hour)   // timer durable, aman melewati restart
}
```

## Storage

`WALStore` adalah append-only log: semua baca dilayani dari memori, setiap mutasi
ditulis sebagai satu record JSON dan di-`fsync` sebelum di-ACK. Recovery adalah
replay log, dan record terakhir yang robek karena crash di tengah tulis dideteksi
lalu dipotong.

Ini sengaja bebas dependency. Mengganti ke Postgres/SQLite berarti
mengimplementasikan interface `Store` yang sama — tidak ada satu baris pun di
atas lapisan itu yang berubah. Skema padanannya:

```sql
CREATE TABLE instances (id TEXT PRIMARY KEY, workflow TEXT, input JSONB,
    status TEXT, result JSONB, error TEXT, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);

CREATE TABLE history (instance_id TEXT, seq BIGINT, type TEXT, cmd_id BIGINT,
    name TEXT, payload JSONB, error TEXT, fire_at TIMESTAMPTZ, ts TIMESTAMPTZ,
    PRIMARY KEY (instance_id, seq));

CREATE TABLE tasks (id TEXT PRIMARY KEY, kind TEXT, instance_id TEXT, cmd_id BIGINT,
    name TEXT, input JSONB, retry JSONB, attempt INT,
    visible_at TIMESTAMPTZ, locked_until TIMESTAMPTZ);
CREATE INDEX ON tasks (kind, visible_at) WHERE locked_until IS NULL;
```

`CommitWorkflowTask` jadi satu transaksi dengan
`WHERE (SELECT MAX(seq) FROM history WHERE instance_id=$1) = $2`, dan `PollTask`
jadi `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING *`.

## Jaminan yang diuji

```
TestActivityRunsExactlyOncePerCommand    replay berkali-kali, activity tetap sekali
TestCrashRecoveryResumesWithoutRepeatingWork  worker baru lanjut tanpa mengulang
TestConcurrentWorkersNoDuplicateWork     4 worker, 6 workflow, nol duplikasi
TestTornWALTailIsTruncated               record robek dipotong, sisanya utuh
TestTimerSurvivesRestart                 timer tetap menyala melewati restart
TestNondeterminismDetected               perubahan kode terdeteksi, bukan korupsi
TestIdempotentStart                      start 4x, charge tetap 1x
TestSideEffectRecordedOnce               nilai direkam sekali, dipakai ulang
TestDeadlockDetected                     blokir tanpa apa pun tertunda = error
TestSelectorSignalWins / TimerBranch     pemilihan cabang deterministik
TestNonRetryableSkipsRetries             input invalid gagal di percobaan pertama
TestBusinessErrorFailsWorkflow           error user ≠ error infrastruktur
TestPanicIsInfrastructureError           panic di-retry, tidak menggagalkan bisnis
```

## Struktur

```
types.go        Event, Command, Task, Instance, RetryPolicy
store.go        Interface Store + CommitRequest
walstore.go     Implementasi WAL: append, fsync, recovery, optimistic commit
executor.go     Coroutine dispatcher + replay — inti engine
registry.go     Registrasi bertipe dengan generics
worker.go       Poller workflow/activity/timer + terjemahan command → event
client.go       Start, Signal, Describe, Await, History
orderapp/       Domain saga order fulfillment (workflow + activities), dipakai bersama
cmd/orderdemo/  Demo CLI: saga lengkap dengan simulasi crash, log ke stdout
cmd/webui/      Dashboard web live: HTTP API + UI (instance list, timeline, signal)
```

## Roadmap

**Milestone 2 — Produksi**
- Store Postgres (`FOR UPDATE SKIP LOCKED`) di belakang interface yang sama
- Heartbeat activity untuk pekerjaan panjang + deteksi worker mati
- Metrik Prometheus: task latency, retry rate, replay depth
- Graceful shutdown yang mengembalikan lease alih-alih menunggu kedaluwarsa

**Milestone 3 — Skala history**
- `ContinueAsNew` untuk memotong history workflow yang berjalan berbulan-bulan
- Cache *sticky execution*: simpan Ctx di memori worker agar tidak replay dari nol
- Snapshot history + arsip ke object storage

**Milestone 4 — Ekspresivitas**
- `workflow.Go` — coroutine paralel sungguhan dengan scheduler deterministik
- Child workflow dan pola fan-out/fan-in
- Query handler: baca state workflow yang sedang berjalan tanpa signal
- API versioning (`ctx.Patched("v2")`) untuk mengubah kode workflow yang sedang jalan

**Milestone 5 — Operasional**
- ~~HTTP API + UI: daftar instance, timeline event~~ — lihat `cmd/webui/`
- Replay manual dan terminate dari UI (baru baca-saja + signal untuk sekarang)
- Static analyzer yang menolak `time.Now()`/`rand` di dalam fungsi workflow saat CI
- Uji replay: rekam history produksi, replay lawan kode baru untuk mendeteksi
  perubahan yang merusak sebelum deploy
