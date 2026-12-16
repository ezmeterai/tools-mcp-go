# Blueprint Migrasi MCP Tools `flip-recon` ke Golang + MySQL (`mcp-go`)

Dokumen ini adalah blueprint arsitektur dan rencana eksekusi menyeluruh untuk memigrasikan seluruh layanan MCP tools, sinkronisasi transaksi Flip, dan rekonsiliasi harian dari codebase TypeScript/Cloudflare Workers + D1 ([flip-recon](file:///Users/gelen/Dev/www/ezmeterai/flip-recon)) ke layanan **Golang (`mcp-go`)** dengan **MySQL 8.x** menggunakan **Go Clean Architecture** yang idiomatik (stdlib-first, `context.Context` eksplisit, repository SQL murni via `database/sql` + `sqlx`, tanpa magic ORM).

> **Klarifikasi Penamaan "AGY Carbon":** Dalam ekosistem proyek ini, **AGY Carbon** merujuk pada agen/model perencana yang menyusun blueprint migrasi ini, bukan nama sebuah Go framework eksternal. Oleh karena itu, arsitektur `mcp-go` dibangun di atas standar Go Clean Architecture yang ringan, eksplisit, dan produksi-siap.

---

## 1. Ringkasan Eksekutif & Tujuan Migrasi

### Kondisi Saat Ini (As-Is)
Berdasarkan audit kode pada [flip-recon/src/index.ts](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/index.ts), [flip-recon/wrangler.jsonc](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/wrangler.jsonc), dan [docs/infra-production.mmd](file:///Users/gelen/Dev/www/ezmeterai/docs/infra-production.mmd):
- **Runtime & Hosting:** Cloudflare Worker (`flip-recon`, exposed di `https://tools.ezmeterai.id/mcp`) berbasis Hono + TypeScript.
- **Storage Recon (R/W):** Cloudflare D1 SQLite (`flip-recon-db`, ID `6a3ea8b7-d941-465b-a3e3-331b70c41e85`) dengan 5 tabel (`pg_flip_payments`, `reconciliation_runs`, `reconciliation_items`, `sync_runs`, `backfill_queue`).
- **Storage Sistem Utama (R/O):** AWS RDS MySQL (`ezmeterai_production:4000` di `ap-southeast-1`) diakses melalui Cloudflare Hyperdrive (`61a05adb81d44ad3a3be6ac4b04482d3`) + Drizzle ORM (`mysql2`).
- **Cache:** Cloudflare KV (`84fc0a6abdcb4c8789d3fd5b2000ec11`) untuk caching `app_settings` (`flip`, `easywa`) TTL 300 detik.
- **Integrasi Eksternal:** Flip API (`https://bigflip.id/api/v3`) melalui static-IP proxy [forward/index.ts](file:///Users/gelen/Dev/www/ezmeterai/forward/index.ts) (`https://flip.ezmeterai.id/forward` / `VPC_FORWARD:5500`) dan EasyWA (`https://api.easywa.id/v2/send-group-async`).
- **Cron:** Cloudflare Scheduled Trigger `0 18 * * *` (UTC) = `01:00 WIB`, menjalankan `runRollingSync` lalu `runDailyReconciliation(H-1, { notify: true })`.
- **Limitasi As-Is:**
  1. Terbatas oleh kuota subrequest Cloudflare Workers (`MAX_SUBREQUESTS_PER_RUN=400`), sehingga sync besar terpaksa dipotong menjadi state `partial`.
  2. Terbatas oleh ukuran batch & latensi SQLite D1 (`chunkSize=100`, tanpa multi-statement transaction SQL standar yang fleksibel).
  3. Terpisahnya engine database (SQLite di D1 vs MySQL di RDS) menyulitkan tooling operasional dan script backfill.

### Kondisi Target (To-Be)
- **Runtime:** Single static binary **Go 1.24+** (`mcp-go`) berjalan di Docker pada Private VPS di belakang Cloudflare Tunnel `ezmeterai`, melayani endpoint `https://tools.ezmeterai.id/mcp` (Streamable HTTP JSON-RPC 2.0) serta mendukung mode `--transport=stdio` opsional untuk CLI lokal.
- **Database:** Unified **MySQL 8.x** melalui dual connection pool (`RECON_DB_DSN` Read/Write untuk `flip_recon` dan `SYS_DB_DSN` Read-Only untuk `ezmeterai_production`), menggantikan D1 & Hyperdrive.
- **Cache & Scheduler:** In-memory TTL cache (300 detik) + `singleflight` menggantikan Cloudflare KV; embedded scheduler `robfig/cron/v3` berzona waktu `Asia/Jakarta` menggantikan Workers Cron.
- **Keuntungan Utama:**
  - Menghilangkan batasan subrequest/CPU Worker sehingga `sync_transactions` dapat menyelesaikan penarikan halaman besar dalam satu siklus.
  - Transaksi ACID penuh (`BEGIN`/`COMMIT`/`ROLLBACK`) pada `saveReconciliationResult` dan `resolveReconciliationItemsByInvoice`.
  - Latensi internal `< 1ms` saat memanggil `forward` proxy di Docker network VPS yang sama (`http://forward:5500/forward`).

---

## 2. Arsitektur Target & Topologi Sistem

```mermaid
flowchart TB
    subgraph CLIENTS["MCP Clients"]
        HERMES["Hermes Agent / Remote MCP Client"]
        LOCAL_CLI["Local CLI / Stdio Client (Opsional)"]
    end

    subgraph EDGE["Cloudflare Edge & Tunnel"]
        CF_DNS["tools.ezmeterai.id (Cloudflare Proxy/SSL)"]
        TUNNEL["Cloudflare Tunnel: ezmeterai"]
    end

    subgraph VPS["Private VPS / Docker Network"]
        subgraph MCP_GO["Container: mcp-go (Go 1.24+ Binary)"]
            HTTP_SRV["HTTP Transport (:8080)\nPOST /mcp | GET /mcp | GET /health"]
            AUTH_MW["Fail-Closed Auth Middleware\nSHA-256 + ConstantTimeCompare"]
            MCP_DISP["JSON-RPC 2.0 Dispatcher\n(Protocol 2025-03-26, 6 Tools)"]
            SVC["Services Layer\n(settlement, search, reconcile, sync)"]
            CRON["Embedded Cron (Asia/Jakarta)\n0 1 * * * WIB (SkipIfStillRunning)"]
            CACHE["In-Memory TTL Cache (300s)\n+ singleflight"]
            HTTP_SRV --> AUTH_MW --> MCP_DISP --> SVC
            CRON --> SVC
            SVC --> CACHE
        end

        FWD["Container: forward-production (:5500)\nStatic-IP Proxy (*.bigflip.id allowlist)"]
        MYSQL_VPS[("Opsi A: VPS MySQL 8.4\nDatabase: flip_recon (R/W)")]
    end

    subgraph AWS_EXT["AWS & External Providers"]
        RDS_SYS[("AWS RDS MySQL (:4000)\nezmeterai_production (R/O User)\n& Opsi B: Schema flip_recon (R/W)")]
        FLIP_API["Flip API\nhttps://bigflip.id/api/v3"]
        EASYWA["EasyWA API\n/v2/send-group-async"]
    end

    HERMES -->|"HTTPS + Bearer ADMIN_SECRET"| CF_DNS --> TUNNEL --> HTTP_SRV
    LOCAL_CLI -.->|"--transport=stdio"| MCP_DISP

    SVC -->|"RECON_DB_DSN (R/W Pool)"| MYSQL_VPS
    SVC -.->|"RECON_DB_DSN (Alternatif Opsi B)"| RDS_SYS
    SVC -->|"SYS_DB_DSN (Read-Only Pool)"| RDS_SYS
    SVC -->|"POST /forward + x-forward-auth"| FWD -->|"Static IP + Basic Auth"| FLIP_API
    CRON -->|"Cron-Only Alert"| EASYWA
```

### Pilihan Topologi Database `flip_recon`
Arsitektur dual-pool (`RECON_DB_DSN` & `SYS_DB_DSN`) memisahkan koneksi R/W recon dari koneksi R/O sistem utama sehingga mendukung kedua opsi topologi hanya dengan mengubah environment variable:
1. **Opsi A (Direkomendasikan): VPS MySQL 8.4 Terpisah untuk `flip_recon` + AWS RDS Read-Only untuk `ezmeterai_production`**
   - *Kelebihan:* Nol beban tulis (upsert ribuan payload JSON, cron sync, dan rekonsiliasi) pada RDS produksi `ezmeterai_production`; latensi R/W recon `< 1ms` di VPS yang sama; isolasi failure domain.
   - *Kekurangan:* Perlu menjaga backup harian container MySQL VPS (misal `mysqldump` ke R2 via `rclone`, sepola dengan `SELF_BLOG` di [docs/infra-production.mmd](file:///Users/gelen/Dev/www/ezmeterai/docs/infra-production.mmd#L210)).
2. **Opsi B: Schema `flip_recon` Terpisah di AWS RDS yang Sama + Dedicated DB User**
   - *Kelebihan:* Managed backup & HA oleh AWS RDS tanpa mengelola instance MySQL tambahan.
   - *Kekurangan:* Menambah IOPS/storage RDS produksi saat backfill atau sync massal.
   - *Aturan Keamanan Wajib:* User `SYS_DB_DSN` tetap hanya diberi hak `SELECT` pada `ezmeterai_production.{orders,order_payments,payment_channels,app_settings}`, sedangkan user `RECON_DB_DSN` hanya diberi hak `SELECT, INSERT, UPDATE, DELETE` pada `flip_recon.*`.

---

## 3. Struktur Direktori Proyek (`mcp-go`) & Dependensi Go

### Blueprint Struktur Clean Architecture
```text
mcp-go/
├── cmd/
│   ├── server/
│   │   └── main.go                 # Entrypoint HTTP (+ embedded cron) atau --transport=stdio
│   └── migrate-d1/
│       └── main.go                 # CLI migrasi snapshot D1 SQLite -> MySQL + verifikasi checksum
├── internal/
│   ├── config/
│   │   └── config.go               # Loader env, validasi fail-closed, defaults & bounds
│   ├── domain/
│   │   ├── flip.go                 # FlipPaymentItem, PgFlipPayment, FlexString/BigInt decoder
│   │   ├── order.go                # SysOrder, PaymentChannel, AppSetting
│   │   ├── reconcile.go            # DiscrepancyCategory, Severity, Run/Item, Diagnosis constants
│   │   └── sync.go                 # SyncRun, SyncResult, BackfillJob
│   ├── platform/
│   │   ├── mysql/
│   │   │   └── pool.go             # Setup dual *sqlx.DB pool (WIB timezone, pool limits, ping)
│   │   ├── cache/
│   │   │   └── ttl.go              # Thread-safe TTL cache + singleflight (pengganti KV)
│   │   └── clock/
│   │       └── wib.go              # Asia/Jakarta helpers, business days, YMD validation, FormatRupiah
│   ├── repository/
│   │   ├── recon/
│   │   │   ├── flip_payments.go    # UpsertFlipPayments, unsettled, daily settlements, identifier search
│   │   │   ├── reconciliation.go   # SaveReconciliationResult (Tx), ResolveByInvoice (Tx), reports
│   │   │   ├── sync_runs.go        # Create/Update/Finish/GetLatestPartial sync_runs
│   │   │   └── backfill.go         # Claim/Progress/Complete backfill_queue
│   │   └── sys/
│   │       ├── orders.go           # Paid orders on WIB date, batch lookup invoice_id / reference
│   │       └── settings.go         # Read app_settings ('flip', 'easywa') dengan TTL cache
│   ├── integration/
│   │   ├── flip/
│   │   │   └── client.go           # HTTP client ke /forward, retry/backoff, BigInt-safe JSON decode
│   │   └── easywa/
│   │       └── client.go           # EasyWA v2 group alert client (DISABLE_NOTIFICATIONS guard)
│   ├── service/
│   │   ├── settlement.go           # GetUnsettledFunds, GetDailySettlements
│   │   ├── search.go               # SearchTransactions (cross-fill + live check + diagnosis)
│   │   ├── reconcile.go            # RunDailyReconciliation, ReconcileByInvoices, ExtractLinkID
│   │   └── sync.go                 # RunRollingSync (today desc early-stop, pipelined fetch+upsert)
│   ├── transport/
│   │   ├── http/
│   │   │   ├── server.go           # net/http ServeMux (/health, /mcp GET+POST) & graceful shutdown
│   │   │   └── auth.go             # Constant-time SHA-256 auth middleware (fail-closed)
│   │   └── mcp/
│   │       ├── protocol.go         # JSON-RPC 2.0 single & batch dispatcher (2025-03-26)
│   │       ├── tools.go            # Definisi 6 tool schema + annotations + execution routing
│   │       ├── params.go           # Strict parser YMD date, int bounds, bool, category enum
│   │       └── stdio.go            # Optional stdio transport reader/writer (newline-delimited JSON)
│   └── scheduler/
│       └── cron.go                 # robfig/cron/v3 (Asia/Jakarta) 0 1 * * * WIB + overlap guard
├── migrations/
│   ├── 000001_init_flip_recon.up.sql
│   └── 000001_init_flip_recon.down.sql
├── scripts/
│   ├── export-d1.sh                # Wrapper wrangler d1 export --remote
│   └── parity-check.ts             # Differential test runner: TS Worker vs mcp-go
├── Dockerfile                      # Multi-stage build (golang:1.24-alpine -> gcr.io/distroless/static)
├── docker-compose.yml
├── .env.example
├── go.mod
└── MIGRATION_PLAN.md
```

### Dependensi Go Minimal & Terverifikasi
> **Catatan Lingkungan Lokal:** Pada pemeriksaan saat ini, binary `go` belum terpasang di host macOS lokal (`go not found`), sedangkan `agy` versi `1.5.30` tersedia. Sebelum memulai Fase 1, jalankan `brew install go` (target Go `1.24+`).

| Package | Kegunaan | Alasan Pemilihan |
| :--- | :--- | :--- |
| `github.com/go-sql-driver/mysql` | Driver MySQL native | Standar industri Go, dukung DSN `time_zone`, `multiStatements` (untuk migrasi), dan `parseTime=false`. |
| `github.com/jmoiron/sqlx` | Typed SQL wrapper + `sqlx.In` | Mengeliminasi boilerplate `rows.Scan`, mendukung query chunking `IN (...)` tanpa ORM magic. |
| `github.com/golang-migrate/migrate/v4` | Migrasi skema SQL | Mengelola DDL MySQL secara deterministik via CLI maupun auto-migrate saat startup (opsional). |
| `github.com/robfig/cron/v3` | Cron scheduler berbasis WIB | Mendukung `cron.WithLocation(wibLoc)` dan `cron.SkipIfStillRunning` secara native. |
| `golang.org/x/sync` | `errgroup` & `singleflight` | Concurrency terkontrol untuk batch fetch Flip / batch recon serta deduplikasi cache miss. |
| `modernc.org/sqlite` *(hanya di `cmd/migrate-d1`)* | Pembaca file SQLite/dump D1 | Memungkinkan migrasi D1 → MySQL tanpa CGO. |
| **Stdlib Go 1.24** | `net/http`, `log/slog`, `crypto/subtle`, `crypto/sha256`, `encoding/json`, `time/tzdata` | Method+path routing Go 1.22+, structured JSON logging, constant-time auth, embedded tzdata WIB. |

---

## 4. Desain Skema MySQL & Pemetaan SQLite/D1 → MySQL 8.x

Seluruh 6 file migrasi D1 di [flip-recon/migrations](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/migrations) (`0001` s/d `0006`) dikonsolidasikan menjadi skema MySQL 8.x InnoDB dengan charset `utf8mb4_unicode_ci`.

### Perubahan Kunci SQLite → MySQL
1. **Pengganti Partial Index (`0005_query_indexes.sql`):** MySQL 8.x tidak mendukung `CREATE INDEX ... WHERE ...`. Sebagai gantinya, digunakan **STORED Generated Columns** + composite covering index agar `get_unsettled_funds` dan `get_daily_settlements` tetap berjalan via index scan tanpa full-table scan.
2. **Tipe Timestamp:** Kolom tanggal/waktu terstruktur disimpan sebagai `DATETIME` dalam zona waktu **WIB (`+07:00`)** (disamakan dengan konvensi `ezmeterai_production` dan output JSON `YYYY-MM-DD HH:mm:ss`), sedangkan kolom tanggal kalender memakai `DATE`.
3. **Presisi Nominal:** Kolom `amount`, `settlement_amount`, `settlement_fee`, `pg_amount`, `sys_amount`, serta total agregasi memakai `BIGINT` (menghindari overflow `INT` pada agregasi bulanan/tahunan).

### DDL Lengkap MySQL (`000001_init_flip_recon.up.sql`)

```sql
-- 1. Mirror transaksi Flip + kolom settlement hasil backfill
CREATE TABLE IF NOT EXISTS pg_flip_payments (
  id VARCHAR(64) NOT NULL,
  link_id VARCHAR(64) NOT NULL,
  reference_id VARCHAR(255) NULL,
  bill_link VARCHAR(255) NULL,
  bill_title VARCHAR(512) NULL,
  sender_name VARCHAR(255) NULL,
  sender_bank VARCHAR(64) NULL,
  sender_bank_type VARCHAR(64) NULL,
  virtual_account_number VARCHAR(100) NULL,
  amount BIGINT NOT NULL DEFAULT 0,
  status VARCHAR(32) NOT NULL,
  settlement_status VARCHAR(64) NULL,
  created_at DATETIME NOT NULL,
  completed_at DATETIME NULL,
  settlement_date DATETIME NULL,
  disbursement_id VARCHAR(128) NULL,
  settlement_amount BIGINT NULL,
  settlement_fee BIGINT NULL,
  settlement_type VARCHAR(64) NULL,
  qris_issuer VARCHAR(128) NULL,
  transaction_reference_number VARCHAR(255) NULL,
  payment_url TEXT NULL,
  raw_payload LONGTEXT NOT NULL,
  first_seen_at DATETIME NOT NULL,
  last_synced_at DATETIME NOT NULL,
  late_alerted_at DATETIME NULL,

  -- Generated columns pengganti partial index SQLite (0005_query_indexes.sql)
  paid_date DATE GENERATED ALWAYS AS (DATE(COALESCE(completed_at, created_at))) STORED,
  is_unsettled TINYINT(1) GENERATED ALWAYS AS (
    CASE
      WHEN status = 'SUCCESSFUL'
       AND settlement_date IS NULL
       AND (settlement_status IS NULL OR settlement_status <> 'Settled')
      THEN 1
      ELSE 0
    END
  ) STORED,
  settlement_day DATE GENERATED ALWAYS AS (DATE(settlement_date)) STORED,

  PRIMARY KEY (id),
  INDEX idx_pg_flip_created_at (created_at),
  INDEX idx_pg_flip_completed_at (completed_at),
  INDEX idx_pg_flip_status_completed (status, completed_at, created_at),
  INDEX idx_pg_flip_status_settlement (status, settlement_date),
  INDEX idx_pg_flip_reference_id (reference_id),
  INDEX idx_pg_flip_link_id (link_id),
  INDEX idx_pg_flip_trx_ref (transaction_reference_number),
  INDEX idx_pg_flip_disbursement (disbursement_id),
  -- Covering index untuk get_unsettled_funds
  INDEX idx_pg_flip_unsettled_cover (is_unsettled, paid_date, sender_bank, amount),
  -- Covering index untuk get_daily_settlements
  INDEX idx_pg_flip_settled_cover (status, settlement_day, sender_bank, amount, settlement_amount, settlement_fee, disbursement_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 2. Ringkasan rekonsiliasi harian per target_date (WIB YYYY-MM-DD)
CREATE TABLE IF NOT EXISTS reconciliation_runs (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  target_date DATE NOT NULL,
  pg_success_count INT NOT NULL DEFAULT 0,
  pg_success_amount BIGINT NOT NULL DEFAULT 0,
  sys_paid_count INT NOT NULL DEFAULT 0,
  sys_paid_amount BIGINT NOT NULL DEFAULT 0,
  matched_count INT NOT NULL DEFAULT 0,
  pg_only_count INT NOT NULL DEFAULT 0,
  sys_only_count INT NOT NULL DEFAULT 0,
  amount_mismatch_count INT NOT NULL DEFAULT 0,
  status VARCHAR(32) NOT NULL,
  summary_json JSON NULL,
  notified_at DATETIME NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uq_recon_runs_target_date (target_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 3. Detail item selisih per reconciliation run
CREATE TABLE IF NOT EXISTS reconciliation_items (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  run_id BIGINT UNSIGNED NOT NULL,
  target_date DATE NOT NULL,
  category VARCHAR(64) NOT NULL,
  severity VARCHAR(32) NOT NULL DEFAULT 'CRITICAL',
  action_note TEXT NULL,
  pg_id VARCHAR(64) NULL,
  link_id VARCHAR(64) NULL,
  reference_id VARCHAR(255) NULL,
  order_id BIGINT UNSIGNED NULL,
  pg_status VARCHAR(32) NULL,
  sys_status VARCHAR(32) NULL,
  pg_amount BIGINT NULL,
  sys_amount BIGINT NULL,
  completed_at DATETIME NULL,
  paid_at DATETIME NULL,
  resolved TINYINT(1) NOT NULL DEFAULT 0,
  created_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  INDEX idx_recon_items_run_id (run_id),
  INDEX idx_recon_items_target_date (target_date),
  INDEX idx_recon_items_category (category),
  INDEX idx_recon_items_severity (severity, resolved),
  INDEX idx_recon_items_res_ref (resolved, reference_id),
  INDEX idx_recon_items_res_pg (resolved, pg_id),
  INDEX idx_recon_items_res_order (resolved, order_id),
  CONSTRAINT fk_recon_items_run FOREIGN KEY (run_id)
    REFERENCES reconciliation_runs(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 4. Log eksekusi job sync
CREATE TABLE IF NOT EXISTS sync_runs (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  job_type VARCHAR(64) NOT NULL,
  window_start DATE NULL,
  window_end DATE NULL,
  pages_fetched INT NOT NULL DEFAULT 0,
  records_upserted INT NOT NULL DEFAULT 0,
  status VARCHAR(32) NOT NULL,
  detail_json JSON NULL,
  error_message TEXT NULL,
  started_at DATETIME NOT NULL,
  finished_at DATETIME NULL,
  PRIMARY KEY (id),
  INDEX idx_sync_runs_job_started (job_type, started_at),
  INDEX idx_sync_runs_partial_lookup (job_type, window_start, window_end, status, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- 5. Antrian backfill historis (port dari 0003 + 0004)
CREATE TABLE IF NOT EXISTS backfill_queue (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  start_date DATE NOT NULL,
  end_date DATE NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'pending',
  last_page INT NOT NULL DEFAULT 0,
  total_page INT NOT NULL DEFAULT 0,
  pages_fetched INT NOT NULL DEFAULT 0,
  records_upserted INT NOT NULL DEFAULT 0,
  retry_count INT NOT NULL DEFAULT 0,
  error_message TEXT NULL,
  started_at DATETIME NULL,
  finished_at DATETIME NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (id),
  INDEX idx_backfill_status (status, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

### Tabel Read-Only pada `ezmeterai_production` (`SYS_DB_DSN`)
Merujuk pada [flip-recon/src/db/mysql.ts](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/db/mysql.ts) dan [backend/src/db/schema.ts](file:///Users/gelen/Dev/www/ezmeterai/backend/src/db/schema.ts), `mcp-go` hanya membaca 4 tabel berikut (tidak ada DDL baru di database produksi utama):
- `orders` (`id`, `invoice_id` [UNIQUE], `status` enum `pending|paid|canceled|review`, `amount`, `payment_fee`, `total`, `created_at`)
- `order_payments` (`order_id` [PK], `payment_channel_id` [`payment_channel_id_idx`], `reference` [`reference_idx`], `payment_details` JSON, `paid_at`)
- `payment_channels` (`id`, `name`, `provider`, `type`, `method`)
- `app_settings` (`key` [PK], `value` JSON — dibaca untuk key `'flip'` dan `'easywa'`)

---

## 5. Panduan Translasi Query & Pitfalls Kritis (D1/TS → MySQL/Go)

Setiap butir di bawah ini diturunkan langsung dari logika dan bug-fix historis pada codebase `flip-recon`:

### 5.1 Upsert Guard `pg_flip_payments`
Saat melakukan `INSERT ... ON DUPLICATE KEY UPDATE` ([d1-store.ts#L48-L83](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/services/d1-store.ts#L48-L83)), API list Flip (`/v3/pwf/payment`) terkadang mengembalikan baris settled dengan `settlement_date`/`disbursement_id` kosong atau belum lengkap dibandingkan data hasil backfill laporan settlement (`biz.flip.id`).
- **Wajib Dipertahankan di MySQL 8 (`AS new` alias syntax):**
  ```sql
  INSERT INTO pg_flip_payments (
    id, link_id, reference_id, bill_link, bill_title,
    sender_name, sender_bank, sender_bank_type, virtual_account_number,
    amount, status, settlement_status, created_at, completed_at,
    settlement_date, disbursement_id, transaction_reference_number,
    payment_url, raw_payload, first_seen_at, last_synced_at
  ) VALUES ... AS new
  ON DUPLICATE KEY UPDATE
    link_id = new.link_id,
    reference_id = COALESCE(new.reference_id, pg_flip_payments.reference_id),
    bill_link = new.bill_link,
    bill_title = new.bill_title,
    sender_name = new.sender_name,
    sender_bank = new.sender_bank,
    sender_bank_type = new.sender_bank_type,
    virtual_account_number = new.virtual_account_number,
    amount = new.amount,
    status = new.status,
    settlement_status = IF(
      pg_flip_payments.settlement_date IS NOT NULL AND new.settlement_status IS NULL,
      pg_flip_payments.settlement_status,
      COALESCE(new.settlement_status, pg_flip_payments.settlement_status)
    ),
    created_at = new.created_at,
    completed_at = new.completed_at,
    settlement_date = COALESCE(new.settlement_date, pg_flip_payments.settlement_date),
    disbursement_id = IF(
      pg_flip_payments.disbursement_id LIKE 'TU%' AND new.disbursement_id IS NULL,
      pg_flip_payments.disbursement_id,
      COALESCE(new.disbursement_id, pg_flip_payments.disbursement_id)
    ),
    transaction_reference_number = COALESCE(new.transaction_reference_number, pg_flip_payments.transaction_reference_number),
    payment_url = new.payment_url,
    raw_payload = IF(
      pg_flip_payments.settlement_date IS NOT NULL AND new.settlement_date IS NULL,
      pg_flip_payments.raw_payload,
      new.raw_payload
    ),
    last_synced_at = new.last_synced_at;
  ```
- Kolom backfill (`settlement_amount`, `settlement_fee`, `settlement_type`, `qris_issuer`) **tidak** dimasukkan dalam statement upsert sync API agar nilai backfill tidak pernah tertimpa.
- Normalisasi string di Go sebelum bind: string kosong, `"null"`, dan `"-"` diubah menjadi `nil` (`SQL NULL`), dan `reference_id` diekstrak fallback dari `bill_title` dengan regex `#(INV[A-Za-z0-9_-]+)`.

### 5.2 Atomic `saveReconciliationResult` Tanpa `RETURNING id`
MySQL tidak mendukung `INSERT ... ON CONFLICT ... RETURNING id` seperti SQLite/D1.
- Gunakan transaksi `tx` eksplisit + trik `LAST_INSERT_ID(id)`:
  ```sql
  INSERT INTO reconciliation_runs (...) VALUES (...)
  ON DUPLICATE KEY UPDATE
    id = LAST_INSERT_ID(id),
    pg_success_count = VALUES(pg_success_count),
    ...,
    notified_at = COALESCE(VALUES(notified_at), notified_at),
    updated_at = VALUES(updated_at);
  ```
  Kemudian ambil `runID, err := res.LastInsertId()`, eksekusi `DELETE FROM reconciliation_items WHERE run_id = ?`, bulk-insert `items` baru dalam chunk 250 baris, dan `tx.Commit()`.

### 5.3 String Concatenation pada `resolveReconciliationItemsByInvoice`
Di SQLite digunakan `action_note || ' | ' || ?`. Di MySQL `||` secara default adalah operator logika `OR` (kecuali `PIPES_AS_CONCAT`).
- Gunakan `CONCAT(action_note, ' | ', ?)` di dalam satu transaksi bersama update agregat `reconciliation_runs` (`matched_count`, `pg_only_count`, `sys_only_count`, `amount_mismatch_count`, `status`).

### 5.4 Timezone WIB (`+07:00`) & Literal Timestamp
Merujuk pada [flip-recon/src/db/mysql.ts#L84-L85](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/db/mysql.ts#L84-L85) dan [flip-recon/src/utils/time.ts](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/utils/time.ts):
- DSN `SYS_DB_DSN` dan `RECON_DB_DSN` **wajib** menyertakan parameter `time_zone=%27%2B07%3A00%27&parseTime=false` (setara `timezone: "+07:00"` + `dateStrings: true` di `mysql2`), sehingga string timestamp dibaca literal `YYYY-MM-DD HH:mm:ss` tanpa risiko double-shift `+7 jam`.
- Import `_ "time/tzdata"` di `cmd/server/main.go` dan `cmd/migrate-d1/main.go` agar `time.LoadLocation("Asia/Jakarta")` selalu berhasil di dalam image `distroless`/`alpine` minimal.
- `get_unsettled_funds` SLA keterlambatan menggunakan **hari kerja (Senin–Jumat, skip Sabtu & Minggu)** dengan cutoff `subtractBusinessDaysWib(today, lateBusinessDays + 1)`.

### 5.5 Presisi BigInt JSON (≥ 15 Digit) & Double-Encoded `payment_details`
Merujuk pada [flip-forwarder.ts#L4-L10](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/services/flip-forwarder.ts#L4-L10) dan [reconcile.ts#L52-L95](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/services/reconcile.ts#L52-L95):
- Flip API mengembalikan `id`, `link_id`, atau `bill_link_id` sebagai JSON integer 15–19 digit (yang akan kehilangan presisi jika di-decode ke `float64`), atau string.
- Di Go, gunakan `dec := json.NewDecoder(...); dec.UseNumber()` dengan custom type `FlexString` yang menerima baik JSON string maupun `json.Number` (tanpa konversi `float64`), sehingga 100% bebas loss presisi.
- `ExtractNumericFlipLinkID(paymentDetails, reference)` wajib mendukung:
  1. JSON object langsung (`link_id`, `bill_link_id`, `data.link_id`, `data.bill_link_id`).
  2. JSON string tunggal maupun **double-encoded** JSON string (loop unmarshal maks 2x dengan `UseNumber()`).
  3. Fallback regex `"(?:link_id|bill_link_id)"\s*:\s*"?(\d{5,})"?` lalu fallback `reference` numerik `^\d{5,}$`.

### 5.6 Pencegahan Full-Table Scan pada `search_transaction`
Merujuk pada commit `8516304` ([tools.ts#L734-L806](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/mcp/tools.ts#L734-L806)) dan [d1-store.ts#L724-L803](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/services/d1-store.ts#L724-L803):
- Di `ezmeterai_production`, **dilarang** menggabungkan `orders.invoice_id IN (...) OR order_payments.reference IN (...)` dalam satu query karena MySQL optimizer sering jatuh ke full-table scan. Pisahkan menjadi dua query berindeks (`WHERE o.invoice_id IN (?)` dan `WHERE op.reference IN (?)`) dengan chunk 100.
- Di `flip_recon.pg_flip_payments`, pertahankan `UNION` atas 4 indeks tunggal (`id`, `reference_id`, `link_id`, `transaction_reference_number`) untuk 1 query, dan routing berdasarkan prefix (`INV...`, `PGPWF...`, `^\d+$`, lainnya) dalam chunk 50 secara paralel untuk batch queries.

### 5.7 Quirk Flip API v3 & Pipeline `sync_transactions`
Merujuk pada [sync.ts#L121-L315](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/src/services/sync.ts#L121-L315):
- Flip API v3 menolak `end_date <= start_date` dan `end_date > today (WIB)`.
- Untuk sync single-day `today`: query rentang `[yesterday .. today]` dengan `sort_type=sort_desc`, saring baris `created_at >= "${today} 00:00:00"`, lalu **early stop** saat bertemu baris lebih lama.
- Forwarder client melakukan retry hingga 3x (linear backoff `1s, 2s, 3s`) pada HTTP `>= 500`, `429`, `499`, network timeout (`45s`), atau respons non-JSON (HTML gateway error), membersihkan tag HTML untuk pesan error log.
- Overlap pipeline menggunakan 2 goroutine (`errgroup`): fetcher menarik batch 10 halaman Flip secara paralel sambil writer mengeksekusi batch upsert MySQL dari batch sebelumnya.

---

## 6. Spesifikasi Parity 6 MCP Tools & Protokol MCP

### Kontrak Protokol & Keamanan
- **Endpoint HTTP:**
  - `GET /health` → HTTP `200` JSON status + DB ping status (tanpa auth, untuk Docker/Tunnel healthcheck).
  - `GET /mcp` → HTTP `200` info server JSON (dengan auth).
  - `POST /mcp` → Streamable HTTP JSON-RPC 2.0 (single object atau batch array; notification mengembalikan HTTP `202` empty body).
  - Optional CLI flag `--transport=stdio` untuk eksekusi lokal lewat stdin/stdout.
- **Auth Middleware (Fail-Closed):**
  - Jika `ADMIN_SECRET` kosong → tolak semua request ke `/mcp` dengan HTTP `503`.
  - Ekstrak token dari `x-admin-secret` atau `Authorization: Bearer <token>`; bandingkan `sha256(provided)` vs `sha256(expected)` memakai `subtle.ConstantTimeCompare` → HTTP `401` jika gagal.
- **Metadata `initialize`:**
  - `protocolVersion`: `"2025-03-26"`
  - `serverInfo`: `{"name": "flip-recon-mcp", "version": "2.0.0"}`
  - `capabilities`: `{"tools": {"listChanged": false}}`
  - `instructions`: Pertahankan instruksi operasional yang identik agar LLM/Hermes selalu memanggil `run_reconciliation` dengan `invoice_id`/`invoice_ids` (bukan recon full hari) saat memeriksa invoice spesifik, dan memahami tidak ada manual resolve.
- **Envelope `tools/call`:** Kembalikan `content: [{"type": "text", "text": "<json>"}]`, `structuredContent: <object>`, `isError: false` (atau `content` error + `isError: true` jika error validasi/bisnis).

### Matriks Parity 6 MCP Tools

| Tool Name | Hints | Parameter & Batasan | Perilaku & Kontrak Output Wajib |
| :--- | :--- | :--- | :--- |
| `get_unsettled_funds` | `readOnlyHint: true`<br>`openWorldHint: false` | `min_age_days` (`int >= 0`), `min_age_business_days` (`int >= 0`), `include_samples` (`bool`, default `true`), `sample_limit` (`1..100`, default `10`) | Hitung dana `SUCCESSFUL` yang `settlement_date IS NULL` & `settlement_status != 'Settled'`. Tandai `is_late` jika paid date `<= subtractBusinessDaysWib(today, SETTLEMENT_LATE_DAYS + 1)` (skip Sabtu-Minggu). Output: `as_of_wib`, `late_sla_business_days`, `late_rule`, `late_cutoff_date`, `summary`, `by_paid_date`, `by_channel`, `samples`. |
| `get_daily_settlements` | `readOnlyHint: true`<br>`openWorldHint: false` | `days` (`1..90`, default `7`), `start_date` (`YYYY-MM-DD`), `end_date` (`YYYY-MM-DD`). Max span 90 hari. | Timeline kontinu menurun dari `end_date` ke `start_date` (hari kosong tetap muncul bernilai `0`), agregat per `settlement_date`, `disbursement_count`, `sample_disbursement_ids` (min/max deduplicated), `by_channel`, `total_settlement_amount_idr`, `total_settlement_fee_idr`, plus grand totals. |
| `get_reconciliation_report` | `readOnlyHint: true`<br>`openWorldHint: false` | `date`, `start_date`, `end_date` (`YYYY-MM-DD`), `days` (`1..90`, default `7`), `category` (`ALL\|CRITICAL\|SYS_ONLY_OR_NOT_SUCCESS_IN_PG\|PG_ONLY_OR_UNPAID_IN_SYS\|AMOUNT_MISMATCH`), `only_unresolved` (`bool`), `limit` (`1..200`, default `50`) | Mode `recent_summary` (saat `date` kosong, `only_unresolved` default `true`) mengembalikan `unresolved_summary`, `runs`, `unresolved_items`. Mode `single_date` (saat `date` diisi, `only_unresolved` default `false`) memisahkan `critical_items` dan `warning_items`. Urut `CRITICAL` dulu. |
| `search_transaction` | `readOnlyHint: true`<br>`openWorldHint: true` | `query` (`len >= 3`) atau `queries` (`1..25` items), `live_check` (`bool`, default `false`) | Lookup batch di MySQL `pg_flip_payments` + `ezmeterai_production`, cross-fill 2 arah, dedup `live_check` in-flight per `link_id` (concurrency 5), evaluasi 12 state `diagnosis` (`MATCHED`, `AMOUNT_MISMATCH`, 4 state `CRITICAL_*`, `WARNING_FLIP_SUCCESS_NON_FLIP_SYS`, `NON_FLIP_PROVIDER`, `BOTH_NOT_PAID`, `PG_ONLY`, `SYS_ONLY`, `NOT_FOUND_IN_BOTH`). Kembalikan 1 objek jika `query` tunggal tanpa array `queries`, else `{total, results}`. |
| `run_reconciliation` | `readOnlyHint: false`<br>`openWorldHint: true` | **Mode 1:** `invoice_id` / `invoice_ids` (`1..100`)<br>**Mode 2:** `date` \| `start_date`+`end_date` \| `days` (`1..14`, default `7`). Saling eksklusif. | Mode 1: batch fetch MySQL + D1/Mirror + live Flip API jika belum `SUCCESSFUL` + upsert ke MySQL + evaluasi match/non-flip/no-active-payment + auto-resolve atau update note item terbuka (concurrency 5). Mode 2: rekonsiliasi per tanggal (concurrency 2, `notify=false` saat dipanggil MCP). |
| `sync_transactions` | `readOnlyHint: false`<br>`openWorldHint: true` | `days` (`1..7`, default `2`), `start_date`, `end_date` (max span 7 hari), `start_page` (`>= 1`), `max_pages` (`1..100`, default `40`) | Tarik `/v3/pwf/payment` via forwarder, support resume dari `partial` sync atau `start_page`, simpan progress per batch ke `sync_runs` & `pg_flip_payments`. Output menyertakan `ok`, `next_page`, `runId`, `done`, `pagesFetched`, `recordsUpserted`. |

---

## 7. Konfigurasi Environment, Scheduler Cron & EasyWA

### Daftar Environment Variables
| Variable | Wajib | Default | Deskripsi |
| :--- | :---: | :--- | :--- |
| `PORT` | Tidak | `8080` | Port HTTP server `mcp-go`. |
| `TRANSPORT_MODE` | Tidak | `http` | `http` (server + opsional cron) atau `stdio`. |
| `ENVIRONMENT` | Tidak | `production` | Label environment untuk `/health` & logging. |
| `ADMIN_SECRET` | **Ya** | - | Secret autentikasi `/mcp` (`http` mode fail-closed `503` jika kosong). |
| `RECON_DB_DSN` | **Ya** | - | DSN MySQL R/W untuk DB `flip_recon` (wajib `time_zone=%27%2B07%3A00%27&parseTime=false`). |
| `SYS_DB_DSN` | **Ya** | - | DSN MySQL R/O untuk `ezmeterai_production` (wajib `time_zone=%27%2B07%3A00%27&parseTime=false`). |
| `DB_MAX_OPEN_CONNS` | Tidak | `15` (recon) / `10` (sys) | Batas maksimal koneksi terbuka per pool. |
| `DB_MAX_IDLE_CONNS` | Tidak | `5` | Batas koneksi idle per pool. |
| `DB_CONN_MAX_LIFETIME` | Tidak | `5m` | Maksimal umur koneksi pool (mencegah stale TCP RDS/Docker). |
| `FORWARD_URL` | **Ya** | `https://flip.ezmeterai.id/forward` | Di Docker VPS sebaiknya `http://forward:5500/forward`. |
| `FLIP_API_BASE` | Tidak | `https://bigflip.id/api/v3` | Base URL Flip API v3. |
| `FLIP_PAGE_SIZE` | Tidak | `200` | Jumlah baris per halaman Flip API. |
| `LOOKBACK_DAYS` | Tidak | `2` | Jendela hari rolling sync harian. |
| `SETTLEMENT_LATE_DAYS` | Tidak | `3` | Ambang keterlambatan settlement dalam hari kerja. |
| `MAX_PAGES_PER_RUN` | Tidak | `0` (unlimited untuk cron) | Batas halaman opsional (di Go tidak lagi terkekang batas 400 subrequest Worker). |
| `ENABLE_CRON` | Tidak | `true` | `false` selama shadow testing agar tidak bentrok dengan Worker cron. |
| `CRON_DAILY_SPEC` | Tidak | `0 1 * * *` | Jadwal harian dalam zona waktu `Asia/Jakarta` (`01:00 WIB`). |
| `DISABLE_NOTIFICATIONS` | Tidak | `false` | `true` untuk menekan pengiriman WhatsApp EasyWA. |
| `FLIP_API_KEY`, `FORWARD_SECRET` | Tidak | Baca dari `app_settings` | Override kredensial Flip (jika kosong, baca key `'flip'` dari `SYS_DB_DSN` + TTL cache 300s). |
| `EASYWA_EMAIL`, `EASYWA_SECRET_KEY`, `EASYWA_GROUP_ID` | Tidak | Baca dari `app_settings` | Override kredensial EasyWA (jika kosong, baca key `'easywa'` dari `SYS_DB_DSN` + TTL cache 300s). |

### Perilaku Cron & Graceful Shutdown
- Scheduler `robfig/cron/v3` dikonfigurasi dengan `cron.WithLocation(wibLoc)` dan `cron.WithChain(cron.SkipIfStillRunning(logger), cron.Recover(logger))`.
- Pada `01:00 WIB`:
  1. Eksekusi `RunRollingSync` (jika masih `partial` karena alasan eksternal, lanjutkan loop secara otomatis hingga `done == true` dengan batas pengaman iterasi).
  2. Setelah `done == true`, eksekusi `RunDailyReconciliation(yesterdayWib, Notify: true)` dan kirim ringkasan ke EasyWA group.
- Pada sinyal `SIGINT`/`SIGTERM`, HTTP server (`Shutdown` 30s) dan Cron (`cron.Stop()`) menunggu job yang sedang berjalan selesai sebelum menutup kedua pool MySQL.

---

## 8. Rencana Migrasi Data Historis (Cloudflare D1 → MySQL)

Untuk memindahkan seluruh riwayat transaksi, run rekonsiliasi, dan item selisih dari D1 (`flip-recon-db`) ke MySQL `flip_recon` tanpa kehilangan data:

1. **Export Snapshot D1:**
   ```bash
   cd /Users/gelen/Dev/www/ezmeterai/flip-recon
   npx wrangler d1 export flip-recon-db --remote --output=../mcp-go/tmp-d1-export.sql
   ```
   *(Alternatif jika format SQL export terlalu besar: dump per rentang tanggal ke SQLite lokal via API / script `cmd/migrate-d1` dengan `--source-sqlite` atau `--source-sql`.)*
2. **Eksekusi CLI Idempoten (`cmd/migrate-d1`):**
   - Mem-parse tabel `pg_flip_payments`, `reconciliation_runs`, `reconciliation_items`, `sync_runs`, dan `backfill_queue`.
   - Menormalisasi timestamp ISO/spasi ke format MySQL `DATETIME` (`YYYY-MM-DD HH:mm:ss`) serta mengonversi `""`, `"-"`, `"null"` menjadi `SQL NULL`.
   - Melakukan batch upsert 500 baris per transaksi (`ON DUPLICATE KEY UPDATE`), mempertahankan `id` asli pada `reconciliation_runs`, `reconciliation_items`, `sync_runs`, dan `backfill_queue`, lalu menyesuaikan `AUTO_INCREMENT` ke `MAX(id) + 1`.
3. **Verifikasi Checksum Wajib (Harus Match 100%):**
   - `COUNT(*)` untuk kelima tabel di D1 vs MySQL.
   - `SUM(amount)`, `SUM(COALESCE(settlement_amount, 0))`, `SUM(COALESCE(settlement_fee, 0))` pada `pg_flip_payments WHERE status = 'SUCCESSFUL'`.
   - Jumlah baris & total nominal dana tertahan (`is_unsettled = 1`).
   - Jumlah `reconciliation_items WHERE resolved = 0` dikelompokkan per `(severity, category)`.
4. **Delta Sync & Pembaruan Script Backfill:**
   - Jalankan `sync_transactions` (`days=3`) di `mcp-go` setelah cutover untuk menutup jeda waktu selama proses migrasi.
   - Perbarui script [backfill-settlement-biz.ts](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/scripts/backfill-settlement-biz.ts) (atau sediakan subcommand di `mcp-go`) agar target penulisan backfill settlement langsung mengarah ke MySQL `flip_recon`, bukan lagi ke D1.

---

## 9. Roadmap Implementasi Bertahap (Milestones & Deliverables)

| Fase | Judul & Estimasi | Deliverables Utama | Definition of Done (DoD) |
| :--- | :--- | :--- | :--- |
| **Fase 0** | **Prasyarat & Inisialisasi** *(0.5 hari)* | Instal Go `1.24+`, siapkan database `flip_recon` + user RO `ezmeterai_production`, `go mod init github.com/ezmeterai/mcp-go`, `.env.example`. | `go version` aktif, koneksi MySQL R/W dan R/O terverifikasi dari lokal/VPS. |
| **Fase 1** | **Fondasi, Skema & Platform** *(1–1.5 hari)* | `internal/config`, `internal/domain`, `internal/platform/mysql`, `internal/platform/cache`, `internal/platform/clock`, `migrations/000001_init_flip_recon.*.sql`. | Migrasi SQL berhasil di MySQL 8.4; unit test `clock/wib` (termasuk business days) & TTL cache hijau. |
| **Fase 2** | **Repository Layer** *(1.5–2 hari)* | `internal/repository/recon/*` dan `internal/repository/sys/*`. | Integration test terhadap Docker MySQL 8.4 lulus; `EXPLAIN` memastikan nol full-table scan. |
| **Fase 3** | **Integrasi & Business Services** *(2–2.5 hari)* | `internal/integration/flip`, `internal/integration/easywa`, `internal/service/{settlement,search,reconcile,sync}.go`. | Seluruh unit test dengan mock HTTP (`httptest.Server`) & mock MySQL lulus, termasuk uji BigInt & retry Flip. |
| **Fase 4** | **MCP Transport, Auth & Cron** *(1–1.5 hari)* | `internal/transport/http/*`, `internal/transport/mcp/*`, `internal/scheduler/cron.go`, `cmd/server/main.go`. | `POST /mcp` lulus uji JSON-RPC 2.0 single & batch, fail-closed auth (`503`/`401`), dan cron dry-run. |
| **Fase 5** | **Migrasi Data & Parity Testing** *(1.5 hari)* | `cmd/migrate-d1/main.go`, eksekusi migrasi D1 → MySQL, `scripts/parity-check.ts`. | Checksum D1 vs MySQL 100% cocok; diff JSON output ke-6 MCP tool antara TS Worker & Go identik. |
| **Fase 6** | **Containerisasi, Cutover & Soak** *(1 hari + 7 hari soak)* | `Dockerfile`, `docker-compose.yml`, routing Cloudflare Tunnel `tools.ezmeterai.id`, nonaktifkan cron Worker. | `https://tools.ezmeterai.id/mcp` berjalan via `mcp-go`, alert EasyWA 01:00 WIB berjalan tunggal, Hermes MCP terhubung normal. |

---

## 10. Strategi Pengujian & Verifikasi

1. **Unit Tests (`go test ./internal/...`):**
   - `clock/wib_test.go`: Uji perhitungan `subtractBusinessDaysWib` lintas Sabtu–Minggu & batas tahun, serta `wibDateToMysqlLookupRange`.
   - `reconcile_test.go`: Uji `ExtractNumericFlipLinkID` (object, single-encoded JSON, double-encoded JSON, integer 16–19 digit, fallback regex, fallback numeric `reference`).
   - `search_test.go`: Uji seluruh 12 cabang `diagnosis` dan cache deduplikasi `live_check`.
   - `auth_test.go` & `protocol_test.go`: Uji `ADMIN_SECRET` kosong (`503`), token salah (`401`), batch JSON-RPC, notification (`202`).
2. **Integration Tests dengan MySQL 8.4 (Docker):**
   - Uji **Upsert Guard** (`pg_flip_payments`): pastikan row yang sudah memiliki `settlement_date` dan `disbursement_id = 'TU...'` tidak kehilangan status settled atau `raw_payload` saat disinkronkan ulang dengan payload tanpa field settlement.
   - Uji `SaveReconciliationResult` & `ResolveReconciliationItemsByInvoice`: pastikan update `action_note` via `CONCAT`, decrement counter `pg_only_count`/`sys_only_count`, dan transisi otomatis `status = 'MATCHED'`.
   - Uji `EXPLAIN FORMAT=JSON` untuk query `get_unsettled_funds`, `get_daily_settlements`, dan `search_transaction` agar terkonfirmasi menggunakan covering index dan bukan full-table scan.
3. **Differential Parity Test (TS Worker vs `mcp-go`):**
   - Jalankan skrip pembanding yang mengirim payload identik ke Worker (`flip-recon`) dan staging `mcp-go` (dengan snapshot data yang sama) untuk:
     - `get_unsettled_funds` (dengan dan tanpa `min_age_business_days=3`)
     - `get_daily_settlements` (`days=7` dan custom range)
     - `get_reconciliation_report` (`recent_summary` dan `single_date`)
     - `search_transaction` (1 query dan batch 10 query campuran `INV`, `PGPWF`, `link_id`, non-Flip)
4. **Resilience & Graceful Shutdown:**
   - Simulasi Flip forwarder mengembalikan HTTP `429`, `502` HTML page, dan timeout; verifikasi retry & pesan error bersih.
   - Simulasi `SIGTERM` saat request `/mcp` atau sync berjalan dan pastikan proses keluar bersih (`exit 0`).

---

## 11. Risiko, Mitigasi & Rollback Plan

| Risiko | Dampak | Mitigasi |
| :--- | :--- | :--- |
| **Double-shift timezone MySQL (`+7` / `+14` jam)** | Batas tanggal rekonsiliasi H-1 meleset di jam `00:00–07:00 WIB`. | Set `time_zone='%2B07%3A00'&parseTime=false` pada kedua DSN + test khusus transaksi pukul `00:00–06:59 WIB` pada parity check. |
| **Hilangnya data settlement hasil backfill saat sync API** | Dana sudah settled terdeteksi unsettled atau nominal fee hilang. | Pertahankan seluruh kondisi `IF(...)` pada `ON DUPLICATE KEY UPDATE` dan uji lewat integration test wajib. |
| **Double Cron & Double EasyWA Alert saat transisi** | Admin menerima 2 laporan WA atau race condition write jika Worker masih aktif saat cutover. | Set `ENABLE_CRON=false` di `mcp-go` selama fase shadow; saat cutover, hapus `triggers.crons` di [wrangler.jsonc](file:///Users/gelen/Dev/www/ezmeterai/flip-recon/wrangler.jsonc) lalu deploy Worker sebelum mengaktifkan `ENABLE_CRON=true` di `mcp-go`. |
| **Connection exhaustion ke AWS RDS `ezmeterai_production`** | Gangguan pada layanan transaksi utama `backend-user`/`payment`. | Batasi `SYS_DB_DSN` pool (`MaxOpenConns=10`, `ConnMaxLifetime=5m`, `context.WithTimeout` 15s per query) dan gunakan read-replica RDS jika tersedia. |
| **Script backfill settlement masih menulis ke D1** | Data settlement baru tidak masuk ke `mcp-go` MySQL. | Perbarui `backfill-settlement-biz` sebelum decommission D1 agar menulis ke MySQL `flip_recon`. |

### Rollback Plan (< 2 Menit)
Selama minimal **14 hari pasca-cutover**, database D1 `flip-recon-db` dan Worker `flip-recon` **tidak dihapus** (hanya cron Worker yang dinonaktifkan):
1. Kembalikan route/DNS `tools.ezmeterai.id` di Cloudflare Dashboard dari Cloudflare Tunnel kembali ke Worker `flip-recon`.
2. Set `ENABLE_CRON=false` pada container `mcp-go`.
3. Kembalikan `triggers.crons: ["0 18 * * *"]` di `flip-recon/wrangler.jsonc` dan jalankan `wrangler deploy`.
4. Jalankan `sync_transactions` (`days=3`) di Worker untuk mengejar delta data selama periode cutover.

---

## 12. Checklist Kesiapan Cutover (Go-Live Checklist)

- [ ] **Prasyarat & Build:** Go `1.24+` terpasang, `go test -race ./...` lulus 100%, image Docker multi-stage build sukses dengan `time/tzdata` aktif (`Asia/Jakarta`).
- [ ] **Database & Akses:** Skema `flip_recon` ter-migrate di MySQL 8.x; user `SYS_DB_DSN` terkonfirmasi hanya memiliki hak `SELECT` ke `ezmeterai_production`.
- [ ] **Integritas Data D1 → MySQL:** Checksum 5 tabel (`COUNT(*)`, `SUM(amount)`, unsettled count/amount, unresolved recon count) match 100%.
- [ ] **Parity 6 MCP Tools:** Output `get_unsettled_funds`, `get_daily_settlements`, `get_reconciliation_report`, `search_transaction`, `run_reconciliation`, dan `sync_transactions` lolos uji differential terhadap TS Worker.
- [ ] **Keamanan & Jaringan:** `ADMIN_SECRET` terpasang; request tanpa secret mendapat `401`; akses ke `forward` proxy via Docker network internal teruji; Cloudflare Tunnel ke `tools.ezmeterai.id` sehat (`/health` HTTP `200`).
- [ ] **Cron & Notifikasi:** Cron Worker sudah dimatikan sebelum `ENABLE_CRON=true` diaktifkan di `mcp-go`; simulasi EasyWA alert sukses.
- [ ] **Klien MCP:** Koneksi `hermes mcp` ke `https://tools.ezmeterai.id/mcp` teruji memanggil seluruh 6 tool tanpa error.
- [ ] **Rollback Siap:** D1 & Worker `flip-recon` tetap dipertahankan dalam status standby minimal 14 hari sebelum decommission permanen.
