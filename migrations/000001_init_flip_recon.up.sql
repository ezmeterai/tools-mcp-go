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
