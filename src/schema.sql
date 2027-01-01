CREATE TABLE IF NOT EXISTS jf_jobs(
  id BIGINT AUTO_INCREMENT PRIMARY KEY, handler VARCHAR(100), queue VARCHAR(100), payload LONGTEXT,
  state VARCHAR(16) DEFAULT 'queued', due DATETIME(6), attempts INT DEFAULT 0,
  owner CHAR(32), lease_until DATETIME(6), error_type VARCHAR(255), schedule_name VARCHAR(100),
  INDEX by_schedule(schedule_name,id), INDEX by_owner(owner), INDEX ready(queue,state,due), INDEX expired(queue,state,lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE TABLE IF NOT EXISTS jf_schedules(
  name VARCHAR(100) PRIMARY KEY, handler VARCHAR(100), queue VARCHAR(100), payload LONGTEXT,
  cron VARCHAR(255), next_due DATETIME(6), INDEX upcoming(queue,next_due)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
ALTER TABLE jf_jobs
  ADD COLUMN IF NOT EXISTS finished_utc DATETIME(6) NULL,
  ADD COLUMN IF NOT EXISTS legacy_history BOOLEAN NOT NULL DEFAULT FALSE,
  ADD INDEX IF NOT EXISTS history_expiry(queue,state,finished_utc,legacy_history);
