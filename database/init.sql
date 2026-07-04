CREATE DATABASE IF NOT EXISTS notification_db;
USE notification_db;

CREATE TABLE IF NOT EXISTS notifications (
  notification_id   VARCHAR(36)                     NOT NULL,
  recipient_user_id VARCHAR(36)                     NOT NULL,
  event_type        VARCHAR(100)                    NOT NULL,
  message_content   TEXT                            NOT NULL,
  status            ENUM('unread', 'read')          NOT NULL DEFAULT 'unread',
  created_at        TIMESTAMP                       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  processed_event_id VARCHAR(36)                   NOT NULL,

  PRIMARY KEY (notification_id),
  UNIQUE KEY uq_processed_event_id (processed_event_id),
  INDEX idx_recipient_status (recipient_user_id, status),
  INDEX idx_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
