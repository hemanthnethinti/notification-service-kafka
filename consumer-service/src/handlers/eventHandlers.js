'use strict';

const { randomUUID } = require('crypto');
const { getPool } = require('../db/pool');

// MySQL error code for duplicate entry on a unique constraint
const MYSQL_DUPLICATE_ENTRY = 'ER_DUP_ENTRY';

/**
 * Builds the notification message for supported event types.
 * Returns null for unknown event types so the caller can skip gracefully.
 */
function buildNotification(event) {
  const { event_id, event_type, payload } = event;
  const { user_id, recipient_id } = payload;

  switch (event_type) {
    case 'user_liked_post':
      return {
        notification_id: randomUUID(),
        recipient_user_id: recipient_id,
        event_type,
        message_content: `User ${user_id} liked your post`,
        processed_event_id: event_id,
      };

    case 'user_commented':
      return {
        notification_id: randomUUID(),
        recipient_user_id: recipient_id,
        event_type,
        message_content: `User ${user_id} commented on your post`,
        processed_event_id: event_id,
      };

    default:
      return null;
  }
}

/**
 * Processes a single Kafka event message.
 *
 * Returns true  → message was handled (inserted or duplicate-skipped).
 * Returns false → event_type not recognised, skip silently.
 * Throws        → unexpected DB error, caller must NOT commit offset.
 */
async function handleEvent(event) {
  const notification = buildNotification(event);

  if (!notification) {
    console.warn(`[CONSUMER] Unknown event_type "${event.event_type}" — skipping`);
    return false;
  }

  const pool = getPool();

  try {
    await pool.execute(
      `INSERT INTO notifications
         (notification_id, recipient_user_id, event_type, message_content, status, processed_event_id)
       VALUES (?, ?, ?, ?, 'unread', ?)`,
      [
        notification.notification_id,
        notification.recipient_user_id,
        notification.event_type,
        notification.message_content,
        notification.processed_event_id,
      ]
    );

    console.log(
      `[CONSUMER] Notification created — event_id=${event.event_id} ` +
      `recipient=${notification.recipient_user_id} type=${event.event_type}`
    );
    return true;
  } catch (err) {
    // Idempotency guard: swallow duplicate-key errors, let all others propagate.
    if (err.code === MYSQL_DUPLICATE_ENTRY) {
      console.info(
        `[CONSUMER] Duplicate event skipped — event_id=${event.event_id} ` +
        `(processed_event_id already exists)`
      );
      return true; // treat as success so offset gets committed
    }
    throw err; // unexpected error — bubble up so offset is NOT committed
  }
}

module.exports = { handleEvent, buildNotification };
