'use strict';

const { Router } = require('express');
const { getPool } = require('../db/pool');

const router = Router();

// GET /api/users/:userId/notifications
// Returns all unread notifications for a user, newest first.
router.get('/users/:userId/notifications', async (req, res, next) => {
  try {
    const { userId } = req.params;

    if (!userId || typeof userId !== 'string' || !userId.trim()) {
      return res.status(400).json({ error: 'userId path parameter is required' });
    }

    const pool = getPool();
    const [rows] = await pool.execute(
      `SELECT
         notification_id,
         recipient_user_id,
         event_type,
         message_content,
         status,
         created_at,
         processed_event_id
       FROM notifications
       WHERE recipient_user_id = ? AND status = 'unread'
       ORDER BY created_at DESC`,
      [userId.trim()]
    );

    return res.status(200).json(rows);
  } catch (err) {
    return next(err);
  }
});

// PATCH /api/notifications/:notificationId/read
// Marks a notification as read.
router.patch('/notifications/:notificationId/read', async (req, res, next) => {
  try {
    const { notificationId } = req.params;

    if (!notificationId || typeof notificationId !== 'string' || !notificationId.trim()) {
      return res.status(400).json({ error: 'notificationId path parameter is required' });
    }

    const pool = getPool();
    const [result] = await pool.execute(
      `UPDATE notifications SET status = 'read' WHERE notification_id = ?`,
      [notificationId.trim()]
    );

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Notification not found' });
    }

    return res.status(204).send();
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
