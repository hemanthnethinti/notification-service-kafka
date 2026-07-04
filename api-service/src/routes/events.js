'use strict';

const { Router } = require('express');
const { randomUUID } = require('crypto');
const producer = require('../kafka/producer');
const { validateActivityEvent } = require('../middleware/validate');
const config = require('../config/env');

const router = Router();

router.post('/', validateActivityEvent, async (req, res, next) => {
  try {
    const { event_type, payload } = req.body;

    const envelope = {
      event_id: randomUUID(),
      timestamp: new Date().toISOString(),
      source: 'api-service',
      event_type,
      payload: {
        user_id: payload.user_id,
        recipient_id: payload.recipient_id,
        // forward any extra context fields (post_id, comment_id, etc.)
        ...Object.fromEntries(
          Object.entries(payload).filter(([k]) => !['user_id', 'recipient_id'].includes(k))
        ),
      },
    };

    await producer.publish(config.kafka.topic, envelope);

    return res.status(202).json({
      message: 'Event published successfully',
      event_id: envelope.event_id,
    });
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
