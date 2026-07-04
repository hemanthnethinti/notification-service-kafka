'use strict';

const Joi = require('joi');

const activityEventSchema = Joi.object({
  event_type: Joi.string().trim().min(1).required(),
  payload: Joi.object({
    user_id: Joi.string().trim().min(1).required(),
    recipient_id: Joi.string().trim().min(1).required(),
  }).unknown(true).required(), // allow extra fields like post_id, liked_by_user_id
}).required();

function validateActivityEvent(req, res, next) {
  const { error, value } = activityEventSchema.validate(req.body, {
    abortEarly: false,
    stripUnknown: false,
  });

  if (error) {
    const details = error.details.map((d) => d.message);
    return res.status(400).json({ error: 'Validation failed', details });
  }

  req.body = value;
  return next();
}

module.exports = { validateActivityEvent };
