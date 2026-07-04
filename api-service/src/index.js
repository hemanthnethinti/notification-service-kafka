'use strict';

const express = require('express');
const producer = require('./kafka/producer');

const eventsRouter = require('./routes/events');
const notificationsRouter = require('./routes/notifications');

const app = express();

app.use(express.json());

// health check — useful for load balancers / compose readiness probes
app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.use('/api/user-activity-events', eventsRouter);
app.use('/api', notificationsRouter);

// global error handler
// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  console.error('[API] Unhandled error:', err.message);
  res.status(500).json({ error: 'Internal server error' });
});

module.exports = app; // exported for tests

if (require.main === module) {
  const config = require('./config/env');

  const start = async () => {
    await producer.disconnect().catch(() => {}); // reset any stale connection
    const server = app.listen(config.port, () => {
      console.log(`[API] Server listening on port ${config.port}`);
    });

    const shutdown = async (signal) => {
      console.log(`[API] ${signal} received — shutting down`);
      await producer.disconnect();
      server.close(() => process.exit(0));
    };

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));
  };

  start().catch((err) => {
    console.error('[API] Startup failed:', err.message);
    process.exit(1);
  });
}
