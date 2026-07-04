'use strict';

const { start, stop } = require('./kafka/consumer');

async function main() {
  try {
    await start();
  } catch (err) {
    console.error('[CONSUMER] Fatal startup error:', err.message);
    process.exit(1);
  }
}

const shutdown = async (signal) => {
  console.log(`[CONSUMER] ${signal} received — shutting down`);
  await stop();
  process.exit(0);
};

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

main();
