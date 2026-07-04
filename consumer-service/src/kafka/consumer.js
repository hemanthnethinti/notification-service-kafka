'use strict';

const { Kafka } = require('kafkajs');
const config = require('../config/env');
const { handleEvent } = require('../handlers/eventHandlers');

const kafka = new Kafka({
  clientId: 'consumer-service',
  brokers: config.kafka.brokers,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

const consumer = kafka.consumer({
  groupId: config.kafka.groupId,
  heartbeatInterval: 3000,
  sessionTimeout: 30000,
});

async function start() {
  await consumer.connect();
  console.log(`[CONSUMER] Connected to Kafka — group: ${config.kafka.groupId}`);

  await consumer.subscribe({
    topic: config.kafka.topic,
    fromBeginning: false,
  });
  console.log(`[CONSUMER] Subscribed to topic: ${config.kafka.topic}`);

  await consumer.run({
    autoCommit: false, // manual offset management for at-least-once safety
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value ? message.value.toString() : null;

      if (!rawValue) {
        console.warn('[CONSUMER] Received empty message — skipping');
        // commit so we don't get stuck on a poison pill
        await consumer.commitOffsets([
          { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
        ]);
        return;
      }

      let event;
      try {
        event = JSON.parse(rawValue);
      } catch {
        console.error('[CONSUMER] Failed to parse message JSON — skipping:', rawValue);
        await consumer.commitOffsets([
          { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
        ]);
        return;
      }

      // handleEvent throws on unexpected DB errors — do NOT commit in that case
      await handleEvent(event);

      // Only reach here on success or graceful skip
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
}

async function stop() {
  await consumer.disconnect();
  console.log('[CONSUMER] Disconnected from Kafka');
}

module.exports = { start, stop };
