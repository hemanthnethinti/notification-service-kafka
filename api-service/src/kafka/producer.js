'use strict';

const { Kafka } = require('kafkajs');
const config = require('../config/env');

const kafka = new Kafka({
  clientId: 'api-service',
  brokers: config.kafka.brokers,
});

const producer = kafka.producer({
  allowAutoTopicCreation: true,
  transactionTimeout: 30000,
});

let connected = false;

async function connect() {
  if (!connected) {
    await producer.connect();
    connected = true;
  }
}

async function publish(topic, message) {
  await connect();
  await producer.send({
    topic,
    acks: -1, // acks=all — wait for full ISR acknowledgement
    messages: [{ value: JSON.stringify(message) }],
  });
}

async function disconnect() {
  if (connected) {
    await producer.disconnect();
    connected = false;
  }
}

module.exports = { publish, disconnect };
