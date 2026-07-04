'use strict';

function required(key) {
  const val = process.env[key];
  if (!val) throw new Error(`Missing required environment variable: ${key}`);
  return val;
}

module.exports = {
  kafka: {
    brokers: required('KAFKA_BROKERS').split(','),
    topic: process.env.KAFKA_TOPIC || 'user-activity',
    groupId: process.env.KAFKA_CONSUMER_GROUP || 'notification-consumer-group',
  },

  db: {
    host: required('DB_HOST'),
    port: parseInt(process.env.DB_PORT || '3306', 10),
    database: required('DB_NAME'),
    user: required('DB_USER'),
    password: required('DB_PASSWORD'),
    connectionLimit: 5,
    waitForConnections: true,
    queueLimit: 0,
  },
};
