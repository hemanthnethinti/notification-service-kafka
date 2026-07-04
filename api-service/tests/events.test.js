'use strict';

jest.mock('../src/kafka/producer', () => ({
  publish: jest.fn().mockResolvedValue(undefined),
  disconnect: jest.fn().mockResolvedValue(undefined),
}));

// DB pool is not used by the events route — mock it anyway so the module loads
jest.mock('../src/db/pool', () => ({
  getPool: jest.fn(),
}));

// Stub env vars before app is required
process.env.KAFKA_BROKERS = 'localhost:9092';
process.env.KAFKA_TOPIC = 'user-activity';
process.env.DB_HOST = 'localhost';
process.env.DB_NAME = 'notification_db';
process.env.DB_USER = 'test';
process.env.DB_PASSWORD = 'test';

const request = require('supertest');
const app = require('../src/index');
const producer = require('../src/kafka/producer');

const VALID_BODY = {
  event_type: 'user_liked_post',
  payload: {
    user_id: '11111111-1111-1111-1111-111111111111',
    recipient_id: '22222222-2222-2222-2222-222222222222',
    post_id: '33333333-3333-3333-3333-333333333333',
  },
};

describe('POST /api/user-activity-events', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  it('returns 202 and an event_id on a valid request', async () => {
    const res = await request(app)
      .post('/api/user-activity-events')
      .send(VALID_BODY)
      .expect(202);

    expect(res.body.message).toBe('Event published successfully');
    expect(res.body.event_id).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i
    );
  });

  it('calls producer.publish with the correct topic', async () => {
    await request(app)
      .post('/api/user-activity-events')
      .send(VALID_BODY)
      .expect(202);

    expect(producer.publish).toHaveBeenCalledTimes(1);
    const [topic] = producer.publish.mock.calls[0];
    expect(topic).toBe('user-activity');
  });

  it('publishes a well-structured message envelope', async () => {
    await request(app)
      .post('/api/user-activity-events')
      .send(VALID_BODY)
      .expect(202);

    const [, envelope] = producer.publish.mock.calls[0];
    expect(envelope).toMatchObject({
      source: 'api-service',
      event_type: 'user_liked_post',
      payload: {
        user_id: VALID_BODY.payload.user_id,
        recipient_id: VALID_BODY.payload.recipient_id,
      },
    });
    expect(typeof envelope.event_id).toBe('string');
    expect(typeof envelope.timestamp).toBe('string');
    expect(new Date(envelope.timestamp).toISOString()).toBe(envelope.timestamp);
  });

  it('returns 400 when event_type is missing', async () => {
    const res = await request(app)
      .post('/api/user-activity-events')
      .send({ payload: VALID_BODY.payload })
      .expect(400);

    expect(res.body.error).toBe('Validation failed');
    expect(producer.publish).not.toHaveBeenCalled();
  });

  it('returns 400 when payload.user_id is missing', async () => {
    const body = {
      event_type: 'user_liked_post',
      payload: { recipient_id: '22222222-2222-2222-2222-222222222222' },
    };
    const res = await request(app)
      .post('/api/user-activity-events')
      .send(body)
      .expect(400);

    expect(res.body.error).toBe('Validation failed');
  });

  it('returns 400 when payload.recipient_id is missing', async () => {
    const body = {
      event_type: 'user_liked_post',
      payload: { user_id: '11111111-1111-1111-1111-111111111111' },
    };
    const res = await request(app)
      .post('/api/user-activity-events')
      .send(body)
      .expect(400);

    expect(res.body.error).toBe('Validation failed');
  });

  it('returns 400 when the body is empty', async () => {
    await request(app).post('/api/user-activity-events').send({}).expect(400);
    expect(producer.publish).not.toHaveBeenCalled();
  });

  it('returns 500 when the producer throws', async () => {
    producer.publish.mockRejectedValueOnce(new Error('Kafka unavailable'));
    await request(app)
      .post('/api/user-activity-events')
      .send(VALID_BODY)
      .expect(500);
  });
});
