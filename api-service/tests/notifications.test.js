'use strict';

const mockExecute = jest.fn();

jest.mock('../src/db/pool', () => ({
  getPool: jest.fn(() => ({ execute: mockExecute })),
}));

jest.mock('../src/kafka/producer', () => ({
  publish: jest.fn(),
  disconnect: jest.fn().mockResolvedValue(undefined),
}));

process.env.KAFKA_BROKERS = 'localhost:9092';
process.env.KAFKA_TOPIC = 'user-activity';
process.env.DB_HOST = 'localhost';
process.env.DB_NAME = 'notification_db';
process.env.DB_USER = 'test';
process.env.DB_PASSWORD = 'test';

const request = require('supertest');
const app = require('../src/index');

const SAMPLE_NOTIFICATION = {
  notification_id: 'aaa-111',
  recipient_user_id: 'user-123',
  event_type: 'user_liked_post',
  message_content: 'User abc liked your post',
  status: 'unread',
  created_at: new Date().toISOString(),
  processed_event_id: 'evt-001',
};

describe('GET /api/users/:userId/notifications', () => {
  beforeEach(() => jest.clearAllMocks());

  it('returns 200 with an array of notifications', async () => {
    mockExecute.mockResolvedValueOnce([[SAMPLE_NOTIFICATION]]);

    const res = await request(app)
      .get('/api/users/user-123/notifications')
      .expect(200);

    expect(Array.isArray(res.body)).toBe(true);
    expect(res.body[0].recipient_user_id).toBe('user-123');
  });

  it('returns 200 with an empty array when no notifications exist', async () => {
    mockExecute.mockResolvedValueOnce([[]]);

    const res = await request(app)
      .get('/api/users/user-999/notifications')
      .expect(200);

    expect(res.body).toEqual([]);
  });

  it('queries with the correct recipient_user_id and unread filter', async () => {
    mockExecute.mockResolvedValueOnce([[]]);

    await request(app).get('/api/users/user-xyz/notifications');

    const [sql, params] = mockExecute.mock.calls[0];
    expect(sql).toMatch(/status = 'unread'/);
    expect(params).toContain('user-xyz');
  });
});

describe('PATCH /api/notifications/:notificationId/read', () => {
  beforeEach(() => jest.clearAllMocks());

  it('returns 204 when the update succeeds', async () => {
    mockExecute.mockResolvedValueOnce([{ affectedRows: 1 }]);

    await request(app)
      .patch('/api/notifications/aaa-111/read')
      .expect(204);
  });

  it('returns 404 when notification does not exist', async () => {
    mockExecute.mockResolvedValueOnce([{ affectedRows: 0 }]);

    const res = await request(app)
      .patch('/api/notifications/non-existent/read')
      .expect(404);

    expect(res.body.error).toBe('Notification not found');
  });

  it('executes an UPDATE with the correct notification id', async () => {
    mockExecute.mockResolvedValueOnce([{ affectedRows: 1 }]);

    await request(app).patch('/api/notifications/aaa-111/read');

    const [sql, params] = mockExecute.mock.calls[0];
    expect(sql).toMatch(/UPDATE notifications/i);
    expect(sql).toMatch(/status = 'read'/);
    expect(params).toContain('aaa-111');
  });
});
