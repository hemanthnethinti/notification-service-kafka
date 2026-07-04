'use strict';

const mockExecute = jest.fn();

jest.mock('../src/db/pool', () => ({
  getPool: jest.fn(() => ({ execute: mockExecute })),
}));

// Stub required env vars before any module under test loads
process.env.KAFKA_BROKERS = 'localhost:9092';
process.env.KAFKA_TOPIC = 'user-activity';
process.env.KAFKA_CONSUMER_GROUP = 'notification-consumer-group';
process.env.DB_HOST = 'localhost';
process.env.DB_NAME = 'notification_db';
process.env.DB_USER = 'test';
process.env.DB_PASSWORD = 'test';

const { handleEvent, buildNotification } = require('../src/handlers/eventHandlers');

const USER_LIKED_EVENT = {
  event_id: 'evt-001-uuid',
  timestamp: '2024-01-01T00:00:00.000Z',
  source: 'api-service',
  event_type: 'user_liked_post',
  payload: {
    user_id: 'actor-user-uuid',
    recipient_id: 'recipient-user-uuid',
    post_id: 'post-uuid',
  },
};

const USER_COMMENTED_EVENT = {
  event_id: 'evt-002-uuid',
  timestamp: '2024-01-01T00:01:00.000Z',
  source: 'api-service',
  event_type: 'user_commented',
  payload: {
    user_id: 'actor-user-uuid',
    recipient_id: 'recipient-user-uuid',
    post_id: 'post-uuid',
  },
};

describe('buildNotification', () => {
  it('builds a notification for user_liked_post', () => {
    const n = buildNotification(USER_LIKED_EVENT);
    expect(n).not.toBeNull();
    expect(n.event_type).toBe('user_liked_post');
    expect(n.recipient_user_id).toBe('recipient-user-uuid');
    expect(n.message_content).toContain('actor-user-uuid');
    expect(n.message_content).toContain('liked');
    expect(n.processed_event_id).toBe('evt-001-uuid');
    expect(typeof n.notification_id).toBe('string');
  });

  it('builds a notification for user_commented', () => {
    const n = buildNotification(USER_COMMENTED_EVENT);
    expect(n).not.toBeNull();
    expect(n.event_type).toBe('user_commented');
    expect(n.recipient_user_id).toBe('recipient-user-uuid');
    expect(n.message_content).toContain('commented');
    expect(n.processed_event_id).toBe('evt-002-uuid');
  });

  it('returns null for an unknown event_type', () => {
    const n = buildNotification({ ...USER_LIKED_EVENT, event_type: 'user_followed' });
    expect(n).toBeNull();
  });

  it('generates distinct notification_ids for duplicate calls', () => {
    const a = buildNotification(USER_LIKED_EVENT);
    const b = buildNotification(USER_LIKED_EVENT);
    expect(a.notification_id).not.toBe(b.notification_id);
  });
});

describe('handleEvent — successful insert', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    mockExecute.mockResolvedValue([{ affectedRows: 1 }]);
  });

  it('inserts a notification for user_liked_post', async () => {
    const result = await handleEvent(USER_LIKED_EVENT);
    expect(result).toBe(true);
    expect(mockExecute).toHaveBeenCalledTimes(1);
    const [sql, params] = mockExecute.mock.calls[0];
    expect(sql).toMatch(/INSERT INTO notifications/i);
    expect(params).toContain('evt-001-uuid'); // processed_event_id
    expect(params).toContain('recipient-user-uuid');
  });

  it('inserts a notification for user_commented', async () => {
    const result = await handleEvent(USER_COMMENTED_EVENT);
    expect(result).toBe(true);
    expect(mockExecute).toHaveBeenCalledTimes(1);
    const [, params] = mockExecute.mock.calls[0];
    expect(params).toContain('evt-002-uuid');
  });

  it('skips silently and returns false for an unknown event_type', async () => {
    const result = await handleEvent({ ...USER_LIKED_EVENT, event_type: 'user_followed' });
    expect(result).toBe(false);
    expect(mockExecute).not.toHaveBeenCalled();
  });
});

describe('handleEvent — idempotency / duplicate handling', () => {
  beforeEach(() => jest.clearAllMocks());

  it('catches ER_DUP_ENTRY and returns true without re-throwing', async () => {
    const dupErr = Object.assign(new Error("Duplicate entry 'evt-001-uuid'"), {
      code: 'ER_DUP_ENTRY',
    });
    mockExecute.mockRejectedValueOnce(dupErr);

    const result = await handleEvent(USER_LIKED_EVENT);
    expect(result).toBe(true); // offset should still be committed
  });

  it('does NOT suppress unexpected DB errors', async () => {
    const unexpectedErr = Object.assign(new Error('Table is full'), {
      code: 'ER_RECORD_FILE_FULL',
    });
    mockExecute.mockRejectedValueOnce(unexpectedErr);

    await expect(handleEvent(USER_LIKED_EVENT)).rejects.toThrow('Table is full');
  });
});
