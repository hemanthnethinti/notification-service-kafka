# notification-service-kafka

Event-driven notification service built with Apache Kafka, Node.js, MySQL, and Docker. Publishes user activity events to Kafka and processes them asynchronously to generate notifications using a producer-consumer architecture.

## Architecture

```
Client → POST /api/user-activity-events
           ↓
       API Service (Express)
           ↓  publishes
       Apache Kafka  (topic: user-activity)
           ↓  subscribes
       Consumer Service
           ↓  inserts
       MySQL (notifications table)
           ↑  reads / updates
       GET /api/users/:id/notifications
       PATCH /api/notifications/:id/read
```

## Project Structure

```
notification-service-kafka/
├── api-service/          # REST API + Kafka producer
│   ├── src/
│   │   ├── config/       # env parsing
│   │   ├── db/           # mysql2 pool
│   │   ├── kafka/        # producer
│   │   ├── middleware/   # joi validation
│   │   └── routes/       # express routers
│   └── tests/
├── consumer-service/     # Kafka consumer + DB writer
│   ├── src/
│   │   ├── config/
│   │   ├── db/
│   │   ├── kafka/        # consumer (manual offset commit)
│   │   └── handlers/     # business logic + idempotency
│   └── tests/
├── database/
│   └── init.sql          # schema + UNIQUE constraint
├── docker-compose.yml
└── .env.example
```

## Prerequisites

- Docker Desktop (v4+)
- Node.js 20 (for running tests locally)
- npm 9+

## Quick Start

```bash
# 1. Clone and enter the repo
git clone <repo-url>
cd notification-service-kafka

# 2. Bring everything up
docker-compose up --build -d

# 3. Tail logs
docker-compose logs -f api-service consumer-service
```

The compose file now includes safe local defaults, so copying `.env.example` is optional for development.

The API is available at `http://localhost:3000`.

## API Reference

### Publish a user activity event

```
POST /api/user-activity-events
Content-Type: application/json

{
  "event_type": "user_liked_post",
  "payload": {
    "user_id":      "actor-uuid",
    "recipient_id": "post-owner-uuid",
    "post_id":      "post-uuid"
  }
}
```

Response `202 Accepted`:

```json
{ "message": "Event published successfully", "event_id": "uuid" }
```

Supported `event_type` values processed by the consumer:

- `user_liked_post` → "User {user_id} liked your post"
- `user_commented` → "User {user_id} commented on your post"

### Get unread notifications for a user

```
GET /api/users/:userId/notifications
```

Response `200 OK` — array of notification objects, ordered newest-first.

### Mark a notification as read

```
PATCH /api/notifications/:notificationId/read
```

Response `204 No Content` on success, `404 Not Found` if not found.

### Health check

```
GET /health  →  200 { "status": "ok" }
```

## Running Tests

Tests use jest and supertest. All infrastructure dependencies are mocked — no running Kafka or MySQL needed.

```bash
# API service tests
cd api-service
npm install
npm test

# Consumer service tests
cd consumer-service
npm install
npm test
```

To run the full suite inside Docker:

```bash
docker compose -f docker-compose.test.yml up --build --abort-on-container-exit --exit-code-from test-suite
```

## Design Notes

| Concern            | Decision                                                                       |
| ------------------ | ------------------------------------------------------------------------------ |
| Delivery guarantee | `acks=all` on producer; at-least-once from Kafka                               |
| Idempotency        | DB UNIQUE constraint on `processed_event_id`; `ER_DUP_ENTRY` caught and logged |
| Offset management  | Manual commit after successful DB write; crash before commit = automatic retry |
| Scalability        | Consumer group `notification-consumer-group` allows multiple consumer replicas |
| Security           | All secrets via env vars; none hardcoded                                       |

## Stopping the System

```bash
docker-compose down          # stop containers, keep volumes
docker-compose down -v       # stop containers and remove MySQL volume
```
