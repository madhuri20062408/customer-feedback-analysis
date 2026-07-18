# Event-Driven Customer Feedback Analysis Service

This project implements an event-driven microservice architecture for ingesting, processing, and analyzing customer feedback asynchronously using Apache Kafka and Python.

## Architectural Overview

The system consists of the following components:
1. **Feedback API (Flask)**: A lightweight, stateless REST API that receives customer feedback, validates it, and rapidly publishes an event to Kafka.
2. **Message Broker (Apache Kafka & Zookeeper)**: Decouples the ingestion API from the backend processing, providing a highly scalable and fault-tolerant message queue.
3. **Worker Service (Python + NLTK)**: A background consumer service that listens to the Kafka topic, processes feedback using NLTK's VADER sentiment analyzer, and stores the results idempotently in the database.
4. **Database (MySQL)**: Persistent storage for raw feedback and the generated sentiment scores.

## Setup Instructions

### Prerequisites
- Docker
- Docker Compose

### Running the Application

1. **Clone the repository** (or navigate to the project directory).
2. **Environment Configuration**: Create a `.env` file based on `.env.example`.
   ```bash
   cp .env.example .env
   ```
3. **Start the services** using Docker Compose:
   ```bash
   docker-compose up -d --build
   ```
   *Note: This command will pull necessary images (MySQL, Kafka, Zookeeper, Python), build the `api` and `worker` services, and initialize the database schema. The worker container will also download NLTK data during its build process.*

4. **Verify Health**: Wait a few moments for Kafka and MySQL to initialize fully. Docker Compose uses health checks to ensure the `api` and `worker` don't attempt to connect before the infrastructure is ready.
   ```bash
   docker-compose ps
   ```

### Running Tests
To run the automated tests (unit tests for the API), you can execute pytest or unittest within the API container or locally if dependencies are installed.
```bash
docker-compose exec api python -m unittest discover -s tests
```
*(Alternatively, run it locally pointing to the `tests/test_api.py` file)*

## API Documentation

### 1. Submit Feedback
**Endpoint**: `POST /feedback`
**Description**: Ingests customer feedback and queues it for asynchronous processing.
**Request Body (JSON)**:
```json
{
  "customer_id": "cust123",
  "feedback_text": "The new feature is amazing, I love it!",
  "timestamp": "2023-10-27T10:00:00Z"
}
```
**Response (202 Accepted)**:
```json
{
  "message": "Feedback received for processing",
  "message_id": "a1b2c3d4-e5f6-7a8b-9c0d-1e2f3a4b5c6d"
}
```

### 2. Retrieve Feedback by ID
**Endpoint**: `GET /feedback/{message_id}`
**Description**: Fetches a specific feedback entry and its sentiment score.
**Response (200 OK)**:
```json
{
  "message_id": "a1b2c3d4-e5f6-7a8b-9c0d-1e2f3a4b5c6d",
  "customer_id": "cust123",
  "feedback_text": "The new feature is amazing, I love it!",
  "sentiment_score": "positive",
  "feedback_timestamp": "2023-10-27T10:00:00",
  "analysis_timestamp": "2023-10-27T10:00:02"
}
```

### 3. Filter Feedback by Sentiment
**Endpoint**: `GET /feedback?sentiment={positive|negative|neutral}&page=1&limit=10`
**Description**: Retrieves a paginated list of feedback entries filtered by their sentiment.
**Response (200 OK)**:
```json
{
  "data": [
    {
      "message_id": "a1b2c3d4-e5f6-7a8b-9c0d-1e2f3a4b5c6d",
      "customer_id": "cust123",
      "feedback_text": "The new feature is amazing, I love it!",
      "sentiment_score": "positive",
      "feedback_timestamp": "2023-10-27T10:00:00",
      "analysis_timestamp": "2023-10-27T10:00:02"
    }
  ],
  "page": 1,
  "limit": 10
}
```

## Design Choices & Idempotency
- **Kafka**: Chosen for its robust event streaming capabilities, allowing the API to respond immediately to clients without waiting for potentially slow ML inferences.
- **NLTK (VADER)**: A fast, rule-based sentiment analysis tool excellent for social media or feedback-style text.
- **Idempotency**: The worker uses MySQL `INSERT IGNORE` with `message_id` as the primary key. If a consumer crashes after inserting to DB but before committing the Kafka offset, Kafka will redeliver the message. The `INSERT IGNORE` prevents duplicate entries from being created during this retry, ensuring exactly-once processing semantics for the database state.
- **Dead-Letter Queue (DLQ) Considerations**: While not fully implemented for this initial version, future iterations should include a DLQ. Messages that fail processing repeatedly (e.g., due to parsing errors or malformed text) would be routed to a separate Kafka DLQ topic for manual inspection and debugging without halting the main processing pipeline.
