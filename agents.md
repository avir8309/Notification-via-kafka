Scalable Notification System --- Architecture and Implementation Plan
1. Project Goal
Build a centralized, scalable, asynchronous notification platform that
can send:
- Email notifications
- SMS notifications
- Mobile push notifications
Other application services (Order, Payment, User, Chat, etc.) should
submit notification requests without waiting for external providers to
deliver them.

The system should accept requests quickly, process them asynchronously
through Apache Kafka, persist delivery state, retry transient failures,
prevent duplicate sends where possible, and scale workers independently.

This is a learning project that will evolve toward production-style
architecture. We will implement it incrementally rather than building
every component at once.
2. Requirements
Functional requirements
1. Accept a notification request from another service.
2. Support email, SMS, and push channels.
3. Support immediate notifications first; scheduled notifications can
   be added later.
4. Store notification requests and delivery attempts.
5. Track statuses such as ACCEPTED, QUEUED, PROCESSING, SENT,
   FAILED, and DLQ.
6. Retry transient provider failures.
7. Route permanently invalid messages to a dead-letter queue (DLQ).
8. Support idempotency keys to reduce duplicate notification creation
   and delivery.
9. Allow clients to query notification status.
10. Support templates and user preferences in later milestones.
Non-functional requirements
- Asynchronous processing and low request latency.
- Independent scaling for email, SMS, and push.
- Resilience to provider outages and worker crashes.
- At-least-once Kafka consumption with idempotent application
  behavior.
- Observability through metrics, structured logs, and tracing.
- Secure handling of recipient information and provider credentials.
3. High-Level Architecture
```mermaid
flowchart TD
    A[Order / Payment / User / Chat Services] --> B[Notification API]
    B --> C[(PostgreSQL)]
    B --> D[Transactional Outbox]
    D --> E[Outbox Publisher]
    E --> K[Apache Kafka]
    K --> T1[notification.email]
    K --> T2[notification.sms]
    K --> T3[notification.push]
    T1 --> W1[Email Worker Group]
    T2 --> W2[SMS Worker Group]
    T3 --> W3[Push Worker Group]
    W1 --> P1[Email Provider]
    W2 --> P2[SMS Gateway]
    W3 --> P3[FCM / APNs]
    W1 --> C
    W2 --> C
    W3 --> C
    W1 --> R[(Redis)]
    W2 --> R
    W3 --> R
    M[Metrics / Logs / Traces] --- B
    M --- E
    M --- W1
    M --- W2
    M --- W3
```
Main components
  Component                           Responsibility
  Notification API                    Authenticates callers, validates
requests, accepts notification
requests

  Notification Orchestrator           Applies routing rules and
determines the target channel(s)

  PostgreSQL                          Stores notification records,
status, attempts, and outbox events

  Transactional Outbox                Atomically stores the notification
request and event to publish

  Outbox Publisher                    Reads pending outbox records and
publishes events to Kafka

  Kafka                               Durable event transport and
buffering between request intake
and workers

  Email Worker                        Consumes email events and calls an
email provider

  SMS Worker                          Consumes SMS events and calls an
SMS provider

  Push Worker                         Consumes push events and calls
FCM/APNs

  Redis                               Rate limiting, caching, and
short-lived coordination where
appropriate
Monitoring                          Tracks throughput, latency,
failures, retries, and Kafka
consumer lag
The first implementation can keep the API and orchestration logic in one
deployable application. Workers can be separate deployable processes. We
should avoid splitting every small responsibility into a microservice
before there is a clear reason.
4. Technology Decisions
  Area                    Initial choice          Reason
  Language                Scala 3                Strong type-safety and
functional concurrency support for Kafka-based services

  Application framework   http4s                  Functional REST APIs,
typed configuration, and health checks

  Messaging               Apache Kafka            Durable asynchronous
event streaming and
horizontal consumer
scaling

  Database                PostgreSQL              Reliable persistence
and transactional
outbox support

  Cache / rate limits     Redis                   Fast counters, caching,
and short-lived
coordination

  Local environment       Docker Compose          Reproducible local
development

  API documentation       OpenAPI / Swagger       Easy API exploration

  Metrics                 Prometheus              Metrics collection

  Dashboards              Grafana                 Operational visibility
Deployment later        Kubernetes              Independent deployment
and scaling
We will use Scala 3 and http4s to make the project straightforward to
implement and debug. Kafka concepts learned here will transfer directly
to other JVM applications.
5. API Design
Submit a notification
POST /api/v1/notifications

Example request:
{
  "idempotencyKey": "order-8472-confirmation",
  "eventType": "ORDER_PLACED",
  "recipient": {
    "userId": "user-123",
    "email": "user@example.com",
    "phone": "+911234567890",
    "deviceTokens": []
  },
  "channels": ["EMAIL", "SMS"],
  "templateId": "order-confirmation",
  "data": {
    "orderId": "8472",
    "amount": 1299
  }
}
Example response:
{
  "notificationId": "generated-uuid",
  "status": "ACCEPTED"
}
The API confirms that the request has been accepted and durably
recorded. It does not claim that the external provider has already
delivered the notification.
Get notification status
GET /api/v1/notifications/{notificationId}

Example response:
{
  "notificationId": "generated-uuid",
  "status": "SENT",
  "channels": {
    "EMAIL": "SENT",
    "SMS": "RETRYING"
  }
}
Status definitions:
- ACCEPTED: API validated and accepted the request.
- QUEUED: Event is ready for asynchronous processing.
- PROCESSING: A worker is handling the delivery.
- SENT: Provider accepted the send request. This may not mean the
  recipient's device or inbox has confirmed final delivery.
- RETRYING: A transient failure occurred and another attempt is
  scheduled.
- FAILED: Delivery permanently failed or retry policy was exhausted.
- DLQ: Event was moved to a dead-letter topic for investigation or
  replay.
6. Kafka Topic and Consumer Design
Create these initial topics:
  Topic                        Purpose                 Consumer group
  notification.email         Email delivery events   email-workers

  notification.sms           SMS delivery events     sms-workers

  notification.push          Push delivery events    push-workers

  notification.email.retry   Delayed/retry email     email-retry-workers
events                  

  notification.sms.retry     Delayed/retry SMS       sms-retry-workers
events                  

  notification.push.retry    Delayed/retry push      push-retry-workers
events                  

  notification.email.dlq     Email events that       Operations / replay
cannot be processed     tooling

  notification.sms.dlq       SMS events that cannot  Operations / replay
be processed            tooling
notification.push.dlq      Push events that cannot Operations / replay
be processed            tooling
For the first local milestone, implement the three main topics first.
Add retry and DLQ topics when the basic flow works.
Why separate channel topics?
- A slow or unavailable SMS provider should not block email
  processing.
- Email, SMS, and push traffic can have different throughput and
  partition requirements.
- Each worker group can be scaled and monitored independently.
- Channel-specific retry policies can be applied.
Partitions and consumers
A consumer group can have at most one active consumer assigned to a
given partition at a time. More consumers than partitions in a group
will leave some consumers idle.

Start with a small local partition count, such as three partitions per
channel topic. Measure throughput and processing time before increasing
it. Partition count is an operational design choice; increasing it later
can affect key-to-partition mapping and ordering assumptions.
Message keys
Use a stable key where ordering for a particular recipient or business
entity matters. For example, use userId to keep a user's events on the
same partition. This can create hot partitions if a small number of keys
receive disproportionate traffic, so key choice must be validated
against real traffic patterns.
7. Event Contract
Use a versioned event envelope. Example:
{
  "eventId": "event-uuid",
  "eventType": "SEND_EMAIL",
  "schemaVersion": 1,
  "notificationId": "notification-uuid",
  "channel": "EMAIL",
  "recipientId": "user-123",
  "templateId": "order-confirmation",
  "payload": {
    "orderId": "8472",
    "amount": 1299
  },
  "createdAt": "2026-11-30T01:30:00+05:30",
  "correlationId": "request-or-trace-id"
}
Rules:
- eventId uniquely identifies the event.
- notificationId identifies the notification request.
- schemaVersion allows the event contract to evolve.
- Do not put passwords, provider credentials, or unnecessary sensitive
  personal data in Kafka messages.
- Prefer recipient IDs and fetch protected contact details when
  needed, subject to performance and privacy requirements.
- Validate event schemas at service boundaries. A schema registry can
  be introduced after the initial implementation.
8. End-to-End Request Flow
1. An application calls the Notification API.
2. The API authenticates the caller and validates the request.
3. The API checks the idempotency key.
4. In one PostgreSQL transaction, it creates the notification record
   and an outbox event.
5. The API returns 202 Accepted with a notification ID after the
   transaction commits.
6. The Outbox Publisher reads unpublished outbox rows and publishes the
   relevant channel events to Kafka.
7. After Kafka acknowledges publication, the publisher marks the outbox
   row as published.
8. The relevant channel worker consumes the event.
9. The worker checks whether the delivery has already completed, using
   a durable idempotency mechanism.
10. The worker calls the external provider.
11. The worker stores the provider result and delivery status.
12. The worker commits the Kafka offset only after the required durable
    processing steps have completed.
The API should not call external providers synchronously as part of
accepting a request.
9. Reliability: ACKs, Retries, and Idempotency
Kafka producer acknowledgements
Configure the producer for durable publication. A typical
production-oriented starting point is:
- acks=all
- Enable producer idempotence.
- Configure appropriate retries and delivery timeouts.
- Use replication factor and min.insync.replicas values appropriate
  to the cluster.
For a single-broker local development setup, replication guarantees are
limited. A local broker cannot demonstrate production fault tolerance by
itself.
Consumer offset commits
Use manual offset commits initially.

The safe sequence is:
1. Consume the event.
2. Perform the delivery operation.
3. Persist the result durably.
4. Commit the offset.
If the worker crashes before committing, Kafka can redeliver the event.
This is expected with at-least-once processing.
Important external-provider failure window
A worker may successfully call an SMS provider and then crash before
recording success or committing its Kafka offset. The event can be
delivered again.

A database uniqueness constraint alone cannot guarantee exactly-once
delivery to an external provider. Use the provider's idempotency feature
if available. Otherwise, use a durable delivery state machine, provider
message IDs, and reconciliation where supported. Be explicit that
duplicate external sends may remain possible when a provider offers no
idempotency mechanism.
Retry policy
Retry transient failures such as:
- Network timeouts
- Provider rate limits
- Temporary provider outages
- Temporary service errors
Use exponential backoff with jitter, for example:
- Attempt 1: immediately
- Attempt 2: after 5 seconds
- Attempt 3: after 30 seconds
- Attempt 4: after 2 minutes
- Attempt 5: after 10 minutes
These are initial example values, not universal production settings.
Respect provider Retry-After responses and channel-specific limits.

Do not endlessly retry permanent errors such as invalid recipient
addresses or malformed payloads. Route them to a DLQ or mark them
permanently failed with a clear reason.

Avoid sleeping inside a Kafka consumer thread for long retry delays.
Prefer a retry scheduler or retry topics with a deliberate delay
mechanism. Be aware that retry-topic designs can affect ordering.
Idempotency
Use an idempotency key for the incoming API request and a unique
delivery identity for each notification/channel combination.

For example, enforce a database uniqueness rule on:

(notification_id, channel)

Workers should safely recognize already completed deliveries. Do not
rely only on an in-memory set or Redis key for durable duplicate
protection.
10. Database Model
Initial tables:
notifications
  Column                              Purpose
  id                                Primary notification ID

  idempotency_key                   Unique client request key

  event_type                        Business event type

  recipient_id                      Recipient reference

  request_payload                   Validated request data or protected
payload reference

  status                            Overall request status

  created_at                        Creation time
updated_at                        Last update time
Add a unique constraint on idempotency_key within the appropriate
caller/tenant scope.
notification_deliveries
  Column                  Purpose
  id                    Delivery ID
notification_id       Parent notification
channel               EMAIL, SMS, or PUSH
status                Channel-specific delivery status
attempt_count         Number of attempts
provider_message_id   External provider reference
last_error_code       Last failure code
last_error_message    Sanitized error description
next_attempt_at       Scheduled retry time
created_at            Creation time
updated_at            Last update time

Add a unique constraint on (notification_id, channel).
outbox_events
  Column           Purpose
  id             Event ID
aggregate_id   Notification ID
event_type     Event type
payload        Event payload
published_at   Null until published
created_at     Creation time

The outbox table prevents the dual-write problem where the database
transaction succeeds but publishing to Kafka fails, or vice versa.
11. Scaling Strategy
Scale each stage independently.
API scaling
- Keep API instances stateless.
- Run multiple instances behind a load balancer.
- Use database connection pooling.
- Apply authentication, request validation, and per-client rate
  limits.
Kafka scaling
- Increase partitions based on throughput and parallelism
  requirements.
- Use replication across brokers in a multi-broker deployment.
- Monitor under-replicated partitions, offline partitions, and broker
  health.
- Use retention settings appropriate to replay and storage
  requirements.
Worker scaling
- Run multiple instances in the same channel consumer group.
- Add consumers only when there are enough partitions and provider
  quotas permit it.
- Scale email, SMS, and push independently.
- Respect provider concurrency and rate limits; more consumers do not
  automatically mean more successful sends.
Database scaling
- Add indexes for status, creation time, and due retries.
- Use pagination for status queries.
- Consider partitioning or archival as delivery history grows.
- Introduce read replicas only when read load requires them.
Redis
- Use Redis for rate limiting and caching.
- Do not make Redis the only durable record of whether a notification
  was sent.
- Use atomic Redis operations for counters and limits.
12. Rate Limiting and Backpressure
We must protect both our system and external providers.

Implement limits at multiple levels:
- Per API client or tenant.
- Per recipient.
- Per channel.
- Per provider account.
When a provider is overloaded or unavailable:
- Stop increasing concurrency blindly.
- Apply bounded retries and backoff.
- Pause or slow consumption when necessary.
- Monitor Kafka lag and queue age.
- Keep API acceptance limits aligned with available storage and
  processing capacity.
A request accepted by the API may wait in Kafka during a provider
outage. Define and expose this behavior clearly.
13. Observability
Use structured logs and metrics.

Important metrics:
- API request rate and latency.
- Accepted and rejected notification counts.
- Kafka producer send failures.
- Kafka consumer lag per topic and consumer group.
- Messages processed per second.
- Delivery success and failure rates per channel.
- Retry counts and DLQ volume.
- Provider latency and rate-limit responses.
- Oldest queued event age.
- Database connection pool usage.
Create Grafana dashboards for:
1. Overall notification throughput.
2. Email, SMS, and push success/failure rates.
3. Kafka consumer lag.
4. Retry and DLQ monitoring.
5. Provider latency and errors.
Propagate a correlationId across API requests, outbox events, Kafka
messages, worker logs, and provider calls where possible.
14. Security and Privacy
- Authenticate service-to-service API calls.
- Authorize which clients can send which notification types.
- Store provider credentials in environment-specific secrets
  management, not source control.
- Encrypt network traffic.
- Protect recipient contact details and minimize their presence in
  Kafka payloads and logs.
- Redact phone numbers, email addresses, tokens, and message contents
  from logs where appropriate.
- Define retention and deletion policies for personal data.
- Validate templates and payloads to prevent injection or misuse.
15. Local Development Environment
Use Docker Compose to run:
- Kafka in KRaft mode (no ZooKeeper dependency for the chosen modern
  Kafka setup).
- PostgreSQL.
- Redis.
- The Notification API.
- The Outbox Publisher.
- Email, SMS, and Push workers.
For the first milestone, run Kafka, PostgreSQL, and Redis in Docker and
run Spring Boot services locally from the IDE. Later, containerize every
application.

Use mock providers initially so the project can be tested without paid
SMS or email accounts. Add a real provider adapter only after the
delivery pipeline works.

A single-broker local environment is for functional learning, not high
availability testing. Later, create a multi-broker local cluster to
simulate replication and broker failures.
16. Implementation Plan --- Small Milestones
Milestone 1: Project foundation
- Create the repository and Scala/sbt project.
- Add Docker Compose for Kafka, PostgreSQL, and Redis.
- Verify that the application can connect to all three.
- Create a health endpoint.
- Add configuration through environment variables.
Done when: the application starts locally and all dependencies are
healthy.
Milestone 2: Notification API and persistence
- Create POST /api/v1/notifications.
- Add request DTOs and validation.
- Create notification and delivery entities.
- Save requests in PostgreSQL.
- Add the status query endpoint.
- Add idempotency-key validation and database uniqueness.
Done when: requests are stored and duplicate API requests do not
create duplicate notification records.
Milestone 3: Transactional Outbox
- Create the outbox_events table.
- Write notification and outbox records in one database transaction.
- Implement the Outbox Publisher.
- Publish events to Kafka.
- Mark events as published only after successful broker
  acknowledgement.
Done when: a committed notification request is eventually published,
including after a publisher restart.
Milestone 4: First Kafka worker --- Email
- Create notification.email.
- Implement the email consumer group.
- Build a mock email provider adapter.
- Persist delivery status and attempt count.
- Use manual offset commits after durable processing.
- Simulate a worker crash and observe redelivery.
Done when: an email event moves through Kafka and produces a durable
delivery result.
Milestone 5: SMS and Push workers
- Add SMS and push topics.
- Implement independent consumer groups.
- Add mock provider adapters.
- Verify that one channel can fail while the other channels continue.
Done when: all three channels work independently.
Milestone 6: Idempotency and failure handling
- Add durable delivery deduplication.
- Simulate duplicate Kafka events.
- Simulate provider timeouts and rate limits.
- Add bounded retries with backoff.
- Add DLQ topics and a basic replay procedure.
- Document the external-provider duplicate-send limitation.
Done when: retryable and permanent failures follow different paths
and duplicate event processing is safe to the extent supported by the
provider.
Milestone 7: Templates and preferences
- Add notification templates.
- Add user channel preferences and opt-out handling.
- Add localization support if needed.
- Validate that the user is eligible to receive each channel.
Done when: the system can render and route a notification based on
event type, template, and preferences.
Milestone 8: Observability
- Add application metrics.
- Expose Prometheus metrics.
- Create Grafana dashboards.
- Add correlation IDs and structured logs.
- Alert on high consumer lag, repeated provider failures, and growing
  DLQ volume.
Done when: we can identify where a notification is delayed or
failing.
Milestone 9: Load and resilience testing
- Generate increasing request volumes.
- Measure API latency and worker throughput.
- Increase partitions and worker instances.
- Simulate provider downtime.
- Restart consumers and Kafka brokers.
- Observe lag, recovery time, and data consistency.
Done when: measured behavior is documented and bottlenecks are
understood.
Milestone 10: Production deployment design
- Containerize services.
- Deploy to Kubernetes.
- Configure resource requests and limits.
- Add autoscaling based on suitable metrics, including consumer lag
  where supported.
- Configure secrets, network policies, probes, and rolling
  deployments.
- Plan Kafka broker replication and disaster recovery.
Done when: deployment, scaling, monitoring, and recovery procedures
are documented and tested in a suitable environment.
17. Testing Scenarios
We will deliberately test these cases:
1. Normal email delivery.
2. Normal SMS delivery.
3. Normal push delivery.
4. Duplicate API request with the same idempotency key.
5. Duplicate Kafka event.
6. Consumer crash before offset commit.
7. Provider timeout.
8. Provider rate limit.
9. Invalid recipient.
10. Kafka unavailable while the API receives a request.
11. Outbox publisher crash after publishing but before marking the row
    published.
12. One channel provider unavailable while other channels remain
    healthy.
13. High traffic causing consumer lag.
14. Worker scale-up and scale-down.
15. Database restart and recovery.
18. Important Design Principles
- Kafka provides asynchronous event transport; it does not itself send
  emails, SMS, or push notifications.
- Kafka consumer processing is normally at-least-once in this design.
- Manual offset commits reduce the risk of acknowledging work before
  it is complete, but do not alone prevent duplicate external sends.
- The transactional outbox protects the database-to-Kafka publication
  boundary.
- Database idempotency protects our own state transitions; provider
  idempotency is needed to protect external send operations where
  supported.
- Separate channel pipelines isolate failures and allow independent
  scaling.
- More consumers help only when there are enough partitions and
  downstream provider capacity.
- A SENT status should describe exactly what the provider confirmed,
  not overstate final recipient delivery.
- Local Docker Compose demonstrates functionality. Production
  availability requires multi-broker, multi-instance, security,
  monitoring, and recovery design.
19. What We Will Build First
We will not try to implement the entire architecture in one go.

Our first coding session will complete Milestone 1: Project
foundation:
1. Create the project structure.
2. Add Docker Compose.
3. Start Kafka, PostgreSQL, and Redis.
4. Connect Spring Boot to them.
5. Verify health checks.
6. Create our first notification API in the next milestone.
After each milestone, we will run the system, inspect logs and database
records, deliberately trigger failures, and understand why the
architecture behaves that way.

The goal is not just to finish a project. The goal is to understand how
to design, build, scale, and debug a Kafka-based production system.
