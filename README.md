# credit-bureau-gateway

A **credit bureau gateway microservice** in Java 21 and Spring Boot 3. Lending services ask it for a person's credit report, over REST or **Kafka**. It checks the customer's consent, calls several credit bureaus in parallel behind circuit breakers and retries, combines the answers into one score and risk band, caches the result, and keeps an audit trail of every pull.

Bureau calls cost money, bureaus go down, and credit data is regulated. This service exists so that every lending product does not have to solve those problems again.

## Flow

```mermaid
flowchart LR
    R[REST POST /credit-checks] --> S
    K[(Kafka<br/>credit-check.requested)] --> S
    S[CreditCheckService] --> C{consent valid?}
    C -- no --> X[403 / CreditCheckRejected]
    C -- yes --> H{cached?}
    H -- yes --> OUT
    H -- no --> SF{pull already<br/>in flight?}
    SF -- yes --> W[wait for that pull]
    SF -- no --> P[parallel calls on virtual threads]
    P --> A[bureau-a: retry + circuit breaker]
    P --> B[bureau-b: retry + circuit breaker]
    P --> D[bureau-c: retry + circuit breaker]
    A & B & D --> AGG[combine: score, band, exposure]
    W --> OUT
    AGG --> OUT[audit row + outbox event]
    OUT --> KO[(Kafka<br/>credit-check.completed)]
```

## Combining bureaus

- **One scale.** Each bureau reports on its own scale (300 to 850, 0 to 999, 1 to 100). Scores are mapped linearly to 300 to 850 before they are combined.
- **Score:** the average of the normalised scores from bureaus that hold a file.
- **Exposure:** the same loan usually appears at several bureaus, so open accounts and outstanding balance take the **largest** value, not the sum. Delinquencies take the worst record.
- **Risk band:** A (740+), B (670+), C (580+), D below, and D whenever there are 3 or more delinquencies in 12 months.

| Status | Meaning | Cached |
|---|---|---|
| `COMPLETE` | every bureau answered | yes, 24 hours |
| `PARTIAL` | at least one bureau was unavailable | no, so the next check tries again |
| `NO_FILE` | bureaus answered but none holds a file (thin file) | yes |
| `FAILED` | no bureau answered; REST returns `503` | no |

## Resilience

| Policy | Setting | Why |
|---|---|---|
| Timeouts | 3 s connect and read on every call | a slow bureau must not hold threads |
| Retry (Resilience4j) | 3 attempts, exponential back-off from 200 ms, only on connection errors and 5xx | transient faults recover; 4xx and "no file" are not retried |
| Circuit breaker (Resilience4j) | opens at 50% failures (or 80% slow calls) over 20 calls, probes again after 30 s | stop hammering a bureau that is down, and answer at once from the others |
| Bulkhead by design | bureaus run in parallel and independently | one bureau failing gives `PARTIAL`, never an error |

Each bureau has its own breaker and retry instance, with metrics (`resilience4j.*`, `bureau.call{bureau,result}`).

## Concurrency control

| Race | Protection |
|---|---|
| Ten requests for the same person arrive together and each pays for a bureau pull | **Single-flight:** a `ConcurrentHashMap` of in-flight pulls keyed by the person. `putIfAbsent` makes exactly one caller the owner; the others wait on its `CompletableFuture` and share the result. The entry is removed only by its owner (`remove(key, future)`), and the cache is checked again after winning, to close the gap between a cache miss and taking ownership. |
| The same Kafka request delivered twice | Unique `check_id` on the audit table; the consumer skips ids it has seen. |
| Repeat checks within a day | Caffeine cache (24 h, 100,000 entries) of complete results. |

`CreditCheckTest` sends 10 parallel checks for one person to bureaus that each take 300 ms and asserts that each bureau was called exactly once.

## Consent and privacy

- A check must name a consent that belongs to that customer, covers that purpose, has not expired and has not been revoked; otherwise `403` (REST) or a `CreditCheckRejected` event (Kafka).
- Every check, including cache hits, writes an audit row: consent used, purpose, which bureaus answered, whether it came from cache.
- National ids are never stored, logged or published in clear: audit rows and cache keys use a peppered SHA-256 (pepper from `BUREAU_ID_HASH_PEPPER`), and events carry no national id. The invalid-message exception deliberately carries no payload, so a bad message cannot leak an id into logs.

## Kafka

| Topic | Direction | Key | Events |
|---|---|---|---|
| `credit-check.requested` | consumed | customer id | `CheckRequested` from other services |
| `credit-check.completed` | produced (outbox) | customer id | `CreditCheckCompleted`, `CreditCheckRejected` |
| `credit-check.requested.DLT` | produced on failure | customer id | unreadable or incomplete requests |

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/consents` | Record a customer's consent (reference, purpose, expiry) |
| `DELETE` | `/consents/{reference}` | Revoke a consent |
| `POST` | `/credit-checks` | Run a check (customer, 11-digit national id, consent, purpose) |

```bash
curl -X POST localhost:8080/consents -H 'Content-Type: application/json' \
  -d '{"reference":"cons-1","customerId":"cus-1","purpose":"LOAN_APPLICATION","expiresAt":"2027-06-30T00:00:00Z"}'
curl -X POST localhost:8080/credit-checks -H 'Content-Type: application/json' \
  -d '{"customerId":"cus-1","nationalId":"22345678901","consentReference":"cons-1","purpose":"LOAN_APPLICATION"}'
```

Compose starts WireMock stand-ins for the three bureaus (`deploy/stubs`), so this works end to end without real bureau credentials. National id `00000000000` returns "no file" from every stub.

## Observability

| Signal | How |
|---|---|
| Traces | OpenTelemetry, exported over OTLP to the collector and on to Jaeger. Micrometer Tracing bridges Spring to OpenTelemetry, and Spring Kafka observation puts the trace context in Kafka headers, so one trace follows a request from HTTP through the outbox to the consumer. |
| Metrics | Micrometer: HTTP latency histograms, JVM, connection pool, Kafka client and the business counters listed above, scraped by Prometheus at `/actuator/prometheus`. |
| Logs | Structured JSON (Elastic Common Schema) with `traceId` and `spanId` on every line. |
| Health | Actuator liveness and readiness groups, used by the Kubernetes probes. |

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a HorizontalPodAutoscaler (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** Flyway, versioned SQL in `src/main/resources/db/migration`; Hibernate only validates.
- **CI:** build and test on every push and pull request, Docker image build, CodeQL code scanning, and Dependabot for dependency, Action and base-image updates.
- **Repository hygiene:** `SECURITY.md`, `CHANGELOG.md`, `Makefile`, `.editorconfig`, `.dockerignore`, MIT licence.

## Run it

```bash
make up        # or: docker compose up --build
```

| Service | Address |
|---|---|
| This service | http://localhost:8080 (OpenAPI UI at `/swagger-ui.html`) |
| Kafka (from the host) | localhost:9094 |
| Kafka UI | http://localhost:8090 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Compose also starts PostgreSQL where the service needs it, creates the Kafka topics with 6 partitions each, and runs an OpenTelemetry collector.

```bash
./gradlew build   # compile and run all tests
```

## Tests

- **`CreditCheckTest`** (Spring Boot test with fake bureaus whose latency, failures and call counts are controlled): combining and caching; 10 concurrent checks sharing one pull; a failing bureau giving `PARTIAL`, being retried, then its circuit opening so it is no longer called; all bureaus down giving `FAILED` without caching; thin files; consent rules over REST; Kafka idempotency and consent rejections answered by event, with no national id in any event.
- **`HttpBureauClientTest`:** HTTP mapping against `MockRestServiceServer`, `404` as "no file", and score normalisation across the range.

## Layout

```
src/main/java/.../bureaus   bureau clients, configuration, resilience wrapper
src/main/java/.../check     CreditCheckService (consent, cache, single-flight, aggregation, audit)
src/main/java/.../consent   consent and audit entities
src/main/java/.../kafka     request consumer and error handling
src/main/java/.../outbox    outbox entity, writer and Kafka relay
src/main/java/.../api       REST controller, problem details
deploy/                     Kubernetes, observability and bureau stub config
```

## Licence

MIT
