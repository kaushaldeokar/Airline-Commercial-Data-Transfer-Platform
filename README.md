# Airline Commercial Data Transfer Platform

A local demonstration of an event-driven airline data backbone. Search, booking,
and schedule-change events are published through Kafka with Avro contracts.
Kafka Streams calculates route/hour counts and joins schedule changes to the
booking counts it has observed. Independent consumer processes persist
projections, record downstream work, and archive events.

This is not a booking, payment, or passenger-facing system. The inventory,
pricing, and notification consumers create **requests for review**, not actual
inventory changes, price recommendations, or messages to passengers. The
five-second schedule propagation goal is not a measured guarantee.

## Architecture

```mermaid
flowchart LR
    Clients -->|REST| API[Producer and query API]
    API -->|Avro| Kafka[(Kafka KRaft)]
    Registry[Schema Registry] -. contracts .-> API
    Registry -. contracts .-> Streams[Kafka Streams]
    Kafka --> Streams
    Streams --> Kafka
    Kafka --> Revenue[Revenue consumer]
    Kafka --> Inventory[Inventory consumer]
    Kafka --> Pricing[Pricing consumer]
    Kafka --> Notification[Notification consumer]
    Kafka --> Planning[Planning consumer]
    Kafka --> Archive[Archive consumer]
    Revenue --> DB[(PostgreSQL)]
    Inventory --> DB
    Pricing --> DB
    Notification --> DB
    Planning --> DB
    Archive --> MinIO[(MinIO)]
    API --> DB
    Prometheus -->|scrape| API
    Prometheus -->|scrape| Revenue
    Prometheus -->|scrape| Inventory
    Prometheus -->|scrape| Pricing
    Prometheus -->|scrape| Notification
    Prometheus -->|scrape| Planning
    Prometheus -->|scrape| Streams
    Prometheus -->|scrape| Archive
    Grafana --> Prometheus
```

The application is one Spring Boot codebase/image, deployed as eight separate
processes, each selected by `PLATFORM_ROLE`. They share PostgreSQL in this demo;
this is not database-per-service isolation. Kafka and all backing services run
locally through Docker Compose.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant K as Kafka
    participant S as Streams
    participant R as Inventory / Pricing / Notification
    participant P as Planning
    participant D as PostgreSQL
    C->>A: POST schedule change
    A->>K: schedule-change (flightId)
    K-->>A: broker acknowledgement
    A-->>C: 202 + eventId
    par Independent consumer groups
        K->>R: schedule-change
        R->>D: save review requests
    and Impact computation
        K->>S: schedule-change
        S->>K: schedule-impact
        K->>P: schedule-impact
        P->>D: save planning alert
    end
```

## Event flows and semantics

| Topic | Key | Value | Consumer |
|---|---|---|---|
| `flight-search` | route ID | `SearchEvent` | Streams, archive |
| `booking-created` | route ID | `BookingEvent` | Streams, archive |
| `schedule-change` | flight ID | `ScheduleChangeEvent` | Streams, inventory, pricing, notification, archive |
| `conversion-metrics` | route ID | `ConversionMetric` | Revenue, archive |
| `schedule-impact` | flight ID | `ScheduleImpact` | Planning, archive |

All five value schemas are in `src/main/resources/avro`. Bootstrap registers
them under `<topic>-value` and configures **BACKWARD** compatibility. A schema
change incompatible with the latest registered version makes bootstrap fail.
Schema registration is disabled in the application; deploy updated schemas
before deploying producers. The demo changes the registry's global compatibility
setting, so use a dedicated registry.

* Search and booking events are counted independently in one-hour **UTC**
  Kafka record-timestamp windows by route, with five minutes of grace.
  The API sets that timestamp when it receives the request. Intermediate
  aggregate updates are emitted and the revenue consumer upserts the latest
  count. Conversion is bookings divided by searches; it can exceed 1 and is
  `null` when the search count is zero. This is a count ratio, not a
  user/session-level conversion or a search-to-booking join.
* Bookings are re-keyed by flight and counted in a state store. A schedule
  change produces an impact with the count already processed at join time;
  late or concurrent bookings do not revise prior impacts. Duplicate booking
  submissions are counted again; cancellations and booking-to-passenger mapping
  are not modelled.
* The producer waits for Kafka acknowledgement before returning `202`, not for
  downstream processing. Kafka Streams uses exactly-once processing and the
  consumers read committed records. PostgreSQL schedule reactions use
  `(event_id, role)` as an idempotency key; archival object names use
  topic/partition/offset. Retries of the HTTP request create a new event ID.
* Archive objects contain Avro's JSON representation, not the original Kafka
  wire bytes or schema ID. They are stored under
  `<topic>/<partition>/<offset>.json` in the `airline-events` bucket.

## Run locally

Requirements: Docker Desktop with the Linux engine running, Docker Compose v2,
and sufficient memory for Kafka plus the Java services. First startup downloads
images and builds the application. Ports 8080 and 3000 must be free.

```powershell
docker compose up -d --build
docker compose ps
docker compose logs -f api streams
```

The bootstrap services create the five topics, register contracts, and create
the database tables. They exit successfully when finished. Services may take a
while to start; check `docker compose ps` and logs if the API is not ready.

* API: <http://localhost:8080>
* Health: <http://localhost:8080/actuator/health>
* Grafana: <http://localhost:3000> (local default `admin` / `admin`), dashboard
  **Airline platform**.

For local development, set `DB_USER`, `DB_PASSWORD`, `MINIO_ACCESS_KEY`,
`MINIO_SECRET_KEY`, `GRAFANA_USER`, `GRAFANA_PASSWORD`, `API_PORT`, and
`GRAFANA_PORT` through the environment or an uncommitted `.env` file. Defaults
are for local demonstrations only. Database and MinIO credentials are
initialized on first creation of their persistent volumes; changing the
environment afterward does not rotate existing credentials.

Kafka, Schema Registry, PostgreSQL, MinIO, and Prometheus are not published to
the host. Inspect them inside the Compose network, for example:

```powershell
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list
docker compose exec schema-registry curl -s http://localhost:8081/subjects
docker compose exec postgres psql -U airlines -d airlines -c "select * from schedule_reactions"
```

Stop without deleting data using `docker compose down`. The named Kafka,
PostgreSQL, and MinIO volumes persist. Removing volumes destroys this data.

## Try the flows

PowerShell examples:

```powershell
$api = 'http://localhost:8080'
Invoke-RestMethod -Method Post "$api/events/searches" -ContentType 'application/json' -Body '{"routeId":"BOM-DEL","travelDate":"2030-01-01","passengers":1}'
Invoke-RestMethod -Method Post "$api/events/bookings" -ContentType 'application/json' -Body '{"routeId":"BOM-DEL","flightId":"AI100","bookingId":"booking-1"}'
$change = Invoke-RestMethod -Method Post "$api/events/schedule-changes" -ContentType 'application/json' -Body '{"flightId":"AI100","newDeparture":"2030-01-01T10:00:00Z","reason":"Weather"}'
Invoke-RestMethod "$api/api/conversion-metrics"
Invoke-RestMethod "$api/api/schedule-reactions" | Where-Object { $_.event_id -eq $change.eventId }
```

Projection endpoints return at most the latest 1,000 records. Wait for
consumers to process events; no ordering is guaranteed between different Kafka
topics. `routeId` is a nonempty string up to 32 characters, `flightId` up to 64,
`passengers` is a positive integer, and `newDeparture` is an ISO-8601 instant.
The producer generates event IDs and event timestamps. Invalid payloads return
HTTP 400; Kafka publication failures return an error rather than a false
success.

## Tests

Java 17+ and Maven are needed to run tests outside Docker:

```powershell
mvn -B -ntp test
python scripts\smoke.py http://localhost:8080
```

The topology test uses `TopologyTestDriver` and a mock Schema Registry. The
smoke test publishes real events and waits up to three minutes for the
conversion projection and four schedule reaction roles. It adds test events to
the running environment and does not check the five-second target, MinIO
contents, schema compatibility failures, or exact booking count in the impact.

## GitHub Actions CI and container image

The GitHub Actions workflow runs Maven tests and builds the Docker image on
pushes and pull requests to `main`, or when started manually from the Actions
tab. After tests pass, pushes and manual runs on `main` publish the image to
GitHub Container Registry as `ghcr.io/<owner>/<repository>:latest` and with
the commit SHA as a second tag. Owner and repository names are lowercased for
the image name. Pull requests and manual runs on other branches do not publish.

Publishing uses the automatically provided `GITHUB_TOKEN` and requires
`packages: write` permission. A newly published package may be private; its
visibility and access can be managed in GitHub Packages. This workflow does
not deploy the image or run the Compose smoke test.

## Jenkins CI/CD

```mermaid
flowchart LR
    Push --> Tests[Build and unit tests in Maven container]
    Tests --> Integration[Isolated Compose stack and live smoke test]
    Integration --> Cleanup[Remove CI stack and its volumes]
    Cleanup -->|main only| Deploy[Deploy Compose on Jenkins agent]
    Deploy --> Verify[Post-deployment smoke test]
```

Put the project in a Git repository accessible to Jenkins, then create a
**Multibranch Pipeline** pointing at its `Jenkinsfile`. Jenkins needs the
Pipeline, Multibranch Pipeline, and Credentials Binding plugins. The agent
must be Linux with Docker Engine, the Docker Compose plugin, Python 3, and
permission to use Docker; the Jenkins user must be able
to bind localhost ports 8080 and 3000. The Docker build needs access to Maven
Central and Confluent's Maven repository. Docker access grants substantial
host privileges; use a trusted dedicated agent.

Each build runs Maven tests, creates a uniquely named integration stack using
ephemeral host ports, runs the smoke test, and removes only that CI stack and
its volumes. On the `main` branch it then runs `docker compose up -d --build`
for the persistent `airline-platform` project and runs the same smoke test
against it. The smoke test writes demo data to the deployed instance.
Non-multibranch jobs do not satisfy the `branch 'main'` deployment condition.
There is no automatic rollback: inspect logs and redeploy a known good revision
if deployment or the post-deploy check fails.

Configure these Jenkins **secret text** credentials before the first deployment:
`airline-db-password`, `airline-minio-user`, `airline-minio-password`, and
`airline-grafana-password`. They are bound only during deployment; CI uses
disposable local defaults. Keep the same database/MinIO secrets across
deployments unless the services' stored credentials are deliberately rotated.

## Monitoring and limitations

Prometheus scrapes `/actuator/prometheus` on each role. Grafana provisions
panels for availability, HTTP rate, consumed event rate, Kafka consumer maximum
fetch lag, and mean schedule reaction latency. Prometheus evaluates service
down and lag-over-1,000 alerts; no Alertmanager notification receiver is
configured. Lag is a consumer fetch metric rather than a separate end-to-end
offset audit. The latency timer compares application clocks when a reaction
is first stored and does not establish a percentile or SLA.

This is a single-node local demo: no TLS or authentication for Kafka, REST,
registry, or monitoring; local example credentials; single replicas; no
backups, disaster recovery, migrations, retention policy, dead-letter queue,
or real downstream airline integrations. The MinIO container uses an archived
Bitnami legacy image and does not receive security updates. Consumer failures retry indefinitely
and can block a partition; operators must inspect logs and resolve the cause.
Production use requires security, access control, operational hardening,
capacity and recovery planning, and agreed airline business rules.
