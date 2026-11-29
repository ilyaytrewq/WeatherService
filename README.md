# WeatherServiceAPI

A Go HTTP service that manages user accounts and city subscriptions, collects weather measurements from OpenWeather, and sends forecast emails through a separate SMTP worker.

## Data flow

```mermaid
flowchart LR
    Client["HTTP client"] --> API["Go API and scheduler"]
    API --> PG["PostgreSQL"]
    API --> OW["OpenWeather"]
    API --> CH["ClickHouse"]
    API --> MQ["RabbitMQ"]
    MQ --> SMTP["SMTP worker"]
```

- **PostgreSQL** owns account records, bcrypt password hashes, and saved city lists. Reads and updates are keyed by email.
- **ClickHouse** stores city coordinates and timestamped weather measurements. A background loop collects measurements every 10 minutes and sends them as a batch.
- **RabbitMQ** connects the Go service to the SMTP worker. The API queues welcome messages, and a separate background loop prepares forecast emails. The worker handles SMTP delivery outside the HTTP request.

### Why two databases?

Account operations are keyed reads and updates. Weather measurements are append-heavy and organized by city and time. Separating those workloads gives the data different storage layouts, at the cost of running and monitoring two databases.

If OpenWeather fails for a city or a ClickHouse insert fails, the collection loop logs the error and tries again on its next interval. A failed cycle is not backfilled. Fetching an existing account reads PostgreSQL and can still work when collection fails. Registering or changing saved cities also uses geocoding and the ClickHouse city catalog. Email delivery runs separately, but this implementation does not automatically requeue failed SMTP deliveries.

## Run locally

Use Docker with Compose v2. From the repository root, copy the example environment files:

```sh
mkdir -p env_files
cp -n env_files_example/*.env env_files/
```

Configure the local copies in `env_files/` before starting:

| File | Settings |
| --- | --- |
| `weather_service.env` | Fill in `API_WEATHER_KEY`. Weather collection and forecast emails use OpenWeather Pro endpoints. |
| `rabbit.env` | Set `RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS` to local development values. Use a username other than `guest` so the other containers can connect. |
| `weather_service.env` and `smtp_service.env` | Set `RABBITMQ_URL` in both files to match the broker credentials. For example, `amqp://weather:local-dev-only@rabbit:5672/` uses the Compose service hostname `rabbit`. |
| `smtp_service.env` | Set `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, and `SMTP_FROM` for a test SMTP account. |

Compose starts PostgreSQL, ClickHouse, RabbitMQ, the API, and the SMTP worker. The API is exposed at `http://localhost:8080`.

```sh
docker compose up --build -d
docker compose ps
docker compose logs -f weather_service smtp_service
```

In a separate terminal, check that the HTTP router responds. This request should return `405 Method Not Allowed` without changing any data.

```sh
curl -i http://localhost:8080/v1/createUser
```

To stop the services, run `docker compose down`. Named volumes preserve the database data.

## HTTP API

Requests use JSON. Use a test email you control for the create operation because it queues a welcome email.

| Method | Path | JSON fields | Success |
| --- | --- | --- | --- |
| POST | `/v1/createUser` | `email`, `password`, `cities` | 201 |
| POST | `/v1/changeUserData` | `email`, `password`, `cities` | 200 |
| POST | `/v1/getUserData` | `email`, `password` | 200 |
| DELETE | `/v1/deleteUser` | `email`, `password` | 200 |

```sh
curl -i -X POST http://localhost:8080/v1/createUser \
  -H 'Content-Type: application/json' \
  -d '{"email":"you@example.com","password":"demo-password","cities":["Berlin"]}'
```

## Repository layout

- `weather_service/cmd/weather-service` starts the HTTP service and initializes its dependencies.
- `weather_service` contains the API handlers, persistence, OpenWeather client, and RabbitMQ publisher.
- `smtp_service` consumes queued email jobs and sends messages over SMTP.
- `docker-compose.yml` and `env_files_example` define the local stack and configuration templates.
