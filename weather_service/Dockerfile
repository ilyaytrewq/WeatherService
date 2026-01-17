
# Builder
FROM golang:1.25.4 AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY .. .

RUN CGO_ENABLED=0 GOOS=linux go build -o weather_service ./cmd/weather_service/main.go


# Runtime
FROM alpine:3.18


COPY --from=builder /app ./

EXPOSE 8080

ENTRYPOINT ["./weather_service"]
