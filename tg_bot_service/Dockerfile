# build
FROM golang:1.25.4 AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o tg_bot_service ./cmd/bot/main.go

# runtime
FROM alpine:3.18

COPY --from=builder /app ./

EXPOSE 5050

ENTRYPOINT ["./tg_bot_service"]
