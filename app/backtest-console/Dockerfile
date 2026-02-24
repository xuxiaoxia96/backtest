FROM golang:1.23-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /backtest-console ./cmd/server

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /backtest-console /usr/local/bin/backtest-console
COPY conf/conf.local.yaml /etc/backtest-console/conf.local.yaml

ENV BACKTEST_SERVER_HOST=0.0.0.0
ENV BACKTEST_SERVER_PORT=8020

EXPOSE 8020
ENTRYPOINT ["backtest-console"]
