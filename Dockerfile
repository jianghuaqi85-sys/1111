FROM golang:1.25-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN mkdir -p /app/bin && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/bin/api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/bin/seckill ./cmd/seckill && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/bin/order ./cmd/order && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/bin/admin ./cmd/admin && \
    CGO_ENABLED=0 GOOS=linux go build -o /app/bin/ws-gateway ./cmd/ws-gateway

FROM alpine:3.19

RUN apk --no-cache add ca-certificates tzdata

WORKDIR /app

COPY --from=builder /app/bin/ /app/
# 兼容默认历史入口
RUN ln -s /app/api /app/order-system

EXPOSE 8080 8081 8082 8083 8084 9090

ENTRYPOINT ["/app/api"]

