FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/
COPY VM3/datanode/ ./VM3/datanode/

WORKDIR /app/VM3/datanode

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o datanode .

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/VM3/datanode/datanode .

CMD ["./datanode"]
