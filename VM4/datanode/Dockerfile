FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/
COPY VM4/datanode/ ./VM4/datanode/

WORKDIR /app/VM4/datanode

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o datanode .

FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/VM4/datanode/datanode .

CMD ["./datanode"]
