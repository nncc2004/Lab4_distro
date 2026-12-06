FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/
COPY VM2/coordinador/ ./VM2/coordinador/

WORKDIR /app/VM2/coordinador

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o coordinador .

FROM alpine:latest

WORKDIR /data

COPY --from=builder /app/VM2/coordinador/coordinador /usr/local/bin/coordinador

CMD ["/usr/local/bin/coordinador"]
