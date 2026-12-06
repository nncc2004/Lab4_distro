
FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY shared/ /shared/
COPY VM2/tester-coordinador/ ./

RUN go mod download
RUN go build -o /tester-coordinador .

FROM alpine:latest

WORKDIR /app

COPY --from=builder /tester-coordinador .

CMD ["./tester-coordinador"]
