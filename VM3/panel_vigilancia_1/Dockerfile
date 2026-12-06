FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/


COPY VM3/panel_vigilancia_1/ ./VM3/panel_vigilancia_1/

WORKDIR /app/VM3/panel_vigilancia_1

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o panel_vigilancia .


FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/VM3/panel_vigilancia_1/panel_vigilancia .

CMD ["./panel_vigilancia"]