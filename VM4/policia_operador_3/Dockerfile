FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/


COPY VM4/policia_operador_3/ ./VM4/policia_operador_3/

WORKDIR /app/VM4/policia_operador_3

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o policia_operador .


FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/VM4/policia_operador_3/policia_operador .

CMD ["./policia_operador"]
