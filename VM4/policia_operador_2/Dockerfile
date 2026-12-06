FROM golang:1.27 AS builder

WORKDIR /app

COPY shared/ ./shared/


COPY VM4/policia_operador_2/ ./VM4/policia_operador_2/

WORKDIR /app/VM4/policia_operador_2

RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux go build -o policia_operador .


FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/VM4/policia_operador_2/policia_operador .

CMD ["./policia_operador"]
