package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	pb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const nombreCoordinador = "gamma.consultas.coordinador"

type NamingClient struct {
	cliente  pb.NameServerClient
	conexion *grpc.ClientConn
	timeout  time.Duration
}

// Crea el cliente gRPC del NS
func NewNamingClient(
	direccionNS string,
	timeout time.Duration,
) (*NamingClient, error) {

	if strings.TrimSpace(direccionNS) == "" {
		return nil, fmt.Errorf("[POLICIA - naming] la dirección del Servidor de Nombres está vacía")
	}

	if timeout <= 0 {
		return nil, fmt.Errorf("[POLICIA - naming] el timeout debe ser mayor que cero")
	}

	conexion, err := grpc.NewClient(
		direccionNS,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("[POLICIA - naming] error creando conexión con Naming: %w", err)
	}

	return &NamingClient{
		cliente:  pb.NewNameServerClient(conexion),
		conexion: conexion,
		timeout:  timeout,
	}, nil
}

// Hace un solo intento de resolver la dirección del Coordinador
func (n *NamingClient) ResolverCoordinador() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), n.timeout)
	defer cancel()

	respuesta, err := n.cliente.ResolverRPC(ctx, &pb.ResolverRequest{
		Nombre: nombreCoordinador,
	})
	if err != nil {
		return "", fmt.Errorf(
			"[POLICIA - naming] error resolviendo %s: %w",
			nombreCoordinador,
			err,
		)
	}

	if respuesta.Direccion == "" {
		return "", fmt.Errorf(
			"[POLICIA - naming] Naming devolvió una dirección vacía para %s",
			nombreCoordinador,
		)
	}

	return respuesta.Direccion, nil
}

// Reintenta ResolverCoordinador hasta que responda o se cancele
func (n *NamingClient) ResolverCoordinadorConReintentos(
	ctx context.Context,
	intervalo time.Duration,
) (string, error) {

	if intervalo <= 0 {
		return "", fmt.Errorf("[POLICIA - naming] el intervalo de reintento debe ser mayor que cero")
	}

	for {
		direccion, err := n.ResolverCoordinador()
		if err == nil {
			log.Printf("[POLICIA - naming] Coordinador resuelto: %s", direccion)
			return direccion, nil
		}

		log.Printf(
			"[POLICIA - naming] Coordinador no disponible: %v. Reintentando en %s",
			err,
			intervalo,
		)

		timer := time.NewTimer(intervalo)

		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()

		case <-timer.C:
		}
	}
}

func (n *NamingClient) Close() error {
	return n.conexion.Close()
}
