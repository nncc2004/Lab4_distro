package main

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	nombreCoordinador = "gamma.consultas.coordinador"
	prefijoDatanodes  = "gamma.almacenamiento.datanode"
)

type NamingClient struct {
	cliente              pb.NameServerClient
	conexion             *grpc.ClientConn
	direccionCoordinador string

	timeout             time.Duration
	intervaloRenovacion time.Duration

	mu        sync.RWMutex
	datanodes map[int]string
}

// cliente grpc del ns
func NewNamingClient(
	direccionNS string,
	direccionCoordinador string,
	timeout time.Duration,
	intervaloRenovacion time.Duration,
) (*NamingClient, error) {

	if strings.TrimSpace(direccionNS) == "" {
		return nil, fmt.Errorf("la dirección del NameServer está vacía")
	}

	if strings.TrimSpace(direccionCoordinador) == "" {
		return nil, fmt.Errorf("la dirección del Coordinador está vacía")
	}

	if timeout <= 0 {
		return nil, fmt.Errorf("el timeout debe ser mayor que cero")
	}

	if intervaloRenovacion <= 0 {
		return nil, fmt.Errorf("el intervalo de renovación debe ser mayor que cero")
	}

	conexion, err := grpc.NewClient(
		direccionNS,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("error creando conexión con Naming: %w", err)
	}

	return &NamingClient{
		cliente:              pb.NewNameServerClient(conexion),
		conexion:             conexion,
		direccionCoordinador: direccionCoordinador,
		timeout:              timeout,
		intervaloRenovacion:  intervaloRenovacion,
		datanodes:            make(map[int]string),
	}, nil
}

// registro en el ns
func (n *NamingClient) RegistrarCoordinador() error {
	ctx, cancel := context.WithTimeout(context.Background(), n.timeout)
	defer cancel()

	_, err := n.cliente.RegistrarRPC(ctx, &pb.RegistrarRequest{
		Nombre:    nombreCoordinador,
		Direccion: n.direccionCoordinador,
	})

	if err != nil {
		return fmt.Errorf("error registrando Coordinador: %w", err)
	}

	return nil
}

// renueva el registro
func (n *NamingClient) RenovarCoordinador() error {
	ctx, cancel := context.WithTimeout(context.Background(), n.timeout)
	defer cancel()

	_, err := n.cliente.RenovarRPC(ctx, &pb.RenovarRequest{
		Nombre: nombreCoordinador,
	})

	if err != nil {
		return fmt.Errorf("error renovando registro del Coordinador: %w", err)
	}

	return nil
}

// antiene las renovaciones
func (n *NamingClient) IniciarRenovacion(ctx context.Context) {
	ticker := time.NewTicker(n.intervaloRenovacion)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			if err := n.RenovarCoordinador(); err != nil {
				log.Printf("[NAMING] Error renovando registro: %v", err)
			}
		}
	}
}

// Resuelve la dirección de un datanode
func (n *NamingClient) ResolverDatanode(id int) (string, error) {
	if id <= 0 {
		return "", fmt.Errorf("ID de Datanode inválido: %d", id)
	}

	nombre := fmt.Sprintf("%s%d", prefijoDatanodes, id)

	ctx, cancel := context.WithTimeout(context.Background(), n.timeout)
	defer cancel()

	respuesta, err := n.cliente.ResolverRPC(ctx, &pb.ResolverRequest{
		Nombre: nombre,
	})
	if err != nil {
		return "", fmt.Errorf("error resolviendo %s: %w", nombre, err)
	}

	if respuesta.Direccion == "" {
		return "", fmt.Errorf("Naming devolvió una dirección vacía para %s", nombre)
	}

	n.mu.Lock()
	n.datanodes[id] = respuesta.Direccion
	n.mu.Unlock()

	return respuesta.Direccion, nil
}

// busca todos los datanodes registrados y retonra sus direcciones
func (n *NamingClient) DescubrirDatanodes() (map[int]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), n.timeout)
	defer cancel()

	respuesta, err := n.cliente.ListarRPC(ctx, &pb.ListarRequest{
		Prefijo: prefijoDatanodes,
	})
	if err != nil {
		return nil, fmt.Errorf("error listando Datanodes: %w", err)
	}

	datanodes := make(map[int]string)

	for _, servicio := range respuesta.Servicios {
		if servicio == nil {
			continue
		}

		if !strings.HasPrefix(servicio.Nombre, prefijoDatanodes) {
			continue
		}

		idTexto := strings.TrimPrefix(servicio.Nombre, prefijoDatanodes)
		id, err := strconv.Atoi(idTexto)
		if err != nil || id <= 0 {
			continue
		}

		if servicio.Direccion == "" {
			continue
		}

		datanodes[id] = servicio.Direccion
	}

	return datanodes, nil
}

// actualiza la información local sobre los datanodes.
func (n *NamingClient) ActualizarDatanodes() (map[int]string, error) {
	datanodes, err := n.DescubrirDatanodes()
	if err != nil {
		return nil, err
	}

	n.mu.Lock()
	n.datanodes = datanodes
	n.mu.Unlock()

	return n.DatanodesDisponibles(), nil
}

// retorna una copia de las direcciones conocidas de los datanodes
func (n *NamingClient) DatanodesDisponibles() map[int]string {
	n.mu.RLock()
	defer n.mu.RUnlock()

	copia := make(map[int]string, len(n.datanodes))

	for id, direccion := range n.datanodes {
		copia[id] = direccion
	}

	return copia
}

// Cierra la conexión con el NameServer
func (n *NamingClient) Close() error {
	return n.conexion.Close()
}
