package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	pb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	prefijoDatanodes = "gamma.almacenamiento.datanode"
)

type NamingClient struct {
	cliente           pb.NameServerClient
	conexion          *grpc.ClientConn
	nombreDatanode    string
	idDatanode        string
	direccionDatanode string
}

// crea el cliente gRPC en NS
func NewNamingClient(
	direccionNS string,
	id string,
	direccionDatanode string) (*NamingClient, error) {

	conexion, err := grpc.NewClient(
		direccionNS,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}

	return &NamingClient{
		cliente:           pb.NewNameServerClient(conexion),
		conexion:          conexion,
		nombreDatanode:    fmt.Sprintf("%s%s", prefijoDatanodes, id),
		idDatanode:        id,
		direccionDatanode: direccionDatanode,
	}, nil
}

// registra el Datanode en el NS
func (n *NamingClient) RegistrarDatanode() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := n.cliente.RegistrarRPC(ctx, &pb.RegistrarRequest{
		Nombre:    n.nombreDatanode,
		Direccion: n.direccionDatanode,
	})

	return err
}

// Renueva el registro
func (n *NamingClient) RenovarDatanode() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := n.cliente.RenovarRPC(ctx, &pb.RenovarRequest{
		Nombre: n.nombreDatanode,
	})

	return err
}

// Resuelve la dirección de otro Datanode
func (n *NamingClient) ResolverDatanode(id string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	nombre := id
	if !strings.HasPrefix(id, prefijoDatanodes) {
		nombre = fmt.Sprintf("%s%s", prefijoDatanodes, id)
	}

	respuesta, err := n.cliente.ResolverRPC(ctx, &pb.ResolverRequest{
		Nombre: nombre,
	})
	if err != nil {
		return "", err
	}

	return respuesta.Direccion, nil
}

// Muesrta los Datanodes registrados y activos
func (n *NamingClient) DescubrirDatanodes() ([]*pb.Servicio, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	respuesta, err := n.cliente.ListarRPC(ctx, &pb.ListarRequest{
		Prefijo: prefijoDatanodes,
	})
	if err != nil {
		return nil, err
	}

	return respuesta.Servicios, nil
}

// Cierra la conexión.
func (n *NamingClient) Close() error {
	return n.conexion.Close()
}
