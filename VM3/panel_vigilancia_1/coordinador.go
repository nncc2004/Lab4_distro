package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type ResultadoOperacion int

const (
	OperacionExitosa ResultadoOperacion = iota
	OperacionError
	OperacionTimeout
	OperacionCancelada
)

type ClienteCoordinador struct {
	naming           *NamingClient
	conexion         *grpc.ClientConn
	cliente          coordinatorpb.CoordinatorClient
	clientID         string
	timeoutOperacion time.Duration
}

func NewClienteCoordinador(
	naming *NamingClient,
	clientID string,
	timeoutOperacion time.Duration,
) (*ClienteCoordinador, error) {

	if naming == nil {
		return nil, fmt.Errorf("[PANEL - coordinador] Naming no puede ser nil")
	}

	if strings.TrimSpace(clientID) == "" {
		return nil, fmt.Errorf("[PANEL - coordinador] clientID está vacío")
	}

	if timeoutOperacion <= 0 {
		return nil, fmt.Errorf("[PANEL - coordinador] timeout inválido")
	}

	return &ClienteCoordinador{
		naming:           naming,
		clientID:         clientID,
		timeoutOperacion: timeoutOperacion,
	}, nil
}

// resuelve el coordinador en el ns y abre la conexión
func (c *ClienteCoordinador) Conectar(
	ctx context.Context,
	intervalo time.Duration,
) error {

	direccion, err := c.naming.ResolverCoordinadorConReintentos(
		ctx,
		intervalo,
	)
	if err != nil {
		return fmt.Errorf("[PANEL - coordinador] error resolviendo Coordinador: %w", err)
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("[PANEL - coordinador] error creando conexión: %w", err)
	}

	c.cerrarConexionAnterior()

	c.conexion = conexion
	c.cliente = coordinatorpb.NewCoordinatorClient(conexion)

	return nil
}

// vuelve a resolver el coordinador en el ns y abre una conexión nueva
func (c *ClienteCoordinador) Reconectar() error {

	direccion, err := c.naming.ResolverCoordinador()
	if err != nil {
		return fmt.Errorf("[PANEL - coordinador] error resolviendo Coordinador: %w", err)
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("[PANEL - coordinador] error creando conexión: %w", err)
	}

	c.cerrarConexionAnterior()

	c.conexion = conexion
	c.cliente = coordinatorpb.NewCoordinatorClient(conexion)

	return nil
}

// solicita todas las actividades, enviando como mínimo el último reloj
// observado de cada una (Monotonic Reads)
func (c *ClienteCoordinador) Listar(
	versionesMinimas []*coordinatorpb.ActivityMinimumVersion,
) (*coordinatorpb.ListActivitiesResponse, error) {

	if c.cliente == nil {
		return nil, fmt.Errorf("[PANEL - coordinador] cliente no conectado")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		c.timeoutOperacion,
	)
	defer cancel()

	respuesta, err := c.cliente.ListActivities(
		ctx,
		&coordinatorpb.ListActivitiesRequest{
			ClientId:         c.clientID,
			VersionesMinimas: versionesMinimas,
		},
	)

	if err != nil {
		return nil, fmt.Errorf("[PANEL - coordinador] error listando actividades: %w", err)
	}

	if respuesta == nil {
		return nil, fmt.Errorf("[PANEL - coordinador] respuesta de listado nil")
	}

	return respuesta, nil
}

// reporta al coordinador el resultado de una validación.
// El Coordinador cuenta por "resultado"; ryw_cumplido se envía solo por
// compatibilidad con el mensaje y no se usa para MR.
func (c *ClienteCoordinador) ReportarValidacion(
	actividadID string,
	garantia string,
	resultado string,
) error {

	if c.cliente == nil {
		return fmt.Errorf("[PANEL - coordinador] cliente no conectado")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		c.timeoutOperacion,
	)
	defer cancel()

	respuesta, err := c.cliente.ReportValidation(
		ctx,
		&coordinatorpb.ReportValidationRequest{
			ClientId:    c.clientID,
			RywCumplido: resultado == "OK",
			Resultado:   resultado,
			Garantia:    garantia,
			ActividadId: actividadID,
		},
	)
	if err != nil {
		return fmt.Errorf("[PANEL - coordinador] error reportando validación: %w", err)
	}

	if respuesta == nil || !respuesta.GetRecibido() {
		return fmt.Errorf("[PANEL - coordinador] el Coordinador no confirmó la recepción de la validación")
	}

	return nil
}

// distingue timeouts, cancelaciones y otros errores
func (c *ClienteCoordinador) ClasificarError(err error) ResultadoOperacion {

	if err == nil {
		return OperacionExitosa
	}

	switch status.Code(err) {
	case codes.DeadlineExceeded:
		return OperacionTimeout

	case codes.Canceled:
		return OperacionCancelada

	default:
		return OperacionError
	}
}

func (c *ClienteCoordinador) cerrarConexionAnterior() {
	if c.conexion != nil {
		_ = c.conexion.Close()
		c.conexion = nil
		c.cliente = nil
	}
}

func (c *ClienteCoordinador) Close() error {
	if c.conexion == nil {
		return nil
	}

	err := c.conexion.Close()
	c.conexion = nil
	c.cliente = nil

	return err
}
