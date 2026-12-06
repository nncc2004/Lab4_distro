package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"
	datanodepb "lab3-shared/proto/datanode"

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
		return nil, fmt.Errorf("[POLICIA - coordinador] Naming no puede ser nil")
	}

	if strings.TrimSpace(clientID) == "" {
		return nil, fmt.Errorf("[POLICIA - coordinador] clientID está vacío")
	}

	if timeoutOperacion <= 0 {
		return nil, fmt.Errorf("[POLICIA - coordinador] timeout inválido")
	}

	return &ClienteCoordinador{
		naming:           naming,
		clientID:         clientID,
		timeoutOperacion: timeoutOperacion,
	}, nil
}

// resuelve el coordinador en el ns
func (c *ClienteCoordinador) Conectar(
	ctx context.Context,
	intervalo time.Duration,
) error {

	direccion, err := c.naming.ResolverCoordinadorConReintentos(
		ctx,
		intervalo,
	)
	if err != nil {
		return fmt.Errorf("[POLICIA - coordinador] error resolviendo Coordinador: %w", err)
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("[POLICIA - coordinador] error creando conexión: %w", err)
	}

	c.cerrarConexionAnterior()

	c.conexion = conexion
	c.cliente = coordinatorpb.NewCoordinatorClient(conexion)

	return nil
}

func (c *ClienteCoordinador) Reconectar() error {

	direccion, err := c.naming.ResolverCoordinador()
	if err != nil {
		return fmt.Errorf("[POLICIA - coordinador] error resolviendo Coordinador: %w", err)
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("[POLICIA - coordinador] error creando conexión: %w", err)
	}

	c.cerrarConexionAnterior()

	c.conexion = conexion
	c.cliente = coordinatorpb.NewCoordinatorClient(conexion)

	return nil
}

// consulta una actividad
func (c *ClienteCoordinador) Leer(
	actividadID string,
	relojMinimo *datanodepb.VectorClock,
) (*coordinatorpb.ReadActivityResponse, error) {

	if strings.TrimSpace(actividadID) == "" {
		return nil, fmt.Errorf("[POLICIA - coordinador] actividadID vacío")
	}

	if c.cliente == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] cliente no conectado")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		c.timeoutOperacion,
	)
	defer cancel()

	respuesta, err := c.cliente.ReadActivity(
		ctx,
		&coordinatorpb.ReadActivityRequest{
			ClientId:    c.clientID,
			ActividadId: actividadID,
			RelojMinimo: relojMinimo,
		},
	)

	if err != nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] error leyendo actividad: %w", err)
	}

	if respuesta == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] respuesta de lectura nil")
	}

	return respuesta, nil
}

// modifica el estado o la observación policial
func (c *ClienteCoordinador) Actualizar(
	requestID string,
	actividadID string,
	estado *string,
	observacion *string,
) (*coordinatorpb.UpdateActivityResponse, error) {

	if strings.TrimSpace(actividadID) == "" {
		return nil, fmt.Errorf("[POLICIA - coordinador] actividadID vacío")
	}

	if c.cliente == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] cliente no conectado")
	}

	if strings.TrimSpace(requestID) == "" {
		return nil, fmt.Errorf("[POLICIA - coordinador] requestID vacío")
	}

	if estado == nil && observacion == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] no hay campos para actualizar")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		c.timeoutOperacion,
	)
	defer cancel()

	respuesta, err := c.cliente.UpdateActivity(
		ctx,
		&coordinatorpb.UpdateActivityRequest{
			ClientId:            c.clientID,
			RequestId:           requestID,
			ActividadId:         actividadID,
			EstadoInvestigacion: estado,
			ObservacionPolicial: observacion,
		},
	)

	if err != nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] error actualizando actividad: %w", err)
	}

	if respuesta == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] respuesta de actualización nil")
	}

	return respuesta, nil
}

// solicita actividades
func (c *ClienteCoordinador) Listar(
	versionesMinimas []*coordinatorpb.ActivityMinimumVersion,
) (*coordinatorpb.ListActivitiesResponse, error) {

	if c.cliente == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] cliente no conectado")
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
		return nil, fmt.Errorf("[POLICIA - coordinador] error listando actividades: %w", err)
	}

	return respuesta, nil
}

// consulta las estadísticas del coordinador
func (c *ClienteCoordinador) ObtenerEstadisticas() (
	*coordinatorpb.GetCoordinatorStatsResponse,
	error,
) {

	if c.cliente == nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] cliente no conectado")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		c.timeoutOperacion,
	)
	defer cancel()

	respuesta, err := c.cliente.GetCoordinatorStats(
		ctx,
		&coordinatorpb.GetCoordinatorStatsRequest{},
	)

	if err != nil {
		return nil, fmt.Errorf("[POLICIA - coordinador] error obteniendo estadísticas: %w", err)
	}

	return respuesta, nil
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

// Comprueba si el cliente tiene una conexión creada
func (c *ClienteCoordinador) EstaConectado() bool {
	return c.cliente != nil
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

// reporta al coordinador el resultado de una validación
func (c *ClienteCoordinador) ReportarValidacion(
	actividadID string,
	garantia string,
	resultado string,
) error {

	if c.cliente == nil {
		return fmt.Errorf("[POLICIA - coordinador] cliente no conectado")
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
		return fmt.Errorf("[POLICIA - coordinador] error reportando validación: %w", err)
	}

	if respuesta == nil || !respuesta.GetRecibido() {
		return fmt.Errorf("[POLICIA - coordinador] el Coordinador no confirmó la recepción de la validación")
	}

	return nil
}
