package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	coordinatorpb "lab3-shared/proto/coordinator"
	datanodepb "lab3-shared/proto/datanode"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type MonitorInterface interface {
	RegistrarLectura()
	RegistrarEscritura()
	RegistrarRedireccion()
	RegistrarVerificacion()
	RegistrarValidacion(garantia, resultado string)
	ObtenerEstadisticas() (uint64, uint64, uint64, uint64)
	ObtenerValidaciones() uint64
}
type CoordinatorServer struct {
	coordinatorpb.UnimplementedCoordinatorServer

	router   *Router
	sessions *SessionManager
	monitor  MonitorInterface
}

func NewCoordinatorServer(
	router *Router,
	sessions *SessionManager,
	monitor MonitorInterface,
) (*CoordinatorServer, error) {

	if router == nil {
		return nil, fmt.Errorf("el Router no puede ser nil")
	}

	if sessions == nil {
		return nil, fmt.Errorf("el SessionManager no puede ser nil")
	}

	return &CoordinatorServer{
		router:   router,
		sessions: sessions,
		monitor:  monitor,
	}, nil
}

// Métodos para el grpc. Definidos en el .proto

// Actualiza los campos policiales de una actividad
func (s *CoordinatorServer) UpdateActivity(
	ctx context.Context,
	request *coordinatorpb.UpdateActivityRequest,
) (*coordinatorpb.UpdateActivityResponse, error) {

	if err := validarUpdateRequest(request); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	clientID := request.GetClientId()
	actividadID := request.GetActividadId()

	// Obtiene la réplica preferida de la sesión.
	preferido, err := s.sessions.ObtenerDatanodePreferido(clientID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Obtiene el reloj mínimo RYW de esta actividad.
	relojMinimo, err := s.sessions.ObtenerRelojMinimo(
		clientID,
		actividadID,
	)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// conserva los campos no modfiicados
	actual, datanodeLectura, redireccionesLectura, err :=
		s.router.EjecutarLectura(
			ctx,
			actividadID,
			relojMinimo,
			preferido,
		)

	s.registrarRedirecciones(redireccionesLectura)

	if err != nil {
		return nil, convertirErrorGRPC(err)
	}

	s.registrarVerificacion()

	if actual == nil {
		return nil, status.Error(
			codes.NotFound,
			"la actividad que se intenta modificar no existe",
		)
	}

	actividad := proto.Clone(actual).(*datanodepb.Actividad)

	if request.EstadoInvestigacion != nil {
		actividad.EstadoInvestigacion = request.GetEstadoInvestigacion()
	}

	if request.ObservacionPolicial != nil {
		actividad.ObservacionPolicial = request.GetObservacionPolicial()
	}

	respuesta, datanodeEscritura, redireccionesEscritura, err :=
		s.router.EjecutarEscritura(
			ctx,
			request.GetRequestId(),
			actividad,
			datanodeLectura,
		)

	s.registrarRedirecciones(redireccionesEscritura)

	if err != nil {
		return nil, convertirErrorGRPC(err)
	}

	if err := s.sessions.RegistrarEscritura(
		clientID,
		actividadID,
		datanodeEscritura,
		respuesta.GetRelojConfirmado(),
	); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	s.registrarEscritura()

	return &coordinatorpb.UpdateActivityResponse{
		Exito:           true,
		Mensaje:         "actividad actualizada correctamente",
		RelojConfirmado: respuesta.GetRelojConfirmado(),
		RywCumplido:     true,
	}, nil
}

// Consulta una actividad
func (s *CoordinatorServer) ReadActivity(
	ctx context.Context,
	request *coordinatorpb.ReadActivityRequest,
) (*coordinatorpb.ReadActivityResponse, error) {

	if err := validarReadRequest(request); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	clientID := request.GetClientId()
	actividadID := request.GetActividadId()

	preferido, err := s.sessions.ObtenerDatanodePreferido(clientID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Obtiene el mínimo RYW de la sesión.
	relojRYW, err := s.sessions.ObtenerRelojMinimo(
		clientID,
		actividadID,
	)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// Combina RYW con el mínimo MR enviado por el cliente.
	relojMinimo, err := combinarRelojes(
		relojRYW,
		request.GetRelojMinimo(),
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	actividad, datanodeID, redirecciones, err :=
		s.router.EjecutarLectura(
			ctx,
			actividadID,
			relojMinimo,
			preferido,
		)

	s.registrarRedirecciones(redirecciones)

	if err != nil {
		return nil, convertirErrorGRPC(err)
	}

	// Una actividad ausente no puede satisfacer un reloj mínimo previo.
	if actividad == nil {
		if relojMinimo != nil {
			return nil, status.Error(
				codes.FailedPrecondition,
				"no se encontró una versión que satisfaga el reloj mínimo",
			)
		}

		s.registrarLectura()
		s.registrarVerificacion()

		return &coordinatorpb.ReadActivityResponse{
			Encontrada:       false,
			GarantiaCumplida: true,
			Mensaje:          "actividad no encontrada",
		}, nil
	}

	// Actualiza la sesión con el reloj observado.
	if err := s.sessions.ActualizarTrasLectura(
		clientID,
		actividadID,
		datanodeID,
		actividad.GetReloj(),
	); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	s.registrarLectura()
	s.registrarVerificacion()

	return &coordinatorpb.ReadActivityResponse{
		Encontrada:       true,
		Actividad:        actividad,
		RelojObservado:   actividad.GetReloj(),
		GarantiaCumplida: true,
		Mensaje:          "lectura realizada correctamente",
	}, nil
}

// enlista todas las actividades respetando relojes
func (s *CoordinatorServer) ListActivities(
	ctx context.Context,
	request *coordinatorpb.ListActivitiesRequest,
) (*coordinatorpb.ListActivitiesResponse, error) {

	if err := validarListRequest(request); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	clientID := request.GetClientId()

	preferido, err := s.sessions.ObtenerDatanodePreferido(clientID)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Obtiene una copia independiente de los relojes mínimos de la sesión.
	minimos, err := s.sessions.ObtenerRelojesMinimos(clientID)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	// Convierte los relojes mínimos enviados por el cliente.
	versionesRequest, err := convertirVersionesMinimas(
		request.GetVersionesMinimas(),
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Combina los mínimos de la sesión con los enviados por el cliente.
	for actividadID, reloj := range versionesRequest {
		combinado, err := combinarRelojes(
			minimos[actividadID],
			reloj,
		)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		minimos[actividadID] = combinado
	}

	// Obtiene las actividades y el Datanode que atendió cada una.
	actividades, datanodesPorActividad, redirecciones, err :=
		s.router.EjecutarListado(
			ctx,
			minimos,
			preferido,
		)

	s.registrarRedirecciones(redirecciones)

	if err != nil {
		return nil, convertirErrorGRPC(err)
	}

	// Verifica que todas las actividades con un mínimo solicitado
	// estén presentes en el resultado.
	encontradas := make(map[string]bool, len(actividades))

	for _, actividad := range actividades {
		encontradas[actividad.GetActividadId()] = true
	}

	for actividadID, reloj := range minimos {
		if reloj != nil && !encontradas[actividadID] {
			return nil, status.Error(
				codes.FailedPrecondition,
				fmt.Sprintf(
					"no se encontró la actividad %s requerida por su reloj mínimo",
					actividadID,
				),
			)
		}
	}

	// Actualiza el reloj de sesión de cada actividad obtenida.
	// No modifica la réplica preferida global del cliente, porque
	// distintas actividades pueden haber sido atendidas por réplicas distintas.
	for _, actividad := range actividades {
		actividadID := actividad.GetActividadId()

		if _, existe := datanodesPorActividad[actividadID]; !existe {
			return nil, status.Error(
				codes.Internal,
				fmt.Sprintf(
					"no se identificó el Datanode que atendió la actividad %s",
					actividadID,
				),
			)
		}

		if err := s.sessions.ActualizarRelojTrasLectura(
			clientID,
			actividadID,
			actividad.GetReloj(),
		); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	s.registrarLectura()
	s.registrarVerificacion()

	return &coordinatorpb.ListActivitiesResponse{
		Actividades:        actividades,
		GarantiasCumplidas: true,
		Mensaje:            "listado obtenido respetando los relojes mínimos",
	}, nil
}

// retorna las estadísticas del Coordinador y sus Datanodes activos.
func (s *CoordinatorServer) GetCoordinatorStats(
	ctx context.Context,
	_ *coordinatorpb.GetCoordinatorStatsRequest,
) (*coordinatorpb.GetCoordinatorStatsResponse, error) {

	var escrituras, lecturas, redirecciones, verificaciones, validaciones uint64

	if s.monitor != nil {
		lecturas,
			escrituras,
			redirecciones,
			verificaciones = s.monitor.ObtenerEstadisticas()
		validaciones = s.monitor.ObtenerValidaciones()
	}

	datanodesActivos := s.contarDatanodesActivos(ctx)

	return &coordinatorpb.GetCoordinatorStatsResponse{
		Escrituras:           escrituras,
		Lecturas:             lecturas,
		Redirecciones:        redirecciones,
		Verificaciones:       verificaciones,
		DatanodesActivos:     uint32(datanodesActivos),
		ValidacionesClientes: validaciones,
	}, nil
}

// Funciones auxiliares

func validarUpdateRequest(
	request *coordinatorpb.UpdateActivityRequest,
) error {

	if request == nil {
		return fmt.Errorf("la solicitud no puede ser nil")
	}

	if request.GetClientId() == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	if request.GetRequestId() == "" {
		return fmt.Errorf("request_id no puede estar vacío")
	}

	if request.GetActividadId() == "" {
		return fmt.Errorf("actividad_id no puede estar vacío")
	}

	if request.EstadoInvestigacion == nil &&
		request.ObservacionPolicial == nil {
		return fmt.Errorf("debe especificarse al menos un campo para actualizar")
	}

	if request.EstadoInvestigacion != nil {
		estado := request.GetEstadoInvestigacion()

		if estado == "" {
			return fmt.Errorf("estado_investigacion no puede estar vacío")
		}

		if estado != "Registrada" &&
			estado != "En Analisis" &&
			estado != "En Seguimiento" &&
			estado != "Cerrada" {
			return fmt.Errorf("estado_investigacion no es válido")
		}
	}

	return nil
}

func validarReadRequest(
	request *coordinatorpb.ReadActivityRequest,
) error {

	if request == nil {
		return fmt.Errorf("la solicitud no puede ser nil")
	}

	if request.GetClientId() == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	if request.GetActividadId() == "" {
		return fmt.Errorf("actividad_id no puede estar vacío")
	}

	if request.GetRelojMinimo() != nil {
		if err := validarReloj(request.GetRelojMinimo()); err != nil {
			return fmt.Errorf("reloj mínimo inválido: %w", err)
		}
	}

	return nil
}

func validarListRequest(
	request *coordinatorpb.ListActivitiesRequest,
) error {

	if request == nil {
		return fmt.Errorf("la solicitud no puede ser nil")
	}

	if request.GetClientId() == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	for _, version := range request.GetVersionesMinimas() {
		if version == nil {
			return fmt.Errorf("se recibió una versión mínima nil")
		}

		if version.GetActividadId() == "" {
			return fmt.Errorf("actividad_id no puede estar vacío")
		}

		if err := validarReloj(version.GetRelojMinimo()); err != nil {
			return fmt.Errorf(
				"reloj mínimo inválido para %s: %w",
				version.GetActividadId(),
				err,
			)
		}
	}

	return nil
}

// Combina dos relojes tomando el máximo de cada componente.
func combinarRelojes(
	a *datanodepb.VectorClock,
	b *datanodepb.VectorClock,
) (*datanodepb.VectorClock, error) {

	if a == nil && b == nil {
		return nil, nil
	}

	if a == nil {
		return copiarReloj(b)
	}

	if b == nil {
		return copiarReloj(a)
	}

	return fusionarRelojes(a, b)
}

// pasa versiones mínimas recibidas a un mapa por actividad
func convertirVersionesMinimas(
	versiones []*coordinatorpb.ActivityMinimumVersion,
) (map[string]*datanodepb.VectorClock, error) {

	resultado := make(
		map[string]*datanodepb.VectorClock,
		len(versiones),
	)

	for _, version := range versiones {
		if version == nil {
			return nil, fmt.Errorf("se recibió una versión mínima nil")
		}

		actividadID := version.GetActividadId()

		if actividadID == "" {
			return nil, fmt.Errorf("actividad_id no puede estar vacío")
		}

		reloj, err := combinarRelojes(
			resultado[actividadID],
			version.GetRelojMinimo(),
		)

		if err != nil {
			return nil, fmt.Errorf(
				"error combinando relojes de %s: %w",
				actividadID,
				err,
			)
		}

		resultado[actividadID] = reloj
	}

	return resultado, nil
}

func (s *CoordinatorServer) registrarLectura() {
	if s.monitor != nil {
		s.monitor.RegistrarLectura()
	}
}

func (s *CoordinatorServer) registrarEscritura() {
	if s.monitor != nil {
		s.monitor.RegistrarEscritura()
	}
}

func (s *CoordinatorServer) registrarRedirecciones(cantidad int) {
	if s.monitor == nil {
		return
	}

	for i := 0; i < cantidad; i++ {
		s.monitor.RegistrarRedireccion()
	}
}

func (s *CoordinatorServer) registrarVerificacion() {
	if s.monitor != nil {
		s.monitor.RegistrarVerificacion()
	}
}

func (s *CoordinatorServer) contarDatanodesActivos(
	ctx context.Context,
) int {

	datanodes := s.router.naming.DatanodesDisponibles()

	if len(datanodes) == 0 {
		var err error

		datanodes, err = s.router.naming.ActualizarDatanodes()
		if err != nil {
			return 0
		}
	}

	activos := 0

	for id := range datanodes {
		ctxVerificacion, cancel := context.WithTimeout(
			ctx,
			s.router.config.TimeoutOperacion,
		)

		err := s.router.VerificarEstadoDatanode(ctxVerificacion, id)
		cancel()

		if err == nil {
			activos++
		}
	}

	return activos
}

func convertirErrorGRPC(err error) error {

	if err == nil {
		return nil
	}

	if _, ok := status.FromError(err); ok {
		return err
	}

	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())

	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())

	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

func (s *CoordinatorServer) ReportValidation(
	ctx context.Context,
	request *coordinatorpb.ReportValidationRequest,
) (*coordinatorpb.ReportValidationResponse, error) {

	if request == nil || request.GetClientId() == "" {
		return nil, status.Error(
			codes.InvalidArgument,
			"client_id no puede estar vacío",
		)
	}

	garantia := strings.ToUpper(strings.TrimSpace(request.GetGarantia()))
	resultado := strings.ToUpper(strings.TrimSpace(request.GetResultado()))

	if garantia != "RYW" && garantia != "MR" {
		return nil, status.Error(
			codes.InvalidArgument,
			"garantia debe ser RYW o MR",
		)
	}

	switch resultado {
	case "OK", "VIOLADO", "ERROR", "TIMEOUT":
	default:
		return nil, status.Error(
			codes.InvalidArgument,
			"resultado debe ser OK, VIOLADO, ERROR o TIMEOUT",
		)
	}

	if s.monitor != nil {
		s.monitor.RegistrarValidacion(garantia, resultado)
	}

	if resultado != "OK" {
		log.Printf(
			"[COORDINADOR] Validación %s %s de %s (actividad %s)",
			garantia,
			resultado,
			request.GetClientId(),
			request.GetActividadId(),
		)
	}

	return &coordinatorpb.ReportValidationResponse{Recibido: true}, nil
}
