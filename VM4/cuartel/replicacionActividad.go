package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	datanodepb "lab3-shared/proto/datanode"
	nameserverpb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	muRoundRobin     sync.Mutex
	indiceRoundRobin int
)

const (
	prefijoDatanodesCuartel = "gamma.almacenamiento.datanode"
)

func obtenerTimeout(nombre string) (time.Duration, error) {
	valor := strings.TrimSpace(os.Getenv(nombre))

	if valor == "" {
		return 0, fmt.Errorf("variable %s no definida", nombre)
	}

	timeout, err := time.ParseDuration(valor)
	if err != nil {
		return 0, fmt.Errorf(
			"valor inválido para %s: %w",
			nombre,
			err,
		)
	}

	if timeout <= 0 {
		return 0, fmt.Errorf("el timeout %s debe ser positivo", nombre)
	}

	return timeout, nil
}

// oordinar el proceso de replicación.

func (s *ServidorCuartel) ReplicarActividad(
	ctx context.Context,
	actividad Actividad,
	naming *NamingClient,
) bool {

	if naming == nil {
		log.Println("[CUARTEL] Cliente Naming no disponible")
		return false
	}

	if strings.TrimSpace(actividad.ActividadID) == "" {
		log.Println("[CUARTEL] ID de actividad vacío")
		return false
	}

	// Obtener los Datanodes registrados.
	datanodes, err := ObtenerDatanodes(ctx, naming)
	if err != nil {
		log.Printf("[CUARTEL] Error obteniendo Datanodes: %v", err)
		return false
	}

	// Seleccionar el Datanode inicial mediante Round Robin.
	datanode, err := SeleccionarDatanode(datanodes)
	if err != nil {
		log.Printf("[CUARTEL] Error seleccionando Datanode: %v", err)
		return false
	}

	// Encontrar la posición del Datanode inicial.
	indiceInicial := 0

	for i, d := range datanodes {
		if d == datanode {
			indiceInicial = i
			break
		}
	}

	// Crear la actividad según el protocolo del Datanode.
	actividadPB := &datanodepb.Actividad{
		ActividadId:  actividad.ActividadID,
		Ubicacion:    actividad.Ubicacion,
		Peligrosidad: actividad.Peligrosidad,
		Integrantes:  actividad.Integrantes,
		FechaEmision: actividad.FechaEmision.Format(
			"2006-01-02T15:04:05",
		),
	}

	// Identificador estable para permitir reintentos idempotentes.
	requestID := "cuartel-" + actividad.ActividadID

	timeout, err := obtenerTimeout("DATANODE_TIMEOUT")
	if err != nil {
		log.Printf("[CUARTEL] %v", err)
		return false
	}

	// Intentar con todos los Datanodes, comenzando por el seleccionado.
	for intento := 0; intento < len(datanodes); intento++ {

		if ctx.Err() != nil {
			log.Printf(
				"[CUARTEL] Contexto cancelado al replicar actividad %s",
				actividad.ActividadID,
			)
			return false
		}

		indice := (indiceInicial + intento) % len(datanodes)
		datanodeActual := datanodes[indice]

		log.Printf(
			"[CUARTEL] Intento %d/%d: actividad %s enviada a %s (%s)",
			intento+1,
			len(datanodes),
			actividad.ActividadID,
			datanodeActual.Nombre,
			datanodeActual.Direccion,
		)

		// Conectar con el Datanode seleccionado.
		conexion, cliente, err := ConectarDatanode(
			datanodeActual.Direccion,
		)
		if err != nil {
			log.Printf(
				"[CUARTEL] Error conectando con %s: %v",
				datanodeActual.Nombre,
				err,
			)
			continue
		}

		// Aplicar timeout individual al intento.
		ctxRPC, cancel := context.WithTimeout(ctx, timeout)

		// Enviar y esperar la respuesta del Datanode.
		respuesta, err := EnviarActividadDatanode(
			ctxRPC,
			cliente,
			requestID,
			actividadPB,
		)

		cancel()
		CerrarConexionDatanode(conexion)

		if err != nil {
			log.Printf(
				"[CUARTEL] Error replicando en %s: %v",
				datanodeActual.Nombre,
				err,
			)
			continue
		}

		// Verificar que la persistencia esté confirmada.
		if !VerificarConfirmacion(respuesta) {
			log.Printf(
				"[CUARTEL] Persistencia no confirmada por %s",
				datanodeActual.Nombre,
			)
			continue
		}

		log.Printf(
			"[CUARTEL] Actividad %s replicada correctamente mediante %s. Copias durables: %d",
			actividad.ActividadID,
			datanodeActual.Nombre,
			respuesta.GetCopiasDurables(),
		)

		return true
	}

	log.Printf(
		"[CUARTEL] No se pudo confirmar la replicación de actividad %s en ningún Datanode",
		actividad.ActividadID,
	)

	return false
}

// busca los dataodes en el ns
func ObtenerDatanodes(
	ctx context.Context,
	naming *NamingClient,
) ([]*nameserverpb.Servicio, error) {

	if naming == nil {
		return nil, fmt.Errorf("cliente Naming nil")
	}

	timeout, err := obtenerTimeout("NAMING_TIMEOUT")
	if err != nil {
		return nil, err
	}

	ctxNaming, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	respuesta, err := naming.cliente.ListarRPC(
		ctxNaming,
		&nameserverpb.ListarRequest{
			Prefijo: prefijoDatanodesCuartel,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("error consultando Naming Server: %w", err)
	}

	if respuesta == nil || len(respuesta.GetServicios()) == 0 {
		return nil, fmt.Errorf("no hay Datanodes registrados")
	}

	datanodes := make([]*nameserverpb.Servicio, 0)

	for _, servicio := range respuesta.GetServicios() {
		if servicio == nil {
			continue
		}

		if strings.TrimSpace(servicio.GetDireccion()) == "" {
			continue
		}

		datanodes = append(datanodes, servicio)
	}

	if len(datanodes) == 0 {
		return nil, fmt.Errorf("no hay Datanodes con direcciones válidas")
	}

	return datanodes, nil
}

// seleccion mediante RR
func SeleccionarDatanode(
	datanodes []*nameserverpb.Servicio,
) (*nameserverpb.Servicio, error) {

	if len(datanodes) == 0 {
		return nil, fmt.Errorf("lista de Datanodes vacía")
	}

	muRoundRobin.Lock()
	defer muRoundRobin.Unlock()

	indice := indiceRoundRobin % len(datanodes)
	seleccionado := datanodes[indice]

	indiceRoundRobin = (indiceRoundRobin + 1) % len(datanodes)

	return seleccionado, nil
}

// Envia la actividad al Datanode y espera
func EnviarActividadDatanode(
	ctx context.Context,
	cliente datanodepb.DatanodeClient,
	requestID string,
	actividad *datanodepb.Actividad,
) (*datanodepb.WriteActivityResponse, error) {

	if cliente == nil {
		return nil, fmt.Errorf("cliente Datanode nil")
	}

	if actividad == nil {
		return nil, fmt.Errorf("actividad nil")
	}

	if strings.TrimSpace(requestID) == "" {
		return nil, fmt.Errorf("request ID vacío")
	}

	respuesta, err := cliente.WriteActivity(
		ctx,
		&datanodepb.WriteActivityRequest{
			RequestId: requestID,
			Actividad: actividad,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("error ejecutando WriteActivity: %w", err)
	}

	return respuesta, nil
}

// Verifica que el Datanode haya confirmado al menos dos copias
func VerificarConfirmacion(
	respuesta *datanodepb.WriteActivityResponse,
) bool {

	if respuesta == nil {
		return false
	}

	if !respuesta.GetExito() {
		return false
	}

	if respuesta.GetCopiasDurables() < 2 {
		return false
	}

	return true
}

// conecta con Datanode por grpc
func ConectarDatanode(
	direccion string,
) (*grpc.ClientConn, datanodepb.DatanodeClient, error) {

	if strings.TrimSpace(direccion) == "" {
		return nil, nil, fmt.Errorf("dirección del Datanode vacía")
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"error creando conexión con %s: %w",
			direccion,
			err,
		)
	}

	cliente := datanodepb.NewDatanodeClient(conexion)

	return conexion, cliente, nil
}

// cierra grpc con el Datanode
func CerrarConexionDatanode(
	conexion *grpc.ClientConn,
) {

	if conexion == nil {
		return
	}

	if err := conexion.Close(); err != nil {
		log.Printf("[CUARTEL] Error cerrando conexión Datanode: %v", err)
	}
}
