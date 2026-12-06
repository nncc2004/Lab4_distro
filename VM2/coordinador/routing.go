package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	datanodepb "lab3-shared/proto/datanode"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const cantidadDatanodes = 3

// parámetros del enrutamiento.
type ConfiguracionRouter struct {
	TimeoutOperacion time.Duration
	MaxReintentos    int
}

// administra conexiones y distribuye operaciones entre Datanodes
type Router struct {
	naming *NamingClient
	config ConfiguracionRouter

	mu         sync.RWMutex
	conexiones map[int]*grpc.ClientConn
	clientes   map[int]datanodepb.DatanodeClient
}

// construye el router del coordinador
func NewRouter(naming *NamingClient, config ConfiguracionRouter) (*Router, error) {
	if naming == nil {
		return nil, fmt.Errorf("el cliente de Naming no puede ser nil")
	}
	if config.TimeoutOperacion <= 0 {
		return nil, fmt.Errorf("el timeout de operación debe ser mayor que cero")
	}
	if config.MaxReintentos < 0 {
		return nil, fmt.Errorf("la cantidad de reintentos no puede ser negativa")
	}

	return &Router{
		naming:     naming,
		config:     config,
		conexiones: make(map[int]*grpc.ClientConn),
		clientes:   make(map[int]datanodepb.DatanodeClient),
	}, nil
}

// obtiene o crea el grpc de un Datanode
func (r *Router) ObtenerClienteDatanode(id int) (datanodepb.DatanodeClient, error) {
	if id <= 0 {
		return nil, fmt.Errorf("ID de Datanode inválido: %d", id)
	}

	r.mu.RLock()
	cliente, existe := r.clientes[id]
	r.mu.RUnlock()
	if existe {
		return cliente, nil
	}

	direccion, existe := r.naming.DatanodesDisponibles()[id]
	if !existe {
		var err error
		direccion, err = r.naming.ResolverDatanode(id)
		if err != nil {
			return nil, fmt.Errorf("no se pudo resolver Datanode %d: %w", id, err)
		}
	}

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("error creando conexión con Datanode %d: %w", id, err)
	}

	nuevoCliente := datanodepb.NewDatanodeClient(conexion)

	r.mu.Lock()
	defer r.mu.Unlock()

	if clienteExistente, existe := r.clientes[id]; existe {
		_ = conexion.Close()
		return clienteExistente, nil
	}

	r.conexiones[id] = conexion
	r.clientes[id] = nuevoCliente
	return nuevoCliente, nil
}

// elimina y cierra la conexión de un Datanode
func (r *Router) InvalidarConexion(id int) {
	r.mu.Lock()
	conexion := r.conexiones[id]
	delete(r.conexiones, id)
	delete(r.clientes, id)
	r.mu.Unlock()

	if conexion != nil {
		if err := conexion.Close(); err != nil {
			log.Printf("[COORDINADOR - ROUTING] Error cerrando conexión con Datanode %d: %v", id, err)
		}
	}
}

// cierra todas las conexiones gRPC
func (r *Router) CerrarConexiones() {
	r.mu.Lock()
	conexiones := r.conexiones
	r.conexiones = make(map[int]*grpc.ClientConn)
	r.clientes = make(map[int]datanodepb.DatanodeClient)
	r.mu.Unlock()

	for id, conexion := range conexiones {
		if err := conexion.Close(); err != nil {
			log.Printf("[COORDINADOR - ROUTING] Error cerrando conexión con Datanode %d: %v", id, err)
		}
	}
}

// elige una réplica READY
func (r *Router) SeleccionarDatanode(ctx context.Context, preferido int, excluidos map[int]bool) (int, error) {
	datanodes := r.naming.DatanodesDisponibles()
	if len(datanodes) == 0 {
		var err error
		datanodes, err = r.naming.ActualizarDatanodes()
		if err != nil {
			return 0, fmt.Errorf("no se pudieron descubrir los Datanodes: %w", err)
		}
	}

	ids := ordenarIDsDatanodes(datanodes)
	if preferido > 0 {
		for i, id := range ids {
			if id == preferido {
				ids = append([]int{preferido}, append(ids[:i], ids[i+1:]...)...)
				break
			}
		}
	}

	for _, id := range ids {
		if excluidos[id] {
			continue
		}
		if err := r.VerificarEstadoDatanode(ctx, id); err == nil {
			return id, nil
		}
	}

	return 0, fmt.Errorf("no hay Datanodes READY disponibles")
}

// elige una réplica distinta
func (r *Router) SeleccionarDatanodeAlternativo(ctx context.Context, excluidos map[int]bool) (int, error) {
	return r.SeleccionarDatanode(ctx, 0, excluidos)
}

// comprueba que el Datanode esté  READY
func (r *Router) VerificarEstadoDatanode(ctx context.Context, id int) error {
	cliente, err := r.ObtenerClienteDatanode(id)
	if err != nil {
		return err
	}

	respuesta, err := cliente.GetStatus(ctx, &datanodepb.GetStatusRequest{})
	if err != nil {
		return fmt.Errorf("error consultando estado del Datanode %d: %w", id, err)
	}
	if respuesta.GetEstado() != "READY" {
		return fmt.Errorf("Datanode %d no está READY: %s", id, respuesta.GetEstado())
	}
	return nil
}

// ejecuta una operación en réplicas alternativas por si hay fallos recuperables
func (r *Router) ReintentarOperacion(
	ctx context.Context,
	preferido int,
	operacion func(context.Context, datanodepb.DatanodeClient) (any, error),
) (any, int, int, error) {
	if operacion == nil {
		return nil, 0, 0, fmt.Errorf("la operación no puede ser nil")
	}

	excluidos := make(map[int]bool)
	redirecciones := 0
	maxIntentos := r.config.MaxReintentos + 1
	if maxIntentos > cantidadDatanodes {
		maxIntentos = cantidadDatanodes
	}

	intentosNotFound := 0
	var ultimoError error
	var ultimoErrorOperacion error
	for intento := 0; intento < maxIntentos; intento++ {
		if err := ctx.Err(); err != nil {
			return nil, 0, redirecciones, err
		}

		var id int
		var err error
		if intento == 0 {
			id, err = r.SeleccionarDatanode(ctx, preferido, excluidos)
		} else {
			id, err = r.SeleccionarDatanodeAlternativo(ctx, excluidos)
		}
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, 0, redirecciones, ctxErr
			}
			if intentosNotFound == cantidadDatanodes {
				return nil, 0, redirecciones, status.Error(
					codes.NotFound,
					"la actividad no existe en ninguna de las réplicas",
				)
			}
			if ultimoErrorOperacion != nil {
				return nil, 0, redirecciones, ultimoErrorOperacion
			}
			if intentosNotFound > 0 {
				return nil, 0, redirecciones, status.Error(
					codes.Unavailable,
					"no fue posible comprobar la existencia de la actividad en todas las réplicas",
				)
			}
			return nil, 0, redirecciones, fmt.Errorf("no se pudo seleccionar otra réplica: %w", err)
		}

		excluidos[id] = true
		if intento > 0 || (intento == 0 && preferido > 0 && id != preferido) {
			redirecciones++
		}

		cliente, err := r.ObtenerClienteDatanode(id)
		if err != nil {
			ultimoError = err
			ultimoErrorOperacion = err
			continue
		}

		respuesta, err := operacion(ctx, cliente)
		if err == nil {
			return respuesta, id, redirecciones, nil
		}

		ultimoError = err
		if status.Code(err) == codes.NotFound {
			intentosNotFound++
		} else {
			ultimoErrorOperacion = err
		}

		if status.Code(err) == codes.Unavailable ||
			status.Code(err) == codes.DeadlineExceeded {
			r.InvalidarConexion(id)

			if _, err := r.naming.ActualizarDatanodes(); err != nil {
				log.Printf("[COORDINADOR - ROUTING] Error actualizando Datanodes: %v", err)
			}
		}
		if !esErrorReintentable(err) {
			return nil, id, redirecciones, err
		}
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, 0, redirecciones, ctxErr
	}

	if intentosNotFound == cantidadDatanodes {
		return nil, 0, redirecciones, status.Error(
			codes.NotFound,
			"la actividad no existe en ninguna de las réplicas",
		)
	}

	if ultimoErrorOperacion != nil {
		return nil, 0, redirecciones, ultimoErrorOperacion
	}

	if intentosNotFound > 0 {
		return nil, 0, redirecciones, status.Error(
			codes.Unavailable,
			"no fue posible comprobar la existencia de la actividad en todas las réplicas",
		)
	}

	if ultimoError == nil {
		ultimoError = fmt.Errorf("no se pudo ejecutar la operación")
	}

	return nil, 0, redirecciones, fmt.Errorf(
		"operación fallida después de %d intentos: %w",
		len(excluidos),
		ultimoError,
	)
}

// obtiene una actividad sin violar el reloj mínimo solicitado
// (Si ninguna réplica satisface el mínimo, vuelve a consultar hasta tle)
func (r *Router) EjecutarLectura(
	ctx context.Context,
	actividadID string,
	relojMinimo *datanodepb.VectorClock,
	preferido int,
) (*datanodepb.Actividad, int, int, error) {
	if actividadID == "" {
		return nil, 0, 0, fmt.Errorf("actividad_id no puede estar vacío")
	}

	ctxOperacion, cancel := context.WithTimeout(ctx, r.config.TimeoutOperacion)
	defer cancel()

	redirecciones := 0
	huboRedireccion := false

	for {
		if ctxOperacion.Err() != nil {
			return nil, 0, redirecciones, status.Error(
				codes.DeadlineExceeded,
				"no se encontró una versión que satisfaga el reloj mínimo dentro del timeout",
			)
		}

		datanodes := r.naming.DatanodesDisponibles()
		if len(datanodes) == 0 {
			var err error
			datanodes, err = r.naming.ActualizarDatanodes()
			if err != nil {
				log.Printf("[COORDINADOR - ROUTING] Error descubriendo Datanodes: %v", err)
			}
		}

		ids := ordenarIDsDatanodes(datanodes)

		if preferido > 0 {
			for i, id := range ids {
				if id == preferido {
					ids = append([]int{preferido}, append(ids[:i], ids[i+1:]...)...)
					break
				}
			}
		}

		notFound := 0

		for _, id := range ids {
			if ctxOperacion.Err() != nil {
				break
			}

			// Solo consulta replicas READY
			if err := r.VerificarEstadoDatanode(ctxOperacion, id); err != nil {
				huboRedireccion = true
				continue
			}

			cliente, err := r.ObtenerClienteDatanode(id)
			if err != nil {
				huboRedireccion = true
				continue
			}

			resultado, err := cliente.ReadActivity(
				ctxOperacion,
				&datanodepb.ReadActivityRequest{
					ActividadId: actividadID,
					RelojMinimo: relojMinimo,
				},
			)

			if err != nil {
				switch status.Code(err) {
				case codes.NotFound:
					notFound++

				case codes.FailedPrecondition:
					huboRedireccion = true

				case codes.Unavailable, codes.DeadlineExceeded:
					r.InvalidarConexion(id)
					huboRedireccion = true

					if _, err := r.naming.ActualizarDatanodes(); err != nil {
						log.Printf("[COORDINADOR - ROUTING] Error actualizando Datanodes: %v", err)
					}

				default:
					return nil, id, redirecciones, err
				}

				continue
			}

			if resultado == nil || !resultado.GetEncontrada() {
				notFound++
				continue
			}

			actividad := resultado.GetActividad()
			if actividad == nil {
				return nil, id, redirecciones, status.Error(
					codes.Internal,
					"el Datanode devolvió una actividad inválida",
				)
			}

			// nunca aceptar una versión obsoleta.
			if err := r.ValidarVersionLectura(
				actividad.GetReloj(),
				relojMinimo,
			); err != nil {
				huboRedireccion = true
				continue
			}

			if huboRedireccion || (preferido > 0 && id != preferido) {
				redirecciones = 1
			}

			return actividad, id, redirecciones, nil
		}

		// declara que no existe si las tres réplicas lo dicen
		if notFound == cantidadDatanodes {
			return nil, 0, redirecciones, status.Error(
				codes.NotFound,
				"la actividad no existe en ninguna de las réplicas",
			)
		}

		timer := time.NewTimer(250 * time.Millisecond)

		select {
		case <-ctxOperacion.Done():
			timer.Stop()
			return nil, 0, redirecciones, status.Error(
				codes.DeadlineExceeded,
				"no se encontró una versión que satisfaga el reloj mínimo dentro del timeout",
			)

		case <-timer.C:
		}
	}
}

// reúne los identificadores y lee cada actividad
func (r *Router) EjecutarListado(
	ctx context.Context,
	versionesMinimas map[string]*datanodepb.VectorClock,
	preferido int,
) ([]*datanodepb.Actividad, map[string]int, int, error) {
	ctxOperacion, cancel := context.WithTimeout(ctx, r.config.TimeoutOperacion)
	defer cancel()

	datanodes := r.naming.DatanodesDisponibles()
	if len(datanodes) == 0 {
		var err error
		datanodes, err = r.naming.ActualizarDatanodes()
		if err != nil {
			return nil, nil, 0, fmt.Errorf("no se pudieron descubrir los Datanodes: %w", err)
		}
	}

	ids := ordenarIDsDatanodes(datanodes)
	if preferido > 0 {
		for i, id := range ids {
			if id == preferido {
				ids = append([]int{preferido}, append(ids[:i], ids[i+1:]...)...)
				break
			}
		}
	}

	inventario := make(map[string]bool)
	inventariosConsultados := 0
	for _, id := range ids {
		if err := ctxOperacion.Err(); err != nil {
			return nil, nil, 0, err
		}
		if err := r.VerificarEstadoDatanode(ctxOperacion, id); err != nil {
			continue
		}
		cliente, err := r.ObtenerClienteDatanode(id)
		if err != nil {
			continue
		}
		ctxInventario, cancelInventario := context.WithTimeout(ctxOperacion, r.config.TimeoutOperacion)
		respuesta, err := cliente.GetInventory(ctxInventario, &datanodepb.GetInventoryRequest{})
		cancelInventario()
		if err != nil {
			if status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
				r.InvalidarConexion(id)
			}
			continue
		}
		inventariosConsultados++
		for _, version := range respuesta.GetVersiones() {
			if version != nil && version.GetActividadId() != "" {
				inventario[version.GetActividadId()] = true
			}
		}
	}

	if inventariosConsultados < 2 {
		return nil, nil, 0, fmt.Errorf(
			"inventario incompleto: solo se consultaron %d Datanodes correctamente; se requieren al menos 2",
			inventariosConsultados,
		)
	}

	actividadIDs := make([]string, 0, len(inventario))
	for id := range inventario {
		actividadIDs = append(actividadIDs, id)
	}
	sort.Strings(actividadIDs)

	actividades := make([]*datanodepb.Actividad, 0, len(actividadIDs))
	datanodesPorActividad := make(map[string]int, len(actividadIDs))
	redireccionesTotales := 0

	for _, actividadID := range actividadIDs {
		actividad, datanodeID, redirecciones, err := r.EjecutarLectura(
			ctxOperacion,
			actividadID,
			versionesMinimas[actividadID],
			preferido,
		)

		redireccionesTotales += redirecciones

		if err != nil {
			return nil, nil, redireccionesTotales, fmt.Errorf(
				"no se pudo leer la actividad %s: %w",
				actividadID,
				err,
			)
		}

		if actividad != nil {
			actividades = append(actividades, actividad)
			datanodesPorActividad[actividadID] = datanodeID
		}
	}

	return actividades, datanodesPorActividad, redireccionesTotales, nil
}

// envía la escritura conservando el mismo request_id en cda reintento
func (r *Router) EjecutarEscritura(
	ctx context.Context,
	requestID string,
	actividad *datanodepb.Actividad,
	preferido int,
) (*datanodepb.WriteActivityResponse, int, int, error) {
	if requestID == "" || actividad == nil || actividad.GetActividadId() == "" {
		return nil, 0, 0, fmt.Errorf("request_id y actividad válida son obligatorios")
	}

	ctxOperacion, cancel := context.WithTimeout(ctx, r.config.TimeoutOperacion)
	defer cancel()

	respuesta, id, redirecciones, err := r.ReintentarOperacion(
		ctxOperacion,
		preferido,
		func(ctx context.Context, cliente datanodepb.DatanodeClient) (any, error) {
			return cliente.WriteActivity(ctx, &datanodepb.WriteActivityRequest{
				RequestId: requestID,
				Actividad: actividad,
			})
		},
	)
	if err != nil {
		return nil, id, redirecciones, err
	}

	resultado, ok := respuesta.(*datanodepb.WriteActivityResponse)
	if !ok || resultado == nil {
		return nil, id, redirecciones, fmt.Errorf("respuesta inválida del Datanode")
	}
	if !resultado.GetExito() || resultado.GetCopiasDurables() < 2 {
		return nil, id, redirecciones, fmt.Errorf(
			"el Datanode %d no confirmó una escritura durable en dos réplicas: %s",
			id,
			resultado.GetMensaje(),
		)
	}
	return resultado, id, redirecciones, nil
}

// verifica que la versión observada domine o iguale el reloj mínimo
func (r *Router) ValidarVersionLectura(
	relojObservado *datanodepb.VectorClock,
	relojMinimo *datanodepb.VectorClock,
) error {
	if relojMinimo == nil {
		if relojObservado == nil || len(relojObservado.GetComponents()) != cantidadDatanodes {
			return fmt.Errorf("el reloj observado es inválido")
		}
		return nil
	}
	if relojObservado == nil {
		return fmt.Errorf("la actividad no contiene reloj vectorial")
	}
	if len(relojObservado.GetComponents()) != cantidadDatanodes ||
		len(relojMinimo.GetComponents()) != cantidadDatanodes {
		return fmt.Errorf("los relojes vectoriales deben tener %d componentes", cantidadDatanodes)
	}

	minimoMayor := false
	for i := 0; i < cantidadDatanodes; i++ {
		observado := relojObservado.GetComponents()[i]
		minimo := relojMinimo.GetComponents()[i]
		if minimo > observado {
			minimoMayor = true
		}
	}

	if minimoMayor {
		return fmt.Errorf("la versión observada no satisface el reloj mínimo")
	}
	return nil
}

func ordenarIDsDatanodes(datanodes map[int]string) []int {
	ids := make([]int, 0, len(datanodes))
	for id := range datanodes {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func esErrorReintentable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.FailedPrecondition, codes.NotFound:
		return true
	default:
		return false
	}
}
