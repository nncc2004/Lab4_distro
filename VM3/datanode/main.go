package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	datanodepb "lab3-shared/proto/datanode"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Config struct {
	ID                string
	Port              string
	NameserverAddress string
	AdvertiseAddress  string
	StoragePath       string
}

type datanodeServer struct {
	datanodepb.UnimplementedDatanodeServer

	almacenamiento *Almacenamiento
	replicador     *Replicador
	recuperacion   *Recuperacion

	idReplica     string
	indiceReplica int
}

func main() {
	// 1. Cargar configuración
	config := Config{
		ID:                strings.TrimSpace(os.Getenv("DATANODE_ID")),
		Port:              strings.TrimSpace(os.Getenv("DATANODE_PORT")),
		NameserverAddress: strings.TrimSpace(os.Getenv("NAMESERVER_ADDRESS")),
		AdvertiseAddress:  strings.TrimSpace(os.Getenv("DATANODE_ADVERTISE_ADDRESS")),
		StoragePath:       strings.TrimSpace(os.Getenv("DATANODE_STORAGE_PATH")),
	}

	if config.ID == "" ||
		config.Port == "" ||
		config.NameserverAddress == "" ||
		config.AdvertiseAddress == "" ||
		config.StoragePath == "" {
		log.Fatal("[DATANODE - main] Faltan variables de entorno obligatorias")
	}

	timeoutReplicacion, err := time.ParseDuration(strings.TrimSpace(os.Getenv("REPLICACION_TIMEOUT")))
	if err != nil {
		log.Fatal("[DATANODE - main] REPLICACION_TIMEOUT inválido")
	}

	intervaloGossip, err := time.ParseDuration(strings.TrimSpace(os.Getenv("GOSSIP_INTERVAL")))
	if err != nil {
		log.Fatal("[DATANODE - main] GOSSIP_INTERVAL inválido")
	}

	timeoutGossip, err := time.ParseDuration(strings.TrimSpace(os.Getenv("GOSSIP_TIMEOUT")))
	if err != nil {
		log.Fatal("[DATANODE - main] GOSSIP_TIMEOUT inválido")
	}

	intervaloRenovacion, err := time.ParseDuration(strings.TrimSpace(os.Getenv("RENOVACION_INTERVAL")))
	if err != nil {
		log.Fatal("[DATANODE - main] RENOVACION_INTERVAL inválido")
	}

	intervaloReintento, err := time.ParseDuration(strings.TrimSpace(os.Getenv("REINTENTO_INTERVAL")))
	if err != nil {
		log.Fatal("[DATANODE - main] REINTENTO_INTERVAL inválido")
	}

	timeoutSincronizacion, err := time.ParseDuration(strings.TrimSpace(os.Getenv("SINCRONIZACION_TIMEOUT")))
	if err != nil {
		log.Fatal("[DATANODE - main] SINCRONIZACION_TIMEOUT inválido")
	}

	// 2. Obtener índice de la réplica según su ID
	indiceReplica, err := indiceReplicaDesdeID(config.ID)
	if err != nil {
		log.Fatal(err)
	}

	port, err := strconv.Atoi(config.Port)
	if err != nil || port < 1 || port > 65535 {
		log.Fatal("[DATANODE - main] DATANODE_PORT inválido")
	}

	log.Printf("[DATANODE - main] Iniciando %s", config.ID)

	// 3. Contexto principal y señales de apagado
	ctx, cancelar := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer cancelar()

	// 4. Inicializar almacenamiento persistente
	almacenamiento, err := inicializarAlmacenamiento(config.StoragePath)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error inicializando almacenamiento: %v", err)
	}
	defer almacenamiento.cerrarAlmacenamiento()

	// 5. Crear cliente Naming
	naming, err := NewNamingClient(
		config.NameserverAddress,
		config.ID,
		config.AdvertiseAddress,
	)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error creando cliente Naming: %v", err)
	}
	defer naming.Close()

	// 6. Crear replicador
	replicador, err := NewReplicador(naming, timeoutReplicacion)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error creando replicador: %v", err)
	}

	// 7. Crear mecanismo Gossip
	gossip, err := NewGossip(
		naming,
		almacenamiento,
		intervaloGossip,
		timeoutGossip,
	)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error creando Gossip: %v", err)
	}

	// 8. Crear mecanismo de recuperación
	recuperacion, err := NewRecuperacion(
		almacenamiento,
		naming,
		gossip,
		intervaloReintento,
		intervaloRenovacion,
		timeoutSincronizacion,
	)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error creando recuperación: %v", err)
	}

	// 9. Crear servidor gRPC
	listener, err := net.Listen("tcp", ":"+config.Port)
	if err != nil {
		log.Fatalf("[DATANODE - main] Error creando listener: %v", err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	datanodepb.RegisterDatanodeServer(
		grpcServer,
		&datanodeServer{
			almacenamiento: almacenamiento,
			replicador:     replicador,
			recuperacion:   recuperacion,
			idReplica:      config.ID,
			indiceReplica:  indiceReplica,
		},
	)

	// 10. Iniciar servidor antes de la recuperación
	go func() {
		log.Printf(
			"[DATANODE - main] %s escuchando en puerto %s",
			config.ID,
			config.Port,
		)

		if err := grpcServer.Serve(listener); err != nil {
			log.Printf("[DATANODE - main] Error en servidor gRPC: %v", err)
			cancelar()
		}
	}()

	// 11. recuperación inicial
	recuperacionFinalizada := make(chan error, 1)

	go func() {
		recuperacionFinalizada <- recuperacion.Iniciar(ctx)
	}()

	select {
	case err := <-recuperacionFinalizada:
		if err != nil {
			log.Printf("[DATANODE - main] Error durante recuperación: %v", err)
			cancelar()
		} else {
			log.Printf("[DATANODE - main] %s está READY", config.ID)

			// 12. Iniciar Gossip periódico después de READY
			go gossip.Iniciar(ctx)
		}

	case <-ctx.Done():
		log.Println("[DATANODE - main] Cancelación durante recuperación")
	}

	// 13. Apagado
	<-ctx.Done()

	log.Printf("[DATANODE - main] Apagando %s...", config.ID)

	grpcServer.GracefulStop()

	log.Printf("[DATANODE - main] %s detenido", config.ID)
}

// Toda la parte del GRPC:

func (s *datanodeServer) WriteActivity(
	ctx context.Context,
	req *datanodepb.WriteActivityRequest) (*datanodepb.WriteActivityResponse, error) {

	if req == nil || req.GetActividad() == nil ||
		req.GetRequestId() == "" ||
		req.GetActividad().GetActividadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "[DATANODE - main] solicitud o actividad inválida")
	}

	if err := s.recuperacion.esperarReady(ctx); err != nil {
		return nil, status.Error(codes.Unavailable, "[DATANODE - main] Datanode todavía no está READY")
	}

	// Idempotencia: si ya existe un resultado confirmado, devolverlo.
	resultado, existe, err := s.almacenamiento.obtenerResultadoRequest(req.RequestId)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	var actividad *datanodepb.Actividad

	if existe {
		if resultado.GetExito() {
			return resultado, nil
		}

		// Escritura local previamente persistida, pero sin confirmación
		// distribuida. Reintentar replicación sin incrementar el reloj.
		actividad, existe, err = s.almacenamiento.obtenerActividad(
			req.Actividad.ActividadId,
		)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if !existe {
			return nil, status.Error(codes.DataLoss, "[DATANODE - main] resultado previo sin actividad")
		}
	} else {
		entrada := req.GetActividad()

		actual, encontrada, err := s.almacenamiento.obtenerActividad(
			entrada.GetActividadId(),
		)
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}

		if encontrada {
			if err := validarCamposOriginales(actual, entrada); err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}

			actividad = proto.Clone(actual).(*datanodepb.Actividad)
		} else {
			actividad = proto.Clone(entrada).(*datanodepb.Actividad)
			actividad.Reloj = nuevoReloj()
		}

		reloj, err := incrementarReloj(actividad.GetReloj(), s.indiceReplica)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		actividad.Reloj = reloj

		ahora := time.Now().UTC().Format("2006-01-02T15:04:05")
		actividad.FechaActualizacion = ahora
		actividad.OrigenActualizacion = entrada.GetOrigenActualizacion()

		if encontrada && actual.GetEstadoInvestigacion() == "Cerrada" {
			actividad.EstadoInvestigacion = "Cerrada"
		} else if actividad.GetEstadoInvestigacion() != entrada.GetEstadoInvestigacion() ||
			actividad.GetMetadataEstado() == nil {

			actividad.EstadoInvestigacion = entrada.GetEstadoInvestigacion()
			if actividad.GetEstadoInvestigacion() != "" {
				actividad.MetadataEstado = &datanodepb.FieldMetadata{
					FechaActualizacion: ahora,
					ReplicaId:          s.idReplica,
					Reloj:              proto.Clone(reloj).(*datanodepb.VectorClock),
				}
			}
		}

		if actividad.GetObservacionPolicial() != entrada.GetObservacionPolicial() ||
			actividad.GetMetadataObservacion() == nil {

			actividad.ObservacionPolicial = entrada.GetObservacionPolicial()
			if actividad.GetObservacionPolicial() != "" {
				actividad.MetadataObservacion = &datanodepb.FieldMetadata{
					FechaActualizacion: ahora,
					ReplicaId:          s.idReplica,
					Reloj:              proto.Clone(reloj).(*datanodepb.VectorClock),
				}
			}
		}

		// Guardar la escritura local y su estado pendiente antes de replicar.
		pendiente := &datanodepb.WriteActivityResponse{
			Exito:           false,
			Mensaje:         "Escritura local persistida; replicación pendiente",
			RelojConfirmado: proto.Clone(reloj).(*datanodepb.VectorClock),
			CopiasDurables:  1,
		}

		if err := s.almacenamiento.guardarEscritura(
			req.RequestId,
			actividad,
			pendiente,
		); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	copias, err := s.replicador.replicarActividad(
		ctx,
		req.RequestId,
		actividad,
	)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}

	respuesta := &datanodepb.WriteActivityResponse{
		Exito:           true,
		Mensaje:         "Escritura persistida y replicada correctamente",
		RelojConfirmado: proto.Clone(actividad.GetReloj()).(*datanodepb.VectorClock),
		CopiasDurables:  copias,
	}

	if err := s.almacenamiento.guardarResultadoRequest(
		req.RequestId,
		respuesta,
	); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return respuesta, nil
}

func (s *datanodeServer) ReadActivity(
	ctx context.Context,
	req *datanodepb.ReadActivityRequest) (*datanodepb.ReadActivityResponse, error) {

	if req == nil || req.GetActividadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "[DATANODE - main] actividad_id inválido")
	}

	if err := s.recuperacion.esperarReady(ctx); err != nil {
		return nil, status.Error(codes.Unavailable, "[DATANODE - main] Datanode todavía no está READY")
	}

	actividad, encontrada, err := s.almacenamiento.obtenerActividad(
		req.GetActividadId(),
	)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if !encontrada {
		return &datanodepb.ReadActivityResponse{
			Encontrada: false,
		}, nil
	}

	minimo := req.GetRelojMinimo()
	if minimo != nil {
		comparacion, err := compararRelojes(
			actividad.GetReloj(),
			minimo,
		)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		if comparacion == RelojBDominaA ||
			comparacion == RelojesConcurrentes {
			return nil, status.Error(
				codes.FailedPrecondition,
				"[DATANODE - main] la versión local no satisface el reloj mínimo",
			)
		}
	}

	return &datanodepb.ReadActivityResponse{
		Encontrada: true,
		Actividad:  actividad,
	}, nil
}

/*
func (s *datanodeServer) ApplyReplicaVersion(

	    ctx context.Context,
	    req *datanodepb.ApplyReplicaVersionRequest,) (*datanodepb.ApplyReplicaVersionResponse, error) {

	    if req == nil || req.GetActividad() == nil ||
	        req.GetRequestId() == "" ||
	        req.GetActividad().GetActividadId() == "" {
	        return nil, status.Error(codes.InvalidArgument, "[DATANODE - main] versión recibida inválida")
	    }

	    if previo, existe, err := s.almacenamiento.obtenerResultadoRequest(req.GetRequestId()); err != nil {
	        return nil, status.Error(codes.Internal, err.Error())
	    } else if existe && previo != nil {
	        return &datanodepb.ApplyReplicaVersionResponse{
	            Persistida: previo.GetExito(),
	            Mensaje:    previo.GetMensaje(),
	        }, nil
	    }

	    remota := req.GetActividad()

	    if err := validarReloj(remota.GetReloj()); err != nil {
	        return nil, status.Error(codes.InvalidArgument, err.Error())
	    }

	    actual, encontrada, err := s.almacenamiento.obtenerActividad(
	        remota.GetActividadId(),
	    )
	    if err != nil {
	        return nil, status.Error(codes.Internal, err.Error())
	    }

	    var mensaje string
	    if !encontrada {
	        if err := s.almacenamiento.guardarActividad(remota); err != nil {
	            return nil, status.Error(codes.Internal, err.Error())
	        }
	        mensaje = "Versión remota persistida"
	    } else {
	        fusionada, err := fusionarActividades(actual, remota)
	        if err != nil {
	            return nil, status.Error(codes.InvalidArgument, err.Error())
	        }

	        if err := s.almacenamiento.guardarActividad(fusionada); err != nil {
	            return nil, status.Error(codes.Internal, err.Error())
	        }
	        mensaje = "[DATANODE - main] Versión remota aplicada y fusionada"
	    }

	    if err := s.almacenamiento.guardarResultadoRequest(
	        req.GetRequestId(),
	        &datanodepb.WriteActivityResponse{
	            Exito:   true,
	            Mensaje: mensaje,
	        },
	    ); err != nil {
	        return nil, status.Error(codes.Internal, err.Error())
	    }

	    return &datanodepb.ApplyReplicaVersionResponse{
	        Persistida: true,
	        Mensaje:    mensaje,
	    }, nil
	}
*/
func (s *datanodeServer) ApplyReplicaVersion(
	ctx context.Context,
	req *datanodepb.ApplyReplicaVersionRequest) (*datanodepb.ApplyReplicaVersionResponse, error) {

	if req == nil || req.GetActividad() == nil ||
		req.GetRequestId() == "" ||
		req.GetActividad().GetActividadId() == "" {
		return nil, status.Error(codes.InvalidArgument, "[DATANODE - main] versión recibida inválida")
	}

	claveReplica := "replica:" + req.GetRequestId()

	if previo, existe, err := s.almacenamiento.obtenerResultadoRequest(claveReplica); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	} else if existe && previo != nil {
		return &datanodepb.ApplyReplicaVersionResponse{
			Persistida: previo.GetExito(),
			Mensaje:    previo.GetMensaje(),
		}, nil
	}

	remota := req.GetActividad()

	if err := validarReloj(remota.GetReloj()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	actual, encontrada, err := s.almacenamiento.obtenerActividad(
		remota.GetActividadId(),
	)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	var mensaje string
	if !encontrada {
		if err := s.almacenamiento.guardarActividad(remota); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		mensaje = "Versión remota persistida"
	} else {
		fusionada, err := fusionarActividades(actual, remota)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		if err := s.almacenamiento.guardarActividad(fusionada); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		mensaje = "[DATANODE - main] Versión remota aplicada y fusionada"
	}

	if err := s.almacenamiento.guardarResultadoRequest(
		claveReplica,
		&datanodepb.WriteActivityResponse{
			Exito:   true,
			Mensaje: mensaje,
		},
	); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &datanodepb.ApplyReplicaVersionResponse{
		Persistida: true,
		Mensaje:    mensaje,
	}, nil
}

func (s *datanodeServer) GetInventory(
	ctx context.Context,
	req *datanodepb.GetInventoryRequest) (*datanodepb.GetInventoryResponse, error) {

	actividades, err := s.almacenamiento.listarActividades()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	respuesta := &datanodepb.GetInventoryResponse{
		Versiones: make([]*datanodepb.ActivityVersion, 0, len(actividades)),
	}

	for _, actividad := range actividades {
		respuesta.Versiones = append(
			respuesta.Versiones,
			&datanodepb.ActivityVersion{
				ActividadId: actividad.GetActividadId(),
				Reloj:       proto.Clone(actividad.GetReloj()).(*datanodepb.VectorClock),
			},
		)
	}

	return respuesta, nil
}

func (s *datanodeServer) GetMissingVersions(
	ctx context.Context,
	req *datanodepb.GetMissingVersionsRequest) (*datanodepb.GetMissingVersionsResponse, error) {

	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "inventario inválido")
	}

	locales, err := s.almacenamiento.listarActividades()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	relojesRemotos := make(map[string]*datanodepb.VectorClock)

	for _, version := range req.GetVersionesLocales() {
		if version == nil || version.GetActividadId() == "" {
			continue
		}
		relojesRemotos[version.GetActividadId()] = version.GetReloj()
	}

	respuesta := &datanodepb.GetMissingVersionsResponse{}

	for _, local := range locales {
		remoto, existe := relojesRemotos[local.GetActividadId()]

		if !existe {
			respuesta.Versiones = append(respuesta.Versiones, local)
			continue
		}

		comparacion, err := compararRelojes(
			local.GetReloj(),
			remoto,
		)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		// Enviar si la versión local domina o es concurrente.
		if comparacion == RelojADominaB ||
			comparacion == RelojesConcurrentes {
			respuesta.Versiones = append(respuesta.Versiones, local)
		}
	}

	return respuesta, nil
}

func (s *datanodeServer) GetStatus(
	ctx context.Context, req *datanodepb.GetStatusRequest) (*datanodepb.GetStatusResponse, error) {

	estado := estadoRecovering
	if s.recuperacion.estaReady() {
		estado = estadoReady
	}

	return &datanodepb.GetStatusResponse{
		ReplicaId:              s.idReplica,
		Estado:                 estado,
		ActividadesAlmacenadas: uint64(s.almacenamiento.contarActividades()),
	}, nil
}

func indiceReplicaDesdeID(id string) (int, error) {
	switch strings.ToLower(id) {
	case "1", "datanode1":
		return 0, nil
	case "2", "datanode2":
		return 1, nil
	case "3", "datanode3":
		return 2, nil
	default:
		return 0, fmt.Errorf("[DATANODE - main] ID de Datanode inválido: %s", id)
	}
}
