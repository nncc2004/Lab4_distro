
package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	datanodepb "lab3-shared/proto/datanode"
	nameserverpb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)



type Replicador struct {
	naming *NamingClient
	idDatanode string
	nombreDatanode string
	timeout time.Duration
}

type resultadoReplica struct {
	persistida bool
	err error
}

// crea el replicador 
func NewReplicador(naming *NamingClient, timeout time.Duration) (*Replicador, error) {
	if naming == nil {
		return nil, fmt.Errorf("[DATANODE - replicacion] el cliente Naming no puede ser nil")
	}

	return &Replicador{
		naming:         naming,
		idDatanode:     naming.idDatanode,
		nombreDatanode: naming.nombreDatanode,
		timeout:        timeout,
	}, nil
}
// replica una actividad en las demás réplicas
func (r *Replicador) replicarActividad(
	ctx context.Context,
	requestID string,
	actividad *datanodepb.Actividad,) (int32, error) {

	if actividad == nil {
		return 1, fmt.Errorf("[DATANODE - replicacion] la actividad no puede ser nil")
	}

	if requestID == "" {
		return 1, fmt.Errorf("[DATANODE - replicacion] request_id no puede estar vacío")
	}

	servicios, err := r.naming.DescubrirDatanodes()
	if err != nil {
		return 1, fmt.Errorf("[DATANODE - replicacion] error descubriendo Datanodes: %w", err)
	}

	var destinos []*nameserverpb.Servicio

	for _, servicio := range servicios {
		if servicio == nil {
			continue
		}

		if servicio.Nombre == r.nombreDatanode {
			continue
		}

		destinos = append(destinos, servicio)
	}

	if len(destinos) == 0 {
		return 1, fmt.Errorf("[DATANODE - replicacion] no se encontraron otras réplicas disponibles")
	}

	resultados := r.replicarATodas(
		ctx,
		requestID,
		actividad,
		destinos,
	)

	confirmaciones, errores := r.esperarConfirmaciones(
		ctx,
		resultados,
		len(destinos),
	)

	// La copia local ya debe estar persistida antes de llamar este método
	copiasDurables := int32(1) + confirmaciones

	if err := confirmarDurabilidad(copiasDurables); err != nil {
		return copiasDurables, fmt.Errorf(
			"%w; errores remotos: %v",
			err,
			errores,
		)
	}

	return copiasDurables, nil
}

// envía una versión a otra réplica
func (r *Replicador) replicarAReplica(
	ctx context.Context,
	requestID string,
	actividad *datanodepb.Actividad,
	direccion string,) error {

	ctxRPC, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("[DATANODE - replicacion] error conectando con %s: %w", direccion, err)
	}
	defer conexion.Close()

	cliente := datanodepb.NewDatanodeClient(conexion)

	respuesta, err := cliente.ApplyReplicaVersion(
		ctxRPC,
		&datanodepb.ApplyReplicaVersionRequest{
			RequestId: requestID,
			Actividad: actividad,
		},
	)
	if err != nil {
		return fmt.Errorf("[DATANODE - replicacion] error replicando en %s: %w", direccion, err)
	}

	if !respuesta.Persistida {
		return fmt.Errorf(
			"[DATANODE - replicacion] la réplica %s rechazó la persistencia: %s",
			direccion,
			respuesta.Mensaje,
		)
	}

	return nil
}

// replicación hacia todas las réplicas 
func (r *Replicador) replicarATodas(
	ctx context.Context,
	requestID string,
	actividad *datanodepb.Actividad,
	destinos []*nameserverpb.Servicio,) <-chan resultadoReplica {

	resultados := make(chan resultadoReplica, len(destinos))

	var wg sync.WaitGroup

	for _, destino := range destinos {
		wg.Add(1)

		go func(servicio *nameserverpb.Servicio) {
			defer wg.Done()

			err := r.replicarAReplica(
				ctx,
				requestID,
				actividad,
				servicio.Direccion,
			)

			resultados <- resultadoReplica{
				persistida: err == nil,
				err:        err,
			}
		}(destino)
	}

	go func() {
		wg.Wait()
		close(resultados)
	}()

	return resultados
}

// espera y cuenta resputesas de otras réplicas
func (r *Replicador) esperarConfirmaciones(
	ctx context.Context,
	resultados <-chan resultadoReplica,
	total int,) (int32, []error) {

	var errores []error

	for i := 0; i < total; i++ {
		select {
		case resultado, abierto := <-resultados:
			if !abierto {
				return 0, errores
			}

			if resultado.persistida {
				return 1, errores
			}

			if resultado.err != nil {
				errores = append(errores, resultado.err)
			}

		case <-ctx.Done():
			errores = append(errores, ctx.Err())
			return 0, errores
		}
	}

	return 0, errores
}


// revisa que hayan al menos dos copias persistidas
func confirmarDurabilidad(copiasDurables int32) error {
	if copiasDurables < 2 {
		return fmt.Errorf(
			"[DATANODE - replicacion] durabilidad insuficiente: se requieren al menos 2 copias y solo hay: %d",
			copiasDurables,
		)
	}

	return nil
}
