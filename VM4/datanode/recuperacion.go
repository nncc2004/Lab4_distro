package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

const (
	estadoRecovering = "RECOVERING"
	estadoReady = "READY"
)

type Recuperacion struct {
	almacenamiento *Almacenamiento
	naming *NamingClient
	gossip *Gossip

	idDatanode string
	nombreDatanode string

	mu sync.RWMutex
	estado string
	ready chan struct{}

	intervaloReintento time.Duration
	intervaloRenovacion time.Duration
	timeoutSincronizacion time.Duration
}

//llena el struct
func NewRecuperacion(
	almacenamiento *Almacenamiento,
	naming *NamingClient,
	gossip *Gossip,
	intervaloReintento time.Duration,
	intervaloRenovacion time.Duration,
	timeoutSincronizacion time.Duration,) (*Recuperacion, error) {
	if almacenamiento == nil {
		return nil, fmt.Errorf("[DATANODE - recuperacion] almacenamiento nil")
	}

	if naming == nil {
		return nil, fmt.Errorf("[DATANODE - recuperacion] cliente Naming nil")
	}

	if gossip == nil {
		return nil, fmt.Errorf("[DATANODE - recuperacion] Gossip nil")
	}

	return &Recuperacion{
		almacenamiento:        almacenamiento,
		naming:                naming,
		gossip:                gossip,
		intervaloReintento:    intervaloReintento,
		intervaloRenovacion:   intervaloRenovacion,
		timeoutSincronizacion: timeoutSincronizacion,
		idDatanode:            naming.idDatanode,
		nombreDatanode:        naming.nombreDatanode,
		estado:                estadoRecovering,
		ready:                 make(chan struct{}),
	}, nil
}

// inicia la recuperación 
func (r *Recuperacion) Iniciar(ctx context.Context) error {

	log.Printf("[DATANODE - recuperacion] Iniciando recuperación del nodo %s",
		r.nombreDatanode)

	// 1. Validar los datos
	if err := r.recuperarVolumen(); err != nil {
		return err
	}

	// 2. Sincronizar con otra réplica
	if err := r.sincronizarInicialmente(ctx); err != nil {
		return err
	}

	// 3. Registrar el nodo en Naming antes de marcar READY
	if err := r.naming.RegistrarDatanode(); err != nil {
		log.Printf("[DATANODE - recuperacion] Error registrando nodo: %v", err)
		return err
	}

	// 4. Cambiar el estado a READY
	if err := r.marcarReady(); err != nil {
		return err
	}

	log.Printf("[DATANODE - recuperacion] Nodo %s en estado READY",
		r.nombreDatanode)

	// 5. Renovación del registro
	go r.renovarRegistro(ctx)

	return nil
}

// Comprueba consistencia de los datos 
func (r *Recuperacion) recuperarVolumen() error {

	log.Printf("[DATANODE - recuperacion] Validando volumen local")

	actividades, err := r.almacenamiento.listarActividades()
	if err != nil {
		return fmt.Errorf(
			"[DATANODE - recuperacion] error leyendo actividades: %w",
			err,
		)
	}

	for _, actividad := range actividades {

		if actividad == nil {
			return fmt.Errorf(
				"[DATANODE - recuperacion] se encontró una actividad nil",
			)
		}

		if actividad.ActividadId == "" {
			return fmt.Errorf(
				"[DATANODE - recuperacion] actividad con identificador vacío",
			)
		}

		if err := validarReloj(actividad.Reloj); err != nil {
			return fmt.Errorf(
				"[DATANODE - recuperacion] reloj inválido en actividad %s: %w",
				actividad.ActividadId,
				err,
			)
		}

		if actividad.MetadataEstado != nil {
			if _, err := parsearFecha(
				actividad.MetadataEstado.FechaActualizacion,
			); err != nil {
				return fmt.Errorf(
					"[DATANODE - recuperacion] metadata de estado inválida en %s: %w",
					actividad.ActividadId,
					err,
				)
			}
		}

		if actividad.MetadataObservacion != nil {
			if _, err := parsearFecha(
				actividad.MetadataObservacion.FechaActualizacion,
			); err != nil {
				return fmt.Errorf(
					"[DATANODE - recuperacion] metadata de observación inválida en %s: %w",
					actividad.ActividadId,
					err,
				)
			}
		}
	}

	// Verificar que los resultados de solicitudes persistidos sean válidos.
	r.almacenamiento.mu.RLock()
	defer r.almacenamiento.mu.RUnlock()

	for requestID, resultado := range r.almacenamiento.solicitudes {

		if requestID == "" {
			return fmt.Errorf(
				"[DATANODE - recuperacion] se encontró una solicitud sin ID",
			)
		}

		if resultado == nil {
			return fmt.Errorf(
				"[DATANODE - recuperacion] resultado nil para solicitud %s",
				requestID,
			)
		}
	}

	log.Printf(
		"[DATANODE - recuperacion] Volumen validado: %d actividades y %d solicitudes",
		len(actividades),
		len(r.almacenamiento.solicitudes),
	)

	return nil
}

// sincronización inicial por anti-entropía.
// Si no hay otra réplica, espera y vuelve a intentarlo luego
// sincronización inicial por anti-entropía.
// Si no hay otra réplica y el volumen está vacío, permite inicializar el primer nodo.
func (r *Recuperacion) sincronizarInicialmente(ctx context.Context) error {

	log.Printf("[DATANODE - recuperacion] Esperando réplica disponible")

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		// Comprobar que exista al menos otra réplica registrada.
		servicios, err := r.naming.DescubrirDatanodes()

		if err == nil {
			// Si no hay servicios registrados, comprobar si es el primer nodo.
			if len(servicios) == 0 {
				actividades, err := r.almacenamiento.listarActividades()
				if err != nil {
					return err
				}

				if len(actividades) == 0 {
					log.Printf(
						"[DATANODE - recuperacion] No hay réplicas registradas y el volumen está vacío. Inicializando primer nodo",
					)
					return nil
				}
			}

			hayReplica := false

			for _, servicio := range servicios {
				if servicio == nil {
					continue
				}

				if servicio.Nombre == r.nombreDatanode {
					continue
				}

				if servicio.Direccion != "" {
					hayReplica = true
					break
				}
			}

			if hayReplica {
				ctxSync, cancel := context.WithTimeout(
					ctx,
					r.timeoutSincronizacion,
				)

				err = r.gossip.sincronizarUnaVez(ctxSync)
				cancel()

				if err == nil {
					log.Printf(
						"[DATANODE - recuperacion] Sincronización inicial completada",
					)
					return nil
				}

				log.Printf(
					"[DATANODE - recuperacion] Sincronización fallida: %v",
					err,
				)
			}
		} else {
			log.Printf(
				"[DATANODE - recuperacion] Error descubriendo réplicas: %v",
				err,
			)
		}

		timer := time.NewTimer(r.intervaloReintento)

		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()

		case <-timer.C:
		}
	}
}
// Cambia el estado a READY
func (r *Recuperacion) marcarReady() error {

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.estado == estadoReady {
		return nil
	}

	r.estado = estadoReady
	close(r.ready)

	return nil
}

// tipo getter para el etado del nodo
func (r *Recuperacion) obtenerEstado() string {

	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.estado
}

// casi un getter también pero de si esta ready
func (r *Recuperacion) estaReady() bool {
	return r.obtenerEstado() == estadoReady
}

// Espera hasta que el nodo esté READY
func (r *Recuperacion) esperarReady(ctx context.Context) error {

	select {
	case <-r.ready:
		return nil

	case <-ctx.Done():
		return ctx.Err()
	}
}

// Renueva el registro en NS mientras el nodo siga ejecutándose
func (r *Recuperacion) renovarRegistro(ctx context.Context) {

	ticker := time.NewTicker(r.intervaloRenovacion)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			if err := r.naming.RenovarDatanode(); err != nil {
				log.Printf(
					"[DATANODE - recuperacion] Error renovando registro: %v",
					err,
				)
			}
		}
	}
}