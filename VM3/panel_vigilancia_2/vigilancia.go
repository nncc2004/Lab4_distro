package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"
)

type ConfiguracionVigilancia struct {
	PanelID        string
	Intervalo      time.Duration
	MaxReintentos  int
	PausaReintento time.Duration
}

type Vigilancia struct {
	config      ConfiguracionVigilancia
	coordinador *ClienteCoordinador
	historial   *Historial
	metricas    *Metricas
}

func NuevaVigilancia(
	config ConfiguracionVigilancia,
	coordinador *ClienteCoordinador,
	historial *Historial,
	metricas *Metricas,
) (*Vigilancia, error) {

	if strings.TrimSpace(config.PanelID) == "" {
		return nil, fmt.Errorf("PanelID no puede estar vacío")
	}

	if config.Intervalo <= 0 {
		return nil, fmt.Errorf("el intervalo debe ser mayor que cero")
	}

	if config.MaxReintentos < 0 {
		return nil, fmt.Errorf("MaxReintentos no puede ser negativo")
	}

	if config.PausaReintento < 0 {
		return nil, fmt.Errorf("PausaReintento no puede ser negativa")
	}

	if coordinador == nil {
		return nil, fmt.Errorf("el cliente del Coordinador no puede ser nil")
	}

	if historial == nil {
		return nil, fmt.Errorf("el historial no puede ser nil")
	}

	if metricas == nil {
		return nil, fmt.Errorf("las métricas no pueden ser nil")
	}

	return &Vigilancia{
		config:      config,
		coordinador: coordinador,
		historial:   historial,
		metricas:    metricas,
	}, nil
}

// consulta periódicamente las actividades hasta que se cancele el contexto
func (v *Vigilancia) EjecutarContinuamente(ctx context.Context) {
	ticker := time.NewTicker(v.config.Intervalo)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if err := v.EjecutarCiclo(ctx); err != nil && ctx.Err() == nil {
			log.Printf(
				"[%s] Error en el ciclo de vigilancia: %v",
				v.config.PanelID,
				err,
			)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Un ciclo: lista las actividades enviando como mínimo el último reloj
// observado de cada una, verifica Monotonic Reads sobre lo recibido y
// cuenta UNA validación para todo el ciclo.
func (v *Vigilancia) EjecutarCiclo(ctx context.Context) error {

	versionesMinimas, err := v.historial.VersionesMinimas()
	if err != nil {
		v.metricas.RegistrarValidacion("", ResultadoError)
		return fmt.Errorf("no se pudieron armar las versiones mínimas: %w", err)
	}

	respuesta, err := v.listarConReintentos(ctx, versionesMinimas)
	if err != nil {
		v.contarFallo(ctx, err)
		return fmt.Errorf("listado de actividades: %w", err)
	}

	if !respuesta.GetGarantiasCumplidas() {
		v.metricas.RegistrarValidacion("", ResultadoViolado)
		log.Printf(
			"[%s] MR VIOLADO: el Coordinador no garantizó el listado",
			v.config.PanelID,
		)
		return fmt.Errorf(
			"el Coordinador no garantizó MR en el listado: %s",
			respuesta.GetMensaje(),
		)
	}

	var (
		verificadas    int
		nuevas         int
		violaciones    int
		anomalias      int
		primeraViolada string
		actividades    = respuesta.GetActividades()
	)

	for _, actividad := range actividades {
		if actividad == nil {
			anomalias++
			continue
		}

		actividadID := actividad.GetActividadId()
		relojObservado := actividad.GetReloj()

		if actividadID == "" || relojObservado == nil {
			anomalias++
			log.Printf(
				"[%s] Actividad con datos incompletos en el listado (id=%q)",
				v.config.PanelID,
				actividadID,
			)
			continue
		}

		resultado, err := v.historial.VerificarMR(actividadID, relojObservado)
		if err != nil {
			anomalias++
			log.Printf(
				"[%s] No se pudo verificar MR de %s: %v",
				v.config.PanelID,
				actividadID,
				err,
			)
			continue
		}

		switch {
		case resultado.PrimeraObservacion:
			nuevas++

		case resultado.Cumple:
			verificadas++

		default:
			verificadas++
			violaciones++

			if primeraViolada == "" {
				primeraViolada = actividadID
			}

			v.metricas.RegistrarViolacion(RegistroViolacion{
				Hora:           time.Now(),
				ActividadID:    actividadID,
				RelojMinimo:    append([]uint64(nil), resultado.RelojMinimo.GetComponents()...),
				RelojObservado: append([]uint64(nil), relojObservado.GetComponents()...),
			})

			log.Printf(
				"[%s] MR VIOLADO en actividad %s: observado %v, mínimo %v",
				v.config.PanelID,
				actividadID,
				relojObservado.GetComponents(),
				resultado.RelojMinimo.GetComponents(),
			)
		}

		// Registra siempre: el historial conserva el máximo, así que
		// nunca retrocede aunque esta lectura haya sido una violación.
		if err := v.historial.Registrar(actividadID, relojObservado); err != nil {
			anomalias++
			log.Printf(
				"[%s] No se pudo registrar el reloj de %s: %v",
				v.config.PanelID,
				actividadID,
				err,
			)
		}
	}

	// Una sola validación por ciclo.
	switch {
	case violaciones > 0:
		v.metricas.RegistrarValidacion(primeraViolada, ResultadoViolado)

	case anomalias > 0:
		v.metricas.RegistrarValidacion("", ResultadoError)

	case verificadas > 0:
		v.metricas.RegistrarValidacion("", ResultadoOK)
	}

	v.metricas.RegistrarCiclo(verificadas, nuevas)

	log.Printf(
		"[%s] Ciclo completado: %d actividades (%d verificadas, %d nuevas, %d violaciones) | %s",
		v.config.PanelID,
		len(actividades),
		verificadas,
		nuevas,
		violaciones,
		v.metricas.ResumenContadores(),
	)

	return nil
}

// Clasifica un fallo del listado y lo cuenta como ERROR o TIMEOUT.
// Una cancelación por apagado del contenedor no se cuenta.
func (v *Vigilancia) contarFallo(
	ctx context.Context,
	err error,
) ResultadoOperacion {

	resultado := v.coordinador.ClasificarError(err)

	if ctx.Err() != nil {
		resultado = OperacionCancelada
	}

	switch resultado {
	case OperacionTimeout:
		v.metricas.RegistrarValidacion("", ResultadoTimeout)

	case OperacionCancelada:
		// No se cuenta: no es un fallo del sistema.

	default:
		v.metricas.RegistrarValidacion("", ResultadoError)
	}

	return resultado
}

// espera la pausa entre reintentos; devuelve error si se cancela el contexto
func (v *Vigilancia) esperarReintento(ctx context.Context) error {
	if v.config.PausaReintento <= 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(v.config.PausaReintento)

	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()

	case <-timer.C:
		return nil
	}
}

// ejecuta el listado, con pausa y reconexión entre intentos
func (v *Vigilancia) listarConReintentos(
	ctx context.Context,
	versionesMinimas []*coordinatorpb.ActivityMinimumVersion,
) (*coordinatorpb.ListActivitiesResponse, error) {

	var ultimoError error

	for intento := 0; intento <= v.config.MaxReintentos; intento++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		respuesta, err := v.coordinador.Listar(versionesMinimas)
		if err == nil {
			return respuesta, nil
		}

		ultimoError = err

		if intento == v.config.MaxReintentos {
			break
		}

		if err := v.esperarReintento(ctx); err != nil {
			return nil, err
		}

		// El error original va con %w para que ClasificarError lo reconozca.
		if err := v.coordinador.Reconectar(); err != nil {
			ultimoError = fmt.Errorf(
				"error de listado: %w; error reconectando: %v",
				ultimoError,
				err,
			)
		}
	}

	return nil, fmt.Errorf(
		"listado fallido después de %d intentos: %w",
		v.config.MaxReintentos+1,
		ultimoError,
	)
}
