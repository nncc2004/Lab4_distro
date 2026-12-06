package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"
)

type ConfiguracionOperaciones struct {
	PoliciaID           string
	ActividadesObjetivo []string
	Intervalo           time.Duration
	RutaFrases          string
	MaxReintentos       int
	PausaReintento      time.Duration
}

type Operaciones struct {
	config      ConfiguracionOperaciones
	coordinador *ClienteCoordinador
	sesion      *Sesion
	metricas    *Metricas

	frases          []string
	ultimaFrase     string
	contador        uint64
	indiceActividad int
	random          *rand.Rand
}

func NuevaOperaciones(
	config ConfiguracionOperaciones,
	coordinador *ClienteCoordinador,
	sesion *Sesion,
	metricas *Metricas,
) (*Operaciones, error) {

	if strings.TrimSpace(config.PoliciaID) == "" {
		return nil, fmt.Errorf("PoliciaID no puede estar vacío")
	}

	if len(config.ActividadesObjetivo) == 0 {
		return nil, fmt.Errorf("debe configurarse al menos una actividad objetivo")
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

	if sesion == nil {
		return nil, fmt.Errorf("la sesión no puede ser nil")
	}

	if metricas == nil {
		return nil, fmt.Errorf("las métricas no pueden ser nil")
	}

	// Validar y limpiar la lista sin alterar su orden.
	actividades := make([]string, 0, len(config.ActividadesObjetivo))
	for _, id := range config.ActividadesObjetivo {
		id = strings.TrimSpace(id)
		if id == "" {
			return nil, fmt.Errorf("la lista contiene un ID de actividad vacío")
		}
		actividades = append(actividades, id)
	}
	config.ActividadesObjetivo = actividades

	frases, err := CargarFrases(config.RutaFrases)
	if err != nil {
		return nil, err
	}

	return &Operaciones{
		config:      config,
		coordinador: coordinador,
		sesion:      sesion,
		metricas:    metricas,
		frases:      frases,
		random:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

// procesa las actividades
func (o *Operaciones) EjecutarContinuamente(ctx context.Context) {
	ticker := time.NewTicker(o.config.Intervalo)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		actividadID := o.actividadActual()

		if err := o.EjecutarCiclo(ctx, actividadID); err != nil && ctx.Err() == nil {
			log.Printf(
				"[%s] Error procesando actividad %s: %v",
				o.config.PoliciaID,
				actividadID,
				err,
			)
		}

		o.avanzarActividad()

		// Al completar una vuelta por la lista, resume los contadores.
		if o.indiceActividad == 0 {
			log.Printf(
				"[%s] Resumen: %s",
				o.config.PoliciaID,
				o.metricas.ResumenContadores(),
			)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// realiza una lectura, actualización y lectura de verificación.
// Cada paso genera una validación (OK, VIOLADO, ERROR o TIMEOUT).
func (o *Operaciones) EjecutarCiclo(
	ctx context.Context,
	actividadID string,
) error {

	// Lectura inicial.
	respuestaLectura, err := o.leerConReintentos(ctx, actividadID)
	if err != nil {
		o.contarFallo(ctx, actividadID, err)
		log.Printf(
			"[%s] ERROR de lectura RYW en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("lectura inicial: %w", err)
	}

	if !respuestaLectura.GetGarantiaCumplida() {
		o.metricas.RegistrarValidacion(actividadID, ResultadoViolado)
		log.Printf(
			"[%s] RYW VIOLADO: el Coordinador no garantizó la lectura de %s",
			o.config.PoliciaID,
			actividadID,
		)
		return fmt.Errorf(
			"el Coordinador no garantizó la lectura RYW: %s",
			respuestaLectura.GetMensaje(),
		)
	}

	// Una actividad que aún no llegó no es error ni timeout: no se cuenta.
	if !respuestaLectura.GetEncontrada() {
		log.Printf(
			"[%s] Actividad %s no encontrada; se continuará con la siguiente",
			o.config.PoliciaID,
			actividadID,
		)
		return nil
	}

	actividad := respuestaLectura.GetActividad()
	if actividad == nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("el Coordinador indicó que la actividad existe, pero no entregó sus datos")
	}

	relojObservado := respuestaLectura.GetRelojObservado()
	if relojObservado == nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("la lectura no contiene reloj observado")
	}

	cumpleRYW, err := o.sesion.VerificarRYW(
		actividadID,
		relojObservado,
	)
	if err != nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("no se pudo verificar RYW: %w", err)
	}

	if !cumpleRYW {
		o.metricas.RegistrarValidacion(actividadID, ResultadoViolado)
		log.Printf(
			"[%s] RYW VIOLADO al leer actividad %s",
			o.config.PoliciaID,
			actividadID,
		)
		return fmt.Errorf("la lectura no cumple RYW")
	}

	if err := o.sesion.RegistrarLectura(
		actividadID,
		relojObservado,
	); err != nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("no se pudo registrar el reloj de lectura: %w", err)
	}

	o.metricas.RegistrarValidacion(actividadID, ResultadoOK)
	log.Printf(
		"[%s] RYW OK al leer actividad %s",
		o.config.PoliciaID,
		actividadID,
	)

	estadoActual := actividad.GetEstadoInvestigacion()

	if estadoActual == "Cerrada" {
		log.Printf(
			"DEBUG [%s] No debería poder llegar a una actividad que se encuentre cerrada.",
			o.config.PoliciaID,
		)
		return nil
	}

	nuevoEstado := ObtenerSiguienteEstado(estadoActual)

	frase := o.seleccionarFrase()
	o.contador++

	nuevaObservacion := fmt.Sprintf(
		"%s #%d: %s",
		o.config.PoliciaID,
		o.contador,
		frase,
	)

	requestID := GenerarRequestID(o.config.PoliciaID)

	// Registro de la modificación: se guarda una sola vez, al salir del
	// ciclo, con lo que se haya completado hasta ese punto.
	registro := &RegistroModificacion{
		Hora:           time.Now(),
		RequestID:      requestID,
		ActividadID:    actividadID,
		EstadoAnterior: estadoActual,
		EstadoNuevo:    nuevoEstado,
		Observacion:    nuevaObservacion,
		Operacion:      EstadoNoConfirmada,
		VeredictoRYW:   VeredictoNoVerificado,
	}
	defer func() {
		o.metricas.RegistrarModificacion(*registro)
	}()

	respuestaUpdate, err := o.actualizarConReintentos(
		ctx,
		requestID,
		actividadID,
		&nuevoEstado,
		&nuevaObservacion,
	)
	if err != nil {
		resultado := o.contarFallo(ctx, actividadID, err)

		// Tras un timeout o una cancelación no se sabe si el Coordinador
		// llegó a aplicar la escritura.
		if resultado == OperacionTimeout || resultado == OperacionCancelada {
			registro.Operacion = EstadoIncierta
		}

		log.Printf(
			"[%s] ERROR de actualización en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("actualización: %w", err)
	}

	if !respuestaUpdate.GetExito() {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf(
			"el Coordinador rechazó la actualización: %s",
			respuestaUpdate.GetMensaje(),
		)
	}

	registro.Operacion = EstadoConfirmada

	relojConfirmado := respuestaUpdate.GetRelojConfirmado()
	if relojConfirmado != nil {
		registro.RelojConfirmado = append(
			[]uint64(nil),
			relojConfirmado.GetComponents()...,
		)
	}

	if !respuestaUpdate.GetRywCumplido() {
		o.metricas.RegistrarValidacion(actividadID, ResultadoViolado)
		log.Printf(
			"[%s] RYW VIOLADO: el Coordinador no confirmó la garantía de escritura para %s",
			o.config.PoliciaID,
			actividadID,
		)
		return fmt.Errorf(
			"el Coordinador no confirmó la garantía RYW de la escritura: %s",
			respuestaUpdate.GetMensaje(),
		)
	}

	if relojConfirmado == nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("la escritura fue confirmada, pero no contiene reloj confirmado")
	}

	if err := o.sesion.RegistrarEscritura(
		actividadID,
		relojConfirmado,
	); err != nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("no se pudo registrar el reloj confirmado: %w", err)
	}

	o.metricas.RegistrarValidacion(actividadID, ResultadoOK)
	log.Printf(
		"[%s] Validación RYW OK: escritura de actividad %s",
		o.config.PoliciaID,
		actividadID,
	)

	log.Printf(
		"[%s] Actividad %s modificada, pasa de %s a %s. Observacion ahora es: %q.",
		o.config.PoliciaID,
		actividadID,
		estadoActual,
		nuevoEstado,
		nuevaObservacion,
	)

	// Lectura de verificación posterior a la escritura.
	respuestaVerificacion, err := o.leerConReintentos(ctx, actividadID)
	if err != nil {
		o.contarFallo(ctx, actividadID, err)
		log.Printf(
			"[%s] ERROR de lectura RYW de verificación en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("lectura de verificación: %w", err)
	}

	if !respuestaVerificacion.GetGarantiaCumplida() {
		o.metricas.RegistrarValidacion(actividadID, ResultadoViolado)
		registro.VeredictoRYW = VeredictoViolado
		log.Printf(
			"[%s] RYW VIOLADO: el Coordinador no garantizó la lectura de verificación de %s",
			o.config.PoliciaID,
			actividadID,
		)
		return fmt.Errorf(
			"el Coordinador no garantizó RYW en la lectura de verificación: %s",
			respuestaVerificacion.GetMensaje(),
		)
	}

	if !respuestaVerificacion.GetEncontrada() {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("la actividad dejó de estar disponible durante la verificación")
	}

	relojVerificado := respuestaVerificacion.GetRelojObservado()
	if relojVerificado == nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("la lectura de verificación no contiene reloj observado")
	}

	cumpleRYW, err = o.sesion.VerificarRYW(
		actividadID,
		relojVerificado,
	)
	if err != nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("error verificando RYW después de escribir: %w", err)
	}

	if !cumpleRYW {
		o.metricas.RegistrarValidacion(actividadID, ResultadoViolado)
		registro.VeredictoRYW = VeredictoViolado
		log.Printf(
			"[%s] RYW VIOLADO después de modificar actividad %s",
			o.config.PoliciaID,
			actividadID,
		)
		return fmt.Errorf("la lectura posterior no cumple RYW")
	}

	if err := o.sesion.RegistrarLectura(
		actividadID,
		relojVerificado,
	); err != nil {
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
		return fmt.Errorf("no se pudo registrar el reloj verificado: %w", err)
	}

	registro.VeredictoRYW = VeredictoOK
	o.metricas.RegistrarValidacion(actividadID, ResultadoOK)
	log.Printf(
		"[%s] RYW OK después de modificar actividad %s",
		o.config.PoliciaID,
		actividadID,
	)

	return nil
}

// Clasifica un fallo de una operación y lo cuenta como ERROR o TIMEOUT.
// Una cancelación por apagado del contenedor no se cuenta.
func (o *Operaciones) contarFallo(
	ctx context.Context,
	actividadID string,
	err error,
) ResultadoOperacion {

	resultado := o.coordinador.ClasificarError(err)

	if ctx.Err() != nil {
		resultado = OperacionCancelada
	}

	switch resultado {
	case OperacionTimeout:
		o.metricas.RegistrarValidacion(actividadID, ResultadoTimeout)

	case OperacionCancelada:
		// No se cuenta: no es un fallo del sistema.

	default:
		o.metricas.RegistrarValidacion(actividadID, ResultadoError)
	}

	return resultado
}

// espera la pausa entre reintentos; devuelve error si se cancela el contexto
func (o *Operaciones) esperarReintento(ctx context.Context) error {
	if o.config.PausaReintento <= 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(o.config.PausaReintento)

	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()

	case <-timer.C:
		return nil
	}
}

// ejecuta una lectura
func (o *Operaciones) leerConReintentos(
	ctx context.Context,
	actividadID string,
) (*coordinatorpb.ReadActivityResponse, error) {

	var ultimoError error

	for intento := 0; intento <= o.config.MaxReintentos; intento++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		relojMinimo, err := o.sesion.ObtenerRelojMinimo(actividadID)
		if err != nil {
			return nil, fmt.Errorf("obteniendo reloj mínimo: %w", err)
		}

		respuesta, err := o.coordinador.Leer(
			actividadID,
			relojMinimo,
		)
		if err == nil {
			return respuesta, nil
		}

		ultimoError = err

		if intento == o.config.MaxReintentos {
			break
		}

		if err := o.esperarReintento(ctx); err != nil {
			return nil, err
		}

		// El error original va con %w para que ClasificarError lo reconozca.
		if err := o.coordinador.Reconectar(); err != nil {
			ultimoError = fmt.Errorf(
				"error de lectura: %w; error reconectando: %v",
				ultimoError,
				err,
			)
		}
	}

	return nil, fmt.Errorf(
		"lectura fallida después de %d intentos: %w",
		o.config.MaxReintentos+1,
		ultimoError,
	)
}

// reutiliza siempre el mismo ID.
func (o *Operaciones) actualizarConReintentos(
	ctx context.Context,
	requestID string,
	actividadID string,
	estado *string,
	observacion *string,
) (*coordinatorpb.UpdateActivityResponse, error) {

	var ultimoError error

	for intento := 0; intento <= o.config.MaxReintentos; intento++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		respuesta, err := o.coordinador.Actualizar(
			requestID,
			actividadID,
			estado,
			observacion,
		)
		if err == nil {
			return respuesta, nil
		}

		ultimoError = err

		if intento == o.config.MaxReintentos {
			break
		}

		if err := o.esperarReintento(ctx); err != nil {
			return nil, err
		}

		// El error original va con %w para que ClasificarError lo reconozca.
		if err := o.coordinador.Reconectar(); err != nil {
			ultimoError = fmt.Errorf(
				"error de actualización: %w; error reconectando: %v",
				ultimoError,
				err,
			)
		}
	}

	return nil, fmt.Errorf(
		"actualización fallida después de %d intentos: %w",
		o.config.MaxReintentos+1,
		ultimoError,
	)
}

// devuelve la actividad correspondiente al índice actual
func (o *Operaciones) actividadActual() string {
	return o.config.ActividadesObjetivo[o.indiceActividad]
}

func (o *Operaciones) avanzarActividad() {
	o.indiceActividad++

	if o.indiceActividad >= len(o.config.ActividadesObjetivo) {
		o.indiceActividad = 0
	}
}

func ObtenerSiguienteEstado(estadoActual string) string {
	switch estadoActual {
	case "":
		return "Registrada"

	case "Registrada":
		return "En Analisis"

	case "En Analisis":
		return "En Seguimiento"

	case "En Seguimiento":
		return "Cerrada"

	case "Cerrada":
		return "Cerrada"

	default:
		return estadoActual
	}
}

func CargarFrases(ruta string) ([]string, error) {
	if strings.TrimSpace(ruta) == "" {
		return nil, fmt.Errorf("la ruta del archivo de frases está vacía")
	}

	archivo, err := os.Open(ruta)
	if err != nil {
		return nil, fmt.Errorf("abriendo archivo de frases: %w", err)
	}
	defer archivo.Close()

	var frases []string
	scanner := bufio.NewScanner(archivo)

	for scanner.Scan() {
		frase := strings.TrimSpace(scanner.Text())
		if frase != "" {
			frases = append(frases, frase)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("leyendo archivo de frases: %w", err)
	}

	if len(frases) == 0 {
		return nil, fmt.Errorf("el archivo de frases no contiene frases válidas")
	}

	return frases, nil
}

func (o *Operaciones) seleccionarFrase() string {
	if len(o.frases) == 1 {
		o.ultimaFrase = o.frases[0]
		return o.ultimaFrase
	}

	var frase string

	for {
		frase = o.frases[o.random.Intn(len(o.frases))]
		if frase != o.ultimaFrase {
			break
		}
	}

	o.ultimaFrase = frase
	return frase
}

var (
	requestIDMu       sync.Mutex
	contadorRequestID uint64
)

func GenerarRequestID(policiaID string) string {
	requestIDMu.Lock()
	defer requestIDMu.Unlock()

	contadorRequestID++

	return fmt.Sprintf(
		"%s-%d-%d",
		policiaID,
		time.Now().UnixNano(),
		contadorRequestID,
	)
}
