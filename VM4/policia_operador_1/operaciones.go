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
	datanodepb "lab3-shared/proto/datanode"
)

type ConfiguracionOperaciones struct {
	PoliciaID           string
	ActividadesObjetivo []string
	Intervalo           time.Duration
	RutaFrases          string
	PermitirCerrar      bool
	MaxReintentos       int
}

type Operaciones struct {
	config      ConfiguracionOperaciones
	coordinador *ClienteCoordinador
	sesion      *Sesion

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

	if coordinador == nil {
		return nil, fmt.Errorf("el cliente del Coordinador no puede ser nil")
	}

	if sesion == nil {
		return nil, fmt.Errorf("la sesión no puede ser nil")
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

		err := o.EjecutarCiclo(actividadID)
		if err != nil {
			log.Printf(
				"[%s] Error procesando actividad %s: %v",
				o.config.PoliciaID,
				actividadID,
				err,
			)
		} else {
			o.avanzarActividad()
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// realiza una lectura, actualización y lectura de verificación
func (o *Operaciones) EjecutarCiclo(actividadID string) error {

	respuestaLectura, err := o.leerConReintentos(actividadID)
	if err != nil {
		log.Printf(
			"[%s] ERROR de lectura RYW en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("lectura inicial: %w", err)
	}

	if !respuestaLectura.GetGarantiaCumplida() {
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
		return fmt.Errorf("el Coordinador indicó que la actividad existe, pero no entregó sus datos")
	}

	relojObservado := respuestaLectura.GetRelojObservado()
	if relojObservado == nil {
		return fmt.Errorf("la lectura no contiene reloj observado")
	}

	cumpleRYW, err := o.sesion.VerificarRYW(
		actividadID,
		relojObservado,
	)
	if err != nil {
		return fmt.Errorf("no se pudo verificar RYW: %w", err)
	}

	if !cumpleRYW {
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
		return fmt.Errorf("no se pudo registrar el reloj de lectura: %w", err)
	}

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

	respuestaUpdate, err := o.actualizarConReintentos(
		requestID,
		actividadID,
		&nuevoEstado,
		&nuevaObservacion,
	)
	if err != nil {
		log.Printf(
			"[%s] ERROR de actualización en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("actualización: %w", err)
	}

	if !respuestaUpdate.GetExito() {
		return fmt.Errorf(
			"el Coordinador rechazó la actualización: %s",
			respuestaUpdate.GetMensaje(),
		)
	}

	if !respuestaUpdate.GetRywCumplido() {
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

	log.Printf(
		"[%s] Validación RYW OK: escritura de actividad %s",
		o.config.PoliciaID,
		actividadID,
	)

	relojConfirmado := respuestaUpdate.GetRelojConfirmado()
	if relojConfirmado == nil {
		return fmt.Errorf("la escritura fue confirmada, pero no contiene reloj confirmado")
	}

	if err := o.sesion.RegistrarEscritura(
		actividadID,
		relojConfirmado,
	); err != nil {
		return fmt.Errorf("no se pudo registrar el reloj confirmado: %w", err)
	}

	log.Printf(
		"[%s] Actividad %s modificada, pasa de %s a %s. Observacion ahora es: %q.",
		o.config.PoliciaID,
		actividadID,
		estadoActual,
		nuevoEstado,
		nuevaObservacion,
	)

	respuestaVerificacion, err := o.leerConReintentos(actividadID)
	if err != nil {
		log.Printf(
			"[%s] ERROR de lectura RYW de verificación en actividad %s: %v",
			o.config.PoliciaID,
			actividadID,
			err,
		)
		return fmt.Errorf("lectura de verificación: %w", err)
	}

	if !respuestaVerificacion.GetGarantiaCumplida() {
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
		return fmt.Errorf("la actividad dejó de estar disponible durante la verificación")
	}

	relojVerificado := respuestaVerificacion.GetRelojObservado()
	if relojVerificado == nil {
		return fmt.Errorf("la lectura de verificación no contiene reloj observado")
	}

	cumpleRYW, err = o.sesion.VerificarRYW(
		actividadID,
		relojVerificado,
	)
	if err != nil {
		return fmt.Errorf("error verificando RYW después de escribir: %w", err)
	}

	if !cumpleRYW {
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
		return fmt.Errorf("no se pudo registrar el reloj verificado: %w", err)
	}

	log.Printf(
		"[%s] RYW OK después de modificar actividad %s",
		o.config.PoliciaID,
		actividadID,
	)

	return nil
}

// ejecuta una lectura
func (o *Operaciones) leerConReintentos(
	actividadID string,
) (*coordinatorpb.ReadActivityResponse, error) {

	var ultimoError error

	for intento := 0; intento <= o.config.MaxReintentos; intento++ {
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

		if err := o.coordinador.Reconectar(); err != nil {
			ultimoError = fmt.Errorf(
				"error de lectura: %v; error reconectando: %w",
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
	requestID string,
	actividadID string,
	estado *string,
	observacion *string,
) (*coordinatorpb.UpdateActivityResponse, error) {

	var ultimoError error

	for intento := 0; intento <= o.config.MaxReintentos; intento++ {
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

		if err := o.coordinador.Reconectar(); err != nil {
			ultimoError = fmt.Errorf(
				"error de actualización: %v; error reconectando: %w",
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

// Evita que una importación accidental del paquete datanode
// sea necesaria en otros archivos de este módulo. (????? esto lo arregló kari)
var _ *datanodepb.VectorClock
