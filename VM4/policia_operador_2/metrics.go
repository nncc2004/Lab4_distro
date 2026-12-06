package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	ResultadoOK      = "OK"
	ResultadoViolado = "VIOLADO"
	ResultadoError   = "ERROR"
	ResultadoTimeout = "TIMEOUT"
)

const garantiaRYW = "RYW"

const (
	EstadoConfirmada   = "CONFIRMADA"
	EstadoNoConfirmada = "NO_CONFIRMADA"
	EstadoIncierta     = "INCIERTA"
)

const (
	VeredictoOK           = "OK"
	VeredictoViolado      = "VIOLADO"
	VeredictoNoVerificado = "NO_VERIFICADO"
)

// Permite reportar una validación al Coordinador sin que este archivo
// dependa de ClienteCoordinador.
type ReportadorValidaciones interface {
	ReportarValidacion(actividadID, garantia, resultado string) error
}

// Una modificación intentada por el Policía.
type RegistroModificacion struct {
	Hora            time.Time
	RequestID       string
	ActividadID     string
	EstadoAnterior  string
	EstadoNuevo     string
	Observacion     string
	RelojConfirmado []uint64
	Operacion       string // EstadoConfirmada, EstadoNoConfirmada o EstadoIncierta
	VeredictoRYW    string // VeredictoOK, VeredictoViolado o VeredictoNoVerificado
}

// Contadores, historial de modificaciones y reporte del Policía.
type Metricas struct {
	policiaID   string
	rutaReporte string
	reportador  ReportadorValidaciones

	mu         sync.RWMutex
	contadores map[string]uint64
	registros  []RegistroModificacion
	archivo    *os.File
	cerrado    bool
}

// Crea las métricas y abre el archivo de historial en modo agregar.
// El reportador puede ser nil (solo se cuenta localmente).
func NuevasMetricas(
	policiaID string,
	rutaHistorial string,
	rutaReporte string,
	reportador ReportadorValidaciones,
) (*Metricas, error) {

	if strings.TrimSpace(policiaID) == "" {
		return nil, fmt.Errorf("[POLICIA - metricas] policiaID vacío")
	}

	if strings.TrimSpace(rutaHistorial) == "" {
		return nil, fmt.Errorf("[POLICIA - metricas] la ruta del historial está vacía")
	}

	if strings.TrimSpace(rutaReporte) == "" {
		return nil, fmt.Errorf("[POLICIA - metricas] la ruta del reporte está vacía")
	}

	if err := os.MkdirAll(filepath.Dir(rutaHistorial), 0755); err != nil {
		return nil, fmt.Errorf("[POLICIA - metricas] no se pudo crear el directorio del historial: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(rutaReporte), 0755); err != nil {
		return nil, fmt.Errorf("[POLICIA - metricas] no se pudo crear el directorio del reporte: %w", err)
	}

	archivo, err := os.OpenFile(
		rutaHistorial,
		os.O_APPEND|os.O_CREATE|os.O_WRONLY,
		0644,
	)
	if err != nil {
		return nil, fmt.Errorf("[POLICIA - metricas] no se pudo abrir el historial: %w", err)
	}

	return &Metricas{
		policiaID:   policiaID,
		rutaReporte: rutaReporte,
		reportador:  reportador,
		contadores: map[string]uint64{
			ResultadoOK:      0,
			ResultadoViolado: 0,
			ResultadoError:   0,
			ResultadoTimeout: 0,
		},
		archivo: archivo,
	}, nil
}

// Cuenta una validación RYW y la reporta al Coordinador.
// El reporte es de mejor esfuerzo: si falla, solo se registra en el log y
// nunca cuenta como violación.
func (m *Metricas) RegistrarValidacion(actividadID, resultado string) {
	if m == nil {
		return
	}

	switch resultado {
	case ResultadoOK, ResultadoViolado, ResultadoError, ResultadoTimeout:
	default:
		log.Printf(
			"[%s] Resultado de validación desconocido: %q",
			m.policiaID,
			resultado,
		)
		return
	}

	m.mu.Lock()
	m.contadores[resultado]++
	m.mu.Unlock()

	// El reporte se hace fuera del lock para no bloquear otras métricas
	// mientras se espera al Coordinador.
	if m.reportador == nil {
		return
	}

	if err := m.reportador.ReportarValidacion(
		actividadID,
		garantiaRYW,
		resultado,
	); err != nil {
		log.Printf(
			"[%s] No se pudo reportar la validación %s %s al Coordinador: %v",
			m.policiaID,
			garantiaRYW,
			resultado,
			err,
		)
	}
}

// Guarda la modificación en memoria y agrega una línea al historial en disco.
func (m *Metricas) RegistrarModificacion(registro RegistroModificacion) {
	if m == nil {
		return
	}

	if registro.Hora.IsZero() {
		registro.Hora = time.Now()
	}

	if registro.VeredictoRYW == "" {
		registro.VeredictoRYW = VeredictoNoVerificado
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.registros = append(m.registros, registro)

	if m.cerrado || m.archivo == nil {
		return
	}

	if _, err := m.archivo.WriteString(formatearRegistro(registro) + "\n"); err != nil {
		log.Printf(
			"[%s] Error escribiendo en el historial: %v",
			m.policiaID,
			err,
		)
		return
	}

	// Sync para que la línea no se pierda si el contenedor muere de golpe.
	if err := m.archivo.Sync(); err != nil {
		log.Printf(
			"[%s] Error sincronizando el historial: %v",
			m.policiaID,
			err,
		)
	}
}

// Línea de texto con los contadores, para el log periódico.
func (m *Metricas) ResumenContadores() string {
	if m == nil {
		return ""
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	return fmt.Sprintf(
		"RYW OK=%d VIOLADO=%d ERROR=%d TIMEOUT=%d | modificaciones=%d",
		m.contadores[ResultadoOK],
		m.contadores[ResultadoViolado],
		m.contadores[ResultadoError],
		m.contadores[ResultadoTimeout],
		len(m.registros),
	)
}

// Escribe el reporte con el resumen de contadores y la tabla de modificaciones.
func (m *Metricas) GenerarReporte() error {
	if m == nil {
		return fmt.Errorf("[POLICIA - metricas] métricas no inicializadas")
	}

	m.mu.RLock()

	ok := m.contadores[ResultadoOK]
	violado := m.contadores[ResultadoViolado]
	errores := m.contadores[ResultadoError]
	timeouts := m.contadores[ResultadoTimeout]

	registros := make([]RegistroModificacion, len(m.registros))
	copy(registros, m.registros)

	m.mu.RUnlock()

	var confirmadas, noConfirmadas, inciertas int

	for _, registro := range registros {
		switch registro.Operacion {
		case EstadoConfirmada:
			confirmadas++
		case EstadoNoConfirmada:
			noConfirmadas++
		case EstadoIncierta:
			inciertas++
		}
	}

	var b strings.Builder

	fmt.Fprintf(&b, "REPORTE FINAL - %s\n\n", strings.ToUpper(m.policiaID))

	fmt.Fprintf(&b, "Validaciones RYW:\n")
	fmt.Fprintf(&b, "- OK: %d\n", ok)
	fmt.Fprintf(&b, "- VIOLADO: %d\n", violado)
	fmt.Fprintf(&b, "- Errores: %d\n", errores)
	fmt.Fprintf(&b, "- Timeouts: %d\n\n", timeouts)

	fmt.Fprintf(&b, "Modificaciones intentadas: %d\n", len(registros))
	fmt.Fprintf(&b, "- Confirmadas: %d\n", confirmadas)
	fmt.Fprintf(&b, "- No confirmadas: %d\n", noConfirmadas)
	fmt.Fprintf(&b, "- Inciertas (timeout, puede haberse aplicado): %d\n\n", inciertas)

	fmt.Fprintf(&b, "Historial de modificaciones:\n")

	if len(registros) == 0 {
		fmt.Fprintf(&b, "(sin modificaciones)\n")
	}

	for i, registro := range registros {
		fmt.Fprintf(&b, "%d. %s\n", i+1, formatearRegistro(registro))
	}

	fmt.Fprintf(&b, "\nFecha de generacion: %s\n", time.Now().Format(time.RFC3339))

	if err := os.WriteFile(m.rutaReporte, []byte(b.String()), 0644); err != nil {
		return fmt.Errorf(
			"[POLICIA - metricas] no se pudo escribir el reporte en %s: %w",
			m.rutaReporte,
			err,
		)
	}

	log.Printf("[%s] Reporte generado en: %s", m.policiaID, m.rutaReporte)

	return nil
}

// Genera el reporte final y cierra el archivo de historial.
// Se puede llamar más de una vez.
func (m *Metricas) Cerrar() error {
	if m == nil {
		return nil
	}

	m.mu.Lock()
	if m.cerrado {
		m.mu.Unlock()
		return nil
	}
	m.cerrado = true
	m.mu.Unlock()

	errReporte := m.GenerarReporte()

	m.mu.Lock()
	defer m.mu.Unlock()

	var errCierre error

	if m.archivo != nil {
		errCierre = m.archivo.Close()
		m.archivo = nil
	}

	if errReporte != nil {
		return errReporte
	}

	return errCierre
}

// Una línea de texto con todos los datos de una modificación.
func formatearRegistro(r RegistroModificacion) string {
	return fmt.Sprintf(
		"%s | request_id=%s | actividad=%s | estado=%q->%q | observacion=%q | reloj=%s | operacion=%s | ryw=%s",
		r.Hora.Format(time.RFC3339),
		r.RequestID,
		r.ActividadID,
		r.EstadoAnterior,
		r.EstadoNuevo,
		r.Observacion,
		formatearReloj(r.RelojConfirmado),
		r.Operacion,
		r.VeredictoRYW,
	)
}

func formatearReloj(componentes []uint64) string {
	if len(componentes) == 0 {
		return "[]"
	}

	partes := make([]string, len(componentes))
	for i, valor := range componentes {
		partes[i] = fmt.Sprintf("%d", valor)
	}

	return "[" + strings.Join(partes, ",") + "]"
}
