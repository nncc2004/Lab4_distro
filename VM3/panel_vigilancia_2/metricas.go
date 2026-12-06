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

// Resultados posibles de una validación.
const (
	ResultadoOK      = "OK"
	ResultadoViolado = "VIOLADO"
	ResultadoError   = "ERROR"
	ResultadoTimeout = "TIMEOUT"
)

// El Panel solo valida Monotonic Reads.
const garantiaMR = "MR"

// Permite reportar una validación al Coordinador sin que este archivo
// dependa de ClienteCoordinador.
type ReportadorValidaciones interface {
	ReportarValidacion(actividadID, garantia, resultado string) error
}

// Una violación de Monotonic Reads detectada por el Panel.
type RegistroViolacion struct {
	Hora           time.Time
	ActividadID    string
	RelojMinimo    []uint64
	RelojObservado []uint64
}

// Contadores, historial de violaciones y reporte del Panel.
type Metricas struct {
	panelID     string
	rutaReporte string
	reportador  ReportadorValidaciones

	mu                     sync.RWMutex
	contadores             map[string]uint64
	violaciones            []RegistroViolacion
	ciclos                 uint64
	actividadesVerificadas uint64
	actividadesNuevas      uint64
	archivo                *os.File
	cerrado                bool
}

// Crea las métricas y abre el archivo de historial en modo agregar.
// El reportador puede ser nil (solo se cuenta localmente).
func NuevasMetricas(
	panelID string,
	rutaHistorial string,
	rutaReporte string,
	reportador ReportadorValidaciones,
) (*Metricas, error) {

	if strings.TrimSpace(panelID) == "" {
		return nil, fmt.Errorf("[PANEL - metricas] panelID vacío")
	}

	if strings.TrimSpace(rutaHistorial) == "" {
		return nil, fmt.Errorf("[PANEL - metricas] la ruta del historial está vacía")
	}

	if strings.TrimSpace(rutaReporte) == "" {
		return nil, fmt.Errorf("[PANEL - metricas] la ruta del reporte está vacía")
	}

	if err := os.MkdirAll(filepath.Dir(rutaHistorial), 0755); err != nil {
		return nil, fmt.Errorf("[PANEL - metricas] no se pudo crear el directorio del historial: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(rutaReporte), 0755); err != nil {
		return nil, fmt.Errorf("[PANEL - metricas] no se pudo crear el directorio del reporte: %w", err)
	}

	archivo, err := os.OpenFile(
		rutaHistorial,
		os.O_APPEND|os.O_CREATE|os.O_WRONLY,
		0644,
	)
	if err != nil {
		return nil, fmt.Errorf("[PANEL - metricas] no se pudo abrir el historial: %w", err)
	}

	return &Metricas{
		panelID:     panelID,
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

// Cuenta una validación MR (una por ciclo) y la reporta al Coordinador.
// actividadID va vacío cuando el ciclo completo cumplió, y con la primera
// actividad que retrocedió cuando hubo una violación.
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
			m.panelID,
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
		garantiaMR,
		resultado,
	); err != nil {
		log.Printf(
			"[%s] No se pudo reportar la validación %s %s al Coordinador: %v",
			m.panelID,
			garantiaMR,
			resultado,
			err,
		)
	}
}

// Suma un ciclo completado al resumen de seguimiento.
// verificadas: actividades comparadas contra un reloj previo.
// nuevas: actividades observadas por primera vez en este ciclo.
func (m *Metricas) RegistrarCiclo(verificadas, nuevas int) {
	if m == nil {
		return
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.ciclos++

	if verificadas > 0 {
		m.actividadesVerificadas += uint64(verificadas)
	}

	if nuevas > 0 {
		m.actividadesNuevas += uint64(nuevas)
	}
}

// Guarda la violación en memoria y agrega una línea al historial en disco.
func (m *Metricas) RegistrarViolacion(violacion RegistroViolacion) {
	if m == nil {
		return
	}

	if violacion.Hora.IsZero() {
		violacion.Hora = time.Now()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.violaciones = append(m.violaciones, violacion)

	if m.cerrado || m.archivo == nil {
		return
	}

	if _, err := m.archivo.WriteString(formatearViolacion(violacion) + "\n"); err != nil {
		log.Printf(
			"[%s] Error escribiendo en el historial: %v",
			m.panelID,
			err,
		)
		return
	}

	// Sync para que la línea no se pierda si el contenedor muere de golpe.
	if err := m.archivo.Sync(); err != nil {
		log.Printf(
			"[%s] Error sincronizando el historial: %v",
			m.panelID,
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
		"MR OK=%d VIOLADO=%d ERROR=%d TIMEOUT=%d | ciclos=%d verificaciones=%d violaciones=%d",
		m.contadores[ResultadoOK],
		m.contadores[ResultadoViolado],
		m.contadores[ResultadoError],
		m.contadores[ResultadoTimeout],
		m.ciclos,
		m.actividadesVerificadas,
		len(m.violaciones),
	)
}

// Escribe el reporte con el resumen de contadores y el detalle de violaciones.
func (m *Metricas) GenerarReporte() error {
	if m == nil {
		return fmt.Errorf("[PANEL - metricas] métricas no inicializadas")
	}

	m.mu.RLock()

	ok := m.contadores[ResultadoOK]
	violado := m.contadores[ResultadoViolado]
	errores := m.contadores[ResultadoError]
	timeouts := m.contadores[ResultadoTimeout]

	ciclos := m.ciclos
	verificadas := m.actividadesVerificadas
	nuevas := m.actividadesNuevas

	violaciones := make([]RegistroViolacion, len(m.violaciones))
	copy(violaciones, m.violaciones)

	m.mu.RUnlock()

	var b strings.Builder

	fmt.Fprintf(&b, "REPORTE FINAL - %s\n\n", strings.ToUpper(m.panelID))

	fmt.Fprintf(&b, "Validaciones MR (una por ciclo):\n")
	fmt.Fprintf(&b, "- OK: %d\n", ok)
	fmt.Fprintf(&b, "- VIOLADO: %d\n", violado)
	fmt.Fprintf(&b, "- Errores: %d\n", errores)
	fmt.Fprintf(&b, "- Timeouts: %d\n\n", timeouts)

	fmt.Fprintf(&b, "Seguimiento de actividades:\n")
	fmt.Fprintf(&b, "- Ciclos completados: %d\n", ciclos)
	fmt.Fprintf(&b, "- Actividades verificadas contra un reloj previo: %d\n", verificadas)
	fmt.Fprintf(&b, "- Actividades observadas por primera vez: %d\n\n", nuevas)

	fmt.Fprintf(&b, "Violaciones detectadas: %d\n", len(violaciones))

	if len(violaciones) == 0 {
		fmt.Fprintf(&b, "(sin violaciones)\n")
	}

	for i, violacion := range violaciones {
		fmt.Fprintf(&b, "%d. %s\n", i+1, formatearViolacion(violacion))
	}

	fmt.Fprintf(&b, "\nFecha de generacion: %s\n", time.Now().Format(time.RFC3339))

	if err := os.WriteFile(m.rutaReporte, []byte(b.String()), 0644); err != nil {
		return fmt.Errorf(
			"[PANEL - metricas] no se pudo escribir el reporte en %s: %w",
			m.rutaReporte,
			err,
		)
	}

	log.Printf("[%s] Reporte generado en: %s", m.panelID, m.rutaReporte)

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

// Una línea de texto con todos los datos de una violación.
func formatearViolacion(v RegistroViolacion) string {
	return fmt.Sprintf(
		"%s | MR VIOLADO | actividad=%s | reloj_minimo=%s | reloj_observado=%s",
		v.Hora.Format(time.RFC3339),
		v.ActividadID,
		formatearReloj(v.RelojMinimo),
		formatearReloj(v.RelojObservado),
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
