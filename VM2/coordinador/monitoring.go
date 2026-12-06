package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Monitor struct {
	mu             sync.RWMutex
	lecturas       uint64
	escrituras     uint64
	redirecciones  uint64
	verificaciones uint64

	validaciones map[string]uint64
}

func NewMonitor() *Monitor {
	return &Monitor{
		validaciones: make(map[string]uint64),
	}
}

func (m *Monitor) RegistrarLectura() {
	if m == nil {
		return
	}

	m.mu.Lock()
	m.lecturas++
	m.mu.Unlock()
}

func (m *Monitor) RegistrarEscritura() {
	if m == nil {
		return
	}

	m.mu.Lock()
	m.escrituras++
	m.mu.Unlock()
}

func (m *Monitor) RegistrarRedireccion() {
	if m == nil {
		return
	}

	m.mu.Lock()
	m.redirecciones++
	m.mu.Unlock()
}

func (m *Monitor) RegistrarVerificacion() {
	if m == nil {
		return
	}

	m.mu.Lock()
	m.verificaciones++
	m.mu.Unlock()
}

func (m *Monitor) ObtenerEstadisticas() (uint64, uint64, uint64, uint64) {
	if m == nil {
		return 0, 0, 0, 0
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.lecturas, m.escrituras, m.redirecciones, m.verificaciones
}

func (m *Monitor) GenerarReporte() error {
	if m == nil {
		return fmt.Errorf("no se puede generar el reporte: monitor no inicializado")
	}

	lecturas, escrituras, redirecciones, verificaciones := m.ObtenerEstadisticas()

	reporte := fmt.Sprintf(
		"REPORTE FINAL - COORDINADOR\n\n"+
			"Estadisticas de operacion:\n"+
			"- Lecturas exitosas: %d\n"+
			"- Escrituras confirmadas: %d\n"+
			"- Redirecciones: %d\n"+
			"- Verificaciones RYW/MR: %d\n\n"+
			"Fecha de generacion: %s\n",
		lecturas,
		escrituras,
		redirecciones,
		verificaciones,
		time.Now().Format(time.RFC3339),
	)

	ruta := os.Getenv("REPORTE_PATH")
	if ruta == "" {
		ruta = "/data/Reporte.txt"
	}

	if err := os.WriteFile(ruta, []byte(reporte), 0644); err != nil {
		return fmt.Errorf("no se pudo escribir el reporte en %s: %w", ruta, err)
	}

	abs, err := filepath.Abs(ruta)
	if err != nil {
		abs = ruta
	}

	log.Printf("[COORDINADOR] Reporte generado en: %s", abs)
	return nil
}

// Cuenta una validación reportada por un cliente.
// garantia: "RYW" o "MR". resultado: "OK", "VIOLADO", "ERROR" o "TIMEOUT".
func (m *Monitor) RegistrarValidacion(garantia, resultado string) {
	if m == nil {
		return
	}

	m.mu.Lock()
	m.validaciones[garantia+"|"+resultado]++
	m.mu.Unlock()
}

// Total de validaciones reportadas por los clientes (todas las garantías
// y todos los resultados).
func (m *Monitor) ObtenerValidaciones() uint64 {
	if m == nil {
		return 0
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	var total uint64
	for _, cantidad := range m.validaciones {
		total += cantidad
	}

	return total
}
