package main

import (
	"fmt"
	"sort"
	"sync"

	coordinatorpb "lab3-shared/proto/coordinator"
	datanodepb "lab3-shared/proto/datanode"
)

// Resultado de verificar Monotonic Reads para una actividad.
type ResultadoMR struct {
	// true si el Panel nunca había observado esta actividad: no hay
	// mínimo contra el cual comparar, así que no cuenta como validación.
	PrimeraObservacion bool

	// true si el reloj observado satisface el último reloj conocido.
	Cumple bool

	// Último reloj conocido contra el que se comparó (nil en la primera
	// observación).
	RelojMinimo *datanodepb.VectorClock
}

// Memoria del Panel: último reloj observado por actividad.
// Los relojes guardados nunca se modifican en el lugar, solo se reemplazan.
type Historial struct {
	mu      sync.RWMutex
	relojes map[string]*datanodepb.VectorClock
}

func NuevoHistorial() *Historial {
	return &Historial{
		relojes: make(map[string]*datanodepb.VectorClock),
	}
}

// Construye la lista de versiones mínimas para ListActivities:
// el último reloj observado de cada actividad, ordenado por ID.
func (h *Historial) VersionesMinimas() (
	[]*coordinatorpb.ActivityMinimumVersion,
	error,
) {

	h.mu.RLock()
	defer h.mu.RUnlock()

	ids := make([]string, 0, len(h.relojes))
	for id := range h.relojes {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	versiones := make([]*coordinatorpb.ActivityMinimumVersion, 0, len(ids))

	for _, id := range ids {
		copia, err := copiarReloj(h.relojes[id])
		if err != nil {
			return nil, fmt.Errorf(
				"[PANEL - historial] reloj inválido guardado para %s: %w",
				id,
				err,
			)
		}

		versiones = append(versiones, &coordinatorpb.ActivityMinimumVersion{
			ActividadId: id,
			RelojMinimo: copia,
		})
	}

	return versiones, nil
}

// Comprueba Monotonic Reads: el reloj observado debe ser igual o posterior
// al último reloj conocido de la actividad. No modifica el historial.
func (h *Historial) VerificarMR(
	actividadID string,
	relojObservado *datanodepb.VectorClock,
) (ResultadoMR, error) {

	if actividadID == "" {
		return ResultadoMR{}, fmt.Errorf("[PANEL - historial] actividadID vacío")
	}

	if err := validarReloj(relojObservado); err != nil {
		return ResultadoMR{}, err
	}

	h.mu.RLock()
	minimo := h.relojes[actividadID]
	h.mu.RUnlock()

	if minimo == nil {
		return ResultadoMR{
			PrimeraObservacion: true,
			Cumple:             true,
		}, nil
	}

	copiaMinimo, err := copiarReloj(minimo)
	if err != nil {
		return ResultadoMR{}, err
	}

	cumple, err := relojCumpleMinimo(relojObservado, copiaMinimo)
	if err != nil {
		return ResultadoMR{}, err
	}

	return ResultadoMR{
		Cumple:      cumple,
		RelojMinimo: copiaMinimo,
	}, nil
}

// Guarda el reloj observado. Si ya había uno, conserva el máximo de cada
// componente, para que el historial nunca retroceda aunque la lectura
// observada haya sido una violación.
func (h *Historial) Registrar(
	actividadID string,
	reloj *datanodepb.VectorClock,
) error {

	if actividadID == "" {
		return fmt.Errorf("[PANEL - historial] actividadID vacío")
	}

	nuevo, err := copiarReloj(reloj)
	if err != nil {
		return err
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	if actual := h.relojes[actividadID]; actual != nil {
		nuevo = maximoRelojes(actual, nuevo)
	}

	h.relojes[actividadID] = nuevo

	return nil
}

// Cantidad de actividades observadas hasta ahora.
func (h *Historial) Cantidad() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.relojes)
}

// Máximo componente a componente de dos relojes ya validados.
func maximoRelojes(a, b *datanodepb.VectorClock) *datanodepb.VectorClock {
	resultado := nuevoReloj()

	for i := 0; i < cantidadReplicas; i++ {
		if a.Components[i] > b.Components[i] {
			resultado.Components[i] = a.Components[i]
		} else {
			resultado.Components[i] = b.Components[i]
		}
	}

	return resultado
}
