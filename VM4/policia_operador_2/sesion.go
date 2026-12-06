package main

import (
	"fmt"
	"sync"

	datanodepb "lab3-shared/proto/datanode"
)

type Sesion struct {
	mu      sync.RWMutex
	relojes map[string]*datanodepb.VectorClock
}

func NuevaSesion() *Sesion {
	return &Sesion{
		relojes: make(map[string]*datanodepb.VectorClock),
	}
}

// devuelve el último reloj conocido de una actividad.
func (s *Sesion) ObtenerRelojMinimo(
	actividadID string,
) (*datanodepb.VectorClock, error) {

	if actividadID == "" {
		return nil, fmt.Errorf("[POLICIA - sesion] actividadID vacío")
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	reloj := s.relojes[actividadID]

	if reloj == nil {
		return nil, nil
	}

	return copiarReloj(reloj)
}

// guarda el reloj recibido después de una lectura
func (s *Sesion) RegistrarLectura(
	actividadID string,
	reloj *datanodepb.VectorClock,
) error {
	return s.registrarReloj(actividadID, reloj)
}

// guarda el reloj confirmado después de una escritura
func (s *Sesion) RegistrarEscritura(
	actividadID string,
	reloj *datanodepb.VectorClock,
) error {
	return s.registrarReloj(actividadID, reloj)
}

//	actualiza el reloj únicamente si no representa
//
// un retroceso respecto del último reloj
func (s *Sesion) registrarReloj(
	actividadID string,
	reloj *datanodepb.VectorClock,
) error {

	if actividadID == "" {
		return fmt.Errorf("[POLICIA - sesion] actividadID vacío")
	}

	if err := validarReloj(reloj); err != nil {
		return err
	}

	nuevoReloj, err := copiarReloj(reloj)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	actual := s.relojes[actividadID]

	// Primera interacción con esta actividad.
	if actual == nil {
		s.relojes[actividadID] = nuevoReloj
		return nil
	}

	cumple, err := relojCumpleMinimo(nuevoReloj, actual)
	if err != nil {
		return err
	}

	if !cumple {
		return fmt.Errorf(
			"[POLICIA - sesion] el nuevo reloj de la actividad %s retrocede o es concurrente con el anterior",
			actividadID,
		)
	}

	s.relojes[actividadID] = nuevoReloj
	return nil
}

// comprueba si el reloj observado satisface el último reloj para esa actividad
func (s *Sesion) VerificarRYW(
	actividadID string,
	relojObservado *datanodepb.VectorClock,
) (bool, error) {

	if actividadID == "" {
		return false, fmt.Errorf("[POLICIA - sesion] actividadID vacío")
	}

	if err := validarReloj(relojObservado); err != nil {
		return false, err
	}

	minimo, err := s.ObtenerRelojMinimo(actividadID)
	if err != nil {
		return false, err
	}

	return relojCumpleMinimo(relojObservado, minimo)
}
