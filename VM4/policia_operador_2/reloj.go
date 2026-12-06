package main

import (
	"fmt"

	datanodepb "lab3-shared/proto/datanode"
)

const cantidadReplicas = 3

type ComparacionReloj int

const (
	RelojesIguales ComparacionReloj = iota
	RelojADominaB
	RelojBDominaA
	RelojesConcurrentes
)

// reloj inicial con todos sus componentes en cero
func nuevoReloj() *datanodepb.VectorClock {
	return &datanodepb.VectorClock{
		Components: make([]uint64, cantidadReplicas),
	}
}

func validarReloj(reloj *datanodepb.VectorClock) error {
	if reloj == nil {
		return fmt.Errorf("[POLICIA - reloj] el reloj no puede ser nil")
	}

	if len(reloj.GetComponents()) != cantidadReplicas {
		return fmt.Errorf(
			"[POLICIA - reloj] el reloj debe tener %d componentes, tiene %d",
			cantidadReplicas,
			len(reloj.GetComponents()),
		)
	}

	return nil
}

// copia independiente del reloj recibido
func copiarReloj(
	reloj *datanodepb.VectorClock,
) (*datanodepb.VectorClock, error) {

	if err := validarReloj(reloj); err != nil {
		return nil, err
	}

	componentes := append(
		[]uint64(nil),
		reloj.GetComponents()...,
	)

	return &datanodepb.VectorClock{
		Components: componentes,
	}, nil
}

func compararRelojes(
	a, b *datanodepb.VectorClock,
) (ComparacionReloj, error) {

	if err := validarReloj(a); err != nil {
		return RelojesIguales, err
	}

	if err := validarReloj(b); err != nil {
		return RelojesIguales, err
	}

	aMayor := false
	bMayor := false

	for i := 0; i < cantidadReplicas; i++ {
		if a.Components[i] > b.Components[i] {
			aMayor = true
		}

		if b.Components[i] > a.Components[i] {
			bMayor = true
		}
	}

	switch {
	case !aMayor && !bMayor:
		return RelojesIguales, nil

	case aMayor && !bMayor:
		return RelojADominaB, nil

	case !aMayor && bMayor:
		return RelojBDominaA, nil

	default:
		return RelojesConcurrentes, nil
	}
}

// Comprueba si un reloj observado satisface el reloj mínimo requerido
func relojCumpleMinimo(
	observado, minimo *datanodepb.VectorClock,
) (bool, error) {

	if minimo == nil {
		return true, nil
	}

	comparacion, err := compararRelojes(observado, minimo)
	if err != nil {
		return false, err
	}

	return comparacion == RelojesIguales ||
		comparacion == RelojADominaB, nil
}
