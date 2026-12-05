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

func nuevoReloj() *datanodepb.VectorClock {
	return &datanodepb.VectorClock{
		Components: make([]uint64, cantidadReplicas),
	}
}

func validarReloj(reloj *datanodepb.VectorClock) error {
	if reloj == nil {
		return fmt.Errorf("el reloj no puede ser nil")
	}

	if len(reloj.GetComponents()) != cantidadReplicas {
		return fmt.Errorf(
			"[DATANODE - reloj] el reloj debe tener %d componentes, tiene %d",
			cantidadReplicas,
			len(reloj.GetComponents()),
		)
	}

	return nil
}

//crea una copia del reloj recibido
func copiarReloj(
	reloj *datanodepb.VectorClock,) (*datanodepb.VectorClock, error) {

	if err := validarReloj(reloj); err != nil {
		return nil, err
	}

	componentes := append([]uint64(nil), reloj.GetComponents()...)

	return &datanodepb.VectorClock{
		Components: componentes,
	}, nil
}


//  incrementa el componente correspondiente
func incrementarReloj(
	reloj *datanodepb.VectorClock,
	indiceReplica int,) (*datanodepb.VectorClock, error) {

	if err := validarReloj(reloj); err != nil {
		return nil, err
	}

	if indiceReplica < 0 || indiceReplica >= cantidadReplicas {
		return nil, fmt.Errorf("[DATANODE - reloj] índice de réplica inválido: %d", indiceReplica)
	}

	nuevo, err := copiarReloj(reloj)
	if err != nil {
		return nil, err
	}

	if nuevo.Components[indiceReplica] == ^uint64(0) {
		return nil, fmt.Errorf("[DATANODE - reloj] desbordamiento del reloj")
	}

	nuevo.Components[indiceReplica]++

	return nuevo, nil
}


// revisa la relación entre dos relojes
func compararRelojes(
	a, b *datanodepb.VectorClock,) (ComparacionReloj, error) {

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


//  obtiene el máximo de cada componente del reloj
func fusionarRelojes(
	a, b *datanodepb.VectorClock,) (*datanodepb.VectorClock, error) {

	if err := validarReloj(a); err != nil {
		return nil, err
	}

	if err := validarReloj(b); err != nil {
		return nil, err
	}

	resultado := nuevoReloj()

	for i := 0; i < cantidadReplicas; i++ {
		if a.Components[i] > b.Components[i] {
			resultado.Components[i] = a.Components[i]
		} else {
			resultado.Components[i] = b.Components[i]
		}
	}

	return resultado, nil
}