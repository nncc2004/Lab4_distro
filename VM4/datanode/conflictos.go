package main

import (
	"bytes"
	"fmt"
	"time"

	datanodepb "lab3-shared/proto/datanode"

	"google.golang.org/protobuf/proto"
)

const formatoFecha = "2006-01-02T15:04:05"

// compara relojes de dos versiones y ve si hay direfencias
func detectarConflicto(
	a, b *datanodepb.Actividad) (ComparacionReloj, error) {

	if a == nil || b == nil {
		return RelojesIguales, fmt.Errorf("actividad nula")
	}

	if a.GetActividadId() != b.GetActividadId() {
		return RelojesIguales, fmt.Errorf(
			"[DATANODE - conflictos] no se pueden comparar actividades diferentes",
		)
	}

	return compararRelojes(a.GetReloj(), b.GetReloj())
}

// retorna la prioridad del estado de investigación
func prioridadEstado(estado string) (int, error) {
	switch estado {
	case "":
		return 0, nil
	case "Registrada":
		return 1, nil
	case "En Analisis":
		return 2, nil
	case "En Seguimiento":
		return 3, nil
	case "Cerrada":
		return 4, nil
	default:
		return 0, fmt.Errorf(
			"[DATANODE - conflicto] estado inválido: %s",
			estado,
		)
	}
}

// compara metadatos con fecha y replica_id
func compararMetadata(
	a, b *datanodepb.FieldMetadata) (int, error) {

	if a == nil && b == nil {
		return 0, nil
	}
	if a == nil {
		return -1, nil
	}
	if b == nil {
		return 1, nil
	}

	fechaA, err := parsearFecha(a.GetFechaActualizacion())
	if err != nil {
		return 0, fmt.Errorf("[DATANODE - conflictos] fecha de metadata A inválida: %w", err)
	}

	fechaB, err := parsearFecha(b.GetFechaActualizacion())
	if err != nil {
		return 0, fmt.Errorf("[DATANODE - conflictos] fecha de metadata B inválida: %w", err)
	}

	if fechaA.After(fechaB) {
		return 1, nil
	}
	if fechaB.After(fechaA) {
		return -1, nil
	}

	if a.GetReplicaId() > b.GetReplicaId() {
		return 1, nil
	}
	if a.GetReplicaId() < b.GetReplicaId() {
		return -1, nil
	}

	return 0, nil
}

func parsearFecha(valor string) (time.Time, error) {
	if valor == "" {
		return time.Time{}, fmt.Errorf("fecha vacía")
	}

	return time.ParseInLocation(formatoFecha, valor, time.UTC)
}

// siempre gana el de mayor avance.
func resolverEstado(
	a, b *datanodepb.Actividad) (string, *datanodepb.FieldMetadata, error) {

	if a.GetEstadoInvestigacion() == "Cerrada" && b.GetEstadoInvestigacion() == "Cerrada" {
		comparacion, err := compararMetadata(a.GetMetadataEstado(), b.GetMetadataEstado())
		if err != nil || comparacion >= 0 {
			return "Cerrada", clonarMetadata(a.GetMetadataEstado()), nil
		}
		return "Cerrada", clonarMetadata(b.GetMetadataEstado()), nil
	}
	if a.GetEstadoInvestigacion() == "Cerrada" {
		return "Cerrada", clonarMetadata(a.GetMetadataEstado()), nil
	}
	if b.GetEstadoInvestigacion() == "Cerrada" {
		return "Cerrada", clonarMetadata(b.GetMetadataEstado()), nil
	}

	prioridadA, err := prioridadEstado(a.GetEstadoInvestigacion())
	if err != nil {
		return "", nil, err
	}

	prioridadB, err := prioridadEstado(b.GetEstadoInvestigacion())
	if err != nil {
		return "", nil, err
	}

	if prioridadA > prioridadB {
		return a.GetEstadoInvestigacion(),
			clonarMetadata(a.GetMetadataEstado()), nil
	}

	if prioridadB > prioridadA {
		return b.GetEstadoInvestigacion(),
			clonarMetadata(b.GetMetadataEstado()), nil
	}

	comparacion, err := compararMetadata(
		a.GetMetadataEstado(),
		b.GetMetadataEstado(),
	)
	if err != nil {
		return "", nil, err
	}

	if comparacion > 0 {
		return a.GetEstadoInvestigacion(),
			clonarMetadata(a.GetMetadataEstado()), nil
	}

	if comparacion < 0 {
		return b.GetEstadoInvestigacion(),
			clonarMetadata(b.GetMetadataEstado()), nil
	}

	// Desempate final si el estado y los metadatos coinciden.
	if a.GetEstadoInvestigacion() >= b.GetEstadoInvestigacion() {
		return a.GetEstadoInvestigacion(),
			clonarMetadata(a.GetMetadataEstado()), nil
	}

	return b.GetEstadoInvestigacion(),
		clonarMetadata(b.GetMetadataEstado()), nil
}

// Resuelve la observación por fecha y replica_id.
func resolverObservacion(
	a, b *datanodepb.Actividad) (string, *datanodepb.FieldMetadata, error) {

	comparacion, err := compararMetadata(
		a.GetMetadataObservacion(),
		b.GetMetadataObservacion(),
	)
	if err != nil {
		return "", nil, err
	}

	if comparacion > 0 {
		return a.GetObservacionPolicial(),
			clonarMetadata(a.GetMetadataObservacion()), nil
	}

	if comparacion < 0 {
		return b.GetObservacionPolicial(),
			clonarMetadata(b.GetMetadataObservacion()), nil
	}

	if a.GetObservacionPolicial() >= b.GetObservacionPolicial() {
		return a.GetObservacionPolicial(),
			clonarMetadata(a.GetMetadataObservacion()), nil
	}

	return b.GetObservacionPolicial(),
		clonarMetadata(b.GetMetadataObservacion()), nil
}

func clonarMetadata(
	metadata *datanodepb.FieldMetadata) *datanodepb.FieldMetadata {

	if metadata == nil {
		return nil
	}

	return proto.Clone(metadata).(*datanodepb.FieldMetadata)
}

func validarCamposOriginales(
	a, b *datanodepb.Actividad) error {

	if a.GetActividadId() != b.GetActividadId() ||
		a.GetUbicacion() != b.GetUbicacion() ||
		a.GetPeligrosidad() != b.GetPeligrosidad() ||
		a.GetFechaEmision() != b.GetFechaEmision() ||
		!igualIntegrantes(a.GetIntegrantes(), b.GetIntegrantes()) {

		return fmt.Errorf(
			"conflicto en campos originales de actividad %s",
			a.GetActividadId(),
		)
	}

	return nil
}

func igualIntegrantes(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}

// compara la última actualización
func compararActualizacionGeneral(
	a, b *datanodepb.Actividad) (int, error) {

	fechaA := a.GetFechaActualizacion()
	fechaB := b.GetFechaActualizacion()

	if fechaA != "" {
		if _, err := parsearFecha(fechaA); err != nil {
			return 0, fmt.Errorf("fecha general A inválida: %w", err)
		}
	}

	if fechaB != "" {
		if _, err := parsearFecha(fechaB); err != nil {
			return 0, fmt.Errorf("fecha general B inválida: %w", err)
		}
	}

	if fechaA == "" && fechaB != "" {
		return -1, nil
	}
	if fechaB == "" && fechaA != "" {
		return 1, nil
	}

	if fechaA != fechaB {
		if fechaA > fechaB {
			return 1, nil
		}
		return -1, nil
	}
	//origenactualización es el id del policía que lo modificó!
	if a.GetOrigenActualizacion() > b.GetOrigenActualizacion() {
		return 1, nil
	}
	if a.GetOrigenActualizacion() < b.GetOrigenActualizacion() {
		return -1, nil
	}

	return 0, nil
}

// fusiona dos versiones de una actividad
func fusionarActividades(
	a, b *datanodepb.Actividad) (*datanodepb.Actividad, error) {

	if a == nil || b == nil {
		return nil, fmt.Errorf("[DATANODE - conflictos] no se pueden fusionar actividades nulas")
	}

	if err := validarCamposOriginales(a, b); err != nil {
		return nil, err
	}

	estado, metadataEstado, err := resolverEstado(a, b)
	if err != nil {
		return nil, err
	}

	observacion, metadataObservacion, err := resolverObservacion(a, b)
	if err != nil {
		return nil, err
	}

	reloj, err := fusionarRelojes(a.GetReloj(), b.GetReloj())
	if err != nil {
		return nil, err
	}

	resultado := proto.Clone(a).(*datanodepb.Actividad)

	resultado.EstadoInvestigacion = estado
	resultado.ObservacionPolicial = observacion
	resultado.MetadataEstado = metadataEstado
	resultado.MetadataObservacion = metadataObservacion
	resultado.Reloj = reloj

	// Conserva la fecha y el Policía de la última modificación general.
	comparacion, err := compararActualizacionGeneral(a, b)
	if err != nil {
		return nil, err
	}

	if comparacion < 0 {
		resultado.FechaActualizacion = b.GetFechaActualizacion()
		resultado.OrigenActualizacion = b.GetOrigenActualizacion()
	} else if comparacion == 0 {
		// Desempate determinista para versiones con igual actualización.
		bytesA, err := (proto.MarshalOptions{Deterministic: true}).Marshal(a)
		if err != nil {
			return nil, fmt.Errorf("error serializando versión A: %w", err)
		}

		bytesB, err := (proto.MarshalOptions{Deterministic: true}).Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("error serializando versión B: %w", err)
		}

		if bytes.Compare(bytesA, bytesB) < 0 {
			resultado.FechaActualizacion = b.GetFechaActualizacion()
			resultado.OrigenActualizacion = b.GetOrigenActualizacion()
		}
	}

	return resultado, nil
}
