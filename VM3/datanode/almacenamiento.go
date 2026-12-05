package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	datanodepb "lab3-shared/proto/datanode"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)


//Estructuras auxiliares
type datosAlmacenamiento struct {
	Actividades map[string]json.RawMessage `json:"actividades"`
	Solicitudes map[string]json.RawMessage `json:"solicitudes"`
}

type Almacenamiento struct {
	mu sync.RWMutex

	ruta string

	actividades map[string]*datanodepb.Actividad
	solicitudes map[string]*datanodepb.WriteActivityResponse
}

//Métodos

// Inicia almacenamiento y recupera los datos previos
func inicializarAlmacenamiento(ruta string) (*Almacenamiento, error) {
	if ruta == "" {
		return nil, errors.New("[DATANODE - almacenamiento.go] la ruta de almacenamiento está vacía")
	}

	a := &Almacenamiento{
		ruta:        ruta,
		actividades: make(map[string]*datanodepb.Actividad),
		solicitudes: make(map[string]*datanodepb.WriteActivityResponse),
	}

	directorio := filepath.Dir(ruta)

	if err := os.MkdirAll(directorio, 0755); err != nil {
		return nil, fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo crear el directorio: %w", err)
	}

	contenido, err := os.ReadFile(ruta)

	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}

	if err != nil {
		return nil, fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo leer el almacenamiento: %w", err)
	}

	var datos datosAlmacenamiento

	if err := json.Unmarshal(contenido, &datos); err != nil {
		return nil, fmt.Errorf("[DATANODE - almacenamiento.go] JSON de almacenamiento inválido: %w", err)
	}

	for id, raw := range datos.Actividades {
		actividad := &datanodepb.Actividad{}

		if err := protojson.Unmarshal(raw, actividad); err != nil {
			return nil, fmt.Errorf("[DATANODE - almacenamiento.go] actividad %s inválida: %w", id, err)
		}

		a.actividades[id] = actividad
	}

	for id, raw := range datos.Solicitudes {
		resultado := &datanodepb.WriteActivityResponse{}

		if err := protojson.Unmarshal(raw, resultado); err != nil {
			return nil, fmt.Errorf("[DATANODE - almacenamiento.go] solicitud %s inválida: %w", id, err)
		}

		a.solicitudes[id] = resultado
	}

	return a, nil
}

// Guarda una actividad y su resultado de escritura
// Implementa idempotencia
func (a *Almacenamiento) guardarEscritura(
	requestID string,
	actividad *datanodepb.Actividad,
	resultado *datanodepb.WriteActivityResponse,) error {
	if requestID == "" {
		return errors.New("[DATANODE - almacenamiento.go] request_id vacío")
	}

	if actividad == nil {
		return errors.New("[DATANODE - almacenamiento.go] actividad nula")
	}

	if actividad.GetActividadId() == "" {
		return errors.New("[DATANODE - almacenamiento.go] actividad_id vacío")
	}

	if resultado == nil {
		return errors.New("[DATANODE - almacenamiento.go] resultado de escritura nulo")
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	id := actividad.GetActividadId()

	actividadAnterior, existiaActividad := a.actividades[id]
	resultadoAnterior, existiaSolicitud := a.solicitudes[requestID]

	a.actividades[id] = proto.Clone(actividad).(*datanodepb.Actividad)
	a.solicitudes[requestID] = proto.Clone(resultado).(*datanodepb.WriteActivityResponse)

	if err := a.persistirLocked(); err != nil {
		// Revertir los cambios en memoria si falla la persistencia.
		if existiaActividad {
			a.actividades[id] = actividadAnterior
		} else {
			delete(a.actividades, id)
		}

		if existiaSolicitud {
			a.solicitudes[requestID] = resultadoAnterior
		} else {
			delete(a.solicitudes, requestID)
		}

		return fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo guardar la escritura: %w", err)
	}

	return nil
}

// Guarda una actividad
func (a *Almacenamiento) guardarActividad(
	actividad *datanodepb.Actividad,) error {
	if actividad == nil || actividad.GetActividadId() == "" {
		return errors.New("[DATANODE - almacenamiento.go] actividad inválida")
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	id := actividad.GetActividadId()
	anterior, existia := a.actividades[id]

	a.actividades[id] = proto.Clone(actividad).(*datanodepb.Actividad)

	if err := a.persistirLocked(); err != nil {
		if existia {
			a.actividades[id] = anterior
		} else {
			delete(a.actividades, id)
		}

		return fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo guardar la actividad: %w", err)
	}

	return nil
}

// Busca una actividad por su id
func (a *Almacenamiento) obtenerActividad(
	id string,) (*datanodepb.Actividad, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	actividad, existe := a.actividades[id]

	if !existe {
		return nil, false, nil
	}

	return proto.Clone(actividad).(*datanodepb.Actividad), true, nil
}

// Devuelve todas las actividades almacenadas.
func (a *Almacenamiento) listarActividades() ([]*datanodepb.Actividad, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	resultado := make([]*datanodepb.Actividad, 0, len(a.actividades))

	for _, actividad := range a.actividades {
		resultado = append(
			resultado,
			proto.Clone(actividad).(*datanodepb.Actividad),
		)
	}

	return resultado, nil
}

// Guarda el resultado de una solicitud.
func (a *Almacenamiento) guardarResultadoRequest(
	requestID string,
	resultado *datanodepb.WriteActivityResponse,) error {
	if requestID == "" || resultado == nil {
		return errors.New("[DATANODE - almacenamiento.go] solicitud o resultado inválido")
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	anterior, existia := a.solicitudes[requestID]

	a.solicitudes[requestID] = proto.Clone(resultado).(*datanodepb.WriteActivityResponse)

	if err := a.persistirLocked(); err != nil {
		if existia {
			a.solicitudes[requestID] = anterior
		} else {
			delete(a.solicitudes, requestID)
		}

		return fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo guardar el resultado: %w", err)
	}

	return nil
}

// Busca por un request_id.
func (a *Almacenamiento) obtenerResultadoRequest(
	requestID string,) (*datanodepb.WriteActivityResponse, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	resultado, existe := a.solicitudes[requestID]

	if !existe {
		return nil, false, nil
	}

	return proto.Clone(resultado).(*datanodepb.WriteActivityResponse), true, nil
}

// retorna la cantidad de actividades almacenadas
func (a *Almacenamiento) contarActividades() int {
	a.mu.RLock()
	defer a.mu.RUnlock()

	return len(a.actividades)
}

// Se encarga de la persistencia de los datos
func (a *Almacenamiento) persistirLocked() error {
	datos := datosAlmacenamiento{
		Actividades: make(map[string]json.RawMessage, len(a.actividades)),
		Solicitudes: make(map[string]json.RawMessage, len(a.solicitudes)),
	}

	for id, actividad := range a.actividades {
		raw, err := protojson.Marshal(actividad)
		if err != nil {
			return fmt.Errorf("[DATANODE - almacenamiento.go] error serializando actividad %s: %w", id, err)
		}

		datos.Actividades[id] = raw
	}

	for id, resultado := range a.solicitudes {
		raw, err := protojson.Marshal(resultado)
		if err != nil {
			return fmt.Errorf("[DATANODE - almacenamiento.go] error serializando solicitud %s: %w", id, err)
		}

		datos.Solicitudes[id] = raw
	}

	contenido, err := json.MarshalIndent(datos, "", "  ")
	if err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] error generando JSON: %w", err)
	}

	return a.escribirArchivo(contenido)
}

// Escribe el archivo temporal y lo reemplaza al finalizar 
func (a *Almacenamiento) escribirArchivo(contenido []byte) error {
	directorio := filepath.Dir(a.ruta)

	temporal, err := os.CreateTemp(directorio, "datanode-*.tmp")
	if err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo crear archivo temporal: %w", err)
	}

	rutaTemporal := temporal.Name()

	defer os.Remove(rutaTemporal)

	if err := temporal.Chmod(0644); err != nil {
		temporal.Close()
		return err
	}

	if _, err := temporal.Write(contenido); err != nil {
		temporal.Close()
		return fmt.Errorf("[DATANODE - almacenamiento.go] error escribiendo archivo temporal: %w", err)
	}

	if err := temporal.Sync(); err != nil {
		temporal.Close()
		return fmt.Errorf("[DATANODE - almacenamiento.go] error sincronizando archivo temporal: %w", err)
	}

	if err := temporal.Close(); err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] error cerrando archivo temporal: %w", err)
	}

	if err := os.Rename(rutaTemporal, a.ruta); err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] error reemplazando archivo de almacenamiento: %w", err)
	}

	dir, err := os.Open(directorio)
	if err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] no se pudo abrir el directorio: %w", err)
	}
	defer dir.Close()

	if err := dir.Sync(); err != nil {
		return fmt.Errorf("[DATANODE - almacenamiento.go] error sincronizando directorio: %w", err)
	}

	return nil
}

// Asegura que los datos estén persistidos antes de cerrar.
func (a *Almacenamiento) cerrarAlmacenamiento() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.persistirLocked()
}