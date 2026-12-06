package main

import (
	"fmt"
	"sync"
	"time"

	datanodepb "lab3-shared/proto/datanode"
)

// Métodos desde reloj.go de ols Datanodes
const cantidadReplicas = 3

const ttlSesionPorDefecto = 10 * time.Minute

func nuevoReloj() *datanodepb.VectorClock {
	return &datanodepb.VectorClock{
		Components: make([]uint64, cantidadReplicas),
	}
}

func copiarReloj(
	reloj *datanodepb.VectorClock,
) (*datanodepb.VectorClock, error) {

	if err := validarReloj(reloj); err != nil {
		return nil, err
	}

	componentes := append([]uint64(nil), reloj.GetComponents()...)

	return &datanodepb.VectorClock{
		Components: componentes,
	}, nil
}

func validarReloj(reloj *datanodepb.VectorClock) error {
	if reloj == nil {
		return fmt.Errorf("el reloj no puede ser nil")
	}

	if len(reloj.GetComponents()) != cantidadReplicas {
		return fmt.Errorf(
			"[COORDINADOR - sesiones] el reloj debe tener %d componentes, tiene %d",
			cantidadReplicas,
			len(reloj.GetComponents()),
		)
	}

	return nil
}

func fusionarRelojes(
	a, b *datanodepb.VectorClock,
) (*datanodepb.VectorClock, error) {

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

//Métodos originales desde aquí

// representa el estado RYW de un cliente
type Session struct {
	DatanodePreferido int
	UltimosRelojes    map[string]*datanodepb.VectorClock
	UltimaActividad   time.Time
}

// administra sesiones de clientes del coordinador
type SessionManager struct {
	mutex    sync.RWMutex
	sesiones map[string]*Session
	ttl      time.Duration
}

// crea e inicializa el administrador de sesiones
// El TTL es opcional; si no se especifica, se utiliza ttlSesionPorDefecto.
func NewSessionManager(ttl ...time.Duration) *SessionManager {
	duracion := ttlSesionPorDefecto

	if len(ttl) > 0 && ttl[0] > 0 {
		duracion = ttl[0]
	}

	return &SessionManager{
		sesiones: make(map[string]*Session),
		ttl:      duracion,
	}
}

// obtiene una sesión existente o crea una nueva
func (sm *SessionManager) ObtenerSesion(
	clientID string,
) (*Session, error) {

	if clientID == "" {
		return nil, fmt.Errorf("client_id no puede estar vacío")
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sesion := sm.obtenerOCrearSesion(clientID)
	sesion.UltimaActividad = time.Now()

	relojes := make(
		map[string]*datanodepb.VectorClock,
		len(sesion.UltimosRelojes),
	)

	for actividadID, reloj := range sesion.UltimosRelojes {
		copia, err := copiarReloj(reloj)
		if err != nil {
			return nil, fmt.Errorf(
				"error copiando reloj de actividad %s: %w",
				actividadID,
				err,
			)
		}

		relojes[actividadID] = copia
	}

	return &Session{
		DatanodePreferido: sesion.DatanodePreferido,
		UltimosRelojes:    relojes,
		UltimaActividad:   sesion.UltimaActividad,
	}, nil
}

// registra una escritura confirmada y actualiza el estado RYW
func (sm *SessionManager) RegistrarEscritura(
	clientID string,
	actividadID string,
	datanodeID int,
	reloj *datanodepb.VectorClock,
) error {

	if clientID == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	if actividadID == "" {
		return fmt.Errorf("actividad_id no puede estar vacío")
	}

	if datanodeID <= 0 {
		return fmt.Errorf("ID de Datanode inválido")
	}

	if err := validarReloj(reloj); err != nil {
		return fmt.Errorf("reloj de escritura inválido: %w", err)
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sesion := sm.obtenerOCrearSesion(clientID)

	relojAnterior := sesion.UltimosRelojes[actividadID]

	var nuevo *datanodepb.VectorClock
	var err error

	if relojAnterior == nil {
		nuevo, err = copiarReloj(reloj)
	} else {
		nuevo, err = fusionarRelojes(relojAnterior, reloj)
	}

	if err != nil {
		return fmt.Errorf(
			"error actualizando reloj de escritura: %w",
			err,
		)
	}

	sesion.UltimosRelojes[actividadID] = nuevo
	sesion.DatanodePreferido = datanodeID
	sesion.UltimaActividad = time.Now()

	return nil
}

// obtiene el Datanode 'preferido' de un cliente
func (sm *SessionManager) ObtenerDatanodePreferido(
	clientID string,
) (int, error) {

	sesion, err := sm.ObtenerSesion(clientID)
	if err != nil {
		return 0, err
	}

	return sesion.DatanodePreferido, nil
}

// obtiene una copia del reloj mínimo de una actividad
func (sm *SessionManager) ObtenerRelojMinimo(
	clientID string,
	actividadID string,
) (*datanodepb.VectorClock, error) {

	if actividadID == "" {
		return nil, fmt.Errorf("actividad_id no puede estar vacío")
	}

	sesion, err := sm.ObtenerSesion(clientID)
	if err != nil {
		return nil, err
	}

	reloj := sesion.UltimosRelojes[actividadID]

	if reloj == nil {
		return nil, nil
	}

	return copiarReloj(reloj)
}

// obtiene copias de todos los relojes mínimos de un cliente
func (sm *SessionManager) ObtenerRelojesMinimos(
	clientID string,
) (map[string]*datanodepb.VectorClock, error) {

	sesion, err := sm.ObtenerSesion(clientID)
	if err != nil {
		return nil, err
	}

	relojes := make(
		map[string]*datanodepb.VectorClock,
		len(sesion.UltimosRelojes),
	)

	for actividadID, reloj := range sesion.UltimosRelojes {
		copia, err := copiarReloj(reloj)
		if err != nil {
			return nil, fmt.Errorf(
				"error copiando reloj mínimo de actividad %s: %w",
				actividadID,
				err,
			)
		}

		relojes[actividadID] = copia
	}

	return relojes, nil
}

// actualiza la sesión después de una lectura exitosa
// conversa el reloj más avanzado de la actividad
func (sm *SessionManager) ActualizarTrasLectura(
	clientID string,
	actividadID string,
	datanodeID int,
	reloj *datanodepb.VectorClock,
) error {

	if clientID == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	if actividadID == "" {
		return fmt.Errorf("actividad_id no puede estar vacío")
	}

	if datanodeID <= 0 {
		return fmt.Errorf("ID de Datanode inválido")
	}

	if err := validarReloj(reloj); err != nil {
		return fmt.Errorf("reloj de lectura inválido: %w", err)
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sesion := sm.obtenerOCrearSesion(clientID)

	relojAnterior := sesion.UltimosRelojes[actividadID]

	var nuevo *datanodepb.VectorClock
	var err error

	if relojAnterior == nil {
		nuevo, err = copiarReloj(reloj)
	} else {
		nuevo, err = fusionarRelojes(relojAnterior, reloj)
	}

	if err != nil {
		return fmt.Errorf(
			"error actualizando reloj de lectura: %w",
			err,
		)
	}

	sesion.UltimosRelojes[actividadID] = nuevo
	sesion.DatanodePreferido = datanodeID
	sesion.UltimaActividad = time.Now()

	return nil
}

// actualiza el reloj de una actividad sin modificar el Datanode preferido
func (sm *SessionManager) ActualizarRelojTrasLectura(
	clientID string,
	actividadID string,
	reloj *datanodepb.VectorClock,
) error {

	if clientID == "" {
		return fmt.Errorf("client_id no puede estar vacío")
	}

	if actividadID == "" {
		return fmt.Errorf("actividad_id no puede estar vacío")
	}

	if err := validarReloj(reloj); err != nil {
		return fmt.Errorf("reloj de lectura inválido: %w", err)
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	sesion := sm.obtenerOCrearSesion(clientID)

	relojAnterior := sesion.UltimosRelojes[actividadID]

	var nuevo *datanodepb.VectorClock
	var err error

	if relojAnterior == nil {
		nuevo, err = copiarReloj(reloj)
	} else {
		nuevo, err = fusionarRelojes(relojAnterior, reloj)
	}

	if err != nil {
		return fmt.Errorf(
			"error actualizando reloj de lectura: %w",
			err,
		)
	}

	sesion.UltimosRelojes[actividadID] = nuevo
	sesion.UltimaActividad = time.Now()

	return nil
}

// elimina la sesión de un cliente
func (sm *SessionManager) EliminarSesion(clientID string) {
	if clientID == "" {
		return
	}

	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	delete(sm.sesiones, clientID)
}

// elimina todas las sesiones cuyo TTL haya expirado
// Devuelve la cantidad de sesiones eliminadas.
func (sm *SessionManager) LimpiarSesionesExpiradas() int {
	sm.mutex.Lock()
	defer sm.mutex.Unlock()

	ahora := time.Now()
	eliminadas := 0

	for clientID, sesion := range sm.sesiones {
		if ahora.Sub(sesion.UltimaActividad) >= sm.ttl {
			delete(sm.sesiones, clientID)
			eliminadas++
		}
	}

	return eliminadas
}

// Obtiene una sesión existente o crea una nueva.
func (sm *SessionManager) obtenerOCrearSesion(
	clientID string,
) *Session {

	sesion, existe := sm.sesiones[clientID]

	if existe && time.Since(sesion.UltimaActividad) >= sm.ttl {
		delete(sm.sesiones, clientID)
		existe = false
	}

	if !existe {
		sesion = &Session{
			DatanodePreferido: 0,
			UltimosRelojes:    make(map[string]*datanodepb.VectorClock),
			UltimaActividad:   time.Now(),
		}

		sm.sesiones[clientID] = sesion
	}

	return sesion
}
