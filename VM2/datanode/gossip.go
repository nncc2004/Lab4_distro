
package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	datanodepb "lab3-shared/proto/datanode"
	nameserverpb "lab3-shared/proto/nameserver"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)


// sincronización periódica entre Datanodes
type Gossip struct {
	naming         *NamingClient
	almacenamiento *Almacenamiento
	idDatanode     string
	nombreDatanode string
	intervalo      time.Duration
	timeout        time.Duration

	mu        sync.Mutex
	ultimoPar int
}

// Construye el cliente para gossip
func NewGossip(
	naming *NamingClient,
	almacenamiento *Almacenamiento,
	intervalo time.Duration,
	timeout time.Duration,) (*Gossip, error) {
	if naming == nil {
		return nil, fmt.Errorf("[DATANODE - gossip] cliente Naming nil")
	}

	if almacenamiento == nil {
		return nil, fmt.Errorf("[DATANODE - gossip] almacenamiento nil")
	}

	return &Gossip{
		naming:         naming,
		almacenamiento: almacenamiento,
		idDatanode:     naming.idDatanode,
		nombreDatanode: naming.nombreDatanode,
		intervalo:      intervalo,
		timeout:        timeout,
		ultimoPar:      -1,
	}, nil
}

// ejecuta un ciclo inicial y luego Gossip
func (g *Gossip) Iniciar(ctx context.Context) {
	log.Printf("[DATANODE - gossip] iniciado para %s", g.nombreDatanode)

	ticker := time.NewTicker(g.intervalo)
	defer ticker.Stop()

	// Primer ciclo inmediato.
	if err := g.sincronizarUnaVez(ctx); err != nil {
		log.Printf("[DATANODE - gossip] sincronización inicial fallida: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			log.Printf("[DATANODE - gossip] detenido")
			return

		case <-ticker.C:
			if err := g.sincronizarUnaVez(ctx); err != nil {
				log.Printf("[DATANODE - gossip] ciclo fallido: %v", err)
			}
		}
	}
}

// ejecuta una sincronización con un par
func (g *Gossip) sincronizarUnaVez(ctx context.Context) error {
	servicios, err := g.naming.DescubrirDatanodes()
	if err != nil {
		return fmt.Errorf("[DATANODE - gossip] no se pudieron descubrir los Datanodes: %w", err)
	}

	par, err := g.seleccionarReplica(servicios)
	if err != nil {
		return err
	}

	log.Printf(
		"[DATANODE - gossip] sincronizando con %s (%s)",
		par.Nombre,
		par.Direccion,
	)

	// inventario local
	inventarioLocal, err := g.obtenerInventarioLocal()
	if err != nil {
		return fmt.Errorf("[DATANODE - gossip] error obteniendo inventario local: %w", err)
	}

	//inventario remoto
	inventarioRemoto, err := g.obtenerInventarioRemoto(
		ctx,
		par.Direccion,
	)
	if err != nil {
		return fmt.Errorf("[DATANODE - gossip] error obteniendo inventario remoto: %w", err)
	}

	// solicitar las versiones diferentes o faltantes
	err = g.intercambiarVersiones(
		ctx,
		par.Direccion,
		inventarioLocal,
		inventarioRemoto,
	)
	if err != nil {
		return err
	}

	// consultar el almacenamiento para enviar el estado actualizado
	inventarioLocal, err = g.obtenerInventarioLocal()
	if err != nil {
		return fmt.Errorf("error actualizando inventario local: %w", err)
	}

	// versiones que el par necesita actualizar
	diferencias := g.identificarDiferencias(
		inventarioLocal,
		inventarioRemoto,
	)

	actividades := make([]*datanodepb.Actividad, 0, len(diferencias))

	for _, version := range diferencias {
		actividad, encontrada, err := g.almacenamiento.obtenerActividad(
			version.ActividadId,
		)
		if err != nil {
			return fmt.Errorf(
				"error obteniendo actividad %s: %w",
				version.ActividadId,
				err,
			)
		}

		if encontrada {
			actividades = append(actividades, actividad)
		}
	}

	if err := g.enviarVersionesLocales(
		ctx,
		par.Direccion,
		actividades,
	); err != nil {
		return err
	}

	log.Printf(
		"[DATANODE - gossip] sincronización con %s finalizada",
		par.Nombre,
	)

	return nil
}

// aplica el round robin
func (g *Gossip) seleccionarReplica(
	servicios []*nameserverpb.Servicio,) (*nameserverpb.Servicio, error) {

	var pares []*nameserverpb.Servicio

	for _, servicio := range servicios {
		if servicio == nil {
			continue
		}

		if servicio.Nombre == g.nombreDatanode {
			continue
		}

		if servicio.Direccion == "" {
			continue
		}

		pares = append(pares, servicio)
	}

	if len(pares) == 0 {
		return nil, fmt.Errorf(
			"[DATANODE - gossip] no hay otros Datanodes disponibles",
		)
	}

	// Orden estable para que la rotación sea determinista.
	sort.Slice(pares, func(i, j int) bool {
		return pares[i].Nombre < pares[j].Nombre
	})

	g.mu.Lock()
	defer g.mu.Unlock()

	g.ultimoPar = (g.ultimoPar + 1) % len(pares)

	return pares[g.ultimoPar], nil
}

// construye el inventario
func (g *Gossip) obtenerInventarioLocal() (
	[]*datanodepb.ActivityVersion,
	error,) {
	actividades, err := g.almacenamiento.listarActividades()
	if err != nil {
		return nil, err
	}

	inventario := make(
		[]*datanodepb.ActivityVersion,
		0,
		len(actividades),
	)

	for _, actividad := range actividades {
		if actividad == nil {
			continue
		}

		reloj, err := copiarReloj(actividad.GetReloj())
		if err != nil {
			return nil, fmt.Errorf(
				"[DATANODE - gossip] reloj inválido en actividad %s: %w",
				actividad.GetActividadId(),
				err,
			)
		}

		inventario = append(
			inventario,
			&datanodepb.ActivityVersion{
				ActividadId: actividad.GetActividadId(),
				Reloj:       reloj,
			},
		)
	}

	return inventario, nil
}

// obtenerInventarioRemoto consulta el inventario de otro Datanode.
func (g *Gossip) obtenerInventarioRemoto(
	ctx context.Context,
	direccion string,) ([]*datanodepb.ActivityVersion, error) {

	ctxRPC, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}
	defer conexion.Close()

	cliente := datanodepb.NewDatanodeClient(conexion)

	respuesta, err := cliente.GetInventory(
		ctxRPC,
		&datanodepb.GetInventoryRequest{},
	)
	if err != nil {
		return nil, err
	}

	return respuesta.GetVersiones(), nil
}

// retorna las versiones que el
// inventario remoto no tiene o tien con reloj diferente.
func (g *Gossip) identificarDiferencias(
	locales []*datanodepb.ActivityVersion,
	remotas []*datanodepb.ActivityVersion,) []*datanodepb.ActivityVersion {

	mapaRemoto := make(
		map[string]*datanodepb.ActivityVersion,
		len(remotas),
	)

	for _, version := range remotas {
		if version != nil {
			mapaRemoto[version.GetActividadId()] = version
		}
	}

	var diferencias []*datanodepb.ActivityVersion

	for _, local := range locales {
		if local == nil {
			continue
		}

		remoto, existe := mapaRemoto[local.GetActividadId()]

		// El remoto no tiene esta actividad.
		if !existe {
			diferencias = append(diferencias, local)
			continue
		}

		comparacion, err := compararRelojes(
			local.GetReloj(),
			remoto.GetReloj(),
		)

		if err != nil {
			log.Printf(
				"[DATANODE - gossip] error comparando relojes de %s: %v",
				local.GetActividadId(),
				err,
			)
			continue
		}

		if comparacion != RelojesIguales {
			diferencias = append(diferencias, local)
		}
	}

	return diferencias
}

// coordina el intercambio 
func (g *Gossip) intercambiarVersiones(
	ctx context.Context,
	direccion string,
	inventarioLocal []*datanodepb.ActivityVersion,
	inventarioRemoto []*datanodepb.ActivityVersion,) error {

	// obtener las versiones remotas que faltan o difieren
	versionesRemotas, err := g.obtenerVersionesRemotas(
		ctx,
		direccion,
		inventarioLocal,
	)
	if err != nil {
		return fmt.Errorf("[DATANODE - gossip] error solicitando versiones remotas: %w", err)
	}

	// Fusionar y persistir las versiones recibidas.
	for _, actividad := range versionesRemotas {
		if actividad == nil {
			continue
		}

		if err := g.aplicarVersionRemota(actividad); err != nil {
			return fmt.Errorf(
				"[DATANODE - gossip] error aplicando actividad %s: %w",
				actividad.GetActividadId(),
				err,
			)
		}
	}

	_ = inventarioRemoto // Se utiliza posteriormente para identificar diferencias.

	return nil
}

// solicita al par las actividades que faltan o tienen relojes diferentes 
func (g *Gossip) obtenerVersionesRemotas(
	ctx context.Context,
	direccion string,
	inventarioLocal []*datanodepb.ActivityVersion,) ([]*datanodepb.Actividad, error) {

	ctxRPC, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}
	defer conexion.Close()

	cliente := datanodepb.NewDatanodeClient(conexion)

	respuesta, err := cliente.GetMissingVersions(
		ctxRPC,
		&datanodepb.GetMissingVersionsRequest{
			VersionesLocales: inventarioLocal,
		},
	)
	if err != nil {
		return nil, err
	}

	return respuesta.GetVersiones(), nil
}

// envía las actividades locales al datanode remoto
func (g *Gossip) enviarVersionesLocales(
	ctx context.Context,
	direccion string,
	actividades []*datanodepb.Actividad,) error {

	if len(actividades) == 0 {
		return nil
	}

	ctxRPC, cancel := context.WithTimeout(
		ctx,
		g.timeout*time.Duration(len(actividades)),
	)
	defer cancel()

	conexion, err := grpc.NewClient(
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}
	defer conexion.Close()

	cliente := datanodepb.NewDatanodeClient(conexion)

	for _, actividad := range actividades {
		if actividad == nil {
			continue
		}

		requestID, err := generarRequestIDGossip(actividad)
		if err != nil {
			return err
		}

		respuesta, err := cliente.ApplyReplicaVersion(
			ctxRPC,
			&datanodepb.ApplyReplicaVersionRequest{
				RequestId: requestID,
				Actividad: actividad,
			},
		)
		if err != nil {
			return fmt.Errorf(
				"error enviando actividad %s: %w",
				actividad.GetActividadId(),
				err,
			)
		}

		if !respuesta.GetPersistida() {
			return fmt.Errorf(
				"el Datanode remoto rechazó la actividad %s: %s",
				actividad.GetActividadId(),
				respuesta.GetMensaje(),
			)
		}
	}

	log.Printf(
		"[DATANODE - gossip] enviadas %d versiones a %s",
		len(actividades),
		direccion,
	)

	return nil
}

// fusiona una versión recibida y guarda el resultado 
func (g *Gossip) aplicarVersionRemota(
	remota *datanodepb.Actividad,) error {

	if remota == nil {
		return fmt.Errorf("[DATANODE - gossip] actividad remota nil")
	}

	id := remota.GetActividadId()
	if id == "" {
		return fmt.Errorf("[DATANODE - gossip] actividad remota sin identificador")
	}

	local, encontrada, err := g.almacenamiento.obtenerActividad(id)
	if err != nil {
		return err
	}

	// Si no existe localmente, se almacena la versión recibida
	// conservando su reloj vectorial.
	if !encontrada {
		if err := g.almacenamiento.guardarActividad(remota); err != nil {
			return err
		}

		log.Printf(
			"[DATANODE - gossip] actividad %s incorporada desde otra réplica",
			id,
		)

		return nil
	}

	// Fusionar ambas versiones
	fusionada, err := fusionarActividades(local, remota)
	if err != nil {
		return err
	}

	if proto.Equal(local, fusionada) {
		return nil
	}

	if err := g.almacenamiento.guardarActividad(fusionada); err != nil {
		return err
	}

	log.Printf(
		"[DATANODE - gossip] actividad %s fusionada y persistida",
		id,
	)

	return nil
}

// genera un identificador determinista
func generarRequestIDGossip(
    actividad *datanodepb.Actividad,
) (string, error) {

    if actividad == nil {
        return "", fmt.Errorf("actividad nil")
    }

    reloj, err := copiarReloj(actividad.GetReloj())
    if err != nil {
        return "", fmt.Errorf("reloj inválido: %w", err)
    }

    componentes := reloj.GetComponents()

    return fmt.Sprintf(
        "gossip-%s-%d-%d-%d",
        actividad.GetActividadId(),
        componentes[0],
        componentes[1],
        componentes[2],
    ), nil
}