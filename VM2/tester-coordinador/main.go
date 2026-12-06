package main

import (
	"context"
	"log"
	"os"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	log.Println("========== TESTER COORDINADOR ==========")

	direccion := os.Getenv("COORDINATOR_ADDRESS")
	if direccion == "" {
		direccion = "coordinador:51059"
	}

	actividadID := os.Getenv("TEST_ACTIVITY_ID")
	if actividadID == "" {
		actividadID = "A2"
	}

	timeout := 10 * time.Second

	ctx, cancelar := context.WithTimeout(context.Background(), timeout)
	defer cancelar()

	// Conectar con el Coordinador.
	conn, err := grpc.DialContext(
		ctx,
		direccion,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		log.Fatalf("[ERROR] No se pudo conectar al Coordinador: %v", err)
	}
	defer conn.Close()

	cliente := coordinatorpb.NewCoordinatorClient(conn)

	log.Printf("[INFO] Conectado a %s", direccion)
	log.Printf("[INFO] Actividad de prueba: %s", actividadID)

	clientID := "tester-coordinador"

	// T01: Leer actividad existente.
	log.Println("[T01] Consultando actividad...")

	ctxLectura, cancelarLectura := context.WithTimeout(
		context.Background(), timeout,
	)

	lectura, err := cliente.ReadActivity(
		ctxLectura,
		&coordinatorpb.ReadActivityRequest{
			ClientId:    clientID,
			ActividadId: actividadID,
		},
	)
	cancelarLectura()

	if err != nil {
		log.Printf("[FAIL] T01 - Error leyendo actividad: %v", err)
	} else if !lectura.GetEncontrada() {
		log.Printf("[FAIL] T01 - La actividad %s no existe", actividadID)
	} else {
		log.Printf("[PASS] T01 - Actividad encontrada")
	}

	if err != nil || lectura == nil || !lectura.GetEncontrada() {
		log.Println("[ERROR] No es posible continuar sin una actividad existente")
		return
	}

	// T02: Actualizar estado y observación.
	log.Println("[T02] Actualizando actividad...")

	estado := "En Analisis"
	observacion := "Modificada por tester-coordinador"

	ctxEscritura, cancelarEscritura := context.WithTimeout(
		context.Background(), timeout,
	)

	escritura, err := cliente.UpdateActivity(
		ctxEscritura,
		&coordinatorpb.UpdateActivityRequest{
			ClientId:            clientID,
			RequestId:           "tester-update-" + actividadID,
			ActividadId:         actividadID,
			EstadoInvestigacion: &estado,
			ObservacionPolicial: &observacion,
		},
	)
	cancelarEscritura()

	if err != nil {
		log.Printf("[FAIL] T02 - Error actualizando: %v", err)
	} else if !escritura.GetExito() {
		log.Printf("[FAIL] T02 - Escritura rechazada: %s", escritura.GetMensaje())
	} else {
		log.Printf("[PASS] T02 - Escritura confirmada")
		log.Printf("[INFO] Reloj confirmado: %v", escritura.GetRelojConfirmado())
	}

	if err != nil || escritura == nil || !escritura.GetExito() {
		log.Println("[ERROR] No es posible continuar con las pruebas de lectura")
		return
	}

	// T03: Leer nuevamente y comprobar RYW.
	log.Println("[T03] Comprobando Read Your Writes...")

	ctxLectura2, cancelarLectura2 := context.WithTimeout(
		context.Background(), timeout,
	)

	lectura2, err := cliente.ReadActivity(
		ctxLectura2,
		&coordinatorpb.ReadActivityRequest{
			ClientId:    clientID,
			ActividadId: actividadID,
		},
	)
	cancelarLectura2()

	if err != nil {
		log.Printf("[FAIL] T03 - Error leyendo después de escribir: %v", err)
	} else if !lectura2.GetEncontrada() {
		log.Println("[FAIL] T03 - Actividad no encontrada")
	} else if !lectura2.GetGarantiaCumplida() {
		log.Println("[FAIL] T03 - RYW no se cumplió")
	} else if lectura2.GetActividad().GetEstadoInvestigacion() != estado ||
		lectura2.GetActividad().GetObservacionPolicial() != observacion {
		log.Println("[FAIL] T03 - Los valores leídos no coinciden con la escritura")
	} else {
		log.Println("[PASS] T03 - RYW cumplido y valores correctos")
	}

	// T04: Listar actividades.
	log.Println("[T04] Listando actividades...")

	ctxLista, cancelarLista := context.WithTimeout(
		context.Background(), timeout,
	)

	listado, err := cliente.ListActivities(
		ctxLista,
		&coordinatorpb.ListActivitiesRequest{
			ClientId: clientID,
		},
	)
	cancelarLista()

	if err != nil {
		log.Printf("[FAIL] T04 - Error listando actividades: %v", err)
	} else {
		log.Printf("[INFO] Actividades recibidas: %d", len(listado.GetActividades()))

		if listado.GetGarantiasCumplidas() {
			log.Println("[PASS] T04 - Listado completado con garantías")
		} else {
			log.Println("[FAIL] T04 - No se garantizaron las versiones mínimas")
		}
	}

	// T05: Consultar estadísticas.
	log.Println("[T05] Consultando estadísticas...")

	ctxStats, cancelarStats := context.WithTimeout(
		context.Background(), timeout,
	)

	stats, err := cliente.GetCoordinatorStats(
		ctxStats,
		&coordinatorpb.GetCoordinatorStatsRequest{},
	)
	cancelarStats()

	if err != nil {
		log.Printf("[FAIL] T05 - Error consultando estadísticas: %v", err)
	} else {
		log.Println("[PASS] T05 - Estadísticas recibidas")
		log.Printf("Escrituras: %d", stats.GetEscrituras())
		log.Printf("Lecturas: %d", stats.GetLecturas())
		log.Printf("Redirecciones: %d", stats.GetRedirecciones())
		log.Printf("Verificaciones: %d", stats.GetVerificaciones())
		log.Printf("Datanodes activos: %d", stats.GetDatanodesActivos())
		log.Printf("Validaciones clientes: %d", stats.GetValidacionesClientes())
	}

	log.Println("========== FIN DE LAS PRUEBAS ==========")
}
