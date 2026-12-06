package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	coordinatorpb "lab3-shared/proto/coordinator"

	"google.golang.org/grpc"
)

func main() {

	monitor := NewMonitor()

	ctx, cancelar := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	var naming *NamingClient
	var router *Router
	var listener net.Listener
	var servidorGRPC *grpc.Server

	// Cierre ordenado y generación del reporte.
	defer func() {
		cancelar()

		if servidorGRPC != nil {
			servidorGRPC.Stop()
		}

		if listener != nil {
			listener.Close()
		}

		if router != nil {
			router.CerrarConexiones()
		}

		if naming != nil {
			naming.Close()
		}

		if err := monitor.GenerarReporte(); err != nil {
			log.Printf("Error generando Reporte.txt: %v", err)
		} else {
			log.Println("Reporte.txt generado correctamente")
		}
	}()

	vmIP, err := obtenerVariable("VM_IP")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	direccionNS, err := obtenerVariable("NAMESERVER_ADDRESS")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	puerto, err := obtenerVariable("COORDINATOR_PORT")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	numeroPuerto, err := strconv.Atoi(puerto)
	if err != nil || numeroPuerto < 1 || numeroPuerto > 65535 {
		log.Printf("COORDINATOR_PORT inválido: %s", puerto)
		return
	}

	timeoutNaming, err := obtenerDuracion("NAMING_TIMEOUT")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	intervaloRenovacion, err := obtenerDuracion("RENOVACION_INTERVAL")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	timeoutOperacion, err := obtenerDuracion("COORDINATOR_OPERATION_TIMEOUT")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	maxReintentos, err := obtenerEntero("COORDINATOR_MAX_RETRIES")
	if err != nil || maxReintentos < 0 {
		log.Printf("COORDINATOR_MAX_RETRIES debe ser un entero no negativo")
		return
	}

	ttlSesion, err := obtenerDuracion("SESSION_TTL")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	intervaloLimpieza, err := obtenerDuracion("SESSION_CLEANUP_INTERVAL")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	timeoutApagado, err := obtenerDuracion("COORDINATOR_SHUTDOWN_TIMEOUT")
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	direccionCoordinador := net.JoinHostPort(vmIP, puerto)

	// Crear cliente de Naming
	naming, err = NewNamingClient(
		direccionNS,
		direccionCoordinador,
		timeoutNaming,
		intervaloRenovacion,
	)
	if err != nil {
		log.Printf("Error creando cliente de Naming: %v", err)
		return
	}

	// Registrar Coordinador en Naming
	for {
		err = naming.RegistrarCoordinador()
		if err == nil {
			break
		}

		log.Printf(
			"[COORDINADOR] Error registrándose en Naming: %v. Reintentando...",
			err,
		)

		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}

	log.Printf(
		"[COORDINADOR] Registrado en Naming: %s",
		direccionCoordinador,
	)

	// Descubrir Datanodes
	datanodes, err := naming.ActualizarDatanodes()
	if err != nil {
		log.Printf(
			"[COORDINADOR] Error descubriendo Datanodes: %v",
			err,
		)
	} else {
		log.Printf(
			"[COORDINADOR] Datanodes descubiertos: %d",
			len(datanodes),
		)
	}

	// 6. Iniciar renovación del registro en Naming.
	go naming.IniciarRenovacion(ctx)

	// Inicializar Router
	router, err = NewRouter(naming, ConfiguracionRouter{
		TimeoutOperacion: timeoutOperacion,
		MaxReintentos:    maxReintentos,
	})
	if err != nil {
		log.Printf("Error creando Router: %v", err)
		return
	}

	// Inicializar administrador de sesiones
	sessions := NewSessionManager(ttlSesion)

	// Limpieza periódica de sesiones expiradas.
	go func() {
		ticker := time.NewTicker(intervaloLimpieza)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				eliminadas := sessions.LimpiarSesionesExpiradas()

				if eliminadas > 0 {
					log.Printf(
						"[COORDINADOR] Sesiones expiradas eliminadas: %d",
						eliminadas,
					)
				}
			}
		}
	}()

	// servidor de aplicación.
	coordinatorServer, err := NewCoordinatorServer(
		router,
		sessions,
		monitor,
	)
	if err != nil {
		log.Printf("Error creando servidor del Coordinador: %v", err)
		return
	}

	// listener y servidor grpc
	listener, err = net.Listen("tcp", ":"+puerto)
	if err != nil {
		log.Printf("Error abriendo puerto %s: %v", puerto, err)
		return
	}

	servidorGRPC = grpc.NewServer()

	coordinatorpb.RegisterCoordinatorServer(
		servidorGRPC,
		coordinatorServer,
	)

	erroresServidor := make(chan error, 1)

	go func() {
		log.Printf(
			"[COORDINADOR] Servidor gRPC escuchando en el puerto %s",
			puerto,
		)

		erroresServidor <- servidorGRPC.Serve(listener)
	}()

	log.Println("[COORDINADOR] Inicialización completada")

	// señal de apagado o error
	select {
	case <-ctx.Done():
		log.Println("[COORDINADOR] Señal de apagado recibida")

	case err := <-erroresServidor:
		if err != nil {
			log.Printf("[COORDINADOR] Error en servidor gRPC: %v", err)
		}
	}

	cancelar()

	// 1Apagado ordenado
	cerrado := make(chan struct{})

	go func() {
		servidorGRPC.GracefulStop()
		close(cerrado)
	}()

	select {
	case <-cerrado:
		log.Println("[COORDINADOR] Servidor gRPC detenido correctamente")

	case <-time.After(timeoutApagado):
		log.Println("[COORDINADOR] Tiempo de apagado agotado. Forzando cierre")
		servidorGRPC.Stop()
	}

	log.Println("[COORDINADOR] Finalizando proceso")
}

func obtenerVariable(nombre string) (string, error) {
	valor := os.Getenv(nombre)

	if valor == "" {
		return "", fmt.Errorf(
			"falta la variable de entorno %s",
			nombre,
		)
	}

	return valor, nil
}

func obtenerDuracion(nombre string) (time.Duration, error) {
	valor, err := obtenerVariable(nombre)
	if err != nil {
		return 0, err
	}

	duracion, err := time.ParseDuration(valor)
	if err != nil || duracion <= 0 {
		return 0, fmt.Errorf(
			"valor inválido para %s: %s",
			nombre,
			valor,
		)
	}

	return duracion, nil
}

func obtenerEntero(nombre string) (int, error) {
	valor, err := obtenerVariable(nombre)
	if err != nil {
		return 0, err
	}

	numero, err := strconv.Atoi(valor)
	if err != nil {
		return 0, fmt.Errorf(
			"valor inválido para %s: %s",
			nombre,
			valor,
		)
	}

	return numero, nil
}
