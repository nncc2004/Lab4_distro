package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	// Leer configuración del operador.
	policiaID := strings.TrimSpace(os.Getenv("POLICIA_ID"))
	if policiaID == "" {
		log.Fatal("POLICIA_ID no está configurado")
	}

	actividades, err := obtenerActividadesObjetivo(policiaID)
	if err != nil {
		log.Fatal(err)
	}

	direccionNS := strings.TrimSpace(os.Getenv("NAMESERVER_ADDRESS"))
	if direccionNS == "" {
		log.Fatal("NAMESERVER_ADDRESS no está configurado")
	}

	timeoutNaming, err := obtenerDuracion("NAMING_TIMEOUT")
	if err != nil {
		log.Fatal(err)
	}

	timeoutOperacion, err := obtenerDuracion("TIMEOUT_OPERACION")
	if err != nil {
		log.Fatal(err)
	}

	intervaloOperacion, err := obtenerDuracion("INTERVALO_OPERACION")
	if err != nil {
		log.Fatal(err)
	}

	intervaloReintento, err := obtenerDuracion("REINTENTO_INTERVAL")
	if err != nil {
		log.Fatal(err)
	}

	maxReintentos, err := obtenerEntero("MAX_REINTENTOS")
	if err != nil {
		log.Fatal(err)
	}

	rutaFrases := strings.TrimSpace(os.Getenv("RUTA_FRASES"))
	if rutaFrases == "" {
		log.Fatal("RUTA_FRASES no está configurado")
	}

	rutaHistorial := strings.TrimSpace(os.Getenv("HISTORIAL_PATH"))
	if rutaHistorial == "" {
		log.Fatal("HISTORIAL_PATH no está configurado")
	}

	rutaReporte := strings.TrimSpace(os.Getenv("REPORTE_PATH"))
	if rutaReporte == "" {
		log.Fatal("REPORTE_PATH no está configurado")
	}

	// Preparar cancelación ante una señal de interrupción.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	log.Printf("[%s] Iniciando operador policial", policiaID)
	log.Printf("[%s] Actividades objetivo: %v", policiaID, actividades)

	// Crear cliente de Naming.
	naming, err := NewNamingClient(direccionNS, timeoutNaming)
	if err != nil {
		log.Fatalf("Error creando cliente de Naming: %v", err)
	}
	defer naming.Close()

	// Crear cliente del Coordinador.
	coordinador, err := NewClienteCoordinador(
		naming,
		policiaID,
		timeoutOperacion,
	)
	if err != nil {
		log.Fatalf("Error creando cliente del Coordinador: %v", err)
	}
	defer coordinador.Close()

	// Resolver y conectar con el Coordinador mediante Naming.
	log.Printf("[%s] Conectando con el Coordinador...", policiaID)

	if err := coordinador.Conectar(ctx, intervaloReintento); err != nil {
		if ctx.Err() != nil {
			log.Printf("[%s] Inicio cancelado", policiaID)
			return
		}
		log.Fatalf("Error conectando con el Coordinador: %v", err)
	}

	log.Printf("[%s] Conexión con el Coordinador establecida", policiaID)

	// Crear sesión RYW independiente.
	sesion := NuevaSesion()

	metricas, err := NuevasMetricas(
		policiaID,
		rutaHistorial,
		rutaReporte,
		coordinador,
	)
	if err != nil {
		log.Fatalf("Error creando métricas: %v", err)
	}
	defer func() {
		if err := metricas.Cerrar(); err != nil {
			log.Printf("[%s] Error cerrando métricas: %v", policiaID, err)
		}
	}()

	// Configurar las operaciones del operador.
	config := ConfiguracionOperaciones{
		PoliciaID:           policiaID,
		ActividadesObjetivo: actividades,
		Intervalo:           intervaloOperacion,
		RutaFrases:          rutaFrases,
		MaxReintentos:       maxReintentos,
		PausaReintento:      intervaloReintento,
	}

	operaciones, err := NuevaOperaciones(
		config,
		coordinador,
		sesion,
		metricas,
	)
	if err != nil {
		log.Fatalf("Error creando operaciones: %v", err)
	}

	log.Printf("[%s] Operador iniciado correctamente", policiaID)

	// Ejecutar ciclos hasta recibir una señal de interrupción.
	operaciones.EjecutarContinuamente(ctx)

	log.Printf("[%s] Deteniendo operador policial", policiaID)
}

// Obtiene las actividades asignadas según el identificador del operador.
func obtenerActividadesObjetivo(policiaID string) ([]string, error) {
	var variable string

	switch policiaID {
	case "policia_operador_1":
		variable = "ACTIVIDADES_OBJETIVO_POLICIA_1"
	case "policia_operador_2":
		variable = "ACTIVIDADES_OBJETIVO_POLICIA_2"
	case "policia_operador_3":
		variable = "ACTIVIDADES_OBJETIVO_POLICIA_3"
	default:
		return nil, fmt.Errorf("POLICIA_ID desconocido: %s", policiaID)
	}

	valor := strings.TrimSpace(os.Getenv(variable))
	if valor == "" {
		return nil, fmt.Errorf("%s no está configurada", variable)
	}

	var actividades []string

	for _, actividad := range strings.Split(valor, ",") {
		actividad = strings.TrimSpace(actividad)

		if actividad == "" {
			return nil, fmt.Errorf("%s contiene un ID vacío", variable)
		}

		actividades = append(actividades, actividad)
	}

	return actividades, nil
}

// Obtiene una duración desde una variable de entorno.
func obtenerDuracion(variable string) (time.Duration, error) {
	valor := strings.TrimSpace(os.Getenv(variable))
	if valor == "" {
		return 0, fmt.Errorf("%s no está configurada", variable)
	}

	duracion, err := time.ParseDuration(valor)
	if err != nil {
		return 0, fmt.Errorf("valor inválido para %s: %w", variable, err)
	}

	if duracion <= 0 {
		return 0, fmt.Errorf("%s debe ser mayor que cero", variable)
	}

	return duracion, nil
}

// Obtiene un entero desde una variable de entorno.
func obtenerEntero(variable string) (int, error) {
	valor := strings.TrimSpace(os.Getenv(variable))
	if valor == "" {
		return 0, fmt.Errorf("%s no está configurada", variable)
	}

	numero, err := strconv.Atoi(valor)
	if err != nil {
		return 0, fmt.Errorf("valor inválido para %s: %w", variable, err)
	}

	if numero < 0 {
		return 0, fmt.Errorf("%s no puede ser negativo", variable)
	}

	return numero, nil
}
