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
	// Leer configuración del panel.
	panelID := strings.TrimSpace(os.Getenv("PANEL_ID"))
	if panelID == "" {
		log.Fatal("PANEL_ID no está configurado")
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

	rutaHistorial := strings.TrimSpace(os.Getenv("HISTORIAL_PATH"))
	if rutaHistorial == "" {
		log.Fatal("HISTORIAL_PATH no está configurado")
	}

	rutaReporte := strings.TrimSpace(os.Getenv("REPORTE_PATH"))
	if rutaReporte == "" {
		log.Fatal("REPORTE_PATH no está configurado")
	}

	// Preparar cancelación ante una señal de interrupción o de apagado
	// (docker stop envía SIGTERM).
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	log.Printf("[%s] Iniciando panel de vigilancia", panelID)

	// Crear cliente de Naming.
	naming, err := NewNamingClient(direccionNS, timeoutNaming)
	if err != nil {
		log.Fatalf("Error creando cliente de Naming: %v", err)
	}
	defer naming.Close()

	// Crear cliente del Coordinador. El client_id es el PANEL_ID, así que
	// cada panel tiene su propia sesión en el Coordinador.
	coordinador, err := NewClienteCoordinador(
		naming,
		panelID,
		timeoutOperacion,
	)
	if err != nil {
		log.Fatalf("Error creando cliente del Coordinador: %v", err)
	}
	defer coordinador.Close()

	// Resolver y conectar con el Coordinador mediante Naming.
	log.Printf("[%s] Conectando con el Coordinador...", panelID)

	if err := coordinador.Conectar(ctx, intervaloReintento); err != nil {
		if ctx.Err() != nil {
			log.Printf("[%s] Inicio cancelado", panelID)
			return
		}
		log.Fatalf("Error conectando con el Coordinador: %v", err)
	}

	log.Printf("[%s] Conexión con el Coordinador establecida", panelID)

	// Historial de relojes observados (propio de este panel).
	historial := NuevoHistorial()

	// Métricas e historial de violaciones. El cliente del Coordinador se
	// usa para reportar las validaciones.
	metricas, err := NuevasMetricas(
		panelID,
		rutaHistorial,
		rutaReporte,
		coordinador,
	)
	if err != nil {
		log.Fatalf("Error creando métricas: %v", err)
	}
	defer func() {
		if err := metricas.Cerrar(); err != nil {
			log.Printf("[%s] Error cerrando métricas: %v", panelID, err)
		}
	}()

	// Configurar la vigilancia.
	config := ConfiguracionVigilancia{
		PanelID:        panelID,
		Intervalo:      intervaloOperacion,
		MaxReintentos:  maxReintentos,
		PausaReintento: intervaloReintento,
	}

	vigilancia, err := NuevaVigilancia(
		config,
		coordinador,
		historial,
		metricas,
	)
	if err != nil {
		log.Fatalf("Error creando la vigilancia: %v", err)
	}

	log.Printf("[%s] Panel iniciado correctamente", panelID)

	// Ejecutar ciclos hasta recibir una señal de apagado.
	vigilancia.EjecutarContinuamente(ctx)

	log.Printf("[%s] Deteniendo panel de vigilancia", panelID)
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

// Obtiene un entero no negativo desde una variable de entorno.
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
