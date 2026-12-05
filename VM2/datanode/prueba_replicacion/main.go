
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	pb "lab3-shared/proto/datanode"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	datanode1 = "192.168.1.84:50052"
	datanode2 = "192.168.1.84:50056"
	datanode3 = "192.168.1.84:50057"

	actividadID = "TEST-REPLICACION-002"
	requestID   = "TEST-REQUEST-002"
)

func main() {
	// Conectar a Datanode1.
	conn, err := grpc.NewClient(
		datanode1,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	client := pb.NewDatanodeClient(conn)

	// Escribir actividad en Datanode1.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

	escritura, err := client.WriteActivity(ctx, &pb.WriteActivityRequest{
		RequestId: requestID,
		Actividad: &pb.Actividad{
			ActividadId:         actividadID,
			Ubicacion:           "Valparaiso",
			Peligrosidad:        "Alta",
			Integrantes:         []string{"Integrante A", "Integrante B"},
			FechaEmision:        "2026-12-05",
			EstadoInvestigacion: "Registrada",
			FechaActualizacion:  "2026-12-05T07:30:00",
			OrigenActualizacion: "PRUEBA",
		},
	})

	cancel()

	if err != nil {
		log.Fatalf("Error escribiendo: %v", err)
	}

	fmt.Println("=== ESCRITURA ===")
	fmt.Printf("Éxito: %v\n", escritura.GetExito())
	fmt.Printf("Mensaje: %s\n", escritura.GetMensaje())
	fmt.Printf("Copias durables: %d\n", escritura.GetCopiasDurables())

	// Leer la actividad desde las tres réplicas.
	datanodes := []struct {
		nombre    string
		direccion string
	}{
		{"DATANODE 1", datanode1},
		{"DATANODE 2", datanode2},
		{"DATANODE 3", datanode3},
	}

	for _, nodo := range datanodes {
		fmt.Printf("\n=== %s ===\n", nodo.nombre)

		conn, err := grpc.NewClient(
			nodo.direccion,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			fmt.Printf("Error de conexión: %v\n", err)
			continue
		}

		client := pb.NewDatanodeClient(conn)

		ctx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		resultado, err := client.ReadActivity(ctx, &pb.ReadActivityRequest{
			ActividadId: actividadID,
		})

		cancel()
		conn.Close()

		if err != nil {
			fmt.Printf("Error leyendo: %v\n", err)
			continue
		}

		fmt.Printf("Encontrada: %v\n", resultado.GetEncontrada())

		if resultado.GetEncontrada() {
			fmt.Println(resultado.GetActividad())
		}
	}
}
