import json
import subprocess
import tempfile
from pathlib import Path


DATANODES = {
    "datanode1": "lab4-datanode-1",
    "datanode2": "lab4-datanode-2",
    "datanode3": "lab4-datanode-3",
}
STORAGE_PATH = "/data/datanode.json"


def ejecutar_comando(comando):
    """Ejecuta un comando y devuelve su salida."""
    resultado = subprocess.run(
        comando,
        capture_output=True,
        text=True,
        check=True
    )
    return resultado.stdout.strip()


def obtener_contenedores():
    """Comprueba qué contenedores Datanode están activos."""
    salida = ejecutar_comando([
        "docker", "ps", "--format", "{{.Names}}"
    ])

    return set(salida.splitlines())


def copiar_json(nombre_contenedor, destino):
    """Copia el JSON de almacenamiento desde un contenedor."""
    ejecutar_comando([
        "docker",
        "cp",
        f"{nombre_contenedor}:{STORAGE_PATH}",
        str(destino)
    ])


def leer_actividades(ruta):
    """Lee el JSON y obtiene su diccionario de actividades."""
    with open(ruta, "r", encoding="utf-8") as archivo:
        datos = json.load(archivo)

    actividades = datos.get("actividades", {})

    if not isinstance(actividades, dict):
        raise ValueError(
            "El campo 'actividades' no contiene un diccionario."
        )

    return actividades


def normalizar(registro):
    """Genera una representación comparable de un registro."""
    return json.dumps(
        registro,
        sort_keys=True,
        ensure_ascii=False
    )


def comparar_datanodes():
    print("=" * 65)
    print("COMPARACIÓN DE ALMACENAMIENTO DE DATANODES")
    print("=" * 65)

    try:
        contenedores_activos = obtener_contenedores()
    except Exception as error:
        print(f"ERROR obteniendo contenedores Docker: {error}")
        return

    actividades_por_nodo = {}

    with tempfile.TemporaryDirectory() as temporal:
        directorio = Path(temporal)

        # Obtener los archivos JSON de cada Datanode.
        for datanode, nombre_contenedor in DATANODES.items():
            print(f"\nLeyendo {datanode}...")

            if nombre_contenedor not in contenedores_activos:
                print(f"ERROR: contenedor {nombre_contenedor} no está activo.")
                continue

            destino = directorio / f"{datanode}.json"

            try:
                copiar_json(nombre_contenedor, destino)
                actividades = leer_actividades(destino)

                actividades_por_nodo[datanode] = actividades

                print(
                    f"  Actividades encontradas: {len(actividades)}"
                )

            except Exception as error:
                print(f"ERROR leyendo {datanode}: {error}")

        if not actividades_por_nodo:
            print("\nNo se pudo leer ningún Datanode.")
            return

        # Mostrar cantidades.
        print("\n" + "=" * 65)
        print("1. CANTIDAD DE ACTIVIDADES")
        print("=" * 65)

        for nodo, actividades in actividades_por_nodo.items():
            print(f"{nodo}: {len(actividades)}")

        # Obtener todos los IDs existentes.
        todos_los_ids = set()

        for actividades in actividades_por_nodo.values():
            todos_los_ids.update(actividades.keys())

        # Comparar presencia y ausencia de actividades.
        print("\n" + "=" * 65)
        print("2. ACTIVIDADES FALTANTES")
        print("=" * 65)

        for nodo, actividades in actividades_por_nodo.items():
            ids_faltantes = todos_los_ids - set(actividades.keys())

            print(f"\n{nodo}:")

            if ids_faltantes:
                for actividad_id in sorted(ids_faltantes):
                    print(f"  FALTA: {actividad_id}")
            else:
                print("  No faltan actividades.")

        # Comparar contenido de las actividades compartidas.
        print("\n" + "=" * 65)
        print("3. DIVERGENCIAS DE CONTENIDO")
        print("=" * 65)

        nodos_disponibles = list(actividades_por_nodo.keys())
        divergencias = 0

        for actividad_id in sorted(todos_los_ids):
            registros = {}

            for nodo in nodos_disponibles:
                actividades = actividades_por_nodo[nodo]

                if actividad_id in actividades:
                    registros[nodo] = normalizar(
                        actividades[actividad_id]
                    )

            # Solo comparar si la actividad existe en al menos dos nodos.
            if len(registros) < 2:
                continue

            contenidos = set(registros.values())

            if len(contenidos) > 1:
                divergencias += 1

                print(f"\nActividad: {actividad_id}")

                for nodo, contenido in registros.items():
                    print(f"  {nodo}: {contenido}")

        if divergencias == 0:
            print("\nNo se encontraron divergencias de contenido.")
        else:
            print(f"\nTotal de actividades divergentes: {divergencias}")

        # Resultado general.
        print("\n" + "=" * 65)
        print("4. RESULTADO GENERAL")
        print("=" * 65)

        if len(actividades_por_nodo) != 3:
            print(
                "No se pudieron comparar los tres Datanodes. "
                "Revisa los errores anteriores."
            )
        else:
            conjuntos = [
                set(actividades.keys())
                for actividades in actividades_por_nodo.values()
            ]

            mismos_ids = all(
                conjunto == conjuntos[0]
                for conjunto in conjuntos[1:]
            )

            mismos_contenidos = divergencias == 0

            if mismos_ids and mismos_contenidos:
                print("Los tres Datanodes tienen los mismos datos.")
            else:
                print("Los Datanodes presentan diferencias.")

            print(
                f"IDs idénticos: {'Sí' if mismos_ids else 'No'}"
            )
            print(
                f"Contenidos idénticos: "
                f"{'Sí' if mismos_contenidos else 'No'}"
            )

    print("\nComparación finalizada.")


if __name__ == "__main__":
    comparar_datanodes()