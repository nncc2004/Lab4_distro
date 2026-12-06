Karina Aliaga 202373556-6
Nicolás Chehade 202373508-6

Para ejecutar una VM, se debe dirigir a LAB4_distro/VMX y seguir las instrucciones de ejecución detalladas a continuación. 

Los detalles de las VMs son:
VM1:
- Detalles:
  - Máquina utilizada: dist037
  - IP: 10.35.168.47
- Entidades dentro de la VM:
  1. Los Distros
  2. BBDD MySQL
- Instrucciones de ejecución:
  - up: sudo make docker-VM1
  - down: sudo make down-VM1
- Variables para modificar:
  - ARCHIVO_CSV define qué CSV leerán los Distros. Por ejemplo ARCHIVO_CSV=test-propio.csv hará que se lea 'test-propio.csv'

VM2:
- Detalles:
  - Máquina utilizada: dist038
  - IP: 10.35.168.48
- Entidades dentro de la VM:
  1. RabbitMQ
  2. Agente secreto 
  3. Procesadora1
  4. Datanode1
  5. Coordinador
- Instrucciones de ejecución:
  - up: sudo make docker-VM2
  - down: sudo make down-VM2
- Salidas generadas:
  - coordinador genera Reporte.txt en VM2/Reporte.txt al finalizar la ejecución 

VM3:
- Detalles:
  - Máquina utilizada: dist039
  - IP: 10.35.168.49
- Entidades dentro de la VM:
  1. NameServer
  2. Procesadora2
  3. Datanode2
  4. Paneles de Vigilancia 1 y 2
- Instrucciones de ejecución:
  - up: sudo make docker-VM3
  - down: sudo make down-VM3
- Salidas generadas:
  - Cada Panel genera dos archivos en VM3/movimientos_paneles/:
    - historial: Registra las violaciones a MR, a partir de los relojes leídos (normalmente estará vacío)
    - reporte: Resume los resultados del panle, incluyedo todas las validaciones exitosas, violaciones, errores, timouts, ciclos y total de actividades verificadas

VM4:
- Detalles:
  - Máquina utilizada: dist040
  - IP: 10.35.168.50
- Entidades dentro de la VM:
  1. Cuartel
  2. Procesadora3
  3. Policias Operadores 1, 2 y 3
- Instrucciones de ejecución:
  - up: sudo make docker-VM4
  - down: sudo make down-VM4
- Salidas generadas:
  - Cada policía operador genera dos archivos en VM4/movimientos_policias/:
    - historial: Registra todas las modificaciones intentadas, incluyendo cambios solicitados, confirmaciones y resultados de RYW
    - reporte: Resume las validaciones RYW y las modificaciones rezalidas en las activaciones. 
- Variables para modificar:
  - Cada policía operador modifica las actividades que se coloquen en 'ACTIVIDADES_OBJETIVO_POLICIA_X'. Por ejemplo ACTIVIDADES_OBJETIVO_POLICIA_1=A1,A2 haría que 
    el policia_operador_1 vaya modificando cíclicamente las actividades con IDs A1 y A2. Notar que cuando modificar una actividad, modifica ambos campos:
      - estado_investigacion pasa al siguiente estado
      - observacion_policial se le asigna un valor aleatorio de las frases en frases.txt

Nota: Los archivos generados por los páneles y policías operadores se implementaron para poder verificar su actuar, puesto que
la implementación de la interfaz ya no era necesaria. 


