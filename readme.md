
Karina Aliaga 202373556-6
Nicolás Chehade 202373508-6

------ LEER AL FINAL PARA INSTRUCCIONES ADICIONALES DE EJECUCIÓN LOCAL ------

Para ejecutar una VM, se debe dirigir a LAB4_distro/VMX y seguir las instrucciones de ejecución detalladas a continuación. 
(Notar que esta era la instrucción para las VMs finales, que no pudieron finalmente ser implementadas)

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



INSTRUCCIONES PARA EJECUCIÓN EN LOCAL:

LA única diferencia es cómo se configuarn las IPs en los .env de cada directorio. 
Son sólo 4, así que hay que seguir las siguientes instrucciones:

1. VM1/.env:
- RABBITMQ_HOST: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM2

2. VM2/.env:
- NAMESERVER_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM3, seguido de ':51051' (NAMESERVER_ADDRESS=192.168.1.84:51051)
- VM_IP: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM2 (VM_IP=192.168.1.84)
- DATANODE_ADVERTISE_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM2, seguido de ':51052' (DATANODE_ADVERTISE_ADDRESS=192.168.1.84:50052)

3. VM3/.env:
- VM_IP: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM3 (VM_IP=192.168.1.84)
- NAMESERVER_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM3, seguido de ':51051' (NAMESERVER_ADDRESS=192.168.1.84:51051)
- DATANODE_ADVERTISE_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM3, seguido de ':51056' (DATANODE_ADVERTISE_ADDRESS=192.168.1.84:50056)

4. VM4/.env:
- VM_IP: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM4 (VM_IP=192.168.1.84)
- NAMESERVER_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM3, seguido de ':51051' (NAMESERVER_ADDRESS=192.168.1.84:51051)
- DATANODE_ADVERTISE_ADDRESS: Debe colocarse la IP de la máquina virtual o PC en el que se ejecute la VM4, seguido de ':51057' (DATANODE_ADVERTISE_ADDRESS=192.168.1.84:50057)
- MYSQL_HOST: Debe llevar la IP de la máquina virtual o PC en el que se ejecute la VM1. (MYSQL_HOST=192.168.1.84)


Notar que si un puerto está utilizado, para cualquiera de las entidades definidas, podría fallar todo. Por favor en tal caso modificar el puerto de dicha 
entidad en su .env correspondiente, o en su defecto, contactarnos y podemos dar instruccione exactas para el caso. 

De igual manera si algo falla, estaremos felices de ayudar a revisar qué configuración puede ser la que cause el problema, puesto que
el código funciona en un ambiente simulado que hicimos, y si bien no las desplegamos en las VMs finales, sabemos que debería funcionar. 