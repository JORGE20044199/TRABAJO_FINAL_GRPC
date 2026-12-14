# Sistema Distribuido de Gestión de Tareas (SDGT) con gRPC
 
Autor: Jorge Carrillo Moran Gabriel
Materia: Sistemas Distribuidos, UIDE
 
En este proyecto construimos un sistema distribuido cliente servidor con Java 21, Gradle 9, gRPC y Protocol Buffers. Empezamos con un cliente que habla directamente con un solo servidor local y terminamos con una red de varios nodos que se registran en un servidor central llamado Registry. Sobre esa red el cliente puede elegir a mano el nodo que quiere usar, repartir las peticiones con Round-Robin y seguir funcionando aunque un nodo se caiga.
 
## Video demostrativo
 
Enlace al screencast: [PENDIENTE: pegar aquí el enlace]
 
En el video mostramos la compilación del proyecto, el modo automático y el menú local, el arranque del Registry con varios nodos en distintos puertos, la consulta de servicios desde el cliente, el reparto de peticiones con Round-Robin y la prueba de fallos apagando un nodo en plena ejecución.
 
## 1. Qué logramos y qué no
 
### Lo que logramos
 
**Tarea 1: servicios locales, menú, modo automático y robustez**
 
- Mantuvimos funcionando los servicios base Echo y Joke, y los comandos por defecto `gradle runNode` y `gradle runClient` siguen sin necesitar el Registry porque `regOn` queda en false.
- Implementamos 2 de los 4 servicios propuestos sin modificar ningún archivo .proto. Los elegidos fueron Timer (`TimerImpl.java`) y RockPaperScissors (`RockPaperScissorsImpl.java`).
- Construimos un menú interactivo por consola en `EchoClient.java` que valida todo lo que escribe el usuario, como números fuera de rango, textos vacíos, letras donde van números o el cierre de la entrada, para que nunca aparezcan errores confusos de Java en pantalla.
- Implementamos el modo automático con `-Pauto=1`, que ejecuta por sí solo una lista completa de pruebas contra todos los servicios del nodo, incluyendo casos de error controlados, e imprime qué método llama y qué responde el servidor.
 
**Tarea 2: nuestro propio servicio TaskManager**
 
- Creamos el archivo `src/main/proto/services/taskmanager.proto` e implementamos `TaskManagerImpl.java`, un gestor de tareas por usuario que guarda todo en memoria y soporta varios clientes a la vez.
- Cumplimos los requisitos del enunciado para el servicio propio. Tiene 3 métodos distintos (`addTask`, `listTasks` y `completeTask`), todos reciben datos de entrada, cada respuesta devuelve información diferente y `listTasks` devuelve un campo repetido (`repeated Task tasks`) además del total de tareas pendientes (`pendingCount`).
- Integramos el servicio como la opción 5 del menú y también en la secuencia del modo automático.
 
**Tarea 3: red con Registry, Round-Robin y tolerancia a fallos**
 
- Registro automático con reintentos. Mejoramos `Register.java` para que cada nodo intente registrarse hasta 5 veces con pausas de 2 segundos, y si el Registry no está disponible el nodo sigue funcionando igual.
- Descubrimiento de servicios. Cuando ejecutamos el cliente con `regOn=true`, consultamos al Registry con `getServices()` y `findServers()`, filtramos solo los 5 servicios que nuestro cliente sabe usar y trabajamos con todos los nodos que estén levantados.
- Balanceo Round-Robin. Agregamos la opción `a` del menú, que reparte las solicitudes entre las réplicas activas (nodo 1, nodo 2, nodo 3 y otra vez nodo 1) e imprime qué réplica atendió cada petición.
- Tolerancia a fallos. Todas las llamadas llevan un límite de 5 segundos, y si un nodo está apagado o no responde (`UNAVAILABLE` o `DEADLINE_EXCEEDED`) el cliente avisa qué dirección falló, vuelve a consultar al Registry y reenvía la misma petición a otro nodo disponible, sin pedirle al usuario que escriba todo de nuevo.
 
### Lo que no implementamos
 
- De los 4 servicios opcionales de la Tarea 1 no hicimos `weather` ni `hometowns`, porque el enunciado pedía al menos 2 y elegimos `timer` y `rockpaperscissors`.
- No usamos los puertos JSON (9001) ni Protobuf crudo (9000) del `Registry.jar`, ya que el enunciado indica que solo trabajemos con el puerto gRPC (9002).
- Cada nodo guarda sus datos en memoria y no los comparte con los demás, así que una tarea creada en nodo1 no existe en nodo2 y todo se pierde si reiniciamos el nodo.
 
## 2. Arquitectura del sistema
 
El proyecto se organiza alrededor de tres componentes independientes que se comunican con gRPC usando mensajes de Protocol Buffers.
 
```
                    +-----------------------------------+
                    |         Registry Server           |
                    |   (Registry.jar - Puerto 9002)    |
                    +-----------------+-----------------+
                                      |
            1. register() al iniciar  |  2. getServices() y findServers()
                                      |     desde el cliente
                 +--------------------+--------------------+
                 |                                         |
                 v                                         v
   +---------------------------+             +---------------------------+
   |    Nodo Servidor 1        |             |    EchoClient (Cliente)   |
   |  (Node - localhost:8001)  |<------------|  - Menu local / Registry  |
   |  - EchoImpl               |  3. Llamada |  - Modo auto (-Pauto=1)   |
   |  - JokeImpl               |     gRPC    |  - Balanceo Round-Robin   |
   |  - TimerImpl              |   directa   |  - Reintento si falla     |
   |  - RockPaperScissorsImpl  |   (5 s)     +-------------+-------------+
   |  - TaskManagerImpl        |                           |
   |  - RegistryAnswerImpl     |                           |
   +---------------------------+                           |
                                                           | 4. Round-Robin o
   +---------------------------+                           |    reintento si
   |    Nodo Servidor 2        |                           |    falla el nodo 1
   |  (Node - localhost:8002)  |<--------------------------+
   |  (Mismos 5 servicios)     |
   +---------------------------+
```
 
### Archivos principales
 
Todo el código está en `src/main/java/examples/grpcClient/` y estas son las clases más importantes.
 
1. `Node.java` levanta el servidor gRPC en el puerto configurado, registra las implementaciones de los servicios junto con `RegistryAnswerImpl`, guarda los nombres de los métodos que ofrece y, si `regOn` es true, lanza el hilo `Register`.
2. `Register.java` es el hilo que anuncia el nodo ante el Registry con su protocolo (Grpc), host, puerto, puerto de descubrimiento y nombre.
3. `EchoImpl.java` y `JokeImpl.java` son los servicios iniciales. Uno repite mensajes (`parrot`) y el otro entrega chistes y deja agregar nuevos.
4. `TimerImpl.java` es un cronómetro que permite iniciar (`start`), consultar (`check`), cerrar (`close`) y listar (`list`) temporizadores identificados por nombre.
5. `RockPaperScissorsImpl.java` es el juego de piedra, papel o tijera contra el servidor, con jugadas aleatorias y una tabla de posiciones (`leaderboard`) ordenada por victorias menos derrotas.
6. `TaskManagerImpl.java` es nuestro servicio propio. Gestiona tareas por usuario con prioridades (`PRIORITY_LOW`, `PRIORITY_MEDIUM`, `PRIORITY_HIGH`), permite marcarlas como completadas y filtrarlas por estado.
7. `RegistryAnswerImpl.java` responde cuando el Registry le pregunta al nodo qué métodos ofrece mediante `getServices`.
8. `EchoClient.java` es el cliente. Trabaja en tres modos. Con `regOn=false` y `auto=0` usa el menú directo contra un nodo. Con `auto=1` corre las pruebas automáticas. Con `regOn=true` y `auto=0` se conecta al Registry y usa Round-Robin y reintentos.
 
## 3. Cómo funciona por dentro
 
### 3.1 Robustez y concurrencia
 
Para que ni el servidor ni el cliente se caigan con entradas inválidas o problemas de red, aplicamos estas medidas.
 
1. En el servidor, todos los métodos de `TimerImpl`, `RockPaperScissorsImpl` y `TaskManagerImpl` están dentro de bloques `try/catch`. Si llega un nombre vacío, un id que no existe, una tarea ya completada o un valor `UNRECOGNIZED` en un enum, no lanzamos una excepción sin capturar. Devolvemos la respuesta con `isSuccess = false` y una explicación en el campo `error`, y siempre cerramos el `StreamObserver` con `onNext` y `onCompleted`.
2. Como gRPC atiende varias solicitudes al mismo tiempo, usamos estructuras seguras para hilos. En `TimerImpl` guardamos los tiempos con `System.nanoTime()` en un `ConcurrentHashMap` y usamos `putIfAbsent` para que dos cronómetros no puedan llamarse igual. En `RockPaperScissorsImpl` guardamos las estadísticas de cada jugador en un `ConcurrentHashMap` con contadores `AtomicInteger`. En `TaskManagerImpl` usamos un `ConcurrentHashMap` por propietario y un `AtomicInteger` para que los ids no se repitan.
3. En el cliente cerramos todos los `ManagedChannel` dentro de bloques `finally`, y al leer de la consola revisamos si `readLine()` devuelve null, si el texto viene vacío y si el número está en rango antes de armar cualquier petición.
 
### 3.2 Registro y descubrimiento de servicios
 
1. Cuando levantamos un nodo con `regOn=true`, `Node.java` inicia el hilo `Register`. Ese hilo espera 1 segundo a que el servidor ya esté escuchando y luego llama a `Registry.register` con los datos del nodo. El Registry se conecta de vuelta al nodo y le pregunta con `RegistryAnswerImpl.getServices` qué métodos ofrece. Si el Registry todavía no está encendido, `Register` reintenta hasta 5 veces cada 2 segundos y muestra cada intento en consola. Si no lo logra, deja un aviso y el nodo sigue funcionando.
2. En `EchoClient`, cuando `regOn=true` y `auto=0`, no usamos ningún puerto fijo en el código. El método `discover()` primero llama a `getServices()` en el Registry con un límite de 5 segundos. Después se queda solo con los servicios que el cliente soporta (`services.Echo`, `services.Joke`, `services.Timer`, `services.RockPaperScissors` y `services.TaskManager`) y descarta `services.Registry`. Por cada servicio soportado pregunta con `findServers` en qué nodos está, ordena los resultados y muestra la lista numerada. También podemos refrescarla en cualquier momento con la tecla `r`.
3. Al probar el `Registry.jar` notamos que, cuando un nodo se apaga, el Registry puede devolver por un momento un estado `UNKNOWN` mientras limpia su lista. El cliente reintenta con calma ante ese caso y, si ya no queda ningún servicio registrado, muestra un mensaje claro en vez de confundirlo con una caída del Registry.
 
### 3.3 Balanceo de carga Round-Robin
 
1. El cliente mantiene un contador independiente por cada tipo de servicio dentro de un `EnumMap` llamado `roundRobin`.
2. En la opción `a`, el usuario elige el servicio y escribe los datos de su solicitud. Luego el cliente toma la lista ordenada de nodos que ofrecen ese servicio, avanza el contador y calcula el nodo con `Math.floorMod(counter, nodes.size())`.
3. Así la primera llamada va al nodo 1, la segunda al nodo 2 y la tercera vuelve al nodo 1 si solo hay dos.
4. Para que se vea en las pruebas y en el video, el cliente imprime qué turno le tocó y a qué nodo envió la petición, por ejemplo:
 
```
Round-robin TaskManager [nodo 2/2]: enviando peticion a nodo 'nodo2' (localhost:8002)
```
 
### 3.4 Tolerancia a fallos
 
1. Cada llamada bloqueante usa `.withDeadlineAfter(5, TimeUnit.SECONDS)`, así que nunca queda esperando para siempre a un servidor colgado o desconectado.
2. Si el nodo elegido no responde, gRPC lanza una `StatusRuntimeException` con código `UNAVAILABLE` o `DEADLINE_EXCEEDED`. El método `handleRpcError` la captura y muestra `El nodo host:puerto no responde`.
3. Los submenús (`jokeMenu`, `timerMenu`, `rpsMenu` y `taskMenu`) primero piden los datos al usuario y devuelven una acción reutilizable. Gracias a eso, el método `executeWithFailover` conserva la solicitud original y, cuando un nodo falla, anota su dirección como caída, ofrece reintentar con otro nodo del mismo servicio, vuelve a consultar al Registry con `findServers`, salta las direcciones que ya fallaron y ejecuta la misma petición en el siguiente nodo. Si ninguno responde, avisamos al usuario y volvemos al menú sin cerrar el programa.
 
## 4. Requisitos previos y compilación
 
Para correr el proyecto necesitamos tener instalado JDK 21 (con `JAVA_HOME` configurado) y Gradle 9 disponible en la terminal.
 
Antes de ejecutar cualquier programa por primera vez, abriremos una terminal en la carpeta raíz del proyecto y compilaremos todo con:
 
```
gradle build
```
 
Si en algún momento queremos regenerar solo las clases Java a partir de los archivos .proto, haremos:
 
```
gradle generateProto
```
 
Cuando usemos el cliente interactivo conviene agregar `--console=plain`, para que la barra de progreso de Gradle no se mezcle con el menú.
 
## 5. Cómo ejecutarlo
 
### Propiedades que podemos cambiar
 
Todas se pasan con `-P`, por ejemplo `-PservicePort=8001`, y tienen estos valores por defecto.
 
- `serviceHost`: dirección del nodo servidor (localhost).
- `servicePort`: puerto donde escucha el nodo (8000).
- `registryHost`: dirección del Registry (localhost).
- `grpcPort`: puerto gRPC del Registry (9002).
- `protobufPort` y `jsonPort`: puertos secundarios del Registry (9000 y 9001).
- `nodeName`: nombre con el que el nodo se registra (test).
- `message`: texto que usa la prueba de Echo del modo automático (Hello you).
- `regOn`: activa o desactiva el uso del Registry con true o false (false).
- `auto`: con 0 usamos el menú interactivo y con 1 el modo automático (0).
 
### Escenario A: un nodo y un cliente sin Registry (Tareas 1 y 2)
 
Aquí probamos un nodo y un cliente hablando directamente en `localhost:8000` con los valores por defecto.
 
1. En una primera terminal levantaremos el nodo:
 
```
gradle runNode
```
 
   Deberíamos ver la lista de métodos cargados (Echo, Joke, Timer, RockPaperScissors y TaskManager) y el mensaje `Server running ...`.
 
2. En una segunda terminal abriremos el cliente con su menú:
 
```
gradle --console=plain runClient
```
 
   Aparecerá el menú con las opciones 1 Echo, 2 Joke, 3 Timer, 4 Piedra-Papel-Tijera, 5 Gestor de tareas y 0 Salir. Desde ahí podremos crear tareas por usuario, iniciar y cerrar cronómetros, jugar partidas y revisar el leaderboard.
 
3. Para el modo automático, en la segunda terminal haremos:
 
```
gradle --console=plain runClient -Pauto=1
```
 
   Si además queremos cambiar el mensaje de prueba del Echo, usaremos:
 
```
gradle --console=plain runClient -Pauto=1 "-Pmessage=Probando todo el sistema"
```
 
   El cliente correrá sin pedir nada por teclado las pruebas de Echo, Joke, Timer (con inicio duplicado, nombre vacío, consulta, listado y cierre), RockPaperScissors (varias partidas y tabla de posiciones) y TaskManager (tres tareas con distintas prioridades, listado, completar una, intentar completarla otra vez, id inexistente, título vacío y filtros de pendientes y hechas).
 
### Escenario B: red con Registry, varios nodos y Round-Robin (Tarea 3)
 
Para levantar la arquitectura completa necesitaremos 4 terminales abiertas en la carpeta del proyecto.
 
1. Terminal 1, el Registry, que escucha en el puerto gRPC 9002:
 
```
gradle runRegistry
```
 
   También funciona el alias `gradle runRegistryServer`.
 
2. Terminal 2, el primer nodo en el puerto 8001:
 
```
gradle runNode -PservicePort=8001 -PnodeName=nodo1 -PregOn=true
```
 
   Al cabo de un segundo deberíamos ver `[Register] Nodo 'nodo1' registrado en localhost:9002 como localhost:8001`.
 
3. Terminal 3, el segundo nodo en el puerto 8002:
 
```
gradle runNode -PservicePort=8002 -PnodeName=nodo2 -PregOn=true
```
 
   Veremos la misma confirmación pero con `localhost:8002`. Si queremos un tercer nodo, abrimos otra terminal con `servicePort=8003` y `nodeName=nodo3`.
 
4. Terminal 4, el cliente conectado al Registry:
 
```
gradle --console=plain runClient -PregOn=true
```
 
   El cliente consultará al Registry y mostrará las 10 combinaciones numeradas de servicio y nodo repartidas entre `nodo1` y `nodo2`, además de las opciones `a` para Round-Robin, `r` para refrescar y `0` para salir.
 
5. Para probar la selección directa, escribiremos el número de una entrada de la lista, por ejemplo la de TaskManager en `nodo2`, y la petición irá solo a ese nodo. Para probar el balanceo, escribiremos `a`, elegiremos un servicio y repetiremos la operación varias veces. Deberíamos ver cómo la primera solicitud la atiende `nodo1`, la segunda `nodo2`, la tercera otra vez `nodo1` y así sucesivamente.
 
### Escenario C: prueba de tolerancia a fallos (Tarea 3)
 
Con las terminales del Escenario B encendidas y el menú del cliente mostrando `nodo1` y `nodo2`, haremos lo siguiente.
 
1. Iremos a la Terminal 2, donde corre `nodo1`, y lo detendremos con `Ctrl + C`, sin refrescar todavía el menú del cliente.
2. En la Terminal 4 elegiremos una entrada que apunte a `nodo1`, por ejemplo la de Echo en `localhost:8001`, y escribiremos los datos que nos pida el submenú.
3. El cliente debería avisar que `localhost:8001` no responde y preguntarnos si queremos reintentar con otro nodo que ofrezca el mismo servicio. Si aceptamos, consultará al Registry, descartará el nodo caído y enviará la misma petición a `nodo2`, mostrando la respuesta sin que tengamos que escribir los datos otra vez.
4. Al volver al menú principal y refrescar con `r`, la lista debería mostrar únicamente las entradas de `nodo2`.
 
### Prueba adicional: nodo con el Registry apagado
 
Si dejamos el Registry apagado y levantamos un nodo con:
 
```
gradle runNode -PservicePort=8005 -PnodeName=nodo5 -PregOn=true
```
 
veremos en la consola del nodo los 5 intentos separados por 2 segundos, con mensajes como `[Register] No se pudo contactar el Registry (intento 1/5)`. Si encendemos el Registry antes de que terminen los intentos, el nodo se registrará solo en el siguiente. Si no lo encendemos, mostrará el aviso final y el nodo seguirá funcionando y aceptando clientes directos en el puerto 8005.
