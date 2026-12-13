# Sistema Distribuido con gRPC, Descubrimiento Dinámico, Balanceo Round-Robin y Tolerancia a Fallos

En este proyecto construimos un sistema distribuido cliente-servidor usando Java 21 con Gradle 9 usando gRPC y Protocol Buffers, asi que a lo largo del desarrollo pasaremos desde una comunicación directa contra un solo servidor local hasta una red dinámica con múltiples nodos registrados en un servidor central de descubrimiento (`Registry`), incorporando selección manual de réplicas, balanceo de carga secuencial con Round-Robin y recuperación ante caídas de nodos en caliente.

---

## Enlace al Screencast (Video Demostrativo)

- **Video de demostración funcional:** [PENDIENTE: pegar aquí el enlace al screencast]

En el video demostramos la compilación del proyecto, el modo automático y el menú local, el arranque del Registry junto con varias instancias de nodos servidores en distintos puertos, la consulta dinámica de servicios desde el cliente, la distribución secuencial de peticiones mediante Round-Robin y la prueba de tolerancia a fallos apagando un nodo activo en plena ejecución.

---

## 1. Resumen de lo que logramos y lo que no implementamos

Para dejar completamente claro el alcance entregado en esta práctica, detallamos qué partes quedaron terminadas y cuáles no se incluyeron por no formar parte de nuestra selección:

### Lo que sí logramos al 100%
1. **Tarea 1 completa (Servicios locales, menú interactivo, modo automático y robustez):**
   - Mantuvimos operativos los servicios base `Echo` y `Joke` junto con los comandos por defecto `gradle runNode` y `gradle runClient` sin requerir el Registry (`regOn=false`).
   - Implementamos **2 de los 4 servicios** propuestos en los archivos `.proto` originales sin modificar ningún `.proto`: **`Timer`** (`TimerImpl.java`) y **`RockPaperScissors`** (`RockPaperScissorsImpl.java`).
   - Construimos un menú interactivo por consola en `EchoClient.java` que valida todas las entradas del usuario (números fuera de rango, textos vacíos, letras donde van números o cierre de entrada) sin lanzar excepciones en pantalla.
   - Implementamos el modo automático (`-Pauto=1`) que ejecuta por sí solo una batería completa de pruebas contra todos los servicios del nodo, incluyendo casos de error controlados, imprimiendo qué método llama y qué responde el servidor.
2. **Tarea 2 completa (Diseño e implementación de nuestro propio servicio `TaskManager`):**
   - Diseñamos `src/main/proto/services/taskmanager.proto` e implementamos `TaskManagerImpl.java`, un gestor de tareas multiusuario en memoria con soporte concurrente.
   - Cumplimos los cuatro requisitos exigidos para el servicio propio: cuenta con 3 métodos RPC distintos (`addTask`, `listTasks`, `completeTask`), todas las solicitudes reciben parámetros de entrada, cada respuesta devuelve estructuras de datos distintas y `listTasks` retorna un campo repetido (`repeated Task tasks`) además del conteo total de tareas pendientes (`pendingCount`).
   - Integramos el servicio tanto en la opción 5 del menú interactivo como en la secuencia de pruebas del modo automático.
3. **Tarea 3 y Criterios de Rúbrica C1, C2, C3 y C4 completos (Red con Registry, Round-Robin y Tolerancia a Fallos):**
   - **Registro automático con reintentos (C2):** mejoramos `Register.java` para que cada nodo intente registrarse en el Registry hasta 5 veces con pausas de 2 segundos y tiempo límite de 5 segundos por intento, sin tumbar el nodo si el Registry no está disponible.
   - **Descubrimiento dinámico y múltiples nodos (C2):** cuando ejecutamos el cliente con `regOn=true`, antes de cada operación consultamos al Registry mediante `getServices()` y `findServers()`, filtramos únicamente los 5 servicios que nuestro cliente soporta y trabajamos con todas las instancias de nodos levantadas en paralelo.
   - **Balanceo de carga Round-Robin (C3):** añadimos en el cliente el modo automático por servicio (`opción a`), que reparte secuencialmente las solicitudes entre todas las réplicas activas (`nodo 1 -> nodo 2 -> nodo 3 -> nodo 1`) e imprime en consola qué réplica atendió cada petición.
   - **Detección de caída por timeout y reintento en nodo alternativo (C4):** todas las llamadas gRPC llevan un deadline de 5 segundos. Si un nodo está apagado o tarda más de la cuenta (`UNAVAILABLE` o `DEADLINE_EXCEEDED`), el cliente detecta el fallo, informa qué dirección no respondió, vuelve a consultar al Registry con `findServers()` y reenvía la misma petición a otro nodo disponible sin perder los datos que el usuario ya había ingresado.

### Lo que no implementamos
- De los 4 archivos `.proto` opcionales de la Tarea 1 (donde se pedía elegir al menos 2), no implementamos `weather.proto` ni `hometowns.proto` porque seleccionamos `timer.proto` y `rockpaperscissors.proto`.
- No utilizamos los puertos de protocolo JSON (`9001`) ni Protobuf crudo (`9000`) que abre `Registry.jar`, ya que la práctica especifica trabajar exclusivamente sobre el puerto gRPC (`9002`).

---

## 2. Arquitectura del Sistema

Nuestro proyecto se organiza alrededor de tres componentes independientes que se comunican mediante gRPC sobre HTTP/2 usando mensajes serializados con Protocol Buffers (`proto3`):

```
                    +-----------------------------------+
                    |         Registry Server           |
                    |   (Registry.jar - Puerto 9002)    |
                    +-----------------+-----------------+
                                      |
            1. register() al iniciar  |  2. getServices() y findServers()
               y checkAlive()         |     antes de cada operacion
                 +--------------------+--------------------+
                 |                                         |
                 v                                         v
   +---------------------------+             +---------------------------+
   |    Nodo Servidor 1        |             |    EchoClient (Cliente)   |
   |  (Node - localhost:8001)  |<------------|  - Menu local / Registry  |
   |  - EchoImpl               |  3. Llamada |  - Modo auto (-Pauto=1)   |
   |  - JokeImpl               |     gRPC    |  - Balanceo Round-Robin   |
   |  - TimerImpl              |   directa   |  - Failover con deadline  |
   |  - RockPaperScissorsImpl  |   con 5s    +-------------+-------------+
   |  - TaskManagerImpl        |   deadline                |
   |  - RegistryAnswerImpl     |                           |
   +---------------------------+                           |
                                                           | 3. Balanceo o
   +---------------------------+                           |    reintento si
   |    Nodo Servidor 2        |                           |    falla Nodo 1
   |  (Node - localhost:8002)  |<--------------------------+
   |  (Mismos 5 servicios)     |
   +---------------------------+
```

### Estructura de archivos principales del código fuente
Dentro del paquete `example.grpcclient` (ubicado en `src/main/java/examples/grpcClient/`) tenemos las siguientes clases:
1. **`Node.java`**: levanta el servidor gRPC en el puerto configurado, registra las implementaciones de los servicios junto con `RegistryAnswerImpl`, recolecta los nombres completos de todos los métodos expuestos y, si `regOn` está en `true`, lanza el hilo `Register`.
2. **`Register.java`**: hilo encargado de anunciar el nodo ante el Registry enviando su protocolo (`Grpc`), host, puerto, puerto de descubrimiento y nombre identificador.
3. **`EchoImpl.java` y `JokeImpl.java`**: servicios iniciales para repetir mensajes (`parrot`) y consultar o agregar chistes en una pila del servidor.
4. **`TimerImpl.java`**: cronómetro multi-instancia en el servidor que permite iniciar (`start`), consultar (`check`), cerrar (`close`) y listar (`list`) temporizadores identificados por nombre.
5. **`RockPaperScissorsImpl.java`**: juego de Piedra, Papel o Tijera contra el servidor con jugadas aleatorias y tabla de posiciones (`leaderboard`) ordenada por diferencia entre victorias y derrotas.
6. **`TaskManagerImpl.java`**: servicio propio de gestión de tareas por usuario con prioridades (`PRIORITY_LOW`, `PRIORITY_MEDIUM`, `PRIORITY_HIGH`), marcado de tareas completadas y filtrado por estado.
7. **`RegistryAnswerImpl.java`**: permite que el Registry interrogue al nodo recién conectado mediante `getServices` para descubrir qué métodos RPC ofrece realmente y verificar más adelante si sigue vivo.
8. **`EchoClient.java`**: cliente principal capaz de operar en tres modalidades: menú directo contra un nodo (`regOn=false, auto=0`), pruebas automáticas de regresión (`auto=1`) y cliente distribuido conectado al Registry con Round-Robin y tolerancia a fallos (`regOn=true, auto=0`).

---

## 3. Detalle Técnico de Implementación según la Rúbrica (C1, C2, C3 y C4)

### 3.1. Implementación Base de gRPC, Concurrencia y Robustez (C1)
Para garantizar que ni el servidor ni el cliente colapsen ante entradas inválidas o problemas de red, aplicamos estas medidas en todo el código:
1. **Protección total en el servidor:** todos los métodos RPC de `TimerImpl`, `RockPaperScissorsImpl` y `TaskManagerImpl` envuelven su lógica en bloques `try/catch`. Si llega un nombre vacío, un identificador inexistente, una tarea repetida o un valor `UNRECOGNIZED` en un `enum` de Protobuf, nunca lanzamos una excepción sin capturar. En su lugar devolvemos el mensaje de respuesta correspondiente con `isSuccess = false` y una explicación clara en el campo `error`, cerrando siempre el `StreamObserver` con `onNext` y `onCompleted`.
2. **Estado seguro para múltiples hilos:** como gRPC procesa solicitudes concurrentes en paralelo desde varios clientes, evitamos estructuras inseguras:
   - En `TimerImpl` guardamos los tiempos de inicio con `System.nanoTime()` dentro de un `ConcurrentHashMap<String, Long>` y usamos `putIfAbsent` para impedir de forma atómica dos cronómetros con el mismo nombre.
   - En `RockPaperScissorsImpl` almacenamos las estadísticas de cada jugador en un `ConcurrentHashMap` con contadores `AtomicInteger` para victorias y derrotas, generando la jugada del servidor con `SecureRandom`.
   - En `TaskManagerImpl` mantenemos un `ConcurrentHashMap<String, List<Task>>` sincronizando las operaciones sobre la lista de cada propietario y generamos identificadores únicos globales mediante un `AtomicInteger`.
3. **Cierre limpio de recursos y validación de consola en el cliente:** todos los `ManagedChannel` que abrimos (tanto el canal principal como el del Registry y los canales efímeros hacia cada nodo elegido) se cierran obligatoriamente dentro de bloques `finally` usando `shutdownNow().awaitTermination(5, TimeUnit.SECONDS)`. En la lectura de consola verificamos `readLine() == null` (fin de entrada), cadenas vacías y rangos numéricos antes de construir cualquier petición Protobuf.

### 3.2. Arquitectura Dinámica de Registro y Descubrimiento de Servicios (C2)
1. **Registro automático del nodo al arrancar:** cuando levantamos un `Node` con `regOn=true`, `Node.java` inicia el hilo `Register`. Este hilo espera 1 segundo a que el servidor gRPC del propio nodo quede escuchando y luego llama a `Registry.register` pasando el objeto `Connection`. Cuando el Registry recibe esa llamada, abre a su vez una conexión hacia el `discoveryPort` del nodo e invoca `RegistryAnswerImpl.getServices` para guardar la lista exacta de métodos RPC que ese nodo ofrece. Si el Registry todavía no estaba encendido, `Register` reintenta hasta 5 veces cada 2 segundos informando cada intento en consola, y si tras los 5 intentos no obtiene respuesta, deja un aviso claro pero el nodo sigue funcionando sin apagarse.
2. **Descubrimiento dinámico antes de operar en el cliente:** en `EchoClient`, cuando `regOn=true` y `auto=0`, no usamos ningún puerto de servidor quemado en código. El método `discover()` ejecuta este flujo antes de presentar las opciones y después de cada operación:
   - Llama a `getServices()` en el Registry con deadline de 5 segundos.
   - Revisa qué servicios registrados coinciden con los prefijos que nuestro cliente sabe manejar (`services.Echo`, `services.Joke`, `services.Timer`, `services.RockPaperScissors` y `services.TaskManager`), descartando `services.Registry` o cualquier servicio ajeno.
   - Por cada servicio soportado que esté presente, consulta `findServers(metodoRepresentativo)` (por ejemplo `services.TaskManager/addTask` o `services.Timer/start`) para obtener todas las conexiones `host:port` y los nombres de los nodos activos.
   - Ordena las réplicas de forma determinista por host, puerto y nombre para presentar en pantalla una tabla numerada de pares `(servicio, nodo)` y permitir también refrescar en cualquier momento con la tecla `r`.
3. **Manejo del barrido de nodos vivos del Registry:** al inspeccionar el funcionamiento de `Registry.jar` observamos que cuando un nodo se apaga y había varios registrados, su verificación interna `checkAlive()` puede devolver un estado transitorio `UNKNOWN` mientras limpia el nodo caído, o devolver `isSuccess=false` cuando quedan cero nodos activos. Nuestro cliente contempla ambos casos reintentando de forma transparente ante `Status.Code.UNKNOWN` y mostrando un mensaje amigable cuando no quedan servicios registrados, sin confundirlo con una caída del Registry.

### 3.3. Algoritmo de Balanceo de Carga Round-Robin (C3)
Para repartir la carga de forma equitativa y verificable entre varias instancias de servidores, implementamos la opción **`a) Automatico (round-robin)`** dentro del menú con Registry:
1. Mantenemos en el cliente un mapa `EnumMap<SupportedService, Integer>` llamado `roundRobin`, que guarda un contador independiente por cada tipo de servicio (`Echo`, `Joke`, `Timer`, `RockPaperScissors` y `TaskManager`).
2. Cuando el usuario entra a la opción `a`, elige el servicio que desea usar (por ejemplo `TaskManager` o `Echo`, donde se muestra cuántos nodos activos lo ofrecen) e ingresa los datos de su solicitud.
3. El cliente toma la lista ordenada de las `N` réplicas disponibles para ese servicio, obtiene el turno actual incrementando el contador de ese servicio y calcula el índice con `pos = Math.floorMod(counter, nodes.size())`.
4. De esta manera la primera llamada va a la réplica 1 (`localhost:8001`), la segunda va a la réplica 2 (`localhost:8002`), la tercera a la réplica 3 (o vuelve a la 1 si hay dos nodos) y así sucesivamente.
5. Para que sea fácil comprobarlo tanto en pruebas como en el video, antes y después de ejecutar la llamada imprimimos explícitamente en consola el índice del turno y el nodo seleccionado, por ejemplo: `Round-robin TaskManager [nodo 2/2]: enviando peticion a nodo 'nodo2' (localhost:8002)` seguido de `[Peticion enviada a nodo 'nodo2' (localhost:8002)]`.

### 3.4. Detección de Fallos por Timeout y Tolerancia a Fallos / Failover (C4)
1. **Detección mediante deadlines:** cada stub bloqueante en `EchoClient` se invoca aplicando `.withDeadlineAfter(5, TimeUnit.SECONDS)`. Nunca dejamos una llamada bloqueada indefinidamente esperando a un servidor colgado o desconectado.
2. **Captura y diagnóstico:** si el nodo elegido (ya sea por número directo o por turno de Round-Robin) se apagó o no contesta dentro de los 5 segundos, gRPC lanza `StatusRuntimeException` con código `UNAVAILABLE` o `DEADLINE_EXCEEDED`. El método `handleRpcError` captura la excepción, marca el flag `nodeFailed = true` y muestra en consola `El nodo host:puerto no responde`.
3. **Reenvío a un servidor alternativo sin perder la operación:** como refactorizamos todos los submenús (`buildAction`, `jokeMenu`, `timerMenu`, `rpsMenu`, `taskMenu`) para que capturen primero los datos del usuario y devuelvan una acción reutilizable (`Consumer<EchoClient>`), el método `executeWithFailover` conserva intacta la solicitud original. Al fallar el primer nodo:
   - Registra la dirección caída en un conjunto `failed` para no volver a intentarla.
   - Ofrece reintentar en otro nodo que brinde el mismo servicio.
   - Vuelve a consultar en vivo al Registry mediante `findServers()` para obtener las réplicas supervivientes, salta cualquier dirección que ya haya fallado y ejecuta la misma petición sobre el siguiente nodo disponible.
   - Si el nodo alternativo responde, completa la operación con éxito e indica qué nodo terminó atendiendo la solicitud. Si ningún nodo queda vivo, informa al usuario y regresa al menú principal sin cerrar el programa.

---

## 4. Requisitos Previos y Compilación

Para compilar y correr el proyecto en nuestra máquina necesitaremos:
- **JDK 21** instalado y configurado en la variable de entorno `JAVA_HOME`.
- **Gradle 9** disponible en la terminal.

Antes de arrancar cualquiera de los programas por primera vez, abriremos una terminal en la carpeta raíz del proyecto y ejecutaremos la generación de clases Protobuf y la compilación completa con:

```bash
gradle build
```

Si en algún momento queremos regenerar únicamente las clases Java a partir de los archivos `.proto`, ejecutaremos:

```bash
gradle generateProto
```

> **Nota importante si usamos PowerShell en Windows:** PowerShell interpreta el signo `=` en los argumentos `-P` como separación de parámetros si no lleva comillas. Por eso, si ejecutamos los comandos en PowerShell escribiremos por ejemplo `gradle runNode "-PregOn=true" "-PservicePort=8001"`. Si usamos CMD, Git Bash o Linux/macOS podemos escribirlos con o sin comillas indistintamente. Además, al usar el cliente interactivo recomendamos añadir `--console=plain` para que la barra de progreso de Gradle no se mezcle con el menú.

---

## 5. Guía Paso a Paso de Ejecución

A continuación explicamos cómo ejecutar cada modalidad del proyecto exactamente en el orden de las tareas.

### Propiedades configurables en Gradle
En `build.gradle` disponemos de estas propiedades con sus respectivos valores por defecto:
- `serviceHost`: dirección del nodo servidor (por defecto `localhost`).
- `servicePort`: puerto donde escucha el nodo servidor (por defecto `8000`).
- `registryHost`: dirección donde corre el Registry (por defecto `localhost`).
- `grpcPort`: puerto gRPC del Registry (por defecto `9002`).
- `protobufPort` y `jsonPort`: puertos secundarios del Registry (por defecto `9000` y `9001`).
- `nodeName`: nombre identificador del nodo al registrarse (por defecto `test`).
- `message`: texto inicial usado en la prueba de Echo del modo automático (por defecto `Hello you`).
- `regOn`: activa o desactiva el uso del Registry con `true` o `false` (por defecto `false`).
- `auto`: `0` para menú interactivo por consola, `1` para modo automático de pruebas (por defecto `0`).

---

### Escenario A: Ejecución Local Directa sin Registry (Tareas 1 y 2)

En este primer escenario probaremos un nodo y un cliente hablando directamente entre sí en `localhost:8000` con los valores predeterminados (`regOn=false`).

1. **Inicializar el nodo servidor:** abriremos una primera terminal y ejecutaremos:
   ```bash
   gradle runNode
   ```
   Veremos en consola la lista de todos los métodos cargados (`Echo`, `Joke`, `Timer`, `RockPaperScissors`, `TaskManager`) y el mensaje `Server running ...`.

2. **Ejecutar el cliente en modo interactivo (menú):** abriremos una segunda terminal y ejecutaremos:
   ```bash
   gradle --console=plain runClient
   ```
   Aparecerá el menú con las opciones `1) Echo`, `2) Joke`, `3) Timer`, `4) Piedra-Papel-Tijera`, `5) Gestor de tareas (TaskManager)` y `0) Salir`. Desde ahí podremos crear tareas por usuario, iniciar y cerrar cronómetros o jugar varias partidas y revisar el leaderboard.

3. **Ejecutar el cliente en modo automático (`-Pauto=1`):** en la segunda terminal ejecutaremos:
   ```bash
   gradle --console=plain runClient "-Pauto=1"
   ```
   Si queremos cambiar también el mensaje de prueba del Echo, haremos:
   ```bash
   gradle --console=plain runClient "-Pauto=1" "-Pmessage=Probando todo el sistema"
   ```
   El cliente correrá sin pedir nada por teclado todas las pruebas de `Echo`, `Joke`, `Timer` (incluyendo inicio duplicado, nombre vacío, consulta, listado y cierre), `RockPaperScissors` (varias partidas y tabla de posiciones) y `TaskManager` (creación de 3 tareas con distintas prioridades, listado general, completar una tarea, intento de completarla dos veces, id inexistente, título vacío y filtros de pendientes y hechas).

---

### Escenario B: Red Distribuida con Registry, Múltiples Nodos y Balanceo Round-Robin (Tarea 3 - C2 y C3)

Ahora levantaremos la arquitectura distribuida completa con el servidor Registry y dos nodos servidores distintos corriendo al mismo tiempo. Necesitaremos abrir **4 terminales** en la carpeta del proyecto:

1. **Terminal 1 - Inicializar el Registry:** primero deberemos levantar el Registry para que escuche registros en el puerto gRPC `9002`:
   ```bash
   gradle runRegistry
   ```
   (También funciona el alias `gradle runRegistryServer`).

2. **Terminal 2 - Levantar el primer nodo (`nodo1` en el puerto `8001`):** ejecutaremos:
   ```bash
   gradle runNode "-PservicePort=8001" "-PnodeName=nodo1" "-PregOn=true"
   ```
   Al cabo de un segundo veremos en consola:
   `[Register] Nodo 'nodo1' registrado en localhost:9002 como localhost:8001`.

3. **Terminal 3 - Levantar el segundo nodo (`nodo2` en el puerto `8002`):** ejecutaremos:
   ```bash
   gradle runNode "-PservicePort=8002" "-PnodeName=nodo2" "-PregOn=true"
   ```
   Veremos igualmente la confirmación de registro como `localhost:8002`. Si queremos sumar un tercer nodo en el puerto `8003`, basta con abrir otra terminal cambiando `servicePort=8003` y `nodeName=nodo3`.

4. **Terminal 4 - Iniciar el cliente conectado al Registry:** ejecutaremos:
   ```bash
   gradle --console=plain runClient "-PregOn=true"
   ```
   Veremos que el cliente consulta al Registry y despliega las 10 combinaciones numeradas `(servicio, nodo)` repartidas entre `nodo1` (`localhost:8001`) y `nodo2` (`localhost:8002`), además de las opciones `a) Automatico (round-robin)`, `r) Refrescar lista` y `0) Salir`.

5. **Probar selección directa y balanceo Round-Robin:**
   - Si escribimos un número de la lista (por ejemplo el correspondiente a `TaskManager - nodo 'nodo2' localhost:8002`), la petición irá exclusivamente a esa instancia.
   - Si escribimos `a`, elegimos un servicio (por ejemplo `1` para `Echo` o `5` para `TaskManager`) y repetimos la operación varias veces seguidas, comprobaremos en consola cómo la primera solicitud es atendida por `nodo1 (localhost:8001)`, la segunda pasa automáticamente a `nodo2 (localhost:8002)`, la tercera regresa a `nodo1 (localhost:8001)` y así sucesivamente.

---

### Escenario C: Prueba de Tolerancia a Fallos y Reintento en Vivo (Tarea 3 - C4)

Con las terminales del Escenario B encendidas y el menú del cliente abierto en la Terminal 4 mostrando en pantalla tanto a `nodo1` como a `nodo2`, haremos lo siguiente para comprobar la tolerancia a fallos:

1. **Simular la caída de un servidor:** iremos a la **Terminal 2** (donde corre `nodo1` en el puerto `8001`) y lo detendremos con `Ctrl + C`, sin refrescar todavía el menú del cliente.
2. **Invocar al nodo recién caído:** en la **Terminal 4** del cliente elegiremos un número que apunte a `nodo1` (por ejemplo `1) Echo - nodo 'nodo1' localhost:8001`, o mediante `a` cuando sea el turno de `nodo1`) e ingresaremos los datos que nos pida el submenú.
3. **Verificar detección y failover:**
   - El cliente intentará conectarse a `localhost:8001` y detectará inmediatamente el fallo mostrando `El nodo localhost:8001 no responde`.
   - Nos preguntará si deseamos reintentar con otro nodo que ofrezca ese mismo servicio (`s/n`). Al responder `s`, el cliente consultará en vivo al Registry mediante `findServers`, descartará el nodo caído y reenviará automáticamente nuestra misma petición hacia `nodo2` (`localhost:8002`), mostrándonos la respuesta exitosa sin habernos hecho volver a escribir los datos.
   - Al regresar de forma automática al menú principal, veremos que la lista refrescada ya muestra únicamente las entradas de `nodo2`.

### Prueba adicional: Arranque de un Nodo con el Registry apagado
Si apagamos el Registry y levantamos un nodo con `gradle runNode "-PservicePort=8005" "-PnodeName=nodo5" "-PregOn=true"`, veremos en la consola del nodo los 5 intentos espaciados por 2 segundos (`[Register] No se pudo contactar el Registry (intento 1/5)` hasta `5/5`). Si encendemos el Registry antes de que terminen los intentos, el nodo se registrará solo en el siguiente reintento. Si no lo encendemos, imprimirá el aviso final y el nodo quedará igualmente operativo aceptando clientes directos en el puerto `8005`.
