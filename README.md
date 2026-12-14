# Sistema Distribuido en gRPC con Registro Dinámico, Balanceo Round-Robin y Tolerancia a Fallos

Autor: Jorge Carrillo Moran Gabriel  
Materia: Sistemas Distribuidos, UIDE

En este trabajo desarrollamos un sistema distribuido cliente-servidor en Java 21 con Gradle 9 empleando gRPC y Protocol Buffers (`proto3`). Empezamos levantando servicios locales entre un nodo servidor y un cliente por consola, luego diseñamos e integramos nuestro propio servicio de gestión de tareas, y finalmente armamos una red dinámica donde varios nodos servidores se registran en un servidor central (`Registry`) mientras el cliente descubre los servicios disponibles en vivo, reparte las peticiones con Round-Robin y se recupera solo cuando algún nodo deja de responder.

---

## Video Demostrativo (Screencast)

- Enlace al screencast: https://youtu.be/2cJYXOsEvUg

En el video mostramos paso a paso cómo compilamos el proyecto, cómo corremos el modo automático y el menú local, cómo levantamos el Registry junto con tres instancias de nodos en puertos distintos (`8001`, `8002` y `8003`), cómo el cliente reparte las solicitudes en orden secuencial con Round-Robin y qué ocurre cuando tumbamos un nodo en plena ejecución para comprobar que el cliente reintenta solo en otro nodo activo sin perder la operación.

---

## 1. Qué logramos hacer y qué dejamos fuera

Tal como se pide en las instrucciones de entrega, dejamos detallado qué partes implementamos por completo y cuáles no incluimos:

### Lo que logramos completar
1. En la **Tarea 1** dejamos funcionando los comandos base `gradle runNode` y `gradle runClient` con sus valores predeterminados (`localhost:8000` y `regOn=false`), sin tocar ningún archivo `.proto` original ni romper `Echo` ni `Joke`. De los cuatro servicios propuestos en los `.proto` implementamos dos completos: `Timer` (`TimerImpl.java`) y `RockPaperScissors` (`RockPaperScissorsImpl.java`). También reescribimos `EchoClient.java` para tener un menú por consola fácil de usar que valida cualquier dato mal ingresado y agregamos el modo automático (`-Pauto=1`) que prueba todos los servicios directo contra el nodo sin pasar por el Registry.
2. En la **Tarea 2** creamos nuestro propio servicio en `src/main/proto/services/taskmanager.proto` y lo programamos en `TaskManagerImpl.java`. Es un gestor de tareas por usuario que cumple las cuatro condiciones pedidas en la guía: tiene tres métodos distintos (`addTask`, `listTasks` y `completeTask`), todos reciben parámetros de entrada, cada método devuelve un tipo de respuesta diferente y `listTasks` incluye un campo repetido (`repeated Task tasks`) junto con el total de tareas pendientes del usuario (`pendingCount`). Lo sumamos tanto a la opción 5 del menú como al recorrido del modo automático.
3. En la **Tarea 3** (y criterios **C1, C2, C3 y C4** de la rúbrica) conectamos toda la red con `Registry.jar` sobre gRPC:
   - Programamos `Register.java` para que al levantar un nodo con `-PregOn=true` se registre solo en el Registry, reintentando hasta 5 veces cada 2 segundos si el Registry tarda en arrancar y manteniendo el nodo encendido aunque el Registry no aparezca.
   - Adaptamos `EchoClient.java` para que cuando corremos con `-PregOn=true` consulte al Registry antes de mostrar las opciones y después de cada llamada, filtrando solo los cinco servicios que nuestro cliente soporta y operando con múltiples nodos al mismo tiempo.
   - Implementamos el algoritmo de balanceo **Round-Robin** en la opción `a` del menú para que distribuya las solicitudes en orden (`nodo1`, `nodo2`, `nodo3`, `nodo1`...) sin saltarse ni repetir réplicas, excluyendo las que caigan.
   - Implementamos **detección de fallos con timeout de 5 segundos y failover automático**: cuando un nodo elegido (ya sea por número o por Round-Robin) no responde, el cliente lo detecta, avisa en pantalla, vuelve a consultar `findServers` en el Registry y reenvía automáticamente la misma petición con los datos que ya habíamos escrito hacia otro nodo vivo, indicando al final qué nodo nos atendió.

### Lo que no implementamos
1. De los cuatro archivos `.proto` opcionales que venían en la Tarea 1 (`timer`, `rockpaperscissors`, `weather` y `hometowns`), donde debíamos escoger al menos dos, no implementamos `weather.proto` ni `hometowns.proto` porque elegimos `timer.proto` y `rockpaperscissors.proto`.
2. Tampoco usamos los puertos de sockets JSON (`9001`) ni Protobuf puro (`9000`) que levanta `Registry.jar`, porque toda la práctica trabaja únicamente con el puerto gRPC (`9002`).
3. Cada nodo guarda sus datos en memoria y no los comparte con los demás, así que una tarea creada en `nodo1` no existe en `nodo2` y todo se reinicia si apagamos el nodo.

---

## 2. Arquitectura del Proyecto y Archivos Principales

El sistema se divide en tres partes que conversan por gRPC sobre HTTP/2: el servidor `Registry` (que viene en `lib/Registry.jar` y escucha por defecto en el puerto `9002`), una o varias instancias de `Node` (nuestros servidores de aplicaciones, por ejemplo en los puertos `8001`, `8002` y `8003`) y el cliente `EchoClient`.

El flujo cuando trabajamos en red funciona así:
1. Primero levantamos el `Registry` en `localhost:9002`.
2. Luego levantamos varios procesos `Node` con `regOn=true` en distintos puertos. Cada nodo arranca su servidor gRPC y lanza su hilo `Register`, el cual llama a `register()` en el Registry. En ese instante el Registry se conecta de vuelta al nodo e invoca `RegistryAnswerImpl.getServices()` para anotar todos los métodos RPC que ofrece ese servidor.
3. Cuando abrimos `EchoClient` con `regOn=true`, el cliente consulta al Registry con `getServices()` y `findServers()` para armar la lista real de nodos activos.
4. En cada operación del usuario, el cliente abre un canal gRPC directo hacia el `host:port` del nodo elegido (o del nodo que toque por turno en Round-Robin), ejecuta la llamada con un tiempo límite de 5 segundos y cierra el canal al terminar. Si ese nodo cayó, busca otro nodo vivo en el Registry y completa ahí la solicitud sin interrumpirnos.

Dentro de `src/main/java/examples/grpcClient/` (paquete `example.grpcclient`) tenemos organizadas estas clases:
1. `Node.java`: levanta el servidor gRPC en el puerto indicado, registra todos los servicios junto con `RegistryAnswerImpl`, imprime los métodos cargados y dispara el hilo `Register` cuando `regOn` es `true`.
2. `Register.java`: hilo que intenta registrar el nodo en el Registry hasta 5 veces con pausas de 2 segundos e imprime el resultado de cada intento.
3. `RegistryAnswerImpl.java`: responde al Registry con la lista de métodos gRPC activos en el nodo para el registro inicial y las comprobaciones de vida (`checkAlive`).
4. `EchoImpl.java`: implementa `Echo.parrot`, devolviendo el mismo mensaje que envía el cliente.
5. `JokeImpl.java`: implementa `Joke.getJoke` y `Joke.setJoke` sobre una pila sincronizada de chistes en memoria, validando que no se agreguen textos vacíos.
6. `TimerImpl.java`: implementa `Timer` (`start`, `check`, `close` y `list`) midiendo el tiempo transcurrido con `System.nanoTime()`.
7. `RockPaperScissorsImpl.java`: implementa `RockPaperScissors` (`play` y `leaderboard`), jugando al azar contra el usuario y ordenando el ranking por diferencia entre partidas ganadas y perdidas.
8. `TaskManagerImpl.java`: implementa nuestro servicio propio `TaskManager` (`addTask`, `listTasks` y `completeTask`) para manejar listas de tareas con prioridades por cada usuario.
9. `EchoClient.java`: cliente por consola que reúne el menú local directo (`regOn=false`), el modo automático de pruebas (`auto=1`) y el modo distribuido con Registry, Round-Robin y failover automático (`regOn=true`).

---

## 3. Cómo Cumplimos Cada Punto Técnico de la Rúbrica (C1, C2, C3 y C4)

### 3.1. Implementación Base en gRPC, Concurrencia y Robustez (Criterio C1)
1. En el lado del servidor protegimos todos los métodos gRPC de `EchoImpl`, `JokeImpl`, `TimerImpl`, `RockPaperScissorsImpl` y `TaskManagerImpl` con bloques `try/catch`. Si un cliente manda un nombre en blanco, un ID de tarea que no existe, un cronómetro repetido o un valor `UNRECOGNIZED` en un `enum`, el servidor nunca se cae ni lanza excepciones sin control: responde ordenadamente con `isSuccess = false` y explica la causa en el campo `error`.
2. Como varios clientes o llamadas pueden golpear al mismo nodo a la vez, cuidamos que todo el estado en memoria sea thread-safe:
   - En `TimerImpl` usamos un `ConcurrentHashMap<String, Long>` y `putIfAbsent` para que dos hilos no puedan crear el mismo timer al mismo tiempo.
   - En `RockPaperScissorsImpl` usamos un `ConcurrentHashMap` con contadores `AtomicInteger` para las victorias y derrotas de cada jugador y `SecureRandom` para elegir piedra, papel o tijera.
   - En `TaskManagerImpl` guardamos las tareas en un `ConcurrentHashMap<String, List<Task>>`, sincronizamos el acceso a la lista de cada usuario con `synchronized` y generamos los IDs con un `AtomicInteger` global que arranca en 1.
3. En el lado del cliente validamos toda lectura de teclado en `EchoClient`: si el usuario presiona Enter sin escribir nada, mete texto donde va un número, pone una opción fuera de rango o cierra la entrada (`readLine() == null`), mostramos un aviso claro en español y volvemos a preguntar (o salimos limpiamente si se cerró la consola). Nunca mostramos stacktraces ni nombres de excepciones de Java en pantalla, y cerramos todos los `ManagedChannel` dentro de bloques `finally` con `shutdownNow().awaitTermination(5, TimeUnit.SECONDS)`.

### 3.2. Registro Automático y Descubrimiento Dinámico con Múltiples Nodos (Criterio C2)
1. Cuando iniciamos un nodo con `-PregOn=true`, `Register.run()` arma el mensaje `Connection` con protocolo `Grpc`, el host, el puerto y el nombre del nodo, y llama a `blockingStub.withDeadlineAfter(5, TimeUnit.SECONDS).register(req)`. Si tiene éxito imprime en consola `[Register] Nodo 'nombre' registrado en regHost:regPort como serviceHost:servicePort`. Si el Registry está apagado o falla, imprime `[Register] No se pudo contactar el Registry (intento n/5)`, espera 2 segundos y vuelve a probar hasta 5 veces. Si después del quinto intento no hubo respuesta, avisa por consola y deja al `Node` trabajando normalmente.
2. En el cliente con `-PregOn=true` (y `auto=0`), nunca dejamos direcciones fijas de servidores. El método `discover()` consulta al Registry al arrancar, al pulsar `r` y automáticamente después de cada solicitud:
   - Primero llama a `getServices()` con deadline de 5 segundos.
   - De todos los métodos que devuelve el Registry, toma únicamente los cinco servicios que nuestro cliente implementa (`services.Echo`, `services.Joke`, `services.Timer`, `services.RockPaperScissors` y `services.TaskManager`) e ignora `services.Registry` o cualquier otro servicio desconocido.
   - Para cada servicio disponible llama a `findServers()` usando su método representativo (`services.Echo/parrot`, `services.Joke/getJoke`, `services.Timer/start`, `services.RockPaperScissors/play` y `services.TaskManager/addTask`) para traer todos los nodos vivos que lo ofrecen.
   - Si el Registry está caído al abrir el cliente o al refrescar con `r`, mostramos exactamente `No se pudo contactar el Registry` y dejamos reintentar con `r` o salir con `0` sin que el programa truene. También contemplamos el detalle interno de `Registry.jar` cuando limpia nodos caídos en `checkAlive()` (que puede lanzar un estado transitorio `UNKNOWN` o devolver `isSuccess=false` si quedan cero nodos registrados), manejándolo de forma transparente para el usuario.

### 3.3. Balanceo de Carga Secuencial con Round-Robin (Criterio C3)
En el menú con Registry agregamos la opción `a) Automatico (round-robin)`, que funciona de la siguiente manera:
1. Ordenamos todas las réplicas vivas de cada servicio con un comparador natural (`NODE_ORDER`) que ordena por nombre (`nodo1`, `nodo2`, `nodo3`...), luego por host y luego por puerto, de modo que el orden del anillo siempre sea fijo y coincida con el que vemos en pantalla.
2. Guardamos en un mapa `EnumMap<SupportedService, NodeEntry>` llamado `lastRoundRobin` cuál fue el último nodo que atendió con éxito cada servicio, y en un conjunto `deadNodes` los nodos que hayan dejado de responder.
3. Cada vez que pedimos una operación por Round-Robin, `nextRoundRobinNode` busca en la lista actual de nodos vivos el primer nodo que esté justo después del último que nos atendió, y cuando llega al final de la lista da la vuelta y vuelve al primero.
4. Gracias a recorrer el anillo respecto al último nodo atendido (en vez de usar un simple módulo que se desfasaría al cambiar la cantidad de servidores), con tres nodos vivos la secuencia es siempre `nodo1 -> nodo2 -> nodo3 -> nodo1...` sin saltar ni repetir ninguno. Y si por ejemplo `nodo2` se cae después de atender a `nodo1`, se excluye a `nodo2` y la secuencia sigue exactamente en `nodo3 -> nodo1 -> nodo3...`.
5. En cada llamada imprimimos a qué nodo se envía el turno y al terminar confirmamos en consola `Atendido por nodo 'nombre' (host:puerto)`.

### 3.4. Detección de Caídas por Timeout y Reintento Automático en Otro Nodo (Criterio C4)
1. Todas las llamadas gRPC del cliente llevan `.withDeadlineAfter(5, TimeUnit.SECONDS)` para detectar tanto nodos apagados al instante (`UNAVAILABLE`) como nodos colgados que tarden más de 5 segundos (`DEADLINE_EXCEEDED`).
2. Para no obligar al usuario a escribir dos veces sus datos cuando un servidor falla, nuestros submenús (`buildAction`, `jokeMenu`, `timerMenu`, `rpsMenu` y `taskMenu`) leen y validan primero las entradas por consola y construyen una acción `Consumer<EchoClient>` lista para ejecutarse sobre cualquier nodo.
3. Tanto si elegimos un nodo manualmente por su número como si entramos por Round-Robin (`opción a`), la llamada pasa por `executeWithFailover`:
   - Si el nodo elegido responde bien, imprime `Atendido por nodo 'X' (host:port)`.
   - Si falla con `UNAVAILABLE` o `DEADLINE_EXCEEDED`, no preguntamos `s/n` ni interrumpimos la operación: imprimimos de inmediato `El nodo host:puerto no responde. Reintentando automáticamente con otro nodo...`, marcamos ese nodo como fallido para no repetirlo, volvemos a consultar `findServers` en el Registry y probamos en orden de anillo con los demás nodos restantes reenviando exactamente los mismos datos que el usuario ya había ingresado.
   - Apenas uno de los nodos alternativos contesta, mostramos el resultado del servicio seguido de `Atendido por nodo 'X' (host:port)`. Si todos los nodos de ese servicio están caídos, mostramos `Ningún nodo disponible para el servicio X respondió. Volviendo al menú.` y regresamos al menú principal.

---

## 4. Requisitos e Inicialización del Proyecto

Para inicializar y correr el proyecto necesitamos tener instalado:
1. **JDK 21** configurado en `JAVA_HOME`.
2. **Gradle 9** en la ruta del sistema.

Primero abriremos una terminal en la carpeta raíz del proyecto y compilaremos todo (esto también genera automáticamente el código Java de todos los archivos `.proto`):

```bash
gradle build
```

Si en algún momento queremos correr únicamente la generación de código Protobuf, ejecutaremos:

```bash
gradle generateProto
```

Nota útil para Windows con PowerShell: en PowerShell conviene escribir las propiedades `-P` entre comillas dobles (por ejemplo `"-PregOn=true"`), porque PowerShell corta los argumentos que llevan el signo `=`. En CMD, Git Bash, Linux o macOS funcionan igual con o sin comillas. También recomendamos agregar `--console=plain` al ejecutar `runClient` para que la barra de carga de Gradle no estorbe la lectura del menú.

### Parámetros disponibles en `build.gradle`
- `serviceHost`: host del nodo cuando nos conectamos directo o al levantarlo (por defecto `localhost`).
- `servicePort`: puerto del nodo servidor (por defecto `8000`).
- `registryHost`: host donde escucha el Registry (por defecto `localhost`).
- `grpcPort`: puerto gRPC del Registry (por defecto `9002`).
- `nodeName`: nombre con el que se identifica el nodo (por defecto `test`).
- `message`: frase que usa la prueba inicial de Echo en el modo automático (por defecto `Hello you`).
- `regOn`: `false` para modo directo sin Registry, `true` para registrar nodos y usar descubrimiento en el cliente (por defecto `false`).
- `auto`: `0` para usar el menú interactivo, `1` para correr la secuencia automática sin intervención del usuario (por defecto `0`).

---

## 5. Cómo Ejecutar Cada Programa y Probar Todas las Partes

### Parte 1: Modo Local Directo sin Registry (Tareas 1 y 2)

1. Para inicializar el servidor local con los valores por defecto (`localhost:8000` y `regOn=false`), abriremos una primera terminal y ejecutaremos:
   ```bash
   gradle runNode
   ```
   Esperaremos a ver en pantalla los métodos de `Echo`, `Joke`, `Timer`, `RockPaperScissors` y `TaskManager` seguidos de `Server running ...`.

2. Para probar el menú interactivo directo, abriremos una segunda terminal y ejecutaremos:
   ```bash
   gradle --console=plain runClient
   ```
   Ahí podremos entrar a cualquiera de las 5 opciones del menú (`Echo`, `Joke`, `Timer`, `Piedra-Papel-Tijera` y `Gestor de tareas`), probar entradas vacías o letras para comprobar que valida todo sin romperse, y salir con `0`.

3. Para correr el modo automático completo (que llama directo a `localhost:8000` sin usar el Registry), en la segunda terminal ejecutaremos:
   ```bash
   gradle --console=plain runClient "-Pauto=1"
   ```
   Si queremos pasarle otro mensaje inicial o apuntar a otro puerto, haremos por ejemplo:
   ```bash
   gradle --console=plain runClient "-PservicePort=8000" "-Pauto=1" "-Pmessage=Hola desde modo auto"
   ```
   Veremos cómo se ejecutan en orden todas las pruebas de `Echo`, `Joke`, `Timer` (crear, intentar duplicar, nombre vacío, consultar, listar y cerrar), `RockPaperScissors` (varias jugadas, error por nombre vacío y tabla de posiciones) y `TaskManager` (3 tareas para `ana` con prioridades alta, baja y media, listado completo, completar una tarea, intentar completarla otra vez, probar un ID que no existe, probar título vacío y listar pendientes y hechas).

---

### Parte 2: Red con Registry, Múltiples Nodos y Balanceo Round-Robin (Tarea 3 - C2 y C3)

Para montar la red completa con tres réplicas activas abriremos **5 terminales** en la carpeta del proyecto:

1. **Terminal 1 (Registry):** primero deberemos inicializar el servidor de registro ejecutando:
   ```bash
   gradle runRegistry
   ```
   (También podemos llamarlo con `gradle runRegistryServer`). Quedará escuchando peticiones gRPC en `localhost:9002`.

2. **Terminal 2 (`nodo1` en puerto `8001`):** levantaremos la primera instancia ejecutando:
   ```bash
   gradle runNode "-PservicePort=8001" "-PnodeName=nodo1" "-PregOn=true"
   ```
   Veremos el mensaje `[Register] Nodo 'nodo1' registrado en localhost:9002 como localhost:8001`.

3. **Terminal 3 (`nodo2` en puerto `8002`):** levantaremos la segunda instancia ejecutando:
   ```bash
   gradle runNode "-PservicePort=8002" "-PnodeName=nodo2" "-PregOn=true"
   ```

4. **Terminal 4 (`nodo3` en puerto `8003`):** levantaremos la tercera instancia ejecutando:
   ```bash
   gradle runNode "-PservicePort=8003" "-PnodeName=nodo3" "-PregOn=true"
   ```

5. **Terminal 5 (Cliente con Registry):** iniciaremos el cliente conectado al Registry ejecutando:
   ```bash
   gradle --console=plain runClient "-PregOn=true"
   ```
   El cliente consultará al Registry y nos mostrará la lista numerada con los 5 servicios soportados multiplicados por los 3 nodos (`nodo1`, `nodo2` y `nodo3`), junto con `a) Automatico (round-robin)`, `r) Refrescar lista` y `0) Salir`.

6. **Cómo comprobar el Round-Robin:**
   - En la Terminal 5 escribiremos `a`, elegiremos por ejemplo `1` (`Echo`) o `5` (`TaskManager`) y haremos cuatro llamadas seguidas.
   - Veremos en pantalla que la primera sale con `Atendido por nodo 'nodo1' (localhost:8001)`, la segunda con `Atendido por nodo 'nodo2' (localhost:8002)`, la tercera con `Atendido por nodo 'nodo3' (localhost:8003)` y la cuarta vuelve exactamente a `Atendido por nodo 'nodo1' (localhost:8001)`.

---

### Parte 3: Cómo Probar la Tolerancia a Fallos y el Registry Caído (Tarea 3 - C4)

Aprovechando las terminales abiertas de la Parte 2, haremos tres pruebas rápidas para verificar la tolerancia a fallos:

1. **Caída de un nodo durante Round-Robin o selección directa:**
   - Con el menú del cliente ya visible en la Terminal 5, iremos a la **Terminal 3** (donde corre `nodo2` en `8002`) y lo apagaremos con `Ctrl + C`.
   - En la Terminal 5 haremos una llamada que apunte a `nodo2` (ya sea eligiendo su número directo en la lista o entrando con `a` cuando sea el turno de `nodo2`) y escribiremos los datos del servicio.
   - Veremos al instante:
     `El nodo localhost:8002 no responde. Reintentando automáticamente con otro nodo...`
   - Sin volver a pedirnos los datos ni preguntarnos nada, el cliente consultará `findServers` en el Registry, saltará `localhost:8002`, ejecutará la operación en `nodo3` e imprimirá `Atendido por nodo 'nodo3' (localhost:8003)`. Si seguimos haciendo llamadas con `a`, comprobaremos que la rotación continúa limpia solo entre `nodo1` y `nodo3` (`nodo1 -> nodo3 -> nodo1...`).

2. **Caída del Registry con el cliente abierto:**
   - Iremos a la **Terminal 1** y detendremos el Registry con `Ctrl + C`.
   - En la Terminal 5 presionaremos `r` para refrescar (o abriremos un cliente nuevo con `gradle --console=plain runClient "-PregOn=true"`).
   - Veremos en pantalla `No se pudo contactar el Registry` sin ninguna excepción de Java, permitiéndonos volver a intentar con `r` cuando lo encendamos de nuevo o salir con `0`.

3. **Arranque de un nodo cuando el Registry está apagado:**
   - Con el Registry apagado, ejecutaremos en otra terminal `gradle runNode "-PservicePort=8005" "-PnodeName=nodo5" "-PregOn=true"`.
   - Veremos los cinco intentos cada 2 segundos (`[Register] No se pudo contactar el Registry (intento 1/5)` hasta `5/5`). Si prendemos el Registry a mitad de los intentos se registrará solo, y si no lo prendemos mostrará el aviso final y el servidor seguirá corriendo sin caerse.
