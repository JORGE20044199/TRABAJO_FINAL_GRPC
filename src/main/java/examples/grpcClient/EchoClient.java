package example.grpcclient;

import com.google.protobuf.Empty;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import service.*;

public class EchoClient {
  private static final long DEADLINE_SECONDS = 5;
  private static final int MAX_JOKES = 50;

  private final EchoGrpc.EchoBlockingStub blockingStub;
  private final JokeGrpc.JokeBlockingStub blockingStub2;
  private final RegistryGrpc.RegistryBlockingStub blockingStub3;
  private final TimerGrpc.TimerBlockingStub timerStub;
  private final RockPaperScissorsGrpc.RockPaperScissorsBlockingStub rpsStub;
  private final TaskManagerGrpc.TaskManagerBlockingStub taskStub;

  private BufferedReader reader;
  private String nodeAddress;
  private boolean nodeFailed;
  private boolean otherRpcError;
  private String registryAddress = "";
  private final Map<SupportedService, NodeEntry> lastRoundRobin = new EnumMap<>(SupportedService.class);
  private final Set<String> deadNodes = new HashSet<>();

  private static int compareNatural(String a, String b) {
    int ia = 0;
    int ib = 0;
    int na = a.length();
    int nb = b.length();
    while (ia < na && ib < nb) {
      char ca = a.charAt(ia);
      char cb = b.charAt(ib);
      if (Character.isDigit(ca) && Character.isDigit(cb)) {
        int sa = ia;
        while (ia < na && Character.isDigit(a.charAt(ia))) {
          ia++;
        }
        int sb = ib;
        while (ib < nb && Character.isDigit(b.charAt(ib))) {
          ib++;
        }
        int za = sa;
        while (za < ia - 1 && a.charAt(za) == '0') {
          za++;
        }
        int zb = sb;
        while (zb < ib - 1 && b.charAt(zb) == '0') {
          zb++;
        }
        int lenA = ia - za;
        int lenB = ib - zb;
        if (lenA != lenB) {
          return Integer.compare(lenA, lenB);
        }
        for (int k = 0; k < lenA; k++) {
          char da = a.charAt(za + k);
          char db = b.charAt(zb + k);
          if (da != db) {
            return Character.compare(da, db);
          }
        }
      } else {
        if (ca != cb) {
          return Character.compare(ca, cb);
        }
        ia++;
        ib++;
      }
    }
    return Integer.compare(na - ia, nb - ib);
  }

  private static final Comparator<NodeEntry> NODE_ORDER = (a, b) -> {
    int byName = compareNatural(a.name, b.name);
    if (byName != 0) {
      return byName;
    }
    int byHost = a.host.compareTo(b.host);
    if (byHost != 0) {
      return byHost;
    }
    return Integer.compare(a.port, b.port);
  };

  private enum AttemptResult {
    SUCCESS,
    NODE_DOWN,
    OTHER_ERROR
  }

  private enum SupportedService {
    ECHO("Echo", "services.Echo", "services.Echo/parrot", 1),
    JOKE("Joke", "services.Joke", "services.Joke/getJoke", 2),
    TIMER("Timer", "services.Timer", "services.Timer/start", 3),
    RPS("RockPaperScissors", "services.RockPaperScissors", "services.RockPaperScissors/play", 4),
    TASKS("TaskManager", "services.TaskManager", "services.TaskManager/addTask", 5);

    final String label;
    final String prefix;
    final String method;
    final int option;

    SupportedService(String label, String prefix, String method, int option) {
      this.label = label;
      this.prefix = prefix;
      this.method = method;
      this.option = option;
    }
  }

  private static final class NodeEntry {
    final SupportedService service;
    final String name;
    final String host;
    final int port;

    NodeEntry(SupportedService service, String name, String host, int port) {
      this.service = service;
      this.name = name == null || name.isEmpty() ? "?" : name;
      this.host = host;
      this.port = port;
    }

    String address() {
      return host + ":" + port;
    }
  }

  public EchoClient(Channel channel, Channel regChannel) {
    blockingStub = channel == null ? null : EchoGrpc.newBlockingStub(channel);
    blockingStub2 = channel == null ? null : JokeGrpc.newBlockingStub(channel);
    timerStub = channel == null ? null : TimerGrpc.newBlockingStub(channel);
    rpsStub = channel == null ? null : RockPaperScissorsGrpc.newBlockingStub(channel);
    taskStub = channel == null ? null : TaskManagerGrpc.newBlockingStub(channel);
    blockingStub3 = regChannel == null ? null : RegistryGrpc.newBlockingStub(regChannel);
  }

  private EchoGrpc.EchoBlockingStub echo() {
    return blockingStub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private JokeGrpc.JokeBlockingStub joke() {
    return blockingStub2.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private TimerGrpc.TimerBlockingStub timer() {
    return timerStub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private RockPaperScissorsGrpc.RockPaperScissorsBlockingStub rps() {
    return rpsStub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private TaskManagerGrpc.TaskManagerBlockingStub tasks() {
    return taskStub.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private RegistryGrpc.RegistryBlockingStub registry() {
    return blockingStub3.withDeadlineAfter(DEADLINE_SECONDS, TimeUnit.SECONDS);
  }

  private void handleRpcError(StatusRuntimeException e) {
    Status.Code code = e.getStatus().getCode();
    if (code == Status.Code.UNAVAILABLE || code == Status.Code.DEADLINE_EXCEEDED) {
      nodeFailed = true;
      if (nodeAddress == null) {
        if (code == Status.Code.DEADLINE_EXCEEDED) {
          System.out.println("No se pudo conectar con el nodo (tiempo de espera agotado)");
        } else {
          System.out.println("No se pudo conectar con el nodo");
        }
      }
      return;
    }
    otherRpcError = true;
    if (code == Status.Code.UNIMPLEMENTED) {
      System.out.println("El nodo no ofrece este servicio");
    } else {
      System.out.println("El servidor no pudo procesar la solicitud.");
    }
  }

  private static void handleUnexpected(Exception e) {
    System.out.println("No se pudo completar la operacion.");
  }

  public void askServerToParrot(String message) {
    try {
      ServerResponse response = echo().parrot(ClientRequest.newBuilder().setMessage(message).build());
      System.out.println("Respuesta del servidor: " + response.getMessage());
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void askForJokes(int num) {
    try {
      JokeRes response = joke().getJoke(JokeReq.newBuilder().setNumber(num).build());
      System.out.println("Chistes recibidos:");
      if (response.getJokeCount() == 0) {
        System.out.println("--- (ninguno)");
      }
      for (String j : response.getJokeList()) {
        System.out.println("--- " + j);
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void setJoke(String text) {
    try {
      JokeSetRes response = joke().setJoke(JokeSetReq.newBuilder().setJoke(text).build());
      if (response.getOk()) {
        System.out.println("Chiste agregado correctamente"
            + (response.getMessage().isEmpty() ? "" : ": " + response.getMessage()));
      } else {
        System.out.println("El servidor rechazo el chiste"
            + (response.getMessage().isEmpty() ? "" : ": " + response.getMessage()));
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  private static void printTimerResponse(String action, TimerResponse response) {
    if (response.getIsSuccess()) {
      Time t = response.getTimer();
      System.out.println(String.format(Locale.US, "OK [%s] timer '%s': %.3f segundos",
          action, t.getName(), t.getSecondsPassed()));
    } else {
      System.out.println("Error [" + action + "]: " + response.getError());
    }
  }

  public void timerStart(String name) {
    try {
      printTimerResponse("start", timer().start(TimerRequest.newBuilder().setName(name).build()));
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void timerCheck(String name) {
    try {
      printTimerResponse("check", timer().check(TimerRequest.newBuilder().setName(name).build()));
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void timerClose(String name) {
    try {
      printTimerResponse("close", timer().close(TimerRequest.newBuilder().setName(name).build()));
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void timerList() {
    try {
      TimerList list = timer().list(Empty.getDefaultInstance());
      if (list.getTimersCount() == 0) {
        System.out.println("No hay timers activos");
        return;
      }
      System.out.println("Timers activos:");
      for (Time t : list.getTimersList()) {
        System.out.println(String.format(Locale.US, "--- %s: %.3f segundos", t.getName(), t.getSecondsPassed()));
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void rpsPlay(String name, PlayReq.Played play) {
    try {
      PlayRes res = rps().play(PlayReq.newBuilder().setName(name).setPlay(play).build());
      if (res.getIsSuccess()) {
        System.out.println(res.getMessage() + (res.getWin() ? " [GANASTE]" : ""));
      } else {
        System.out.println("Error: " + res.getError());
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void rpsLeaderboard() {
    try {
      LeaderboardRes res = rps().leaderboard(Empty.getDefaultInstance());
      if (!res.getIsSuccess()) {
        System.out.println("Error: " + res.getError());
        return;
      }
      if (res.getLeaderboardCount() == 0) {
        System.out.println("El leaderboard esta vacio");
        return;
      }
      System.out.println(String.format("%-5s %-20s %6s %6s", "Rank", "Nombre", "Wins", "Lost"));
      for (LeaderboardEntry entry : res.getLeaderboardList()) {
        System.out.println(String.format("%-5d %-20s %6d %6d",
            entry.getRank(), entry.getName(), entry.getWins(), entry.getLost()));
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  private static String priorityLabel(TaskPriority p) {
    switch (p) {
      case PRIORITY_LOW:
        return "Baja";
      case PRIORITY_MEDIUM:
        return "Media";
      case PRIORITY_HIGH:
        return "Alta";
      default:
        return "Desconocida";
    }
  }

  private static String formatTask(Task t) {
    return String.format("#%-4d %-30s Prioridad: %-6s Estado: %s",
        t.getId(), t.getTitle(), priorityLabel(t.getPriority()), t.getDone() ? "Hecha" : "Pendiente");
  }

  public void addTask(String owner, String title, TaskPriority priority) {
    try {
      AddTaskRes res = tasks().addTask(AddTaskReq.newBuilder()
          .setOwner(owner).setTitle(title).setPriority(priority).build());
      if (res.getIsSuccess()) {
        System.out.println("Tarea creada: " + formatTask(res.getTask()));
      } else {
        System.out.println("Error: " + res.getError());
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void listTasks(String owner, TaskFilter filter) {
    try {
      ListTasksRes res = tasks().listTasks(ListTasksReq.newBuilder().setOwner(owner).setFilter(filter).build());
      if (!res.getIsSuccess()) {
        System.out.println("Error: " + res.getError());
        return;
      }
      if (res.getTasksCount() == 0) {
        System.out.println("No hay tareas para mostrar");
      } else {
        System.out.println("Tareas de '" + owner + "':");
        for (Task t : res.getTasksList()) {
          System.out.println("--- " + formatTask(t));
        }
      }
      System.out.println("Total de pendientes: " + res.getPendingCount());
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void completeTask(String owner, int id) {
    try {
      CompleteTaskRes res = tasks().completeTask(CompleteTaskReq.newBuilder().setOwner(owner).setId(id).build());
      if (res.getIsSuccess()) {
        System.out.println("Tarea completada: " + formatTask(res.getTask()));
      } else {
        System.out.println("Error: " + res.getError());
      }
    } catch (StatusRuntimeException e) {
      handleRpcError(e);
    } catch (Exception e) {
      handleUnexpected(e);
    }
  }

  public void getServices() {
    try {
      System.out.println(registry().getServices(GetServicesReq.newBuilder().build()));
    } catch (StatusRuntimeException e) {
      System.out.println("No se pudo contactar el Registry");
    } catch (Exception e) {
      System.out.println("No se pudo contactar el Registry");
    }
  }

  public void findServer(String name) {
    try {
      System.out.println(registry().findServer(FindServerReq.newBuilder().setServiceName(name).build()));
    } catch (StatusRuntimeException e) {
      System.out.println("No se pudo contactar el Registry");
    } catch (Exception e) {
      System.out.println("No se pudo contactar el Registry");
    }
  }

  public void findServers(String name) {
    try {
      System.out.println(registry().findServers(FindServersReq.newBuilder().setServiceName(name).build()));
    } catch (StatusRuntimeException e) {
      System.out.println("No se pudo contactar el Registry");
    } catch (Exception e) {
      System.out.println("No se pudo contactar el Registry");
    }
  }

  private static final class InputClosedException extends Exception {
    InputClosedException() {
      super("Entrada cerrada");
    }
  }

  private String readLine(String prompt) throws InputClosedException {
    System.out.print(prompt);
    System.out.flush();
    String line;
    try {
      line = reader.readLine();
    } catch (IOException e) {
      throw new InputClosedException();
    }
    if (line == null) {
      throw new InputClosedException();
    }
    return line.trim();
  }

  private String readNonEmpty(String prompt) throws InputClosedException {
    while (true) {
      String line = readLine(prompt);
      if (!line.isEmpty()) {
        return line;
      }
      System.out.println("La entrada no puede estar vacia, intenta de nuevo.");
    }
  }

  private int readInt(String prompt, int min, int max) throws InputClosedException {
    while (true) {
      String line = readLine(prompt);
      if (line.isEmpty()) {
        System.out.println("Debes ingresar un numero.");
        continue;
      }
      try {
        int value = Integer.parseInt(line);
        if (value < min || value > max) {
          System.out.println("El numero debe estar entre " + min + " y " + max + ".");
          continue;
        }
        return value;
      } catch (NumberFormatException e) {
        System.out.println("'" + line + "' no es un numero valido.");
      }
    }
  }

  private void runMenu() {
    reader = new BufferedReader(new InputStreamReader(System.in));
    try {
      while (true) {
        System.out.println();
        System.out.println("===== MENU =====");
        System.out.println("1) Echo");
        System.out.println("2) Joke (pedir/agregar)");
        System.out.println("3) Timer (start/check/close/list)");
        System.out.println("4) Piedra-Papel-Tijera (jugar/leaderboard)");
        System.out.println("5) Gestor de tareas (TaskManager)");
        System.out.println("0) Salir");
        int option = readInt("Opcion: ", 0, 5);
        if (option == 0) {
          System.out.println("Hasta luego.");
          return;
        }
        Consumer<EchoClient> action = buildAction(option);
        if (action != null) {
          action.accept(this);
        }
      }
    } catch (InputClosedException e) {
      System.out.println();
      System.out.println("Entrada cerrada, saliendo del cliente.");
    }
  }

  private Consumer<EchoClient> buildAction(int serviceOption) throws InputClosedException {
    switch (serviceOption) {
      case 1: {
        String msg = readNonEmpty("Mensaje para el echo: ");
        return c -> c.askServerToParrot(msg);
      }
      case 2:
        return jokeMenu();
      case 3:
        return timerMenu();
      case 4:
        return rpsMenu();
      case 5:
        return taskMenu();
      default:
        return null;
    }
  }

  private Consumer<EchoClient> jokeMenu() throws InputClosedException {
    System.out.println("1) Pedir chistes  2) Agregar chiste  0) Volver");
    int option = readInt("Opcion: ", 0, 2);
    if (option == 1) {
      int n = readInt("Cuantos chistes quieres (1-" + MAX_JOKES + "): ", 1, MAX_JOKES);
      return c -> c.askForJokes(n);
    } else if (option == 2) {
      String text = readNonEmpty("Escribe el chiste: ");
      return c -> c.setJoke(text);
    }
    return null;
  }

  private Consumer<EchoClient> timerMenu() throws InputClosedException {
    System.out.println("1) Start  2) Check  3) Close  4) List  0) Volver");
    int option = readInt("Opcion: ", 0, 4);
    switch (option) {
      case 1: {
        String name = readNonEmpty("Nombre del timer: ");
        return c -> c.timerStart(name);
      }
      case 2: {
        String name = readNonEmpty("Nombre del timer: ");
        return c -> c.timerCheck(name);
      }
      case 3: {
        String name = readNonEmpty("Nombre del timer: ");
        return c -> c.timerClose(name);
      }
      case 4:
        return EchoClient::timerList;
      default:
        return null;
    }
  }

  private Consumer<EchoClient> rpsMenu() throws InputClosedException {
    System.out.println("1) Jugar  2) Leaderboard  0) Volver");
    int option = readInt("Opcion: ", 0, 2);
    if (option == 1) {
      String name = readNonEmpty("Tu nombre: ");
      System.out.println("1) Piedra (ROCK)  2) Papel (PAPER)  3) Tijera (SCISSORS)");
      int choice = readInt("Tu jugada: ", 1, 3);
      PlayReq.Played play = choice == 1 ? PlayReq.Played.ROCK
          : choice == 2 ? PlayReq.Played.PAPER : PlayReq.Played.SCISSORS;
      return c -> c.rpsPlay(name, play);
    } else if (option == 2) {
      return EchoClient::rpsLeaderboard;
    }
    return null;
  }

  private Consumer<EchoClient> taskMenu() throws InputClosedException {
    System.out.println("1) Agregar tarea  2) Listar tareas  3) Completar tarea  0) Volver");
    int option = readInt("Opcion: ", 0, 3);
    if (option == 1) {
      String owner = readNonEmpty("Usuario: ");
      String title = readNonEmpty("Titulo: ");
      int p = readInt("Prioridad (1=Baja, 2=Media, 3=Alta): ", 1, 3);
      TaskPriority priority = p == 1 ? TaskPriority.PRIORITY_LOW
          : p == 2 ? TaskPriority.PRIORITY_MEDIUM : TaskPriority.PRIORITY_HIGH;
      return c -> c.addTask(owner, title, priority);
    } else if (option == 2) {
      String owner = readNonEmpty("Usuario: ");
      int f = readInt("Filtro (1=Todas, 2=Pendientes, 3=Hechas): ", 1, 3);
      TaskFilter filter = f == 1 ? TaskFilter.FILTER_ALL
          : f == 2 ? TaskFilter.FILTER_PENDING : TaskFilter.FILTER_DONE;
      return c -> c.listTasks(owner, filter);
    } else if (option == 3) {
      String owner = readNonEmpty("Usuario: ");
      int id = readInt("Id de la tarea: ", 1, Integer.MAX_VALUE);
      return c -> c.completeTask(owner, id);
    }
    return null;
  }

  private List<String> fetchRegistryServices() {
    for (int attempt = 0; attempt < 5; attempt++) {
      try {
        ServicesListRes res = registry().getServices(GetServicesReq.newBuilder().build());
        if (!res.getIsSuccess()) {
          return Collections.emptyList();
        }
        return res.getServicesList();
      } catch (StatusRuntimeException e) {
        if (e.getStatus().getCode() != Status.Code.UNKNOWN) {
          return null;
        }
      } catch (Exception e) {
        return null;
      }
    }
    return null;
  }

  private List<NodeEntry> fetchNodes(SupportedService service, String methodName) {
    List<NodeEntry> nodes = new ArrayList<>();
    for (int attempt = 0; attempt < 5; attempt++) {
      try {
        ServerListRes res = registry().findServers(
            FindServersReq.newBuilder().setServiceName(methodName).build());
        if (!res.getIsSuccess()) {
          return nodes;
        }
        Set<String> seen = new HashSet<>();
        for (Connection c : res.getConnectionsList()) {
          if (c.getUri().isEmpty() || c.getPort() <= 0) {
            continue;
          }
          if (!c.getProtocol().isEmpty() && !"grpc".equalsIgnoreCase(c.getProtocol())) {
            continue;
          }
          NodeEntry entry = new NodeEntry(service, c.getName(), c.getUri(), c.getPort());
          if (seen.add(entry.address())) {
            nodes.add(entry);
          }
        }
        nodes.sort(NODE_ORDER);
        return nodes;
      } catch (StatusRuntimeException e) {
        if (e.getStatus().getCode() != Status.Code.UNKNOWN) {
          return null;
        }
      } catch (Exception e) {
        return null;
      }
    }
    return null;
  }

  private List<NodeEntry> discover() {
    System.out.println("Consultando Registry en " + registryAddress + "...");
    List<String> services = fetchRegistryServices();
    if (services == null) {
      return null;
    }
    List<NodeEntry> all = new ArrayList<>();
    Set<String> inRegistry = new HashSet<>();
    for (SupportedService s : SupportedService.values()) {
      String queryMethod = null;
      for (String name : services) {
        if (name.equals(s.method)) {
          queryMethod = s.method;
          break;
        }
        if (queryMethod == null && name.startsWith(s.prefix + "/")) {
          queryMethod = name;
        }
      }
      if (queryMethod == null) {
        continue;
      }
      List<NodeEntry> nodes = fetchNodes(s, queryMethod);
      if (nodes == null) {
        return null;
      }
      for (NodeEntry n : nodes) {
        inRegistry.add(n.address());
      }
      all.addAll(nodes);
    }
    deadNodes.retainAll(inRegistry);
    all.removeIf(n -> deadNodes.contains(n.address()));
    return all;
  }

  private void runRegistryMenu() {
    reader = new BufferedReader(new InputStreamReader(System.in));
    try {
      List<NodeEntry> entries = null;
      boolean needRefresh = true;
      while (true) {
        if (needRefresh) {
          entries = discover();
          needRefresh = false;
        }
        boolean hasEntries = entries != null && !entries.isEmpty();
        System.out.println();
        System.out.println("===== SERVICIOS DISPONIBLES (Registry " + registryAddress + ") =====");
        if (entries == null) {
          System.out.println("No se pudo contactar el Registry");
        } else if (entries.isEmpty()) {
          System.out.println("No hay servicios soportados registrados en el Registry.");
        } else {
          for (int i = 0; i < entries.size(); i++) {
            NodeEntry n = entries.get(i);
            System.out.println(String.format("%2d) %-18s - nodo '%s'  %s", i + 1, n.service.label, n.name, n.address()));
          }
          System.out.println(" a) Automatico (round-robin)");
        }
        System.out.println(" r) Refrescar lista");
        System.out.println(" 0) Salir");
        String choice = readLine("Opcion: ").toLowerCase(Locale.ROOT);
        if (choice.isEmpty()) {
          System.out.println("Debes elegir una opcion.");
          continue;
        }
        if (choice.equals("0")) {
          System.out.println("Hasta luego.");
          return;
        }
        if (choice.equals("r")) {
          deadNodes.clear();
          needRefresh = true;
          continue;
        }
        if (entries == null) {
          System.out.println("No se pudo contactar el Registry. Usa 'r' para reintentar o '0' para salir.");
          continue;
        }
        if (choice.equals("a")) {
          if (!hasEntries) {
            System.out.println("No hay servicios disponibles. Refresca la lista con 'r'.");
          } else {
            roundRobinFlow(entries);
            needRefresh = true;
          }
          continue;
        }
        int idx;
        try {
          idx = Integer.parseInt(choice);
        } catch (NumberFormatException e) {
          System.out.println("Opcion invalida: '" + choice + "'.");
          continue;
        }
        if (!hasEntries || idx < 1 || idx > entries.size()) {
          System.out.println("Opcion invalida: '" + choice + "'.");
          continue;
        }
        NodeEntry node = entries.get(idx - 1);
        System.out.println("Seleccionado: " + node.service.label + " en nodo '" + node.name + "' (" + node.address() + ")");
        Consumer<EchoClient> action = buildAction(node.service.option);
        if (action != null) {
          executeWithFailover(node, action, entries);
          needRefresh = true;
        }
      }
    } catch (InputClosedException e) {
      System.out.println();
      System.out.println("Entrada cerrada, saliendo del cliente.");
    }
  }

  private NodeEntry nextRoundRobinNode(SupportedService service, List<NodeEntry> liveNodes) {
    NodeEntry last = lastRoundRobin.get(service);
    if (last == null) {
      return liveNodes.get(0);
    }
    for (NodeEntry n : liveNodes) {
      if (NODE_ORDER.compare(n, last) > 0) {
        return n;
      }
    }
    return liveNodes.get(0);
  }

  private void roundRobinFlow(List<NodeEntry> entries) throws InputClosedException {
    List<SupportedService> available = new ArrayList<>();
    for (SupportedService s : SupportedService.values()) {
      for (NodeEntry n : entries) {
        if (n.service == s && !deadNodes.contains(n.address())) {
          available.add(s);
          break;
        }
      }
    }
    if (available.isEmpty()) {
      System.out.println("No hay nodos activos disponibles. Refresca la lista con 'r'.");
      return;
    }
    System.out.println("Servicios con balanceo automatico (round-robin):");
    for (int i = 0; i < available.size(); i++) {
      SupportedService s = available.get(i);
      long count = entries.stream().filter(n -> n.service == s && !deadNodes.contains(n.address())).count();
      System.out.println(String.format("%2d) %-18s (%d nodo(s))", i + 1, s.label, count));
    }
    System.out.println(" 0) Volver");
    int choice = readInt("Servicio: ", 0, available.size());
    if (choice == 0) {
      return;
    }
    SupportedService service = available.get(choice - 1);
    List<NodeEntry> nodes = new ArrayList<>();
    for (NodeEntry n : entries) {
      if (n.service == service && !deadNodes.contains(n.address())) {
        nodes.add(n);
      }
    }
    nodes.sort(NODE_ORDER);
    if (nodes.isEmpty()) {
      System.out.println("Ningun nodo ofrece " + service.label + ".");
      return;
    }
    Consumer<EchoClient> action = buildAction(service.option);
    if (action == null) {
      return;
    }
    NodeEntry target = nextRoundRobinNode(service, nodes);
    int pos = nodes.indexOf(target);
    System.out.println("Round-robin " + service.label + " [nodo " + (pos + 1) + "/" + nodes.size()
        + "]: enviando peticion a nodo '" + target.name + "' (" + target.address() + ")");
    NodeEntry servedBy = executeWithFailover(target, action, entries);
    if (servedBy != null) {
      lastRoundRobin.put(service, servedBy);
    }
  }

  private static List<NodeEntry> orderAfter(NodeEntry anchor, List<NodeEntry> pool, Set<String> excluded) {
    List<NodeEntry> sorted = new ArrayList<>();
    Set<String> seen = new HashSet<>(excluded);
    for (NodeEntry n : pool) {
      if (seen.add(n.address())) {
        sorted.add(n);
      }
    }
    sorted.sort(NODE_ORDER);
    List<NodeEntry> after = new ArrayList<>();
    List<NodeEntry> before = new ArrayList<>();
    for (NodeEntry n : sorted) {
      if (NODE_ORDER.compare(n, anchor) > 0) {
        after.add(n);
      } else {
        before.add(n);
      }
    }
    after.addAll(before);
    return after;
  }

  private NodeEntry executeWithFailover(NodeEntry node, Consumer<EchoClient> action, List<NodeEntry> lastKnown) {
    SupportedService service = node.service;
    AttemptResult first = invokeOnNode(node, action);
    if (first == AttemptResult.SUCCESS) {
      return node;
    }
    if (first == AttemptResult.OTHER_ERROR) {
      return null;
    }
    Set<String> failed = new HashSet<>();
    failed.add(node.address());
    deadNodes.add(node.address());
    System.out.println("El nodo " + node.address() + " no responde. Reintentando automáticamente con otro nodo...");

    List<NodeEntry> fetched = fetchNodes(service, service.method);
    if (fetched == null) {
      fetched = new ArrayList<>();
      if (lastKnown != null) {
        for (NodeEntry n : lastKnown) {
          if (n.service == service) {
            fetched.add(n);
          }
        }
      }
    }
    Set<String> excluded = new HashSet<>(failed);
    excluded.addAll(deadNodes);
    List<NodeEntry> candidates = orderAfter(node, fetched, excluded);

    for (NodeEntry candidate : candidates) {
      if (failed.contains(candidate.address())) {
        continue;
      }
      AttemptResult res = invokeOnNode(candidate, action);
      if (res == AttemptResult.SUCCESS) {
        return candidate;
      }
      if (res == AttemptResult.OTHER_ERROR) {
        return null;
      }
      failed.add(candidate.address());
      deadNodes.add(candidate.address());
      System.out.println("El nodo " + candidate.address() + " no responde. Reintentando automáticamente con otro nodo...");
    }
    System.out.println("Ningún nodo disponible para el servicio " + service.label + " respondió. Volviendo al menú.");
    return null;
  }

  private AttemptResult invokeOnNode(NodeEntry node, Consumer<EchoClient> action) {
    System.out.println("Conectando a " + node.address() + " (nodo '" + node.name + "', servicio "
        + node.service.label + ")...");
    ManagedChannel ch = null;
    try {
      ch = ManagedChannelBuilder.forAddress(node.host, node.port).usePlaintext().build();
      EchoClient nodeClient = new EchoClient(ch, null);
      nodeClient.nodeAddress = node.address();
      action.accept(nodeClient);
      if (nodeClient.nodeFailed) {
        return AttemptResult.NODE_DOWN;
      }
      if (nodeClient.otherRpcError) {
        return AttemptResult.OTHER_ERROR;
      }
      System.out.println("Atendido por nodo '" + node.name + "' (" + node.address() + ")");
      return AttemptResult.SUCCESS;
    } catch (Exception e) {
      return AttemptResult.NODE_DOWN;
    } finally {
      shutdown(ch);
    }
  }

  private static void announce(String text) {
    System.out.println();
    System.out.println(">>> " + text);
  }

  private void runAuto(String message) {
    System.out.println("===== MODO AUTOMATICO =====");

    announce("Echo.parrot(message=\"" + message + "\")");
    askServerToParrot(message);

    announce("Joke.getJoke(number=2)");
    askForJokes(2);

    String newJoke = "I made a pencil with two erasers. It was pointless.";
    announce("Joke.setJoke(joke=\"" + newJoke + "\")");
    setJoke(newJoke);

    announce("Joke.getJoke(number=3)");
    askForJokes(3);

    announce("Timer.start(name=\"auto\")");
    timerStart("auto");

    announce("Timer.start(name=\"auto\") [error esperado: ya existe]");
    timerStart("auto");

    announce("Timer.start(name=\"\") [error esperado: nombre vacio]");
    timerStart("");

    announce("Timer.start(name=\"auto2\")");
    timerStart("auto2");

    try {
      Thread.sleep(1000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    announce("Timer.check(name=\"auto\")");
    timerCheck("auto");

    announce("Timer.check(name=\"noexiste\") [error esperado: no existe]");
    timerCheck("noexiste");

    announce("Timer.list()");
    timerList();

    announce("Timer.close(name=\"auto\")");
    timerClose("auto");

    announce("Timer.close(name=\"auto\") [error esperado: ya fue cerrado]");
    timerClose("auto");

    announce("Timer.close(name=\"auto2\")");
    timerClose("auto2");

    announce("Timer.list()");
    timerList();

    String[] names = {"Alice", "Bob", "Alice", "Carol", "Bob", "Alice"};
    PlayReq.Played[] plays = {
      PlayReq.Played.ROCK, PlayReq.Played.PAPER, PlayReq.Played.SCISSORS,
      PlayReq.Played.ROCK, PlayReq.Played.SCISSORS, PlayReq.Played.PAPER
    };
    for (int i = 0; i < names.length; i++) {
      announce("RockPaperScissors.play(name=\"" + names[i] + "\", play=" + plays[i] + ")");
      rpsPlay(names[i], plays[i]);
    }

    announce("RockPaperScissors.play(name=\"\", play=ROCK) [error esperado: nombre vacio]");
    rpsPlay("", PlayReq.Played.ROCK);

    announce("RockPaperScissors.leaderboard()");
    rpsLeaderboard();

    announce("TaskManager.addTask(owner=\"ana\", title=\"Estudiar gRPC\", priority=PRIORITY_HIGH)");
    addTask("ana", "Estudiar gRPC", TaskPriority.PRIORITY_HIGH);

    announce("TaskManager.addTask(owner=\"ana\", title=\"Comprar pan\", priority=PRIORITY_LOW)");
    addTask("ana", "Comprar pan", TaskPriority.PRIORITY_LOW);

    announce("TaskManager.addTask(owner=\"ana\", title=\"Enviar informe\", priority=PRIORITY_MEDIUM)");
    addTask("ana", "Enviar informe", TaskPriority.PRIORITY_MEDIUM);

    announce("TaskManager.listTasks(owner=\"ana\", filter=FILTER_ALL)");
    int firstId = listTasksAndGetFirstPendingId("ana");

    announce("TaskManager.completeTask(owner=\"ana\", id=" + firstId + ")");
    completeTask("ana", firstId);

    announce("TaskManager.completeTask(owner=\"ana\", id=" + firstId + ") [error esperado: ya completada]");
    completeTask("ana", firstId);

    announce("TaskManager.completeTask(owner=\"ana\", id=99999) [error esperado: no existe]");
    completeTask("ana", 99999);

    announce("TaskManager.addTask(owner=\"ana\", title=\"\", priority=PRIORITY_LOW) [error esperado: titulo vacio]");
    addTask("ana", "", TaskPriority.PRIORITY_LOW);

    announce("TaskManager.listTasks(owner=\"ana\", filter=FILTER_PENDING)");
    listTasks("ana", TaskFilter.FILTER_PENDING);

    announce("TaskManager.listTasks(owner=\"ana\", filter=FILTER_DONE)");
    listTasks("ana", TaskFilter.FILTER_DONE);

    System.out.println();
    System.out.println("===== FIN MODO AUTOMATICO =====");
  }

  private int listTasksAndGetFirstPendingId(String owner) {
    listTasks(owner, TaskFilter.FILTER_ALL);
    try {
      ListTasksRes res = tasks().listTasks(ListTasksReq.newBuilder()
          .setOwner(owner).setFilter(TaskFilter.FILTER_PENDING).build());
      if (res.getIsSuccess() && res.getTasksCount() > 0) {
        return res.getTasks(0).getId();
      }
    } catch (Exception e) {
      return 1;
    }
    return 1;
  }

  private void runRegistryCalls() {
    announce("Registry.getServices()");
    getServices();
    announce("Registry.findServer(\"services.Echo/parrot\")");
    findServer("services.Echo/parrot");
    announce("Registry.findServers(\"services.Joke/setJoke\")");
    findServers("services.Joke/setJoke");
    announce("Registry.findServer(\"services.Joke/getJoke\")");
    findServer("services.Joke/getJoke");
    announce("Registry.findServer(\"random\")");
    findServer("random");
  }

  public static void main(String[] args) {
    if (args.length != 7) {
      System.out.println("Expected arguments: <host(String)> <port(int)> <regHost(string)> <regPort(int)> "
          + "<message(String)> <regOn(bool)> <auto(0|1)>");
      System.exit(1);
    }
    String host = args[0];
    String regHost = args[2];
    String message = args[4];
    boolean regOn = "true".equalsIgnoreCase(args[5].trim());
    String autoArg = args[6].trim();
    int port;
    int regPort;
    try {
      port = Integer.parseInt(args[1].trim());
      regPort = Integer.parseInt(args[3].trim());
    } catch (NumberFormatException nfe) {
      System.out.println("[Port] must be an integer");
      System.exit(2);
      return;
    }
    if (!autoArg.equals("0") && !autoArg.equals("1")) {
      System.out.println("[auto] must be 0 or 1");
      System.exit(2);
      return;
    }
    boolean auto = autoArg.equals("1");

    ManagedChannel channel = null;
    ManagedChannel regChannel = null;
    try {
      if (auto) {
        channel = ManagedChannelBuilder.forTarget(host + ":" + port).usePlaintext().build();
        EchoClient client = new EchoClient(channel, null);
        client.runAuto(message);
      } else if (regOn) {
        regChannel = ManagedChannelBuilder.forTarget(regHost + ":" + regPort).usePlaintext().build();
        EchoClient client = new EchoClient(null, regChannel);
        client.registryAddress = regHost + ":" + regPort;
        client.runRegistryMenu();
      } else {
        channel = ManagedChannelBuilder.forTarget(host + ":" + port).usePlaintext().build();
        EchoClient client = new EchoClient(channel, null);
        client.runMenu();
      }
    } catch (Exception e) {
      System.out.println("No se pudo iniciar el cliente.");
    } finally {
      shutdown(channel);
      shutdown(regChannel);
    }
  }

  private static void shutdown(ManagedChannel ch) {
    if (ch == null) {
      return;
    }
    try {
      ch.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
