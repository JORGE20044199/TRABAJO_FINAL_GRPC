package example.grpcclient;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.TimeUnit;
import service.Connection;
import service.RegisterReq;
import service.RegistryGrpc;
import service.ServicesListRes;

public class Register extends Thread {

  String registryHost;
  int registryPort;
  String serviceHost;
  int servicePort;
  String name;

  public Register(String registryHost, int registryPort, String serviceHost, int servicePort, String name) {
    this.registryHost = registryHost;
    this.registryPort = registryPort;
    this.servicePort = servicePort;
    this.serviceHost = serviceHost;
    this.name = name;
  }

  @Override
  public void run() {
    try {
      Thread.sleep(1000);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return;
    }

    ManagedChannel channel = null;
    boolean registered = false;
    try {
      channel = ManagedChannelBuilder.forAddress(registryHost, registryPort)
          .usePlaintext()
          .build();
      RegistryGrpc.RegistryBlockingStub blockingStub = RegistryGrpc.newBlockingStub(channel);
      Connection oneConn = Connection.newBuilder()
          .setProtocol("Grpc")
          .setUri(serviceHost)
          .setPort(servicePort)
          .setDiscoveryPort(servicePort)
          .setName(name)
          .build();
      RegisterReq req = RegisterReq.newBuilder().setConnection(oneConn).build();

      for (int attempt = 1; attempt <= 5; attempt++) {
        try {
          ServicesListRes res = blockingStub
              .withDeadlineAfter(5, TimeUnit.SECONDS)
              .register(req);
          if (res.getIsSuccess()) {
            System.out.println("[Register] Nodo '" + name + "' registrado en "
                + registryHost + ":" + registryPort + " como "
                + serviceHost + ":" + servicePort);
            registered = true;
            break;
          } else {
            System.out.println("[Register] Error del Registry (intento " + attempt + "/5): " + res.getError());
          }
        } catch (StatusRuntimeException e) {
          System.out.println("[Register] No se pudo contactar el Registry (intento " + attempt + "/5)");
        } catch (Exception e) {
          System.out.println("[Register] No se pudo contactar el Registry (intento " + attempt + "/5): " + e.getMessage());
        }

        if (attempt < 5) {
          try {
            Thread.sleep(2000);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }

      if (!registered) {
        System.out.println("[Register] Aviso: no se pudo registrar el nodo '" + name
            + "' tras 5 intentos. El nodo sigue funcionando sin Registry.");
      }
    } catch (Exception e) {
      System.out.println("[Register] Error inesperado al iniciar registro: " + e.getMessage());
    } finally {
      if (channel != null) {
        try {
          channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    }
  }
}
