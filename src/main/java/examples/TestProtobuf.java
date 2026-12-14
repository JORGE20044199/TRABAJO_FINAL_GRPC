package test;

import buffers.RequestProtos.Request;
import buffers.RequestProtos.Request.RequestType;
import buffers.ResponseProtos.Response;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;

public class TestProtobuf {
  public static void Execute(Request request) {
    try (Socket socket = new Socket("localhost", 9000)) {
      send(socket.getOutputStream(), request);
      Response response = readResponse(socket.getInputStream());
      System.out.print(response);
    } catch (IOException e) {
      e.printStackTrace();
    }
  }

  public static void main(String[] args) throws IOException {
    Execute(getServices());
    Execute(register("Protobuf", "localhost", 90, 9020));
    Execute(getServices());
    Execute(findServer("random"));
    Execute(findServers("random"));

    Execute(register("Protobuf", "localhost", 91, 9021));
    Execute(getServices());
    Execute(findServer("random"));
    Execute(findServers("random"));

    Execute(findServer("tictac"));
    Execute(findServer("asdf"));
  }

  public static Response readResponse(InputStream in) throws IOException {
    return Response.parseDelimitedFrom(in);
  }

  public static void send(OutputStream out, Request request) throws IOException {
    request.writeDelimitedTo(out);
  }

  public static Request getServices() {
    return Request.newBuilder().setRequestType(RequestType.GETSERVICES).build();
  }

  public static Request register(String type, String uri, int port, int discoveryPort) {
    Request.Connection.Builder conn = Request.Connection.newBuilder().setUri(uri).setPort(port).setDiscoveryPort(discoveryPort).setProtocol(type);
    return Request.newBuilder().setRequestType(RequestType.REGISTER).setConnection(conn).build();
  }

  public static Request findServer(String name) {
    return Request.newBuilder().setRequestType(RequestType.FINDSERVER).setServiceName(name).build();
  }

  public static Request findServers(String name) {
    return Request.newBuilder().setRequestType(RequestType.FINDSERVERS).setServiceName(name).build();
  }
}
