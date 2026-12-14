package example.grpcclient;

import io.grpc.stub.StreamObserver;
import service.*;

class EchoImpl extends EchoGrpc.EchoImplBase {

    @Override
    public void parrot(ClientRequest req, StreamObserver<ServerResponse> responseObserver) {
        String msg = "";
        try {
            msg = req.getMessage();
            System.out.println("Received from client: " + msg);
        } catch (Exception e) {
            System.err.println("Echo error: " + e.getMessage());
        }
        ServerResponse response = ServerResponse.newBuilder().setMessage(msg).build();
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
