package example.grpcclient;

import io.grpc.stub.StreamObserver;
import java.util.Stack;
import service.*;

class JokeImpl extends JokeGrpc.JokeImplBase {

    Stack<String> jokes = new Stack<String>();

    public JokeImpl() {
        super();
        jokes.add("How do you get a squirrel to like you? Act like a nut.");
        jokes.add("I don't trust stairs. They're always up to something.");
        jokes.add("What do you call someone with no body and no nose? Nobody knows.");
        jokes.add("Did you hear the rumor about butter? Well, I'm not going to spread it!");
    }

    @Override
    public synchronized void getJoke(JokeReq req, StreamObserver<JokeRes> responseObserver) {
        JokeRes.Builder response = JokeRes.newBuilder();
        try {
            System.out.println("Received from client: " + req.getNumber());
            int count = Math.max(0, req.getNumber());
            for (int i = 0; i < count; i++) {
                if (!jokes.empty()) {
                    response.addJoke(jokes.pop());
                } else {
                    response.addJoke("I am out of jokes...");
                    break;
                }
            }
        } catch (Exception e) {
            System.err.println("Joke getJoke error: " + e.getMessage());
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public synchronized void setJoke(JokeSetReq req, StreamObserver<JokeSetRes> responseObserver) {
        JokeSetRes.Builder response = JokeSetRes.newBuilder();
        try {
            String joke = req.getJoke();
            System.out.println("Received from client: " + joke);
            if (joke == null || joke.trim().isEmpty()) {
                response.setOk(false).setMessage("Joke must not be empty");
            } else {
                jokes.add(joke.trim());
                response.setOk(true);
            }
        } catch (Exception e) {
            response.setOk(false).setMessage("Internal server error");
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }
}
