package example.grpcclient;

import com.google.protobuf.Empty;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import service.Time;
import service.TimerGrpc;
import service.TimerList;
import service.TimerRequest;
import service.TimerResponse;

class TimerImpl extends TimerGrpc.TimerImplBase {

    private final ConcurrentHashMap<String, Long> timers = new ConcurrentHashMap<>();

    private static double secondsSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    private static boolean invalidName(String name) {
        return name == null || name.trim().isEmpty();
    }

    private static TimerResponse error(String msg) {
        return TimerResponse.newBuilder().setIsSuccess(false).setError(msg).build();
    }

    private static TimerResponse success(String name, double seconds) {
        Time time = Time.newBuilder().setName(name).setSecondsPassed(seconds).build();
        return TimerResponse.newBuilder().setIsSuccess(true).setTimer(time).build();
    }

    private static void reply(StreamObserver<TimerResponse> observer, TimerResponse response) {
        observer.onNext(response);
        observer.onCompleted();
    }

    @Override
    public void start(TimerRequest req, StreamObserver<TimerResponse> responseObserver) {
        try {
            String name = req.getName();
            System.out.println("Timer start: " + name);
            if (invalidName(name)) {
                reply(responseObserver, error("Timer name must not be empty"));
                return;
            }
            name = name.trim();
            Long previous = timers.putIfAbsent(name, System.nanoTime());
            if (previous != null) {
                reply(responseObserver, error("Timer '" + name + "' already exists"));
                return;
            }
            reply(responseObserver, success(name, 0.0));
        } catch (Exception e) {
            reply(responseObserver, error("Internal server error: " + e.getMessage()));
        }
    }

    @Override
    public void check(TimerRequest req, StreamObserver<TimerResponse> responseObserver) {
        try {
            String name = req.getName();
            System.out.println("Timer check: " + name);
            if (invalidName(name)) {
                reply(responseObserver, error("Timer name must not be empty"));
                return;
            }
            name = name.trim();
            Long start = timers.get(name);
            if (start == null) {
                reply(responseObserver, error("Timer '" + name + "' does not exist"));
                return;
            }
            reply(responseObserver, success(name, secondsSince(start)));
        } catch (Exception e) {
            reply(responseObserver, error("Internal server error: " + e.getMessage()));
        }
    }

    @Override
    public void close(TimerRequest req, StreamObserver<TimerResponse> responseObserver) {
        try {
            String name = req.getName();
            System.out.println("Timer close: " + name);
            if (invalidName(name)) {
                reply(responseObserver, error("Timer name must not be empty"));
                return;
            }
            name = name.trim();
            Long start = timers.remove(name);
            if (start == null) {
                reply(responseObserver, error("Timer '" + name + "' does not exist"));
                return;
            }
            reply(responseObserver, success(name, secondsSince(start)));
        } catch (Exception e) {
            reply(responseObserver, error("Internal server error: " + e.getMessage()));
        }
    }

    @Override
    public void list(Empty req, StreamObserver<TimerList> responseObserver) {
        TimerList.Builder builder = TimerList.newBuilder();
        try {
            System.out.println("Timer list");
            List<Map.Entry<String, Long>> entries = new ArrayList<>(timers.entrySet());
            entries.sort(Map.Entry.comparingByKey());
            for (Map.Entry<String, Long> entry : entries) {
                builder.addTimers(Time.newBuilder()
                        .setName(entry.getKey())
                        .setSecondsPassed(secondsSince(entry.getValue()))
                        .build());
            }
        } catch (Exception e) {
            System.err.println("Timer list error: " + e.getMessage());
        }
        responseObserver.onNext(builder.build());
        responseObserver.onCompleted();
    }
}
