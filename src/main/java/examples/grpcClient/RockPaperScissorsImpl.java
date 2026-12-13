package example.grpcclient;

import com.google.protobuf.Empty;
import io.grpc.stub.StreamObserver;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import service.LeaderboardEntry;
import service.LeaderboardRes;
import service.PlayReq;
import service.PlayRes;
import service.RockPaperScissorsGrpc;

class RockPaperScissorsImpl extends RockPaperScissorsGrpc.RockPaperScissorsImplBase {

    private static final PlayReq.Played[] OPTIONS = {
        PlayReq.Played.ROCK, PlayReq.Played.PAPER, PlayReq.Played.SCISSORS
    };

    private static final class Stats {
        final AtomicInteger wins = new AtomicInteger();
        final AtomicInteger lost = new AtomicInteger();
    }

    private record Row(String name, int wins, int lost) {}

    private final ConcurrentHashMap<String, Stats> players = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();

    private static boolean beats(PlayReq.Played a, PlayReq.Played b) {
        return (a == PlayReq.Played.ROCK && b == PlayReq.Played.SCISSORS)
                || (a == PlayReq.Played.PAPER && b == PlayReq.Played.ROCK)
                || (a == PlayReq.Played.SCISSORS && b == PlayReq.Played.PAPER);
    }

    private static PlayRes playError(String msg) {
        return PlayRes.newBuilder().setIsSuccess(false).setWin(false).setError(msg).build();
    }

    @Override
    public void play(PlayReq req, StreamObserver<PlayRes> responseObserver) {
        PlayRes response;
        try {
            String name = req.getName();
            PlayReq.Played userPlay = req.getPlay();
            System.out.println("RPS play: " + name + " -> " + userPlay);
            if (name == null || name.trim().isEmpty()) {
                response = playError("Player name must not be empty");
            } else if (userPlay == null || userPlay == PlayReq.Played.UNRECOGNIZED) {
                response = playError("Your play was invalid, use ROCK, PAPER or SCISSORS");
            } else {
                name = name.trim();
                PlayReq.Played computer = OPTIONS[random.nextInt(OPTIONS.length)];
                Stats stats = players.computeIfAbsent(name, k -> new Stats());
                String base = "Computer played " + computer + ", you played " + userPlay + ", ";
                if (computer == userPlay) {
                    response = PlayRes.newBuilder().setIsSuccess(true).setWin(false)
                            .setMessage(base + "draw").build();
                } else if (beats(userPlay, computer)) {
                    stats.wins.incrementAndGet();
                    response = PlayRes.newBuilder().setIsSuccess(true).setWin(true)
                            .setMessage(base + "you win").build();
                } else {
                    stats.lost.incrementAndGet();
                    response = PlayRes.newBuilder().setIsSuccess(true).setWin(false)
                            .setMessage(base + "you lose").build();
                }
            }
        } catch (Exception e) {
            response = playError("Internal server error: " + e.getMessage());
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void leaderboard(Empty req, StreamObserver<LeaderboardRes> responseObserver) {
        LeaderboardRes response;
        try {
            System.out.println("RPS leaderboard");
            List<Row> rows = new ArrayList<>();
            for (Map.Entry<String, Stats> entry : players.entrySet()) {
                rows.add(new Row(entry.getKey(), entry.getValue().wins.get(), entry.getValue().lost.get()));
            }
            rows.sort(Comparator.comparingInt((Row r) -> r.wins() - r.lost()).reversed()
                    .thenComparing(Comparator.comparingInt(Row::wins).reversed())
                    .thenComparing(Row::name));
            LeaderboardRes.Builder builder = LeaderboardRes.newBuilder().setIsSuccess(true);
            int rank = 1;
            for (Row row : rows) {
                builder.addLeaderboard(LeaderboardEntry.newBuilder()
                        .setName(row.name())
                        .setRank(rank++)
                        .setWins(row.wins())
                        .setLost(row.lost())
                        .build());
            }
            response = builder.build();
        } catch (Exception e) {
            response = LeaderboardRes.newBuilder().setIsSuccess(false)
                    .setError("Internal server error: " + e.getMessage()).build();
        }
        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
