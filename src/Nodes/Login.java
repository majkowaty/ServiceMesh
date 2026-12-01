package Nodes;

import Communication.Channel;
import Communication.Peer;
import Utils.Db;
import Utils.Json;
import Utils.Status;

import java.io.IOException;
import java.net.Socket;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class Login extends BaseNode {
    private static final int FREE_ATTEMPTS = 3;
    private static final long RETRY_INTERVAL_MS = 60_000;

    private final AtomicInteger mId = new AtomicInteger(0);
    private final Map<String, AttemptState> attempts = new ConcurrentHashMap<>();

    private static final class AttemptState {
        int failures;
        long lastFailure;
    }

    public Login(String[] initArgs) throws IOException {
        super(initArgs);
        start();
    }

    public static void main(String[] args) throws IOException {
        new Login(args);
    }

    @Override
    protected void handleTask(Socket socket) {
        try (Channel api = new Channel(socket, getMsName(), Peer.API)) {
            String request = api.receive();
            if (request != null) {
                api.send(buildResponse(request));
            }
        } catch (Exception e) {
            System.out.println("Socket agencki zamknięty: " + e.getMessage());
        }
    }

    private String buildResponse(String request) {
        int id = mId.getAndIncrement();
        String login;
        String password;
        try {
            Map<String, Object> msg = Json.parse(request);
            login = Json.getString(msg, "login");
            password = Json.getString(msg, "password");
        } catch (IOException e) {
            return response(id, Status.BAD_REQUEST, "Nieprawidłowe żądanie", 0);
        }
        if (login == null || password == null) {
            return response(id, Status.BAD_REQUEST, "Brak loginu lub hasła", 0);
        }

        long waitMs = remainingLockMs(login);
        if (waitMs > 0) {
            long seconds = (waitMs + 999) / 1000;
            System.out.println("Login: zablokowana próba logowania dla: " + login + " (jeszcze " + seconds + " s)");
            return response(id, Status.TOO_MANY_REQUESTS, "Zbyt wiele nieudanych prób logowania", seconds);
        }

        try {
            if (tryLogin(login, password)) {
                attempts.remove(login);
                return response(id, Status.OK, "OK", 0);
            }
            recordFailure(login);
            return response(id, Status.UNAUTHORIZED, "Nieprawidłowy login lub hasło", 0);
        } catch (SQLException e) {
            System.err.println("Login: Błąd bazy danych: " + e.getMessage());
            return response(id, Status.INTERNAL_ERROR, "Błąd serwera", 0);
        }
    }

    private String response(int id, int status, String message, long retryAfterSeconds) {
        if (Status.isRejection(status)) {
            recordInvalid();
        }
        if (retryAfterSeconds > 0) {
            return Json.object("type", "Login_response", "id", id, "status", status,
                    "message", message, "retryAfter", retryAfterSeconds);
        }
        return Json.object("type", "Login_response", "id", id, "status", status, "message", message);
    }

    private long remainingLockMs(String login) {
        AttemptState state = attempts.get(login);
        if (state == null) {
            return 0;
        }
        synchronized (state) {
            if (state.failures < FREE_ATTEMPTS) {
                return 0;
            }
            long elapsed = System.currentTimeMillis() - state.lastFailure;
            return Math.max(0, RETRY_INTERVAL_MS - elapsed);
        }
    }

    private void recordFailure(String login) {
        AttemptState state = attempts.computeIfAbsent(login, k -> new AttemptState());
        synchronized (state) {
            state.failures++;
            state.lastFailure = System.currentTimeMillis();
        }
    }

    private static boolean tryLogin(String login, String password) throws SQLException {
        String query = "SELECT * FROM users WHERE user_name = ? AND user_password = ?";
        try (Connection db = Db.dbConnect();
             PreparedStatement statement = db.prepareStatement(query)) {
            statement.setString(1, login);
            statement.setString(2, password);
            try (ResultSet queryResult = statement.executeQuery()) {
                return queryResult.next();
            }
        }
    }
}
