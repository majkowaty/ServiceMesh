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

/** Mikroserwis rejestracji: tworzy nowe konta użytkowników w bazie, odrzucając zajęte loginy. */
public class Register extends BaseNode {
    private final java.util.concurrent.atomic.AtomicInteger mId = new java.util.concurrent.atomic.AtomicInteger(0);

    public Register(String[] initArgs) throws IOException {
        super(initArgs);
        start();
    }

    public static void main(String[] args) throws IOException {
        new Register(args);
    }

    /** Odbiera jedno żądanie od API, odsyła odpowiedź i zamyka połączenie. */
    @Override
    protected void handleTask(Socket socket) {
        try (Channel api = new Channel(socket, getMsName(), Peer.API)) {
            String data = api.receive();
            if (data != null) {
                api.send(buildResponse(data));
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /** Buduje odpowiedź JSON; odrzucenia (np. błędne dane) są liczone jako nieprawidłowe żądania. */
    private String response(int id, int status, String message) {
        if (Status.isRejection(status)) {
            recordInvalid();
        }
        return Json.object("type", "Register_response", "id", id, "status", status, "message", message);
    }

    /** Waliduje dane (login i hasło niepuste), rejestruje użytkownika i mapuje wynik na status i komunikat. */
    private String buildResponse(String request) {
        int id = mId.getAndIncrement();
        String username;
        String password;
        // Krok 1: walidacja formatu JSON i obecności pól login/password (inaczej 400)
        try {
            Map<String, Object> msg = Json.parse(request);
            username = Json.getString(msg, "login");
            password = Json.getString(msg, "password");
        } catch (IOException e) {
            return response(id, Status.BAD_REQUEST, "Nieprawidłowe żądanie");
        }
        if (username == null || username.isEmpty() || password == null || password.isEmpty()) {
            return response(id, Status.BAD_REQUEST, "Brak loginu lub hasła");
        }
        // Krok 2: próba rejestracji; wynik (kod statusu) zamieniamy na komunikat zrozumiały dla klienta:
        // OK = konto utworzone, CONFLICT (409) = login zajęty, reszta = błąd serwera
        try {
            int status = registerUser(username, password);
            switch (status) {
                case Status.OK:
                    return response(id, status, "OK");
                case Status.CONFLICT:
                    return response(id, status, "Login zajęty");
                default:
                    return response(id, status, "Błąd serwera");
            }
        } catch (SQLException e) {
            System.err.println("Register: Błąd bazy danych: " + e.getMessage());
            return response(id, Status.INTERNAL_ERROR, "Błąd serwera");
        }
    }

    /** Czy użytkownik o podanym loginie już istnieje w bazie. */
    private static boolean isRegistered(String login) throws SQLException {
        String query = "SELECT COUNT(*) FROM users WHERE user_name = ?";
        try (Connection db = Db.dbConnect();
             PreparedStatement statement = db.prepareStatement(query)) {
            statement.setString(1, login);
            try (ResultSet queryResult = statement.executeQuery()) {
                return queryResult.next() && queryResult.getInt(1) > 0;
            }
        }
    }

    /** Dodaje użytkownika; zwraca OK, CONFLICT (login zajęty) lub INTERNAL_ERROR (nic nie wstawiono). */
    private static int registerUser(String login, String password) throws SQLException {
        // Najpierw sprawdzamy, czy login jest wolny. Uwaga: sprawdzenie i INSERT nie są jedną transakcją, więc przy
        // dwóch równoczesnych rejestracjach tego samego loginu decyduje ewentualne ograniczenie UNIQUE w bazie.
        if (isRegistered(login)) {
            System.out.println("Register: Użytkownik już istnieje: " + login);
            return Status.CONFLICT;
        }
        String query = "INSERT INTO users (user_name, user_password) VALUES(?, ?)";
        try (Connection db = Db.dbConnect();
             PreparedStatement statement = db.prepareStatement(query)) {
            statement.setString(1, login);
            statement.setString(2, password);
            return statement.executeUpdate() > 0 ? Status.OK : Status.INTERNAL_ERROR;
        }
    }
}
