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

/**
 * Mikroserwis logowania. Sprawdza dane użytkownika w bazie i chroni przed zgadywaniem haseł:
 * po {@value #FREE_ATTEMPTS} nieudanych próbach login jest blokowany na {@code RETRY_INTERVAL_MS}.
 */
public class Login extends BaseNode {
    // Liczba nieudanych prób, po której następuje blokada
    private static final int FREE_ATTEMPTS = 3;
    private static final long RETRY_INTERVAL_MS = 60_000;

    // Numeracja odpowiedzi
    private final AtomicInteger mId = new AtomicInteger(0);
    // Stan prób logowania per login
    private final Map<String, AttemptState> attempts = new ConcurrentHashMap<>();

    /** Licznik nieudanych prób i czas ostatniej z nich; dostęp synchronizowany na obiekcie. */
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

    /** Odbiera jedno żądanie od API, odsyła odpowiedź i zamyka połączenie. */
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

    /** Główna logika: walidacja żądania -> sprawdzenie blokady -> weryfikacja w bazie -> aktualizacja licznika prób. */
    private String buildResponse(String request) {
        int id = mId.getAndIncrement();
        String login;
        String password;
        // Krok 1: walidacja formatu - żądanie musi być JSON-em z polami login i password (inaczej 400)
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

        // Krok 2: blokada sprawdzana PRZED zapytaniem do bazy - zablokowany login nie obciąża bazy
        // i nie pozwala atakującemu zgadywać hasła (odpowiedź 429 z czasem, po którym można ponowić)
        long waitMs = remainingLockMs(login);
        if (waitMs > 0) {
            // Zaokrąglamy w górę do pełnych sekund, żeby klient nie ponowił próby o ułamek za wcześnie
            long seconds = (waitMs + 999) / 1000;
            System.out.println("Login: zablokowana próba logowania dla: " + login + " (jeszcze " + seconds + " s)");
            return response(id, Status.TOO_MANY_REQUESTS, "Zbyt wiele nieudanych prób logowania", seconds);
        }

        // Krok 3: weryfikacja w bazie. Sukces kasuje licznik porażek, porażka go zwiększa (po FREE_ATTEMPTS następuje blokada).
        // Błąd bazy to 500 i nie jest liczony jako próba użytkownika.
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

    /** Buduje odpowiedź JSON; pole "retryAfter" dodawane tylko przy blokadzie. Odrzucenia są liczone jako nieprawidłowe żądania. */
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

    /** Ile milisekund jeszcze trwa blokada loginu (0 = brak blokady). */
    private long remainingLockMs(String login) {
        AttemptState state = attempts.get(login);
        if (state == null) {
            return 0;
        }
        // Synchronizacja na stanie danego loginu - kilka wątków może jednocześnie obsługiwać ten sam login
        synchronized (state) {
            // Dopóki limit "darmowych" prób nie został przekroczony, blokady nie ma
            if (state.failures < FREE_ATTEMPTS) {
                return 0;
            }
            // Blokada trwa RETRY_INTERVAL_MS od ostatniej porażki; po jej upływie wynik to 0 (kolejna próba dozwolona)
            long elapsed = System.currentTimeMillis() - state.lastFailure;
            return Math.max(0, RETRY_INTERVAL_MS - elapsed);
        }
    }

    /** Zwiększa licznik nieudanych prób i zapamiętuje moment ostatniej porażki. */
    private void recordFailure(String login) {
        AttemptState state = attempts.computeIfAbsent(login, k -> new AttemptState());
        synchronized (state) {
            state.failures++;
            state.lastFailure = System.currentTimeMillis();
        }
    }

    /** Sprawdza w bazie parę login/hasło (zapytanie parametryzowane - zabezpieczenie przed SQL injection). */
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
