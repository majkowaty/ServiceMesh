import Utils.Encryption;
import Utils.Json;
import Utils.KeyManager;

import Dns.Dns;

import javax.crypto.SecretKey;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.KeyPair;
import java.security.PublicKey;
import java.util.Map;

/**
 * Konsolowy klient systemu. Pyta DNS o adres API (zapasowo localhost:11111), łączy się z nim, przeprowadza handshake
 * (wymiana kluczy RSA, przesłanie klucza AES) i pozwala się zalogować lub zarejestrować.
 * Wszystkie wiadomości po handshaku są szyfrowane kluczem AES.
 */
public class Client {
    // Zapasowy adres API, używany gdy DNS nie odpowiada
    private static final String FALLBACK_HOST = "localhost";
    private static final int FALLBACK_PORT = 11111;
    // Limit czasu połączenia i odpowiedzi DNS
    private static final int DNS_TIMEOUT_MS = 1_000;

    /** Parsuje JSON, a przy błędzie zwraca pustą mapę zamiast rzucać wyjątek. */
    private static Map<String, Object> parseQuietly(String response) {
        try {
            return Json.parse(response);
        } catch (IOException e) {
            return Map.of();
        }
    }

    /** Czy odpowiedź serwera ma status 200. */
    private static boolean isOk(String response) {
        return Json.getInt(parseQuietly(response), "status", 0) == 200;
    }

    /** Zamienia odpowiedź na tekst dla użytkownika; dodaje informację o czasie ponowienia, jeśli serwer ją podał. */
    private static String describe(String response) {
        Map<String, Object> msg = parseQuietly(response);
        String text = "Status " + Json.getInt(msg, "status", 0) + ": " + Json.getString(msg, "message");
        int retry = Json.getInt(msg, "retryAfter", 0);
        return retry > 0 ? text + " (spróbuj ponownie za " + retry + " s)" : text;
    }

    /**
     * Pyta DNS o adres API ({@code Dns_query}) i od razu zamyka połączenie z DNS.
     *
     * @return adres {ip, port} albo {@code null}, gdy DNS nie odpowiada lub nie ma żadnej instancji API
     */
    private static InetSocketAddress resolveApi() {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("localhost", Dns.PORT), DNS_TIMEOUT_MS); // limit czasu nawiązania
            socket.setSoTimeout(DNS_TIMEOUT_MS);                                          // limit czasu odpowiedzi
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            out.println(Json.object("type", "Dns_query", "name", "api"));
            String response = in.readLine();
            if (response == null) {
                return null;
            }
            Map<String, Object> msg = parseQuietly(response);
            String ip = Json.getString(msg, "ip");
            int port = Json.getInt(msg, "port", -1);
            if (Json.getInt(msg, "status", 0) != 200 || ip == null || port < 1 || port > 65535) {
                return null;
            }
            return new InetSocketAddress(ip, port);
        } catch (IOException e) {
            return null;                                  // DNS niedostępny - użyjemy adresu zapasowego
        } finally {
            try {
                socket.close();                           // rozłącz się z DNS przed połączeniem z API
            } catch (IOException ignored) {
            }
        }
    }

    /**
     * Łączy z API pod adresem z DNS; gdy DNS nie odpowiada (lub zwrócony adres jest nieosiągalny),
     * używa adresu zapasowego localhost:11111.
     */
    private static Socket connectToApi() throws IOException {
        InetSocketAddress resolved = resolveApi();
        if (resolved != null) {
            try {
                Socket socket = new Socket(resolved.getHostString(), resolved.getPort());
                System.out.println("Adres API z DNS: " + resolved.getHostString() + ":" + resolved.getPort());
                return socket;
            } catch (IOException e) {
                System.out.println("Adres API z DNS jest nieosiągalny, używam " + FALLBACK_HOST + ":" + FALLBACK_PORT);
            }
        } else {
            System.out.println("DNS nie odpowiada, używam " + FALLBACK_HOST + ":" + FALLBACK_PORT);
        }
        return new Socket(FALLBACK_HOST, FALLBACK_PORT);
    }

    /**
     * Szyfrowana sesja z API. Klient pozostaje przy jednej instancji API (jednej sesji) do rozłączenia. Dopiero gdy
     * połączenie się zerwie, ponownie pyta DNS o adres, wykonuje nowy handshake i raz ponawia żądanie.
     */
    private static final class ApiSession implements Closeable {
        private final KeyPair clientKeyPair;
        private Socket socket;
        private PrintWriter out;
        private BufferedReader in;
        private Encryption enc;
        private SecretKey aes;

        ApiSession(KeyPair clientKeyPair) {
            this.clientKeyPair = clientKeyPair;
        }

        /** Wysyła zaszyfrowane żądanie i zwraca odszyfrowaną odpowiedź; przy braku połączenia zwraca JSON z błędem 503. */
        String exchange(String request) {
            // Maksymalnie 2 próby: pierwsza na istniejącej sesji, druga po ponownym otwarciu (nowy DNS + nowy handshake).
            // Dłuższe ponawianie mogłoby dublować żądania (np. rejestrację), więc nie ponawiamy więcej niż raz.
            for (int attempt = 0; attempt < 2; attempt++) {
                try {
                    // Sesja otwierana leniwie: przy pierwszym żądaniu albo po zerwaniu poprzedniej
                    if (socket == null) {
                        open();
                    }
                    // Żądanie szyfrujemy kluczem AES uzgodnionym w handshake'u; odpowiedź przychodzi też zaszyfrowana
                    out.println(enc.encrypt(request, aes));
                    String line = in.readLine();
                    // null z readLine() = serwer zamknął połączenie (np. instancja API została wyłączona)
                    if (line == null) {
                        throw new IOException("API zamknęło połączenie");
                    }
                    return Encryption.decrypt(line, aes);
                } catch (Exception e) {
                    close();                              // zerwane połączenie - następna próba ponownie zapyta DNS
                }
            }
            return Utils.Status.error(Utils.Status.SERVICE_UNAVAILABLE, "Brak połączenia z API");
        }

        /** Łączy z API (adres z DNS) i wykonuje handshake: wymiana kluczy RSA, wysłanie klucza AES. */
        private void open() throws Exception {
            socket = connectToApi();
            out = new PrintWriter(socket.getOutputStream(), true);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            // 1) serwer wysyła swój klucz publiczny RSA jako pierwszą linię
            PublicKey apiPublicKey = Encryption.stringToPublicKey(in.readLine());
            // 2) odsyłamy własny klucz publiczny (trwały, powiązany z loginem)
            out.println(Encryption.publicKeyToString(clientKeyPair.getPublic()));
            // 3) losujemy nowy klucz sesyjny AES i wysyłamy go zaszyfrowanego kluczem publicznym API -
            //    odczytać go może tylko API; od tej chwili obie strony szyfrują wiadomości AES-em
            enc = new Encryption();
            aes = enc.generateKey();
            out.println(enc.encryptKey(apiPublicKey, aes));
        }

        @Override
        public void close() {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
                socket = null;
            }
        }
    }

    public static void main(String[] args) throws Exception {
        BufferedReader console = new BufferedReader(new InputStreamReader(System.in));

        System.out.print("Podaj login: ");
        String login = console.readLine();

        // Klucze RSA klienta są powiązane z loginem: wczytujemy je z dysku albo generujemy i zapisujemy przy pierwszym użyciu
        KeyPair clientKeyPair;
        if (KeyManager.keysExist(login)) {
            clientKeyPair = KeyManager.loadKeyPair(login);
        } else {
            Encryption enc = new Encryption();
            clientKeyPair = enc.generateKeyPair();
            KeyManager.saveKeyPair(clientKeyPair, login);
        }

        // Sesja z API (połączenie, handshake i szyfrowanie) jest otwierana przy pierwszym żądaniu i odnawiana przez DNS
        try (ApiSession session = new ApiSession(clientKeyPair)) {

            // Stan sesji i licznik wiadomości; pętla poniżej to proste menu konsolowe
            boolean isLoggedIn = false;
            String loggedUser = null;
            int messageID = 0;
            String response;

            while (true) {
                if (!isLoggedIn) {
                    System.out.println("Wybierz akcję:\n0 - wyjdź\n1 - zaloguj się\n2 - zarejestruj się");
                    switch (console.readLine()) {
                        case "0":
                            System.exit(0);
                            break;
                        case "1":
                            // Logowanie: wysyłamy zaszyfrowane Login_request i czekamy na odpowiedź
                            System.out.println("Login:");
                            String lLogin = console.readLine();
                            System.out.println("Hasło:");
                            String lPassword = console.readLine();
                            response = session.exchange(Json.object("type", "Login_request", "id", messageID++, "login", lLogin, "password", lPassword));
                            System.out.println(describe(response));
                            if (isOk(response)) {
                                isLoggedIn = true;
                                loggedUser = lLogin;
                            }
                            break;
                        case "2":
                            // Rejestracja: analogicznie, ale Register_request; sukces od razu loguje użytkownika
                            System.out.println("Login:");
                            String rLogin = console.readLine();
                            System.out.println("Hasło:");
                            String rPassword = console.readLine();
                            response = session.exchange(Json.object("type", "Register_request", "id", messageID++, "login", rLogin, "password", rPassword));
                            System.out.println(describe(response));
                            if (isOk(response)) {
                                isLoggedIn = true;
                                loggedUser = rLogin;
                            }
                            break;
                    }
                } else {
                    System.out.println("Zalogowany jako: " + loggedUser + "\n0 - wyjdź\n1 - wyloguj się");
                    switch (console.readLine()) {
                        case "0":
                            System.exit(0);
                            break;
                        case "1":
                            isLoggedIn = false;
                            loggedUser = null;
                            System.out.println("Wylogowano.");
                            break;
                    }
                }
            }
        }
    }
}