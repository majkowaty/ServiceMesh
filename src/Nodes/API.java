package Nodes;

import Communication.Channel;
import Communication.Peer;
import Utils.Encryption;
import Utils.Json;
import Utils.KeyManager;
import Utils.MsInfo;
import Utils.Status;

import javax.crypto.SecretKey;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.security.KeyPair;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Brama (gateway) systemu - jedyny punkt, z którym łączą się klienci.
 * Nawiązuje z klientem szyfrowaną sesję (RSA + AES), odbiera żądania, pyta Agenta o adres
 * odpowiedniego mikroserwisu (Login/Register), przekazuje mu żądanie i odsyła odpowiedź klientowi.
 */
public class API extends BaseNode {
    // Limity czasu oczekiwania na mikroserwis i na Agenta (Agent może uruchamiać nową instancję, stąd dłużej)
    private static final int MS_RESPONSE_TIMEOUT_MS = 10_000;
    private static final int AGENT_TIMEOUT_MS = 45_000;
    // Gotowe odpowiedzi błędów wysyłane klientowi
    private static final String ERROR_BAD_GATEWAY = Status.error(Status.BAD_GATEWAY, "Mikroserwis nie zwrócił odpowiedzi");
    private static final String ERROR_TIMEOUT = Status.error(Status.GATEWAY_TIMEOUT, "Mikroserwis nie odpowiedział w czasie");
    private static final String ERROR_UNAVAILABLE = Status.error(Status.SERVICE_UNAVAILABLE, "Usługa chwilowo niedostępna");
    private static final String ERROR_INVALID_JSON = Status.error(Status.BAD_REQUEST, "Nieprawidłowy format żądania");
    private static final String ERROR_UNKNOWN_REQUEST = Status.error(Status.BAD_REQUEST, "Nieznany typ żądania");

    private final String agentHost;
    private final int agentPort;
    // Para kluczy RSA API (wczytana z pliku) - służy do bezpiecznego odebrania klucza AES od klienta
    private final KeyPair keyPair;
    // Numeracja żądań wysyłanych do Agenta
    private final AtomicInteger requestId = new AtomicInteger(0);

    public API(String[] initArgs) throws Exception {
        super(initArgs);
        this.agentHost = initArgs[4];
        this.agentPort = Integer.parseInt(initArgs[5]);
        this.keyPair = KeyManager.loadKeyPair("api");
        start();
    }

    public static void main(String[] args) throws Exception {
        new API(args);
        System.out.println("Uruchomiono nowe API");
    }

    /**
     * Obsługa jednego klienta. Handshake: (1) wysyłamy klucz publiczny API, (2) odbieramy klucz publiczny klienta,
     * (3) odbieramy klucz AES zaszyfrowany naszym kluczem publicznym i włączamy szyfrowanie kanału.
     * Następnie w pętli obsługujemy żądania aż do rozłączenia klienta.
     */
    @Override
    protected void handleTask(Socket socket) {
        String suffix = " " + clientNumber + socket.getRemoteSocketAddress();
        try (Channel client = new Channel(socket, getMsName(), Peer.CLIENT, suffix)) {
            client.send(Encryption.publicKeyToString(keyPair.getPublic()));
            Encryption.stringToPublicKey(client.receive());
            SecretKey aes = Encryption.decryptKey(keyPair.getPrivate(), client.receive());
            client.enableEncryption(aes);

            String clientRequest;
            while ((clientRequest = client.receive()) != null) {
                chooseMs(clientRequest, client);
            }
        } catch (Exception e) {
            System.out.println("Client ended connection: " + e.getMessage());
        }
    }

    // Jedno połączenie klienta może zawierać wiele żądań, więc liczymy je w chooseMs, a nie przy akceptacji połączenia
    @Override
    protected boolean countsConnectionsAsRequests() {
        return false;
    }

    /** Rozpoznaje typ żądania klienta i kieruje je do właściwego mikroserwisu; błędne żądania są odrzucane i liczone jako nieprawidłowe. */
    private void chooseMs(String task, Channel client) throws IOException {
        recordRequest();
        String requestType;
        try {
            requestType = Json.getString(Json.parse(task), "type");
        } catch (IOException e) {
            System.out.println("Error: nieprawidłowy JSON od klienta: " + e.getMessage());
            recordInvalid();
            client.send(ERROR_INVALID_JSON);
            return;
        }
        if (requestType == null) {
            recordInvalid();
            client.send(ERROR_INVALID_JSON);
            return;
        }
        switch (requestType) {
            case "Register_request":
                forward("Register", task, client);
                break;
            case "Login_request":
                forward("Login", task, client);
                break;
            default:
                System.out.println("Error: nieznany typ żądania: " + requestType);
                recordInvalid();
                client.send(ERROR_UNKNOWN_REQUEST);
                break;
        }
    }

    /**
     * Przekazuje żądanie do mikroserwisu: pobiera jego adres od Agenta, wysyła żądanie, czeka na odpowiedź
     * (z limitem czasu) i odsyła ją klientowi. Błędy zamienia na odpowiednie statusy (503/504/502).
     */
    private void forward(String msName, String request, Channel client) throws IOException {
        MsInfo ms;
        try {
            ms = requestMs(msName);
        } catch (IOException e) {
            System.out.println("API: Agent nie dostarczył mikroserwisu " + msName + ": " + e.getMessage());
            client.send(ERROR_UNAVAILABLE);
            return;
        }

        String response;
        try (Channel microservice = new Channel(new Socket(ms.getIp(), ms.getPort()), getMsName(), Peer.MICROSERVICE)) {
            microservice.getSocket().setSoTimeout(MS_RESPONSE_TIMEOUT_MS);
            microservice.send(request);
            response = microservice.receive();
        } catch (SocketTimeoutException e) {
            System.out.println("API: timeout mikroserwisu " + msName);
            client.send(ERROR_TIMEOUT);
            return;
        } catch (IOException e) {
            System.out.println("API: błąd komunikacji z mikroserwisem " + msName + ": " + e.getMessage());
            client.send(ERROR_BAD_GATEWAY);
            return;
        }
        if (response != null && isRejection(response)) {
            recordInvalid();
        }
        client.send(response != null ? response : ERROR_BAD_GATEWAY);
    }

    /** Czy odpowiedź mikroserwisu to odrzucenie żądania (np. zły login) - wtedy liczymy ją jako "invalid". */
    private static boolean isRejection(String response) {
        try {
            return Status.isRejection(Json.getInt(Json.parse(response), "status", 0));
        } catch (IOException e) {
            return false;
        }
    }

    /** Pyta Agenta o adres (IP i port) instancji danego mikroserwisu; rzuca IOException, gdy Agent odmówi lub nie odpowie. */
    private MsInfo requestMs(String msName) throws IOException {
        try (Channel agent = new Channel(new Socket(agentHost, agentPort), getMsName(), Peer.AGENT)) {
            agent.getSocket().setSoTimeout(AGENT_TIMEOUT_MS);
            agent.send(Json.object("type", "Microservice_request", "id", requestId.getAndIncrement(), "service", msName));
            String response = agent.receive();
            if (response == null) {
                throw new IOException("Agent zamknął połączenie");
            }
            Map<String, Object> reply = Json.parse(response);
            String ip = Json.getString(reply, "ip");
            int port = Json.getInt(reply, "port", -1);
            if (Json.getInt(reply, "status", Status.INTERNAL_ERROR) != Status.OK || ip == null || port < 0) {
                throw new IOException("Agent odmówił: " + Json.getString(reply, "message"));
            }
            return new MsInfo(ip, port);
        }
    }
}
