package Tools;

import Dns.Dns;                // stała PORT serwera DNS
import Utils.Encryption;       // szyfrowanie (RSA do handshake'u, AES do sesji)
import Utils.Json;             // parsowanie i budowanie JSON-a

import javax.crypto.SecretKey;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.PublicKey;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generator ruchu do testów obciążeniowych: w jednym procesie symuluje wielu niezależnych klientów.
 *
 * <p>Każdy "wirtualny klient" (wątek wirtualny) zachowuje się jak prawdziwy {@code Client}: pyta DNS o adres API,
 * łączy się, wykonuje handshake (RSA + AES), wysyła kilka zaszyfrowanych żądań logowania w losowych odstępach
 * (rozkład wykładniczy) i się rozłącza. Nowi klienci pojawiają się losowo (proces Poissona), a ich liczba dobrana jest
 * tak, by łączne natężenie wynosiło zadaną liczbę żądań na sekundę. Używane są tylko poprawne dane logowania.</p>
 *
 * <p>Wyniki: plik {@code <prefix>_seconds.csv} (statystyki na sekundę) i {@code <prefix>_summary.txt} (podsumowanie
 * z opóźnieniami p50/p95/p99 i licznikami błędów).</p>
 *
 * <p>Uruchomienie: {@code java Tools.LoadGenerator <req/s> <czas s> <login:hasło[,login:hasło...]> <prefix> [startEpochMs]}.</p>
 */
public class LoadGenerator {
    // Liczba żądań w jednej sesji klienta (losowo od MIN do MAX)
    private static final int MIN_REQUESTS = 3;
    private static final int MAX_REQUESTS = 7;
    // Średni odstęp między żądaniami jednego klienta (ms; rozkład wykładniczy)
    private static final double THINK_MS = 1000;
    // Limit jednoczesnych klientów (zabezpieczenie zasobów komputera)
    private static final int MAX_CONCURRENT_CLIENTS = 1500;
    // Limity czasu połączenia z DNS/API i oczekiwania na odpowiedź
    private static final int DNS_TIMEOUT_MS = 1_000;
    private static final int API_TIMEOUT_MS = 20_000;
    private static final String FALLBACK_HOST = "localhost";
    private static final int FALLBACK_PORT = 11111;

    // Statystyki
    private static final int MAX_SECONDS = 4000;
    private static final AtomicInteger[] sentPerSecond = new AtomicInteger[MAX_SECONDS];
    private static final AtomicInteger[] okPerSecond = new AtomicInteger[MAX_SECONDS];
    private static final AtomicInteger[] errPerSecond = new AtomicInteger[MAX_SECONDS];
    private static final AtomicLong[] latencySumPerSecond = new AtomicLong[MAX_SECONDS];
    private static final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
    private static final Map<String, AtomicInteger> errorTypes = new ConcurrentHashMap<>();
    private static final AtomicInteger sessionsStarted = new AtomicInteger();
    private static final AtomicInteger sessionsRejected = new AtomicInteger();
    private static final AtomicInteger activeClients = new AtomicInteger();
    private static final AtomicInteger peakActiveClients = new AtomicInteger();
    private static final Semaphore slots = new Semaphore(MAX_CONCURRENT_CLIENTS);
    private static final AtomicInteger requestId = new AtomicInteger();

    private static long testStart;                         // moment startu fazy ruchu (ms)
    private static long testEnd;                           // moment końca fazy ruchu (ms)
    private static KeyPair clientKeys;                     // wspólna para RSA (API nie weryfikuje kluczy klienta)
    private static List<String[]> accounts = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        double rate = Double.parseDouble(args[0]);         // docelowe natężenie: żądań na sekundę
        int durationSec = Integer.parseInt(args[1]);       // czas trwania fazy ruchu
        for (String a : args[2].split(",")) {              // konta w formacie login:hasło
            accounts.add(a.split(":", 2));
        }
        String prefix = args[3];                           // przedrostek plików wynikowych
        testStart = args.length > 4 ? Long.parseLong(args[4]) : System.currentTimeMillis();
        testEnd = testStart + durationSec * 1000L;
        for (int i = 0; i < MAX_SECONDS; i++) {
            sentPerSecond[i] = new AtomicInteger();
            okPerSecond[i] = new AtomicInteger();
            errPerSecond[i] = new AtomicInteger();
            latencySumPerSecond[i] = new AtomicLong();
        }
        clientKeys = new Encryption().generateKeyPair();

        long wait = testStart - System.currentTimeMillis();
        if (wait > 0) {
            Thread.sleep(wait);                            // czekaj na granicę slotu
        }
        System.out.println("[LoadGenerator] start: " + rate + " req/s przez " + durationSec + " s");

        // Natężenie (req/s) = nowi klienci na sekundę x średnia liczba żądań na klienta,
        // więc częstość pojawiania się klientów wyliczamy dzieląc zadane natężenie przez średnią długość sesji
        double meanRequests = (MIN_REQUESTS + MAX_REQUESTS) / 2.0;
        double arrivalsPerSec = rate / meanRequests;       // tyle nowych klientów na sekundę daje zadane natężenie
        Random random = new Random();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            // Rozgrzewka: na starcie część klientów jest już "w trakcie sesji", by natężenie nie rosło od zera
            int warm = (int) Math.round(rate * THINK_MS / 1000.0);
            for (int i = 0; i < warm; i++) {
                pool.submit(LoadGenerator::clientSession);
            }
            long nextArrival = System.currentTimeMillis();
            while (nextArrival < testEnd) {
                long now = System.currentTimeMillis();
                if (nextArrival > now) {
                    Thread.sleep(nextArrival - now);
                }
                if (slots.tryAcquire()) {
                    pool.submit(LoadGenerator::clientSession);
                } else {
                    sessionsRejected.incrementAndGet();     // za dużo jednoczesnych klientów - pomijamy
                }
                // Odstępy między przybyciami o rozkładzie wykładniczym (odwrotność dystrybuanty) = proces Poissona,
                // czyli ruch "losowy jak w realu", a nie metronom z równymi odstępami
                nextArrival += (long) (-Math.log(1 - random.nextDouble()) / arrivalsPerSec * 1000);
            }
        }                                                  // zamknięcie puli czeka na zakończenie sesji
        writeResults(prefix, rate, durationSec);
    }

    /** Jeden wirtualny klient: DNS -> połączenie -> handshake -> kilka logowań -> rozłączenie. */
    private static void clientSession() {
        int active = activeClients.incrementAndGet();
        peakActiveClients.accumulateAndGet(active, Math::max);
        sessionsStarted.incrementAndGet();
        Random random = new Random();
        Socket socket = null;
        try {
            // Faza 1: połączenie z API (adres z DNS) i handshake identyczny jak w prawdziwym Client
            socket = connectToApi();
            socket.setSoTimeout(API_TIMEOUT_MS);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            PublicKey apiKey = Encryption.stringToPublicKey(in.readLine());
            out.println(Encryption.publicKeyToString(clientKeys.getPublic()));
            Encryption enc = new Encryption();
            SecretKey aes = enc.generateKey();
            out.println(enc.encryptKey(apiKey, aes));

            // Faza 2: losowa liczba żądań w sesji, każde poprzedzone "czasem do namysłu" użytkownika (rozkład wykładniczy)
            int requests = MIN_REQUESTS + random.nextInt(MAX_REQUESTS - MIN_REQUESTS + 1);
            for (int i = 0; i < requests; i++) {
                Thread.sleep((long) (-Math.log(1 - random.nextDouble()) * THINK_MS));
                if (System.currentTimeMillis() >= testEnd) {
                    break;                                  // faza ruchu się skończyła
                }
                String[] account = accounts.get(random.nextInt(accounts.size()));
                // Indeks sekundy testu - statystyki liczymy w kubełkach po sekundzie od startu fazy ruchu
                int sec = (int) Math.min(MAX_SECONDS - 1, (System.currentTimeMillis() - testStart) / 1000);
                if (sec < 0) {
                    sec = 0;
                }
                sentPerSecond[sec].incrementAndGet();
                long t0 = System.nanoTime();
                try {
                    out.println(enc.encrypt(Json.object("type", "Login_request", "id", requestId.incrementAndGet(),
                            "login", account[0], "password", account[1]), aes));
                    String line = in.readLine();
                    if (line == null) {
                        throw new IOException("zamkniete");
                    }
                    // Opóźnienie mierzymy od wysłania żądania do odebrania pełnej odpowiedzi; sukces = status 200
                    int status = Json.getInt(Json.parse(Encryption.decrypt(line, aes)), "status", 0);
                    long ms = (System.nanoTime() - t0) / 1_000_000;
                    latencies.add(ms);
                    latencySumPerSecond[sec].addAndGet(ms);
                    if (status == 200) {
                        okPerSecond[sec].incrementAndGet();
                    } else {
                        errPerSecond[sec].incrementAndGet();
                        countError("status " + status);
                    }
                } catch (java.net.SocketTimeoutException e) {
                    errPerSecond[sec].incrementAndGet();
                    countError("timeout");
                    break;
                } catch (Exception e) {
                    errPerSecond[sec].incrementAndGet();
                    countError("polaczenie: " + e.getClass().getSimpleName());
                    break;
                }
            }
        } catch (Exception e) {
            countError("sesja: " + e.getClass().getSimpleName());
        } finally {
            // Zawsze sprzątamy: zamknięcie gniazda, aktualizacja liczników i zwolnienie miejsca w limicie jednoczesnych klientów
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
            }
            activeClients.decrementAndGet();
            slots.release();
        }
    }

    private static void countError(String type) {
        errorTypes.computeIfAbsent(type, k -> new AtomicInteger()).incrementAndGet();
    }

    /** Pyta DNS o adres API i łączy się z nim; przy braku odpowiedzi DNS używa localhost:11111. */
    private static Socket connectToApi() throws IOException {
        InetSocketAddress resolved = resolveApi();
        if (resolved != null) {
            try {
                return new Socket(resolved.getHostString(), resolved.getPort());
            } catch (IOException ignored) {
            }
        }
        return new Socket(FALLBACK_HOST, FALLBACK_PORT);
    }

    private static InetSocketAddress resolveApi() {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("localhost", Dns.PORT), DNS_TIMEOUT_MS);
            socket.setSoTimeout(DNS_TIMEOUT_MS);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            out.println(Json.object("type", "Dns_query", "name", "api"));
            String response = in.readLine();
            if (response == null) {
                return null;
            }
            Map<String, Object> msg = Json.parse(response);
            String ip = Json.getString(msg, "ip");
            int port = Json.getInt(msg, "port", -1);
            if (Json.getInt(msg, "status", 0) != 200 || ip == null || port < 1) {
                return null;
            }
            return new InetSocketAddress(ip, port);
        } catch (IOException e) {
            return null;
        }
    }

    /** Zapisuje statystyki na sekundę oraz podsumowanie z opóźnieniami i błędami. */
    private static void writeResults(String prefix, double rate, int durationSec) throws IOException {
        StringBuilder csv = new StringBuilder("second,sent,ok,errors,avg_latency_ms\n");
        long totalSent = 0, totalOk = 0, totalErr = 0;
        for (int s = 0; s < Math.min(MAX_SECONDS, durationSec + 30); s++) {
            int sent = sentPerSecond[s].get();
            int ok = okPerSecond[s].get();
            int err = errPerSecond[s].get();
            long sum = latencySumPerSecond[s].get();
            int done = ok + err;
            csv.append(s).append(',').append(sent).append(',').append(ok).append(',').append(err).append(',')
                    .append(done == 0 ? 0 : sum / done).append('\n');
            totalSent += sent;
            totalOk += ok;
            totalErr += err;
        }
        Files.writeString(Path.of(prefix + "_seconds.csv"), csv.toString());

        List<Long> sorted = new ArrayList<>(latencies);
        java.util.Collections.sort(sorted);
        StringBuilder sb = new StringBuilder();
        sb.append("docelowe natezenie: ").append(rate).append(" req/s, czas: ").append(durationSec).append(" s\n");
        sb.append("wyslano zadan: ").append(totalSent).append(" (srednio ").append(String.format("%.1f", totalSent / (double) durationSec)).append(" req/s)\n");
        sb.append("odpowiedzi 200: ").append(totalOk).append("\n");
        sb.append("bledy: ").append(totalErr).append("\n");
        for (Map.Entry<String, AtomicInteger> e : errorTypes.entrySet()) {
            sb.append("  ").append(e.getKey()).append(": ").append(e.getValue().get()).append("\n");
        }
        sb.append("sesje klientow: ").append(sessionsStarted.get()).append(", szczyt rownoczesnych: ").append(peakActiveClients.get())
                .append(", odrzucone (limit): ").append(sessionsRejected.get()).append("\n");
        if (!sorted.isEmpty()) {
            sb.append("opoznienie ms: p50=").append(percentile(sorted, 0.50)).append(" p95=").append(percentile(sorted, 0.95))
                    .append(" p99=").append(percentile(sorted, 0.99)).append(" max=").append(sorted.get(sorted.size() - 1)).append("\n");
        }
        Files.writeString(Path.of(prefix + "_summary.txt"), sb.toString());
        System.out.println(sb);
    }

    private static long percentile(List<Long> sorted, double p) {
        int idx = (int) Math.ceil(p * sorted.size()) - 1;
        return sorted.get(Math.max(0, idx));
    }
}
