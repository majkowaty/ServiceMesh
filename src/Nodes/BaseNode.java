package Nodes;

import Communication.Channel;
import Communication.HeartbeatMonitor;
import Communication.Peer;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bazowa klasa każdego węzła systemu (API, Login, Register, a także Agent).
 * Zapewnia: serwer TCP przyjmujący połączenia, kanał do "nadzorcy" (Agent lub Manager),
 * okresowe wysyłanie heartbeatów z obciążeniem, liczniki żądań oraz ponowne łączenie
 * z nadzorcą po utracie połączenia. Podklasy implementują {@link #handleTask(Socket)}.
 */
public abstract class BaseNode {
    protected final int myPort;
    // Flaga pracy; false = węzeł się zamyka i pętle mają się zakończyć
    protected volatile boolean working = true;
    protected final ServerSocket serverSocket;
    protected final String msName;
    public int clientNumber = 0;
    // Kanał do nadzorcy; volatile, bo może zostać podmieniony po ponownym połączeniu
    protected volatile Channel supervisor;
    private final String supervisorHost;
    private final int supervisorPort;
    // Jak długo i jak często próbować odnowić połączenie z nadzorcą
    private static final long SUPERVISOR_RECONNECT_TIMEOUT_MS = 60_000;
    private static final long SUPERVISOR_RECONNECT_DELAY_MS = 1_000;
    // Liczniki zerowane po każdym heartbeacie (czyli liczone "na interwał")
    private final AtomicInteger requestsInInterval = new AtomicInteger(0);
    private final AtomicInteger invalidInInterval = new AtomicInteger(0);

    /** Czy każde przyjęte połączenie ma być liczone jako żądanie (API liczy żądania samodzielnie, więc wyłącza to). */
    protected boolean countsConnectionsAsRequests() {
        return true;
    }

    /** Rejestruje jedno obsłużone żądanie (wchodzi do obliczenia obciążenia). */
    protected void recordRequest() {
        requestsInInterval.incrementAndGet();
    }

    /** Rejestruje żądanie odrzucone jako nieprawidłowe (raportowane osobno, by odfiltrować je z ruchu "ważnego"). */
    protected void recordInvalid() {
        invalidInInterval.incrementAndGet();
    }

    public String getMsName() {
        return msName;
    }

    /**
     * Argumenty: [0] nazwa, [1] port własny, [2] host nadzorcy, [3] port nadzorcy.
     * Otwiera port nasłuchu i łączy się z nadzorcą.
     */
    public BaseNode(String[] initArgs) throws IOException {
        this.msName = initArgs[0];
        this.myPort = Integer.parseInt(initArgs[1]);
        System.out.println(getMsName());
        // Najpierw otwieramy własny port - jeśli jest zajęty, konstruktor rzuci wyjątek i proces od razu padnie,
        // zanim zdążymy zgłosić się nadzorcy jako "żywy".
        serverSocket = new ServerSocket(myPort);
        // Adres nadzorcy zapamiętujemy, bo będzie potrzebny przy ponownym łączeniu po zerwaniu połączenia
        this.supervisorHost = initArgs[2];
        this.supervisorPort = Integer.parseInt(initArgs[3]);
        // Połączenie z nadzorcą jest otwarte przez cały czas życia węzła; służy do heartbeatów i poleceń (StopWorking)
        supervisor = new Channel(new Socket(supervisorHost, supervisorPort), msName, supervisorPeer());
    }

    /** Kim jest nadzorca (do logów); domyślnie Agent, Agent nadpisuje na Managera. */
    protected Peer supervisorPeer() {
        return Peer.AGENT;
    }

    /** Uruchamia trzy wątki: nasłuch nadzorcy, wysyłanie heartbeatów i przyjmowanie połączeń. */
    protected void start() {
        new Thread(this::supervisorLoop, msName + "-supervisor").start();
        new Thread(this::heartbeatLoop, msName + "-heartbeat").start();
        new Thread(this::handleClientLoop, msName + "-accept").start();
    }

    /** Obciążenie 0.0-1.0: przyjmujemy, że 10 żądań na interwał heartbeatu to 100% obciążenia. */
    private static double loadFor(int requests) {
        return Math.min(requests / 10.0, 1.0);
    }

    /** Obsługa pojedynczego połączenia; wywoływana w osobnym wątku dla każdego klienta. */
    protected abstract void handleTask(Socket socket);

    /** Pętla akceptująca połączenia; każde trafia do własnego wątku. */
    private void handleClientLoop() {
        while (working) {
            try {
                // Blokuje do momentu przyjścia nowego połączenia
                Socket clientSocket = serverSocket.accept();
                // Mikroserwisy (Login/Register) obsługują jedno żądanie na połączenie, więc połączenie = żądanie
                if (countsConnectionsAsRequests()) {
                    recordRequest();
                }
                // Każde połączenie w osobnym wątku, żeby wolny klient nie blokował przyjmowania kolejnych
                new Thread(() -> handleTask(clientSocket)).start();
            } catch (IOException e) {
                if (working) {
                    System.out.println("Błąd akceptowania połączenia: " + e.getMessage());
                }
            }
        }
    }

    /**
     * Słucha poleceń nadzorcy ("StopWorking" kończy proces). Po zerwaniu połączenia próbuje je odnowić;
     * jeśli się nie uda w wyznaczonym czasie, węzeł kończy działanie.
     */
    private void supervisorLoop() {
        while (working) {
            try {
                String message;
                // receive() zwraca null, gdy nadzorca zamknął połączenie - wtedy wychodzimy z pętli i próbujemy się połączyć ponownie
                while ((message = supervisor.receive()) != null) {
                    if (message.contains("StopWorking")) {
                        // Polecenie zamknięcia: najpierw zatrzymujemy pozostałe pętle, potem informujemy nadzorcę i kończymy proces
                        working = false;
                        supervisor.send("zamykam strumienie i kończę działanie");
                        supervisor.close();
                        System.exit(0);
                    }
                    // Pozostałe polecenia nadzorcy (np. Agent dostaje od Managera rozkazy uruchomienia/wygaszenia instancji)
                    onSupervisorMessage(message);
                }
            } catch (Exception e) {
                System.out.println("Socket nadzorcy zamknięty: " + e.getMessage());
            }
            if (!working) {
                return;
            }
            System.out.println("[" + msName + "] utracono połączenie z nadzorcą, próbuję je odnowić");
            if (!reconnectSupervisor()) {
                System.out.println("[" + msName + "] nadzorca nie wrócił, kończę działanie");
                System.exit(1);
            }
        }
    }

    /** Wiadomość od nadzorcy inna niż "StopWorking"; domyślnie ignorowana, podklasy (Agent) ją obsługują. */
    protected void onSupervisorMessage(String message) {
    }

    /** Ponawia łączenie z nadzorcą co sekundę do upływu limitu; po sukcesie od razu wysyła heartbeat. */
    private boolean reconnectSupervisor() {
        // Zamykamy stary, martwy kanał, żeby nie wyciekał deskryptor gniazda
        try {
            supervisor.close();
        } catch (IOException ignored) {
        }
        long deadline = System.currentTimeMillis() + SUPERVISOR_RECONNECT_TIMEOUT_MS;
        while (working && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(SUPERVISOR_RECONNECT_DELAY_MS);
                supervisor = new Channel(new Socket(supervisorHost, supervisorPort), msName, supervisorPeer());
                System.out.println("[" + msName + "] połączenie z nadzorcą odnowione");
                // Od razu zgłaszamy się nadzorcy (bez czekania na kolejny interwał), z obciążeniem 0 - nie znamy jeszcze stanu
                supervisor.send(Utils.Json.object("type", "Heartbeat", "name", msName, "port", myPort, "pid", ProcessHandle.current().pid(), "load", 0.0));
                return true;
            } catch (IOException e) {
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    /** Co interwał wysyła nadzorcy heartbeat: liczbę żądań, odrzuconych oraz wyliczone obciążenie. */
    private void heartbeatLoop() {
        while (working) {
            try {
                // getAndSet(0) atomowo odczytuje i zeruje licznik, więc żądanie przychodzące w trakcie
                // wysyłania nie zginie - trafi do następnego interwału
                int requests = requestsInInterval.getAndSet(0);
                int invalid = invalidInInterval.getAndSet(0);
                supervisor.send(Utils.Json.object("type", "Heartbeat", "name", msName, "port", myPort, "pid", ProcessHandle.current().pid(),
                        "requests", requests, "invalid", invalid, "load", loadFor(requests)));
            } catch (IOException e) {
                System.out.println("Nie można wysłać heartbeatu: " + e.getMessage());
            }
            try {
                Thread.sleep(HeartbeatMonitor.HEARTBEAT_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
}
