package Nodes;

import Communication.Channel;
import Communication.HeartbeatMonitor;
import Communication.Peer;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;

public abstract class BaseNode {
    protected final int myPort;
    protected volatile boolean working = true;
    protected final ServerSocket serverSocket;
    protected final String msName;
    public int clientNumber = 0;
    protected volatile Channel supervisor;
    private final String supervisorHost;
    private final int supervisorPort;
    private static final long SUPERVISOR_RECONNECT_TIMEOUT_MS = 60_000;
    private static final long SUPERVISOR_RECONNECT_DELAY_MS = 1_000;
    private final AtomicInteger requestsInInterval = new AtomicInteger(0);
    private final AtomicInteger invalidInInterval = new AtomicInteger(0);

    protected boolean countsConnectionsAsRequests() {
        return true;
    }

    protected void recordRequest() {
        requestsInInterval.incrementAndGet();
    }

    protected void recordInvalid() {
        invalidInInterval.incrementAndGet();
    }

    public String getMsName() {
        return msName;
    }

    public BaseNode(String[] initArgs) throws IOException {
        this.msName = initArgs[0];
        this.myPort = Integer.parseInt(initArgs[1]);
        System.out.println(getMsName());
        serverSocket = new ServerSocket(myPort);
        this.supervisorHost = initArgs[2];
        this.supervisorPort = Integer.parseInt(initArgs[3]);
        supervisor = new Channel(new Socket(supervisorHost, supervisorPort), msName, supervisorPeer());
    }

    protected Peer supervisorPeer() {
        return Peer.AGENT;
    }

    protected void start() {
        new Thread(this::supervisorLoop, msName + "-supervisor").start();
        new Thread(this::heartbeatLoop, msName + "-heartbeat").start();
        new Thread(this::handleClientLoop, msName + "-accept").start();
    }

    private static double loadFor(int requests) {
        return Math.min(requests / 10.0, 1.0);
    }

    protected abstract void handleTask(Socket socket);

    private void handleClientLoop() {
        while (working) {
            try {
                Socket clientSocket = serverSocket.accept();
                if (countsConnectionsAsRequests()) {
                    recordRequest();
                }
                new Thread(() -> handleTask(clientSocket)).start();
            } catch (IOException e) {
                if (working) {
                    System.out.println("Błąd akceptowania połączenia: " + e.getMessage());
                }
            }
        }
    }

    private void supervisorLoop() {
        while (working) {
            try {
                String message;
                while ((message = supervisor.receive()) != null) {
                    if (message.contains("StopWorking")) {
                        working = false;
                        supervisor.send("zamykam strumienie i kończę działanie");
                        supervisor.close();
                        System.exit(0);
                    }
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

    private boolean reconnectSupervisor() {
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
                supervisor.send(Utils.Json.object("type", "Heartbeat", "name", msName, "port", myPort, "load", 0.0), false);
                return true;
            } catch (IOException e) {
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    private void heartbeatLoop() {
        while (working) {
            try {
                int requests = requestsInInterval.getAndSet(0);
                int invalid = invalidInInterval.getAndSet(0);
                supervisor.send(Utils.Json.object("type", "Heartbeat", "name", msName, "port", myPort,
                        "requests", requests, "invalid", invalid, "load", loadFor(requests)), false);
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
