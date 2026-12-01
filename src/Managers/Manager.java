package Managers;

import Communication.Channel;
import Communication.HeartbeatMonitor;
import Communication.Peer;
import Forecast.Forecaster;
import Utils.Json;
import Utils.MsInfo;
import Utils.Status;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Manager {
    private static final int FIRST_AGENT_PORT = 22222;
    private static final String AGENT_IP = "localhost";
    private static final long RESTART_DELAY_MS = 2_000;
    private static final int FORECASTER_PORT = Forecaster.DEFAULT_PORT;
    private static final int FORECASTER_CONNECT_TIMEOUT_MS = 500;
    private static final int FORECASTER_REPLY_TIMEOUT_MS = 5_000;
    private static final long ADVICE_INITIAL_DELAY_S = 30;
    private static final long ADVICE_PERIOD_S = 60;
    private static final boolean ADVISORY_ONLY = true;

    private static final class AgentRecord {
        final String serviceType;
        final String name;
        final int port;
        volatile Process process;

        AgentRecord(String serviceType, int port) {
            this.serviceType = serviceType;
            this.name = "Agent_" + serviceType;
            this.port = port;
        }
    }

    private static final class InstanceState {
        volatile double load;
        volatile int requests;
        volatile long lastReport;
        volatile long lastChosen;
    }

    private static final long INSTANCE_REPORT_TTL_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;

    private final ServerSocket serverSocket;
    private final Map<String, Map<String, InstanceState>> instances = new ConcurrentHashMap<>();
    private final Map<String, AgentRecord> agents = new ConcurrentHashMap<>();
    private final Map<String, String> lastAdvice = new ConcurrentHashMap<>();
    private volatile Process forecasterProcess;
    private volatile boolean forecasterUp = true;
    private final HeartbeatMonitor monitor = new HeartbeatMonitor(
            (name, load) -> System.out.println("[Manager]: " + name + " ma wysokie obciążenie: " + load),
            this::handleSilent);

    public Manager(int port) throws IOException, InterruptedException {
        serverSocket = new ServerSocket(port);
        monitor.start();
        new Thread(this::acceptLoop).start();
        Thread.sleep(500);

        int agentPort = FIRST_AGENT_PORT;
        List<String> types = List.copyOf(Agent.serviceTypes());
        for (String type : types) {
            AgentRecord record = new AgentRecord(type, agentPort++);
            agents.put(type, record);
            spawnAgent(record);
        }
        spawnForecaster();
        startAdvisor();
    }

    private void acceptLoop() {
        System.out.println("[Manager]: Nasłuchuję na porcie " + serverSocket.getLocalPort());
        while (true) {
            try {
                Socket socket = serverSocket.accept();
                new Thread(() -> handleConnection(socket)).start();
            } catch (IOException e) {
                System.out.println("[Manager]: Błąd: " + e.getMessage());
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (Channel peer = new Channel(socket, "Manager", Peer.AGENT)) {
            String message;
            while ((message = peer.receive(false)) != null) {
                String type;
                Map<String, Object> msg;
                try {
                    msg = Json.parse(message);
                    type = Json.getString(msg, "type");
                } catch (IOException e) {
                    peer.logIncoming(message);
                    continue;
                }
                if ("Heartbeat".equals(type)) {
                    monitor.onHeartbeat(message);
                } else if ("Instance_status".equals(type)) {
                    recordInstanceStatus(msg);
                } else if ("Traffic_report".equals(type)) {
                    forwardTraffic(message);
                } else if ("Agent_request".equals(type)) {
                    peer.logIncoming(message);
                    peer.send(handleAgentRequest(Json.getString(msg, "service")));
                } else {
                    peer.logIncoming(message);
                }
            }
        } catch (Exception e) {
            System.out.println("[Manager]: Połączenie zamknięte: " + e.getMessage());
        }
    }

    private void spawnForecaster() {
        try {
            Process process = createForecasterProcess();
            forecasterProcess = process;
            process.onExit().thenRun(() -> onForecasterExit(process));
        } catch (IOException e) {
            System.out.println("[Manager]: Nie udało się uruchomić Forecastera: " + e.getMessage());
        }
    }

    private void onForecasterExit(Process exited) {
        if (forecasterProcess != exited) {
            return;
        }
        System.out.println("[Manager]: Forecaster zakończył działanie, uruchamiam ponownie");
        new Thread(() -> {
            try {
                Thread.sleep(RESTART_DELAY_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            spawnForecaster();
        }, "forecaster-restart").start();
    }

    private Process createForecasterProcess() throws IOException {
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-cp", System.getProperty("java.class.path"),
                "Forecast.Forecaster",
                String.valueOf(FORECASTER_PORT)
        );
        pb.inheritIO();
        return pb.start();
    }

    private Map<String, Object> forecasterRequest(String json, boolean expectReply) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress("localhost", FORECASTER_PORT), FORECASTER_CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(FORECASTER_REPLY_TIMEOUT_MS);
        } catch (IOException e) {
            socket.close();
            throw e;
        }
        try (Channel forecaster = new Channel(socket, "Manager", Peer.FORECASTER)) {
            forecaster.send(json, false);
            if (!expectReply) {
                return null;
            }
            String response = forecaster.receive(false);
            if (response == null) {
                throw new IOException("Forecaster zamknął połączenie");
            }
            return Json.parse(response);
        }
    }

    private void markForecaster(boolean up) {
        if (forecasterUp == up) {
            return;
        }
        forecasterUp = up;
        System.out.println(up
                ? "[Manager]: Forecaster znowu dostępny"
                : "[Manager]: Forecaster niedostępny, system działa reaktywnie, ruch nie jest zapisywany");
    }

    private void forwardTraffic(String report) {
        try {
            forecasterRequest(report, false);
            markForecaster(true);
        } catch (IOException e) {
            markForecaster(false);
        }
    }

    private void startAdvisor() {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "manager-advisor");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::adviseOnce, ADVICE_INITIAL_DELAY_S, ADVICE_PERIOD_S, TimeUnit.SECONDS);
    }

    private void adviseOnce() {
        for (String service : Agent.serviceTypes()) {
            try {
                Map<String, Object> plan = forecasterRequest(
                        Json.object("type", "Plan_request", "service", service, "ahead", 1), true);
                markForecaster(true);
                if (!Json.getBoolean(plan, "hasData", false)) {
                    lastAdvice.remove(service);
                    continue;
                }
                int recommended = Json.getInt(plan, "instances", 0);
                int current = activeInstances(service);
                String advice = service + " " + Json.getString(plan, "slot") + ": zalecane instancje " + recommended
                        + ", obecnie " + current;
                if (!advice.equals(lastAdvice.put(service, advice))) {
                    onPlan(service, recommended, current, advice);
                }
            } catch (IOException e) {
                markForecaster(false);
                return;
            }
        }
    }

    private void onPlan(String service, int recommended, int current, String advice) {
        if (ADVISORY_ONLY) {
            System.out.println("[Doradca] " + advice + " (tryb doradczy, bez zmian)");
            return;
        }
    }

    private int activeInstances(String service) {
        Map<String, InstanceState> known = instances.get(service);
        if (known == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        int count = 0;
        for (InstanceState state : known.values()) {
            if (now - state.lastReport <= INSTANCE_REPORT_TTL_MS) {
                count++;
            }
        }
        return count;
    }

    private String handleAgentRequest(String service) {
        AgentRecord record = service == null ? null : agents.get(service);
        if (record == null) {
            return Json.object("type", "Agent_response", "status", Status.NOT_FOUND, "message", "nieznana usługa");
        }
        Process process = record.process;
        if (process == null || !process.isAlive()) {
            return Json.object("type", "Agent_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "agent usługi jest chwilowo niedostępny");
        }
        String instance = chooseInstance(service);
        return Json.object("type", "Agent_response", "status", Status.OK,
                "ip", AGENT_IP, "port", record.port, "instance", instance);
    }

    private void recordInstanceStatus(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");
        String name = Json.getString(msg, "name");
        if (service == null || name == null) {
            return;
        }
        InstanceState state = instances.computeIfAbsent(service, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(name, k -> new InstanceState());
        state.load = Json.getDouble(msg, "load", 0.0);
        state.requests = Json.getInt(msg, "requests", 0);
        state.lastReport = System.currentTimeMillis();
    }

    private synchronized String chooseInstance(String service) {
        Map<String, InstanceState> known = instances.get(service);
        if (known == null) {
            return null;
        }
        long now = System.currentTimeMillis();
        known.values().removeIf(s -> now - s.lastReport > INSTANCE_REPORT_TTL_MS);
        String best = null;
        String bestAny = null;
        for (Map.Entry<String, InstanceState> e : known.entrySet()) {
            bestAny = better(known, bestAny, e.getKey()) ? e.getKey() : bestAny;
            if (e.getValue().load <= HeartbeatMonitor.LOAD_THRESHOLD) {
                best = better(known, best, e.getKey()) ? e.getKey() : best;
            }
        }
        String chosen = best != null ? best : bestAny;
        if (chosen != null) {
            known.get(chosen).lastChosen = now;
        }
        return chosen;
    }

    private static boolean better(Map<String, InstanceState> known, String current, String candidate) {
        if (current == null) {
            return true;
        }
        InstanceState c = known.get(current);
        InstanceState n = known.get(candidate);
        if (n.load != c.load) {
            return n.load < c.load;
        }
        return n.lastChosen < c.lastChosen;
    }

    private void spawnAgent(AgentRecord record) {
        try {
            Process process = createProcess(record);
            record.process = process;
            monitor.register(record.name, new MsInfo(process, AGENT_IP, record.port));
            process.onExit().thenRun(() -> onAgentExit(record, process));
        } catch (IOException e) {
            System.out.println("[Manager]: Nie udało się uruchomić " + record.name + ": " + e.getMessage());
        }
    }

    private void onAgentExit(AgentRecord record, Process exited) {
        if (record.process != exited) {
            return;
        }
        System.out.println("[Manager]: " + record.name + " zakończył działanie, uruchamiam ponownie");
        new Thread(() -> {
            try {
                Thread.sleep(RESTART_DELAY_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            spawnAgent(record);
        }, record.name + "-restart").start();
    }

    private void handleSilent(String name) {
        System.out.println("[Monitor] brak heartbeata od: " + name);
    }

    private Process createProcess(AgentRecord record) throws IOException {
        String classPath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-cp", classPath,
                "Managers.Agent",
                record.name,
                String.valueOf(record.port),
                "localhost",
                String.valueOf(serverSocket.getLocalPort()),
                "localhost",
                String.valueOf(serverSocket.getLocalPort()),
                record.serviceType
        );
        pb.inheritIO();
        return pb.start();
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        new Manager(6767);
    }
}
