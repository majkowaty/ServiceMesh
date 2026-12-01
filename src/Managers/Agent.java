package Managers;

import Communication.Channel;
import Communication.HeartbeatMonitor;
import Communication.Peer;
import Nodes.BaseNode;
import Utils.Json;
import Utils.MsInfo;
import Utils.Status;

import java.io.File;
import java.io.IOException;
import java.net.Socket;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
public class Agent extends BaseNode {
    private static final Map<String, Integer> PORT_BASES = new LinkedHashMap<>();

    static {
        PORT_BASES.put("API", 11111);
        PORT_BASES.put("Login", 12111);
        PORT_BASES.put("Register", 13111);
    }

    private static final int PORT_RANGE = 1000;
    private static final String MS_IP = "localhost";
    private static final long START_TIMEOUT_MS = 30_000;
    private static final long STARTUP_GRACE_MS = 4_000;
    private static final long SILENCE_TIMEOUT_MS = HeartbeatMonitor.HEARTBEAT_INTERVAL_MS * 3L;

    private static final int MANAGER_TIMEOUT_MS = 5_000;
    private static final int REMOTE_AGENT_TIMEOUT_MS = 35_000;

    private final String serviceType;
    private final ServiceConfig config;
    private final String managerHost;
    private final int managerPort;
    private final int portBase;
    private final HeartbeatMonitor monitor;
    private final Object spawnLock = new Object();
    private long lastScaleUp = 0;
    private final AtomicLong rawRequests = new AtomicLong();
    private final AtomicLong invalidRequests = new AtomicLong();
    private long lastTrafficReport = System.currentTimeMillis();

    public Agent(String[] initArgs) throws IOException {
        super(initArgs);
        this.managerHost = initArgs[4];
        this.managerPort = Integer.parseInt(initArgs[5]);
        this.serviceType = initArgs[6];
        Integer base = PORT_BASES.get(serviceType);
        if (base == null) {
            throw new IllegalArgumentException("Nieznany typ usługi: " + serviceType);
        }
        this.portBase = base;
        this.config = ServiceConfig.forService(serviceType);
        this.monitor = new HeartbeatMonitor(this::onInstanceOverload, this::handleSilent);
        monitor.start();
        start();
        new Thread(this::ensureMinAfterGrace, msName + "-pool-init").start();
        new Thread(this::reportLoop, msName + "-report").start();
    }

    public static void main(String[] args) throws IOException {
        new Agent(args);
    }

    public static Set<String> serviceTypes() {
        return Collections.unmodifiableSet(PORT_BASES.keySet());
    }

    @Override
    protected Peer supervisorPeer() {
        return Peer.MANAGER;
    }

    @Override
    protected void handleTask(Socket socket) {
        try (Channel peer = new Channel(socket, getMsName(), Peer.MICROSERVICE)) {
            String message;
            while ((message = peer.receive(false)) != null) {
                Map<String, Object> msg;
                try {
                    msg = Json.parse(message);
                } catch (IOException e) {
                    peer.logIncoming(message);
                    peer.send(Json.object("type", "Microservice_response", "status", Status.BAD_REQUEST, "message", "Nieprawidłowy JSON"));
                    continue;
                }
                String type = Json.getString(msg, "type");
                if ("Heartbeat".equals(type)) {
                    adoptIfUnknown(msg);
                    accumulateTraffic(msg);
                    monitor.onHeartbeat(message);
                } else if ("Microservice_request".equals(type)) {
                    peer.logIncoming(message);
                    peer.send(routeViaManager(Json.getString(msg, "service")));
                } else if ("Instance_request".equals(type)) {
                    peer.setPeer(Peer.AGENT);
                    peer.logIncoming(message);
                    peer.send(handleInstanceRequest(Json.getString(msg, "service"), Json.getString(msg, "instance")));
                } else {
                    peer.logIncoming(message);
                }
            }
        } catch (Exception e) {
            System.out.println("[Agent]: Klient zamknął połączenie: " + e.getMessage());
        }
    }

    private String routeViaManager(String service) {
        if (service == null) {
            return Json.object("type", "Microservice_response", "status", Status.BAD_REQUEST,
                    "message", "brak nazwy usługi");
        }
        try {
            Map<String, Object> choice = request(managerHost, managerPort, Peer.MANAGER, MANAGER_TIMEOUT_MS,
                    Json.object("type", "Agent_request", "service", service));
            int status = Json.getInt(choice, "status", Status.INTERNAL_ERROR);
            if (status == Status.NOT_FOUND) {
                return Json.object("type", "Microservice_response", "status", Status.NOT_FOUND,
                        "message", "nieznany mikroserwis");
            }
            String agentIp = Json.getString(choice, "ip");
            int agentPort = Json.getInt(choice, "port", -1);
            if (status != Status.OK || agentIp == null || agentPort < 0) {
                throw new IOException("Manager odmówił: " + Json.getString(choice, "message"));
            }
            Map<String, Object> reply = request(agentIp, agentPort, Peer.AGENT, REMOTE_AGENT_TIMEOUT_MS,
                    Json.object("type", "Instance_request", "service", service,
                            "instance", Json.getString(choice, "instance")));
            return relay(reply);
        } catch (IOException e) {
            System.out.println("[Agent]: nie udało się uzyskać instancji " + service + " przez Managera: " + e.getMessage());
            if (serviceType.equals(service)) {
                return handleInstanceRequest(service, null);
            }
            return Json.object("type", "Microservice_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "usługa chwilowo niedostępna");
        }
    }

    private String relay(Map<String, Object> reply) {
        int status = Json.getInt(reply, "status", Status.INTERNAL_ERROR);
        if (status != Status.OK) {
            return Json.object("type", "Microservice_response", "status", status,
                    "message", Json.getString(reply, "message"));
        }
        return Json.object("type", "Microservice_response", "status", Status.OK,
                "ip", Json.getString(reply, "ip"), "port", Json.getInt(reply, "port", -1));
    }

    private String handleInstanceRequest(String service, String instanceName) {
        if (!serviceType.equals(service)) {
            return Json.object("type", "Microservice_response", "status", Status.NOT_FOUND,
                    "message", "ten agent nie obsługuje usługi " + service);
        }
        try {
            MsInfo ms = instanceName == null ? null : monitor.get(instanceName);
            if (ms == null || !ms.isReady() || !isAlive(ms)) {
                ms = acquireInstance();
            }
            return Json.object("type", "Microservice_response", "status", Status.OK,
                    "ip", ms.getIp(), "port", ms.getPort());
        } catch (IOException e) {
            System.out.println("[Agent]: nie udało się uzyskać instancji " + serviceType + ": " + e.getMessage());
            return Json.object("type", "Microservice_response", "status", Status.SERVICE_UNAVAILABLE,
                    "message", "nie udało się uruchomić mikroserwisu");
        }
    }

    private Map<String, Object> request(String host, int port, Peer peer, int timeoutMs, String json) throws IOException {
        try (Channel channel = new Channel(new Socket(host, port), getMsName(), peer)) {
            channel.getSocket().setSoTimeout(timeoutMs);
            channel.send(json);
            String response = channel.receive();
            if (response == null) {
                throw new IOException("druga strona zamknęła połączenie");
            }
            return Json.parse(response);
        }
    }

    private void accumulateTraffic(Map<String, Object> heartbeat) {
        String name = Json.getString(heartbeat, "name");
        if (name == null || monitor.get(name) == null) {
            return;
        }
        rawRequests.addAndGet(Json.getInt(heartbeat, "requests", 0));
        invalidRequests.addAndGet(Json.getInt(heartbeat, "invalid", 0));
    }

    private void reportTraffic() throws IOException {
        long now = System.currentTimeMillis();
        long windowMs = now - lastTrafficReport;
        lastTrafficReport = now;
        long raw = rawRequests.getAndSet(0);
        long invalid = invalidRequests.getAndSet(0);
        long valid = Math.max(0, raw - invalid);
        supervisor.send(Json.object("type", "Traffic_report", "service", serviceType,
                "requests", valid, "invalid", invalid, "windowMs", windowMs), false);
    }

    private void reportLoop() {
        while (working) {
            try {
                Thread.sleep(HeartbeatMonitor.HEARTBEAT_INTERVAL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            for (Map.Entry<String, MsInfo> entry : monitor.snapshot().entrySet()) {
                MsInfo ms = entry.getValue();
                if (!ms.isReady() || !isAlive(ms)) {
                    continue;
                }
                try {
                    supervisor.send(Json.object("type", "Instance_status", "service", serviceType,
                            "name", entry.getKey(), "port", ms.getPort(),
                            "load", ms.getLoad(), "requests", ms.getRequests()), false);
                } catch (IOException e) {
                    System.out.println("[Agent]: nie udało się wysłać raportu do Managera: " + e.getMessage());
                    break;
                }
            }
            try {
                reportTraffic();
            } catch (IOException e) {
                System.out.println("[Agent]: nie udało się wysłać raportu ruchu do Managera: " + e.getMessage());
            }
        }
    }

    private void adoptIfUnknown(Map<String, Object> heartbeat) {
        String name = Json.getString(heartbeat, "name");
        int port = Json.getInt(heartbeat, "port", -1);
        if (name == null || !name.startsWith(serviceType + "_")
                || port < portBase || port >= portBase + PORT_RANGE
                || monitor.get(name) != null) {
            return;
        }
        monitor.register(name, new MsInfo(null, MS_IP, port));
        System.out.println("[Agent]: przejęto instancję " + name);
    }

    private MsInfo acquireInstance() throws IOException {
        MsInfo target;
        synchronized (spawnLock) {
            MsInfo best = pickReady();
            if (best != null) {
                return best;
            }
            target = findStarting();
            if (target == null) {
                target = spawnInstance();
            }
        }
        awaitReady(target);
        return target;
    }

    private MsInfo pickReady() {
        MsInfo best = null;
        for (MsInfo ms : monitor.snapshot().values()) {
            if (ms.isReady() && isAlive(ms) && (best == null || ms.getLoad() < best.getLoad())) {
                best = ms;
            }
        }
        return best;
    }

    private MsInfo findStarting() {
        for (MsInfo ms : monitor.snapshot().values()) {
            if (!ms.isReady() && ms.getProcess() != null && ms.getProcess().isAlive()) {
                return ms;
            }
        }
        return null;
    }

    private void awaitReady(MsInfo ms) throws IOException {
        long deadline = System.currentTimeMillis() + START_TIMEOUT_MS;
        while (!ms.isReady()) {
            if (!isAlive(ms) || System.currentTimeMillis() > deadline) {
                throw new IOException("Mikroserwis " + serviceType + " nie wystartował");
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Przerwano oczekiwanie na " + serviceType);
            }
        }
    }

    private MsInfo spawnInstance() throws IOException {
        int port = allocatePort();
        String name = serviceType + "_" + port;
        Process process = createProcess(name, port);
        MsInfo ms = new MsInfo(process, MS_IP, port);
        monitor.register(name, ms);
        System.out.println("[Agent]: uruchomiono instancję " + name);
        return ms;
    }

    private int allocatePort() throws IOException {
        for (int port = portBase; port < portBase + PORT_RANGE; port++) {
            if (!isPortUsedInPool(port) && !isPortReady(MS_IP, port)) {
                return port;
            }
        }
        throw new IOException("Brak wolnych portów dla " + serviceType);
    }

    private boolean isPortUsedInPool(int port) {
        for (MsInfo ms : monitor.snapshot().values()) {
            if (ms.getPort() == port) {
                return true;
            }
        }
        return false;
    }

    private boolean isAlive(MsInfo ms) {
        if (ms.getProcess() != null) {
            return ms.getProcess().isAlive();
        }
        return System.currentTimeMillis() - ms.getLastHeartbeat() < SILENCE_TIMEOUT_MS;
    }

    private boolean isPortReady(String ip, int port) {
        try (Socket testSocket = new Socket(ip, port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private Process createProcess(String name, int port) throws IOException {
        String classPath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                "java", "-cp", classPath,
                "Nodes." + serviceType,
                name,
                String.valueOf(port),
                "localhost",
                String.valueOf(myPort),
                "localhost",
                String.valueOf(myPort)
        );
        pb.directory(new File(System.getProperty("user.dir")));
        pb.inheritIO();
        return pb.start();
    }

    private void ensureMinAfterGrace() {
        try {
            Thread.sleep(STARTUP_GRACE_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        fillToMin();
    }

    private void fillToMin() {
        synchronized (spawnLock) {
            while (monitor.snapshot().size() < config.minInstances) {
                try {
                    spawnInstance();
                } catch (IOException e) {
                    System.out.println("[Agent]: nie udało się uruchomić instancji " + serviceType + ": " + e.getMessage());
                    return;
                }
            }
        }
    }

    private void onInstanceOverload(String name, double load) {
        synchronized (spawnLock) {
            long now = System.currentTimeMillis();
            if (now - lastScaleUp < config.scaleUpCooldownMs) {
                return;
            }
            if (monitor.snapshot().size() >= config.maxInstances) {
                System.out.println("[Agent]: " + name + " przeciążony (" + load + "), ale osiągnięto limit "
                        + config.maxInstances + " instancji");
                return;
            }
            try {
                spawnInstance();
                lastScaleUp = now;
            } catch (IOException e) {
                System.out.println("[Agent]: nie udało się dołożyć instancji " + serviceType + ": " + e.getMessage());
            }
        }
    }

    private void handleSilent(String name) {
        MsInfo info = monitor.get(name);
        if (info == null) {
            return;
        }
        System.out.println("[Monitor] brak heartbeata od: " + name);
        boolean dead = info.getProcess() == null || !info.getProcess().isAlive();
        if (dead) {
            System.out.println("[Monitor] instancja " + name + " nie żyje, usuwam z puli");
            monitor.remove(name);
            fillToMin();
        }
    }
}
