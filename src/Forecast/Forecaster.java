package Forecast;

import Communication.Channel;
import Communication.Peer;
import Utils.Json;
import Utils.Status;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class Forecaster {
    public static final int DEFAULT_PORT = 6868;
    private static final long FLUSH_INTERVAL_MS = 30_000;
    private static final long ADVICE_CHECK_INTERVAL_MS = 30_000;
    private static final int ADVICE_SLOTS_AHEAD = 4;
    private static final int MAX_AHEAD = 96;
    private static final long MAX_WINDOW_MS = 60_000;

    private final ServerSocket serverSocket;
    private final TrafficStore store;
    private final SeasonalPlanner planner;
    private final Set<String> seenServices = ConcurrentHashMap.newKeySet();
    private volatile boolean dbDown = false;

    public Forecaster(int port, TrafficStore store) throws IOException {
        this.serverSocket = new ServerSocket(port);
        this.store = store;
        this.planner = new SeasonalPlanner(store);
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        new Forecaster(port, new MysqlTrafficStore()).run();
    }

    public void run() {
        System.out.println("[Forecaster]: nasłuchuję na porcie " + serverSocket.getLocalPort()
                + " (minimum obserwacji: " + planner.getMinObservations() + ")");
        startDaemon(this::flushLoop, "forecaster-flush");
        startDaemon(this::adviceLoop, "forecaster-advice");
        while (true) {
            try {
                Socket socket = serverSocket.accept();
                new Thread(() -> handleConnection(socket)).start();
            } catch (IOException e) {
                System.out.println("[Forecaster]: błąd akceptowania połączenia: " + e.getMessage());
            }
        }
    }

    private static void startDaemon(Runnable task, String name) {
        Thread t = new Thread(task, name);
        t.setDaemon(true);
        t.start();
    }

    private void handleConnection(Socket socket) {
        try (Channel peer = new Channel(socket, "Forecaster", Peer.MANAGER)) {
            String message;
            while ((message = peer.receive(false)) != null) {
                Map<String, Object> msg;
                try {
                    msg = Json.parse(message);
                } catch (IOException e) {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieprawidłowy JSON"), false);
                    continue;
                }
                String type = Json.getString(msg, "type");
                if ("Traffic_report".equals(type)) {
                    handleTraffic(msg);
                } else if ("Plan_request".equals(type)) {
                    peer.send(handlePlanRequest(msg), false);
                } else {
                    peer.send(Status.error(Status.BAD_REQUEST, "Nieznany typ wiadomości"), false);
                }
            }
        } catch (Exception e) {
            System.out.println("[Forecaster]: połączenie zamknięte: " + e.getMessage());
        }
    }

    private void handleTraffic(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");
        long requests = Json.getInt(msg, "requests", -1);
        long invalid = Json.getInt(msg, "invalid", 0);
        long windowMs = Json.getInt(msg, "windowMs", 0);
        if (service == null || requests < 0 || windowMs <= 0 || windowMs > MAX_WINDOW_MS) {
            return;
        }
        if (seenServices.add(service)) {
            System.out.println("[Forecaster]: pierwszy raport ruchu od usługi " + service);
        }
        store.addSample(service, SeasonalPlanner.slotStart(LocalDateTime.now()), requests, invalid, windowMs);
    }

    private String handlePlanRequest(Map<String, Object> msg) {
        String service = Json.getString(msg, "service");
        int ahead = Json.getInt(msg, "ahead", 1);
        if (service == null || ahead < 0 || ahead > MAX_AHEAD) {
            return Json.object("type", "Plan_response", "status", Status.BAD_REQUEST, "message", "Nieprawidłowe zapytanie");
        }
        try {
            store.flush();
            Plan plan = planner.plan(service, LocalDateTime.now(), ahead);
            return planJson(service, plan);
        } catch (SQLException e) {
            return Json.object("type", "Plan_response", "status", Status.OK, "service", service,
                    "hasData", false, "message", "baza niedostępna");
        }
    }

    private static String planJson(String service, Plan plan) {
        return Json.object("type", "Plan_response", "status", Status.OK, "service", service,
                "hasData", plan.hasData, "slot", plan.slotStart.toString(),
                "expected", Math.round(plan.expected), "peak", Math.round(plan.peak),
                "instances", plan.instances, "observations", plan.observations);
    }

    private void flushLoop() {
        while (true) {
            try {
                Thread.sleep(FLUSH_INTERVAL_MS);
                store.flush();
                if (dbDown) {
                    dbDown = false;
                    System.out.println("[Forecaster]: baza danych znowu dostępna");
                }
            } catch (InterruptedException e) {
                return;
            } catch (SQLException e) {
                reportDbDown(e);
            }
        }
    }

    private void reportDbDown(SQLException e) {
        if (!dbDown) {
            dbDown = true;
            System.out.println("[Forecaster]: baza danych niedostępna (" + e.getMessage()
                    + "), raporty ruchu czekają w pamięci");
        }
    }

    private void adviceLoop() {
        LocalDateTime lastSlot = null;
        try {
            Thread.sleep(5_000);
            while (true) {
                LocalDateTime slot = SeasonalPlanner.slotStart(LocalDateTime.now());
                if (!slot.equals(lastSlot)) {
                    try {
                        computeAdvice();
                        lastSlot = slot;
                    } catch (SQLException e) {
                        reportDbDown(e);
                    }
                }
                Thread.sleep(ADVICE_CHECK_INTERVAL_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void computeAdvice() throws SQLException {
        store.flush();
        for (String service : store.services()) {
            for (int ahead = 1; ahead <= ADVICE_SLOTS_AHEAD; ahead++) {
                Plan plan = planner.plan(service, LocalDateTime.now(), ahead);
                if (plan.hasData) {
                    store.savePlan(service, plan);
                    System.out.println("[Forecaster]: " + service + " " + plan.slotStart.toLocalTime()
                            + " prognoza " + Math.round(plan.expected) + ", szczyt " + Math.round(plan.peak)
                            + " -> zalecane instancje: " + plan.instances + " (obserwacje: " + plan.observations + ")");
                } else {
                    System.out.println("[Forecaster]: " + service + " " + plan.slotStart.toLocalTime()
                            + " brak danych (obserwacje: " + plan.observations + "/" + planner.getMinObservations()
                            + "), system działa reaktywnie");
                }
            }
        }
    }
}
