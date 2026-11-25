package Communication;

import Utils.Json;
import Utils.MsInfo;

import java.io.IOException;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static Utils.Logger.colorMessage;

public class HeartbeatMonitor {
    public static final double LOAD_THRESHOLD = 0.8;
    public static final int HEARTBEAT_INTERVAL_MS = 3000;
    private static final long SILENCE_TIMEOUT_MS = HEARTBEAT_INTERVAL_MS * 3L;
    private static final long OVERLOAD_COOLDOWN_MS = 10_000;

    private final Map<String, MsInfo> nodes = new ConcurrentHashMap<>();
    private final Map<String, Long> lastOverloadAlert = new ConcurrentHashMap<>();
    private final BiConsumer<String, Double> onOverload;
    private final Consumer<String> onSilent;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "heartbeat-monitor");
        t.setDaemon(true);
        return t;
    });

    public HeartbeatMonitor(BiConsumer<String, Double> onOverload, Consumer<String> onSilent) {
        this.onOverload = onOverload;
        this.onSilent = onSilent;
    }

    public void register(String name, MsInfo info) {
        nodes.put(name, info);
    }

    public void remove(String name) {
        nodes.remove(name);
        lastOverloadAlert.remove(name);
    }

    public Map<String, MsInfo> snapshot() {
        return Map.copyOf(nodes);
    }

    public MsInfo get(String name) {
        return nodes.get(name);
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkSilence, HEARTBEAT_INTERVAL_MS, HEARTBEAT_INTERVAL_MS / 2, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    public void onHeartbeat(String message) {
        String name;
        double load;
        int requests;
        try {
            Map<String, Object> msg = Json.parse(message);
            name = Json.getString(msg, "name");
            load = Json.getDouble(msg, "load", Double.NaN);
            requests = Json.getInt(msg, "requests", 0);
        } catch (IOException e) {
            System.out.println(colorMessage("[Heartbeat] nieprawidłowa wiadomość: " + message, 196));
            return;
        }
        if (name == null || Double.isNaN(load)) {
            System.out.println(colorMessage("[Heartbeat] brak nazwy lub obciążenia: " + message, 196));
            return;
        }

        MsInfo info = nodes.get(name);
        if (info == null) {
            System.out.println(colorMessage("[Heartbeat] nieznany węzeł: " + name, 196));
            return;
        }

        info.setLastHeartbeat(System.currentTimeMillis());
        info.setLoad(load);
        info.setRequests(requests);
        info.setReady(true);
        System.out.println(colorMessage("[Heartbeat] " + name + " obciążenie: " + load, 242));

        if (load > LOAD_THRESHOLD && shouldAlert(name)) {
            System.out.println(colorMessage("[Alert] " + name + " przekroczył próg obciążenia: " + load, 196));
            onOverload.accept(name, load);
        }
    }

    private boolean shouldAlert(String name) {
        long now = System.currentTimeMillis();
        Long last = lastOverloadAlert.get(name);
        if (last != null && now - last < OVERLOAD_COOLDOWN_MS) {
            return false;
        }
        lastOverloadAlert.put(name, now);
        return true;
    }

    private void checkSilence() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, MsInfo> entry : nodes.entrySet()) {
            if (now - entry.getValue().getLastHeartbeat() > SILENCE_TIMEOUT_MS) {
                try {
                    onSilent.accept(entry.getKey());
                } catch (RuntimeException e) {
                    System.out.println("[Monitor] błąd obsługi ciszy: " + e.getMessage());
                }
            }
        }
    }
}
