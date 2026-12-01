package Forecast;

import Utils.Db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class MysqlTrafficStore implements TrafficStore {
    private static final class Delta {
        long requests;
        long invalid;
        long coveredMs;
    }

    private static final String UPSERT_SLOT =
            "INSERT INTO traffic_slots (service, slot_start, requests, invalid, covered_ms) VALUES (?, ?, ?, ?, ?) "
                    + "ON DUPLICATE KEY UPDATE requests = requests + VALUES(requests), "
                    + "invalid = invalid + VALUES(invalid), covered_ms = covered_ms + VALUES(covered_ms)";

    private static final String UPSERT_PLAN =
            "INSERT INTO traffic_plan (service, slot_start, expected, peak, instances, observations, created_at) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?) ON DUPLICATE KEY UPDATE expected = VALUES(expected), "
                    + "peak = VALUES(peak), instances = VALUES(instances), observations = VALUES(observations), "
                    + "created_at = VALUES(created_at)";

    private Map<String, Map<LocalDateTime, Delta>> buffer = new HashMap<>();
    private boolean tablesReady = false;

    @Override
    public synchronized void addSample(String service, LocalDateTime slotStart, long requests, long invalid, long coveredMs) {
        Delta d = buffer.computeIfAbsent(service, k -> new HashMap<>()).computeIfAbsent(slotStart, k -> new Delta());
        d.requests += requests;
        d.invalid += invalid;
        d.coveredMs += coveredMs;
    }

    @Override
    public void flush() throws SQLException {
        Map<String, Map<LocalDateTime, Delta>> pending;
        synchronized (this) {
            if (buffer.isEmpty()) {
                return;
            }
            pending = buffer;
            buffer = new HashMap<>();
        }
        try (Connection db = Db.dbConnect()) {
            ensureTables(db);
            try (PreparedStatement ps = db.prepareStatement(UPSERT_SLOT)) {
                for (Map.Entry<String, Map<LocalDateTime, Delta>> byService : pending.entrySet()) {
                    for (Map.Entry<LocalDateTime, Delta> slot : byService.getValue().entrySet()) {
                        Delta d = slot.getValue();
                        ps.setString(1, byService.getKey());
                        ps.setTimestamp(2, Timestamp.valueOf(slot.getKey()));
                        ps.setLong(3, d.requests);
                        ps.setLong(4, d.invalid);
                        ps.setLong(5, d.coveredMs);
                        ps.addBatch();
                    }
                }
                ps.executeBatch();
            }
        } catch (SQLException e) {
            restore(pending);
            throw e;
        }
    }

    private synchronized void restore(Map<String, Map<LocalDateTime, Delta>> pending) {
        for (Map.Entry<String, Map<LocalDateTime, Delta>> byService : pending.entrySet()) {
            for (Map.Entry<LocalDateTime, Delta> slot : byService.getValue().entrySet()) {
                Delta d = slot.getValue();
                addSample(byService.getKey(), slot.getKey(), d.requests, d.invalid, d.coveredMs);
            }
        }
    }

    @Override
    public List<Long> history(String service, LocalDateTime target, int weeksBack, long minCoveredMs, LocalDateTime before) throws SQLException {
        List<Long> values = new ArrayList<>();
        String query = "SELECT slot_start, requests, covered_ms FROM traffic_slots "
                + "WHERE service = ? AND slot_start >= ? AND slot_start < ?";
        try (Connection db = Db.dbConnect()) {
            ensureTables(db);
            try (PreparedStatement ps = db.prepareStatement(query)) {
                ps.setString(1, service);
                ps.setTimestamp(2, Timestamp.valueOf(target.minusWeeks(weeksBack)));
                ps.setTimestamp(3, Timestamp.valueOf(before));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        LocalDateTime start = rs.getTimestamp(1).toLocalDateTime();
                        boolean sameSlot = start.getDayOfWeek() == target.getDayOfWeek()
                                && start.toLocalTime().equals(target.toLocalTime());
                        if (sameSlot && rs.getLong(3) >= minCoveredMs) {
                            values.add(rs.getLong(2));
                        }
                    }
                }
            }
        }
        return values;
    }

    @Override
    public void savePlan(String service, Plan plan) throws SQLException {
        try (Connection db = Db.dbConnect()) {
            ensureTables(db);
            try (PreparedStatement ps = db.prepareStatement(UPSERT_PLAN)) {
                ps.setString(1, service);
                ps.setTimestamp(2, Timestamp.valueOf(plan.slotStart));
                ps.setDouble(3, plan.expected);
                ps.setDouble(4, plan.peak);
                ps.setInt(5, plan.instances);
                ps.setInt(6, plan.observations);
                ps.setTimestamp(7, Timestamp.valueOf(LocalDateTime.now()));
                ps.executeUpdate();
            }
        }
    }

    @Override
    public List<String> services() throws SQLException {
        Set<String> names = new HashSet<>();
        synchronized (this) {
            names.addAll(buffer.keySet());
        }
        try (Connection db = Db.dbConnect()) {
            ensureTables(db);
            try (Statement st = db.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT service FROM traffic_slots")) {
                while (rs.next()) {
                    names.add(rs.getString(1));
                }
            }
        }
        return new ArrayList<>(names);
    }

    private synchronized void ensureTables(Connection db) throws SQLException {
        if (tablesReady) {
            return;
        }
        try (Statement st = db.createStatement()) {
            st.executeUpdate("CREATE TABLE IF NOT EXISTS traffic_slots ("
                    + "service VARCHAR(32) NOT NULL, slot_start DATETIME NOT NULL, "
                    + "requests BIGINT NOT NULL DEFAULT 0, invalid BIGINT NOT NULL DEFAULT 0, "
                    + "covered_ms BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (service, slot_start))");
            st.executeUpdate("CREATE TABLE IF NOT EXISTS traffic_plan ("
                    + "service VARCHAR(32) NOT NULL, slot_start DATETIME NOT NULL, "
                    + "expected DOUBLE NOT NULL, peak DOUBLE NOT NULL, instances INT NOT NULL, "
                    + "observations INT NOT NULL, created_at DATETIME NOT NULL, PRIMARY KEY (service, slot_start))");
        }
        tablesReady = true;
    }
}
