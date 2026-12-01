package Forecast;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;

public interface TrafficStore {
    void addSample(String service, LocalDateTime slotStart, long requests, long invalid, long coveredMs);

    void flush() throws SQLException;

    List<Long> history(String service, LocalDateTime target, int weeksBack, long minCoveredMs, LocalDateTime before) throws SQLException;

    void savePlan(String service, Plan plan) throws SQLException;

    List<String> services() throws SQLException;
}
