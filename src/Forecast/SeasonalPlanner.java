package Forecast;

import Managers.ServiceConfig;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

public class SeasonalPlanner {
    public static final int SLOT_MINUTES = 15;
    public static final long SLOT_MS = SLOT_MINUTES * 60_000L;
    private static final int WEEKS_BACK = 8;
    private static final double MIN_COVERAGE = 0.8;
    private static final double PEAK_PERCENTILE = 0.95;

    private final TrafficStore store;
    private final int minObservations;

    public SeasonalPlanner(TrafficStore store) {
        this(store, Integer.getInteger("forecast.minObservations", 3));
    }

    public SeasonalPlanner(TrafficStore store, int minObservations) {
        this.store = store;
        this.minObservations = minObservations;
    }

    public int getMinObservations() {
        return minObservations;
    }

    public static LocalDateTime slotStart(LocalDateTime time) {
        int minute = time.getMinute() / SLOT_MINUTES * SLOT_MINUTES;
        return time.withMinute(minute).withSecond(0).withNano(0);
    }

    public Plan plan(String service, LocalDateTime now, int ahead) throws SQLException {
        LocalDateTime current = slotStart(now);
        LocalDateTime target = current.plusMinutes((long) SLOT_MINUTES * ahead);
        List<Long> history = store.history(service, target, WEEKS_BACK, (long) (SLOT_MS * MIN_COVERAGE), current);
        if (history.size() < minObservations) {
            return Plan.noData(target, history.size());
        }
        double expected = mean(history);
        double peak = percentile(history, PEAK_PERCENTILE);
        ServiceConfig config = ServiceConfig.forService(service);
        int needed = (int) Math.ceil(peak / config.requestsPerInstancePerSlot);
        return Plan.of(target, expected, peak, Math.max(config.minInstances, needed), history.size());
    }

    private static double mean(List<Long> values) {
        double sum = 0;
        for (long v : values) {
            sum += v;
        }
        return sum / values.size();
    }

    private static double percentile(List<Long> values, double p) {
        List<Long> sorted = new java.util.ArrayList<>(values);
        Collections.sort(sorted);
        int index = (int) Math.ceil(p * sorted.size()) - 1;
        return sorted.get(Math.max(0, index));
    }
}
