package Forecast;

import java.time.LocalDateTime;

public final class Plan {
    public final boolean hasData;
    public final LocalDateTime slotStart;
    public final double expected;
    public final double peak;
    public final int instances;
    public final int observations;

    private Plan(boolean hasData, LocalDateTime slotStart, double expected, double peak, int instances, int observations) {
        this.hasData = hasData;
        this.slotStart = slotStart;
        this.expected = expected;
        this.peak = peak;
        this.instances = instances;
        this.observations = observations;
    }

    public static Plan of(LocalDateTime slotStart, double expected, double peak, int instances, int observations) {
        return new Plan(true, slotStart, expected, peak, instances, observations);
    }

    public static Plan noData(LocalDateTime slotStart, int observations) {
        return new Plan(false, slotStart, 0, 0, 0, observations);
    }
}
