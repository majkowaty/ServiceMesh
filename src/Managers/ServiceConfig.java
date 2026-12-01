package Managers;

public final class ServiceConfig {
    public static final ServiceConfig DEFAULT = new ServiceConfig(1, 3, 10_000, 2400);

    public final int minInstances;
    public final int maxInstances;
    public final long scaleUpCooldownMs;
    public final double requestsPerInstancePerSlot;

    private ServiceConfig(int minInstances, int maxInstances, long scaleUpCooldownMs, double requestsPerInstancePerSlot) {
        this.minInstances = minInstances;
        this.maxInstances = maxInstances;
        this.scaleUpCooldownMs = scaleUpCooldownMs;
        this.requestsPerInstancePerSlot = requestsPerInstancePerSlot;
    }

    public static ServiceConfig forService(String serviceType) {
        return DEFAULT;
    }
}
