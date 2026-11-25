package Managers;

public final class ServiceConfig {
    public static final ServiceConfig DEFAULT = new ServiceConfig(1, 3, 10_000);

    public final int minInstances;
    public final int maxInstances;
    public final long scaleUpCooldownMs;

    private ServiceConfig(int minInstances, int maxInstances, long scaleUpCooldownMs) {
        this.minInstances = minInstances;
        this.maxInstances = maxInstances;
        this.scaleUpCooldownMs = scaleUpCooldownMs;
    }

    public static ServiceConfig forService(String serviceType) {
        return DEFAULT;
    }
}
