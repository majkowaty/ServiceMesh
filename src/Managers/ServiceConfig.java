package Managers;

/**
 * Niezmienna konfiguracja skalowania usługi.
 * Domyślnie: 1-3 instancje, 10 s przerwy między kolejnymi dołożeniami instancji
 * i 2400 żądań na instancję w jednym slocie (15 min) jako przyjęta pojemność.
 */
public final class ServiceConfig {
    // Długość slotu prognoz w minutach (ta sama właściwość co w SeasonalPlanner; domyślnie 15)
    private static final int SLOT_MINUTES = Integer.getInteger("forecast.slotMinutes", 15);
    // Pojemność instancji w jednym slocie: 2400 żądań na 15 min, przeliczana proporcjonalnie do długości slotu
    private static final double CAPACITY_PER_SLOT = 2400.0 * SLOT_MINUTES / 15;

    // Górny limit instancji na usługę (domyślnie 3; do testów obciążeniowych można podnieść parametrem -Dservice.maxInstances=N)
    private static final int MAX_INSTANCES = Integer.getInteger("service.maxInstances", 3);

    public static final ServiceConfig DEFAULT = new ServiceConfig(1, MAX_INSTANCES, 10_000, CAPACITY_PER_SLOT);
    // API: zawsze minimum 2 instancje (DNS ma między czym wybierać, a awaria jednej nie przerywa obsługi)
    public static final ServiceConfig API = new ServiceConfig(2, Math.max(2, MAX_INSTANCES), 10_000, CAPACITY_PER_SLOT);

    public final int minInstances;
    public final int maxInstances;
    // Minimalny odstęp między kolejnymi skalowaniami "w górę"
    public final long scaleUpCooldownMs;
    // Służy planiście do przeliczania prognozowanego ruchu na liczbę instancji
    public final double requestsPerInstancePerSlot;

    private ServiceConfig(int minInstances, int maxInstances, long scaleUpCooldownMs, double requestsPerInstancePerSlot) {
        this.minInstances = minInstances;
        this.maxInstances = maxInstances;
        this.scaleUpCooldownMs = scaleUpCooldownMs;
        this.requestsPerInstancePerSlot = requestsPerInstancePerSlot;
    }

    /** Zwraca konfigurację usługi: API ma własną (min. 2 instancje), pozostałe usługi konfigurację domyślną. */
    public static ServiceConfig forService(String serviceType) {
        return "API".equals(serviceType) ? API : DEFAULT;
    }
}
