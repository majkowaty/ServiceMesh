package Forecast;

import java.time.LocalDateTime;

/**
 * Niezmienny (immutable) wynik planowania dla jednego slotu czasowego jednej usługi.
 * Tworzony wyłącznie przez fabryki {@link #of} i {@link #noData}, więc nie da się zbudować
 * planu o niespójnych polach.
 *
 * <p>Gdy {@code hasData == false}, pozostałe wartości prognozy są zerowe - to znaczy
 * "brak rekomendacji", a nie "zalecane 0 instancji".</p>
 */
public final class Plan {
    // Czy plan oparto na wystarczającej liczbie danych historycznych
    public final boolean hasData;
    // Początek slotu czasowego (15 min), którego dotyczy plan
    public final LocalDateTime slotStart;
    // Oczekiwana (średnia historyczna) liczba żądań w slocie
    public final double expected;
    // Szczytowa liczba żądań w slocie (percentyl 95 z historii) - podstawa doboru liczby instancji
    public final double peak;
    // Zalecana liczba instancji usługi w tym slocie
    public final int instances;
    // Ile próbek historycznych użyto
    public final int observations;

    // Konstruktor prywatny - obiekty powstają tylko przez fabryki poniżej
    private Plan(boolean hasData, LocalDateTime slotStart, double expected, double peak, int instances, int observations) {
        this.hasData = hasData;                           // zapisz flagę danych
        this.slotStart = slotStart;                       // zapisz slot
        this.expected = expected;                         // zapisz średnią
        this.peak = peak;                                 // zapisz szczyt
        this.instances = instances;                       // zapisz liczbę instancji
        this.observations = observations;                 // zapisz liczbę obserwacji
    }

    /**
     * Fabryka planu opartego na danych historycznych ({@code hasData = true}).
     *
     * @param observations liczba próbek, z których policzono prognozę
     */
    public static Plan of(LocalDateTime slotStart, double expected, double peak, int instances, int observations) {
        return new Plan(true, slotStart, expected, peak, instances, observations);
    }

    /**
     * Fabryka planu "brak danych" ({@code hasData = false}) - zachowuje tylko slot i liczbę dotychczasowych
     * obserwacji, by dało się zalogować, ilu jeszcze brakuje do wymaganego minimum.
     */
    public static Plan noData(LocalDateTime slotStart, int observations) {
        return new Plan(false, slotStart, 0, 0, 0, observations); // wartości prognozy wyzerowane
    }
}
