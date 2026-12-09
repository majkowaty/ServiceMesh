package Forecast;

import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Abstrakcja magazynu statystyk ruchu i wyliczonych planów. Oddziela logikę prognozowania
 * od konkretnej bazy danych - implementację (obecnie {@link MysqlTrafficStore}) można podmienić.
 *
 * <p>Dane zorganizowane są w <b>sloty</b>: dla pary (usługa, początek 15-minutowego slotu) magazyn
 * przechowuje sumę żądań, sumę żądań nieprawidłowych oraz łączny czas pokryty pomiarami.</p>
 */
public interface TrafficStore {
    /**
     * Dodaje (kumuluje) próbkę ruchu do slotu - wartości są <i>dodawane</i> do już zapisanych.
     * Może tylko buforować w pamięci do czasu {@link #flush}, dlatego nie rzuca {@link SQLException}.
     *
     * @param slotStart  początek slotu, do którego należy próbka
     * @param requests   liczba prawidłowych żądań w oknie pomiarowym
     * @param invalid    liczba żądań odrzuconych jako nieprawidłowe
     * @param coveredMs  długość okna pomiarowego w ms (suma po próbkach mówi, jak dużą część slotu obserwowaliśmy)
     */
    void addSample(String service, LocalDateTime slotStart, long requests, long invalid, long coveredMs);

    /**
     * Zapisuje zbuforowane próbki do trwałego magazynu. Jeśli zapis się nie uda, implementacja powinna
     * zachować dane w pamięci, by kolejne wywołanie mogło spróbować ponownie.
     */
    void flush() throws SQLException;

    /**
     * Zwraca historię potrzebną do prognozy sezonowej: liczby żądań z slotów o tym samym dniu tygodnia
     * i godzinie co {@code target}, z ostatnich {@code weeksBack} tygodni.
     *
     * @param target       slot, dla którego robimy prognozę (wyznacza dzień tygodnia i godzinę)
     * @param weeksBack    jak daleko w przeszłość sięgać (liczone od {@code target})
     * @param minCoveredMs minimalne pokrycie pomiarami; sloty z mniejszym są pomijane jako niewiarygodne
     * @param before       górna granica (wyłącznie) - wyklucza bieżący, jeszcze niepełny slot
     * @return lista liczb żądań, po jednej na każdy pasujący slot (kolejność nieokreślona)
     */
    List<Long> history(String service, LocalDateTime target, int weeksBack, long minCoveredMs, LocalDateTime before) throws SQLException;

    /** Zapisuje wyliczony plan, nadpisując poprzedni plan dla tej samej pary (usługa, slot). */
    void savePlan(String service, Plan plan) throws SQLException;

    /** Lista usług, dla których są jakiekolwiek dane (zapisane w bazie i jeszcze w buforze) - bez duplikatów. */
    List<String> services() throws SQLException;
}
