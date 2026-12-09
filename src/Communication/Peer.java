package Communication;

/**
 * Rodzaje uczestników komunikacji w systemie. Wartość {@code Peer} podawana przy tworzeniu
 * {@link Channel} mówi, <i>kto jest po drugiej stronie połączenia</i> - na tej podstawie kanał
 * dobiera etykietę i kolor logów.
 *
 * <p>Liczba przy każdej wartości to kod koloru z 256-kolorowej palety ANSI (patrz {@link Utils.Logger}).</p>
 */
public enum Peer {
    // Brama systemu, z którą rozmawiają klienci i mikroserwisy (etykieta "API", kolor 51 - turkusowy)
    API("API", 51),
    // Agent zarządzający pulą instancji jednej usługi (kolor 208 - pomarańczowy)
    AGENT("Agent", 208),
    // Główny nadzorca uruchamiający Agentów (kolor 201 - różowy)
    MANAGER("Manager", 201),
    // Pojedyncza instancja mikroserwisu, np. Login lub Register (kolor 228 - żółty)
    MICROSERVICE("MS", 228),
    // Zewnętrzny klient końcowy (kolor 230 - jasnokremowy)
    CLIENT("Client", 230),
    // Proces prognozujący ruch (kolor 118 - zielony)
    FORECASTER("Forecaster", 118),
    // Serwer DNS podający adres instancji API (kolor 39 - niebieski)
    DNS("DNS", 39);

    // Krótka nazwa pokazywana w logach w nawiasach kwadratowych
    final String label;
    // Kod koloru ANSI (0-255)
    final int color;

    // Konstruktor enuma - wywoływany raz dla każdej wartości powyżej
    Peer(String label, int color) {
        this.label = label;                               // zapamiętaj etykietę
        this.color = color;                               // zapamiętaj kolor
    }
}
