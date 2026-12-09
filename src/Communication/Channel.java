package Communication;

import Utils.Encryption;   // szyfrowanie/deszyfrowanie AES
import Utils.Logger;       // kolorowanie logów w konsoli

import javax.crypto.SecretKey;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

/**
 * Dwukierunkowy kanał tekstowy nad gniazdem TCP - podstawowy element komunikacji w całym systemie.
 *
 * <p><b>Protokół:</b> jedna wiadomość = jedna linia tekstu zakończona znakiem nowej linii
 * (w praktyce obiekt JSON zapisany w jednej linii). Dzięki temu odbiór sprowadza się do {@code readLine()}.</p>
 *
 * <p><b>Szyfrowanie:</b> domyślnie kanał przesyła tekst jawnie. Po wywołaniu {@link #enableEncryption}
 * każda wysyłana wiadomość jest szyfrowana kluczem sesyjnym AES, a każda odebrana - deszyfrowana.
 * Używa tego tylko połączenie klient - API.</p>
 *
 * <p><b>Logowanie:</b> wiadomości mogą być wypisywane w formacie {@code [nadawca] -> [odbiorca]: treść},
 * kolorem przypisanym do typu rozmówcy ({@link Peer}).</p>
 *
 * <p><b>Wielowątkowość:</b> wysyłanie jest synchronizowane, więc wiele wątków może pisać do jednego kanału.
 * Z jednego kanału powinien czytać tylko jeden wątek.</p>
 */
public class Channel implements AutoCloseable {
    // Gniazdo TCP, na którym działa kanał
    private final Socket socket;
    // Strumień wyjściowy z autoflush (każde println od razu wysyła dane do sieci)
    private final PrintWriter out;
    // Strumień wejściowy czytany linia po linii
    private final BufferedReader in;
    // Nazwa własna komponentu (pojawia się w logach)
    private final String self;
    // Etykieta rozmówcy w logach; volatile, bo setPeer może być wywołany z innego wątku
    private volatile String peerLabel;
    // Kod koloru ANSI używany przy logowaniu
    private volatile int color;
    // Blokada serializująca zapisy z wielu wątków
    private final Object writeLock = new Object();
    // Klucz AES sesji; null = komunikacja jawna, ustawiony = szyfrowana
    private volatile SecretKey sessionKey;

    /** Tworzy kanał bez dodatkowego opisu rozmówcy w logach. */
    public Channel(Socket socket, String self, Peer peer) throws IOException {
        this(socket, self, peer, "");                     // deleguj do pełnego konstruktora z pustym sufiksem
    }

    /**
     * @param socket     nawiązane gniazdo TCP (kanał zamknie je w {@link #close()})
     * @param self       nazwa własna komponentu, pokazywana w logach
     * @param peer       rodzaj rozmówcy (określa etykietę i kolor logów)
     * @param peerSuffix dodatek do etykiety rozmówcy w logach (np. numer klienta i adres zdalny)
     */
    public Channel(Socket socket, String self, Peer peer, String peerSuffix) throws IOException {
        this.socket = socket;                             // zapamiętaj gniazdo
        this.out = new PrintWriter(socket.getOutputStream(), true); // pisarz z autoflush na strumieniu wyjściowym gniazda
        this.in = new BufferedReader(new InputStreamReader(socket.getInputStream())); // czytelnik liniowy na strumieniu wejściowym
        this.self = self;                                 // zapamiętaj własną nazwę
        this.peerLabel = peer.label + peerSuffix;         // etykieta rozmówcy = nazwa typu + ewentualny sufiks
        this.color = peer.color;                          // kolor przypisany do typu rozmówcy
    }

    /**
     * Włącza szyfrowanie kanału. Od tego momentu wszystkie wysyłane wiadomości są szyfrowane,
     * a odbierane deszyfrowane podanym kluczem sesyjnym (AES). Obie strony muszą włączyć szyfrowanie
     * w tym samym momencie protokołu, inaczej odbiór zakończy się błędem.
     */
    public void enableEncryption(SecretKey key) {
        this.sessionKey = key;                            // od teraz encode/decode używają tego klucza
    }

    /**
     * Wysyła wiadomość jako jedną linię tekstu. Wysyłający niczego nie wypisuje - wiadomość pokazuje w logu
     * dopiero odbierający ({@link #receive()} / {@link #logIncoming}), więc ta sama treść nie pojawia się dwa razy.
     *
     * @throws IOException gdy szyfrowanie lub zapis do gniazda się nie powiodły
     */
    public void send(String message) throws IOException {
        String wire = encode(message);                    // postać "na drucie": zaszyfrowana lub jawna (poza blokadą - szyfrowanie jest kosztowne)
        synchronized (writeLock) {                        // tylko jeden wątek naraz zapisuje do gniazda
            out.println(wire);                            // wyślij linię i zakończ ją znakiem nowej linii
            if (out.checkError()) {                       // PrintWriter nie rzuca wyjątków - błąd trzeba sprawdzić jawnie
                throw new IOException("Błąd zapisu do połączenia");
            }
        }
    }

    /** Odbiera wiadomość i zapisuje ją w logu konsoli (skrót dla {@code receive(true)}). */
    public String receive() throws IOException {
        return receive(true);                             // odbierz z logowaniem
    }

    /**
     * Blokująco czeka na kolejną linię i ją deszyfruje (jeśli szyfrowanie włączone).
     * Czas oczekiwania można ograniczyć przez {@code getSocket().setSoTimeout(...)}.
     *
     * @param log czy zapisać odebraną wiadomość w logu
     * @return treść wiadomości lub {@code null}, gdy druga strona zamknęła połączenie
     * @throws IOException przy błędzie sieci, przekroczeniu limitu czasu lub błędzie deszyfrowania
     */
    public String receive(boolean log) throws IOException {
        String raw = in.readLine();                       // czekaj na pełną linię; null = koniec strumienia
        if (raw == null) {                                // rozmówca zamknął połączenie
            return null;                                  // sygnalizuj koniec
        }
        String message = decode(raw);                     // odszyfruj (jeśli szyfrowanie włączone)
        if (log) {                                        // czy zalogować?
            logIncoming(message);                         // wypisz odebraną wiadomość
        }
        return message;                                   // zwróć treść jawną
    }

    /**
     * Wypisuje w konsoli odebraną wiadomość w formacie {@code [rozmówca] -> [my]: treść}.
     * Przydatne, gdy odbiór wykonano z {@code log = false}, a dopiero po rozpoznaniu typu wiadomości
     * okazało się, że warto ją pokazać.
     */
    public void logIncoming(String message) {
        System.out.println(Logger.colorMessage("[" + peerLabel + "] -> [" + self + "]: " + message, color));
    }

    /**
     * Przygotowuje wiadomość do wysłania: bez klucza sesyjnego zwraca ją bez zmian,
     * z kluczem - zwraca zaszyfrowany AES-em tekst w Base64.
     */
    private String encode(String message) throws IOException {
        SecretKey key = sessionKey;                       // kopia lokalna - pole volatile mogłoby się zmienić w trakcie
        if (key == null) {                                // szyfrowanie niewłączone
            return message;                               // wyślij jawnie
        }
        try {
            return Encryption.encrypt(message, key);      // zaszyfruj i zakoduj Base64
        } catch (Exception e) {
            throw new IOException("Błąd szyfrowania wiadomości", e); // zamień na IOException, by obsługa błędów była jednolita
        }
    }

    /**
     * Odwrotność {@link #encode}: bez klucza sesyjnego zwraca linię bez zmian,
     * z kluczem - dekoduje Base64 i deszyfruje AES-em.
     */
    private String decode(String raw) throws IOException {
        SecretKey key = sessionKey;                       // kopia lokalna klucza
        if (key == null) {                                // szyfrowanie niewłączone
            return raw;                                   // linia jest już jawna
        }
        try {
            return Encryption.decrypt(raw, key);          // zdekoduj Base64 i odszyfruj
        } catch (Exception e) {
            throw new IOException("Błąd deszyfrowania wiadomości", e); // zły klucz lub uszkodzone dane
        }
    }

    /**
     * Zmienia etykietę i kolor rozmówcy w logach, gdy jego tożsamość wychodzi na jaw dopiero
     * po odebraniu pierwszej wiadomości. Usuwa też dodatkowy sufiks z etykiety.
     */
    public void setPeer(Peer peer) {
        this.peerLabel = peer.label;                      // nowa etykieta (bez sufiksu)
        this.color = peer.color;                          // nowy kolor
    }

    /** Udostępnia gniazdo, głównie by ustawić limit czasu odczytu ({@code setSoTimeout}). */
    public Socket getSocket() {
        return socket;
    }

    /** Zamyka gniazdo (a wraz z nim oba strumienie); odblokowuje też wątki czekające w {@link #receive()}. */
    @Override
    public void close() throws IOException {
        socket.close();
    }
}
