package Utils;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Minimalistyczna, własna obsługa JSON-a (bez zewnętrznych bibliotek).
 * Pozwala budować płaskie obiekty ({@link #object}) oraz parsować obiekty JSON do mapy
 * ({@link #parse}). Liczby są zawsze parsowane jako {@code Double}, dlatego do odczytu
 * służą pomocnicze metody getInt/getDouble/getString/getBoolean.
 */
public final class Json {
    // Klasa narzędziowa - nie ma sensu tworzyć jej instancji
    private Json() {
    }

    /**
     * Buduje płaski obiekt JSON z przekazanych par klucz/wartość,
     * np. {@code object("type", "Login", "id", 1)}.
     * Liczby i booleany są wstawiane bez cudzysłowów, null jako {@code null},
     * a pozostałe wartości jako napisy (z escapowaniem).
     *
     * @throws IllegalArgumentException gdy liczba argumentów jest nieparzysta
     */
    public static String object(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("Oczekiwano par klucz/wartość");
        }
        StringBuilder sb = new StringBuilder("{");
        for (int i = 0; i < keyValues.length; i += 2) {
            if (i > 0) {
                sb.append(',');
            }
            quote(sb, String.valueOf(keyValues[i]));
            sb.append(':');
            Object v = keyValues[i + 1];
            if (v == null) {
                sb.append("null");
            } else if (v instanceof Number || v instanceof Boolean) {
                sb.append(v);
            } else {
                quote(sb, v.toString());
            }
        }
        return sb.append('}').toString();
    }

    /**
     * Parsuje tekst JSON (musi być obiektem na najwyższym poziomie) do mapy zachowującej kolejność kluczy.
     *
     * @throws IOException gdy JSON jest pusty, niepoprawny lub zawiera nadmiarowe dane po obiekcie
     */
    public static Map<String, Object> parse(String json) throws IOException {
        if (json == null) {
            throw new IOException("Pusta wiadomość JSON");
        }
        Parser p = new Parser(json);
        Map<String, Object> result = p.parseObject();
        p.skipWs();
        if (!p.atEnd()) {
            throw new IOException("Nadmiarowe dane po obiekcie JSON");
        }
        return result;
    }

    // Poniższe gettery są "bezpieczne": gdy klucza brakuje lub ma inny typ, zwracają null / wartość domyślną.
    public static String getString(Map<String, Object> m, String key) {
        Object v = m.get(key);
        return v instanceof String ? (String) v : null;
    }

    public static boolean getBoolean(Map<String, Object> m, String key, boolean def) {
        Object v = m.get(key);
        return v instanceof Boolean ? (Boolean) v : def;
    }

    public static int getInt(Map<String, Object> m, String key, int def) {
        Object v = m.get(key);
        return v instanceof Number ? ((Number) v).intValue() : def;
    }

    public static double getDouble(Map<String, Object> m, String key, double def) {
        Object v = m.get(key);
        return v instanceof Number ? ((Number) v).doubleValue() : def;
    }

    /** Dopisuje do bufora napis w cudzysłowach, escapując znaki specjalne i sterujące. */
    private static void quote(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
    }

    /** Prosty parser rekurencyjny; {@code pos} wskazuje aktualną pozycję w tekście wejściowym. */
    private static final class Parser {
        private final String s;
        private int pos = 0;

        Parser(String s) {
            this.s = s;
        }

        boolean atEnd() {
            return pos >= s.length();
        }

        /** Pomija białe znaki. */
        void skipWs() {
            while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
                pos++;
            }
        }

        /** Wymusza, aby następnym znakiem (po białych znakach) był {@code c}; w przeciwnym razie rzuca wyjątek. */
        private void expect(char c) throws IOException {
            skipWs();
            if (atEnd() || s.charAt(pos) != c) {
                throw new IOException("Nieprawidłowy JSON: oczekiwano '" + c + "' na pozycji " + pos);
            }
            pos++;
        }

        /** Parsuje obiekt {@code { "klucz": wartość, ... }}; pusty obiekt zwraca od razu. */
        Map<String, Object> parseObject() throws IOException {
            Map<String, Object> map = new LinkedHashMap<>();
            expect('{');
            skipWs();
            if (!atEnd() && s.charAt(pos) == '}') {
                pos++;
                return map;
            }
            // Pętla po parach "klucz": wartość; po każdej parze oczekujemy przecinka (dalej) albo '}' (koniec obiektu)
            while (true) {
                skipWs();
                String key = parseString();
                expect(':');
                map.put(key, parseValue());
                skipWs();
                if (atEnd()) {
                    throw new IOException("Nieprawidłowy JSON: nieoczekiwany koniec");
                }
                char c = s.charAt(pos++);
                if (c == '}') {
                    return map;
                }
                if (c != ',') {
                    throw new IOException("Nieprawidłowy JSON: oczekiwano ',' lub '}' na pozycji " + (pos - 1));
                }
            }
        }

        /** Parsuje wartość: napis, true/false/null albo liczbę (zawsze jako Double). Brak obsługi zagnieżdżonych obiektów i tablic. */
        private Object parseValue() throws IOException {
            skipWs();
            if (atEnd()) {
                throw new IOException("Nieprawidłowy JSON: brak wartości");
            }
            char c = s.charAt(pos);
            if (c == '"') {
                return parseString();
            }
            if (s.startsWith("true", pos)) {
                pos += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", pos)) {
                pos += 5;
                return Boolean.FALSE;
            }
            if (s.startsWith("null", pos)) {
                pos += 4;
                return null;
            }
            // Liczba: zbieramy kolejne znaki dozwolone w zapisie liczbowym (cyfry, znak, kropka, wykładnik),
            // a poprawność całości sprawdza dopiero Double.parseDouble
            int start = pos;
            while (pos < s.length() && "+-0123456789.eE".indexOf(s.charAt(pos)) >= 0) {
                pos++;
            }
            if (start == pos) {
                throw new IOException("Nieprawidłowy JSON: nieobsługiwana wartość na pozycji " + pos);
            }
            try {
                return Double.parseDouble(s.substring(start, pos));
            } catch (NumberFormatException e) {
                throw new IOException("Nieprawidłowa liczba w JSON", e);
            }
        }

        /** Parsuje napis w cudzysłowach, obsługując sekwencje escape (np. nowa linia, tabulator, kody unicode). */
        private String parseString() throws IOException {
            if (atEnd() || s.charAt(pos) != '"') {
                throw new IOException("Nieprawidłowy JSON: oczekiwano '\"' na pozycji " + pos);
            }
            pos++;
            StringBuilder sb = new StringBuilder();
            while (pos < s.length()) {
                char c = s.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c != '\\') {
                    sb.append(c);
                    continue;
                }
                if (atEnd()) {
                    break;
                }
                char e = s.charAt(pos++);
                switch (e) {
                    case '"': sb.append('"'); break;
                    case '\\': sb.append('\\'); break;
                    case '/': sb.append('/'); break;
                    case 'n': sb.append('\n'); break;
                    case 'r': sb.append('\r'); break;
                    case 't': sb.append('\t'); break;
                    case 'b': sb.append('\b'); break;
                    case 'f': sb.append('\f'); break;
                    case 'u':
                        // \\uXXXX: cztery cyfry szesnastkowe to kod znaku Unicode; sprawdzamy, czy jest ich dość w tekście
                        if (pos + 4 > s.length()) {
                            throw new IOException("Nieprawidłowy escape \\u w JSON");
                        }
                        try {
                            sb.append((char) Integer.parseInt(s.substring(pos, pos + 4), 16));
                        } catch (NumberFormatException ex) {
                            throw new IOException("Nieprawidłowy escape \\u w JSON", ex);
                        }
                        pos += 4;
                        break;
                    default:
                        throw new IOException("Nieznany escape w JSON: \\" + e);
                }
            }
            throw new IOException("Nieprawidłowy JSON: niezamknięty string");
        }
    }
}
