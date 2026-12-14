package Tests;

import Utils.Json;

import java.io.IOException;
import java.util.Map;

/** Testy własnego parsera/budowniczego JSON - na nim opiera się cała komunikacja między komponentami. */
public class JsonTest {

    public static void testObjectIParseRoundTrip() throws IOException {
        String json = Json.object("type", "Login", "id", 7, "load", 0.5, "ok", true, "nic", null);
        Map<String, Object> m = Json.parse(json);
        T.assertEquals("Login", Json.getString(m, "type"), "napis");
        T.assertEquals(7, Json.getInt(m, "id", -1), "liczba całkowita");
        T.assertEquals(0.5, Json.getDouble(m, "load", -1), "liczba zmiennoprzecinkowa");
        T.assertTrue(Json.getBoolean(m, "ok", false), "boolean");
        T.assertTrue(m.containsKey("nic") && m.get("nic") == null, "null zachowany jako null");
    }

    public static void testEscapowanieZnakowSpecjalnych() throws IOException {
        String text = "cudzysłów \" ukośnik \\ nowa\nlinia\ttab";
        Map<String, Object> m = Json.parse(Json.object("msg", text));
        T.assertEquals(text, Json.getString(m, "msg"), "znaki specjalne przechodzą bez zmian");
    }

    public static void testNieparzystaLiczbaArgumentow() {
        T.assertThrows(IllegalArgumentException.class, () -> Json.object("a", 1, "b"), "brak wartości dla klucza");
    }

    public static void testNiepoprawnyJsonRzucaWyjatek() {
        T.assertThrows(IOException.class, () -> Json.parse(null), "null");
        T.assertThrows(IOException.class, () -> Json.parse(""), "pusty tekst");
        T.assertThrows(IOException.class, () -> Json.parse("{"), "niedomknięty obiekt");
        T.assertThrows(IOException.class, () -> Json.parse("{\"a\":1} x"), "nadmiarowe dane po obiekcie");
        T.assertThrows(IOException.class, () -> Json.parse("nie json"), "tekst niebędący JSON-em");
    }

    public static void testPustyObiekt() throws IOException {
        T.assertTrue(Json.parse("{}").isEmpty(), "pusty obiekt daje pustą mapę");
        T.assertTrue(Json.parse("  { }  ").isEmpty(), "białe znaki są pomijane");
    }

    public static void testGetteryZwracajaWartosciDomyslne() throws IOException {
        Map<String, Object> m = Json.parse(Json.object("a", "tekst"));
        T.assertNull(Json.getString(m, "brak"), "brak klucza -> null");
        T.assertEquals(5, Json.getInt(m, "brak", 5), "brak klucza -> domyślna liczba");
        T.assertEquals(5, Json.getInt(m, "a", 5), "zły typ -> domyślna liczba");
        T.assertEquals(2.5, Json.getDouble(m, "brak", 2.5), "brak klucza -> domyślny double");
        T.assertTrue(Json.getBoolean(m, "brak", true), "brak klucza -> domyślny boolean");
        T.assertEquals("tekst", Json.getString(m, "a"), "istniejący napis jest dostępny");
    }

    public static void testBialeZnakiWokolWartosci() throws IOException {
        Map<String, Object> m = Json.parse(" { \"a\" : 1 , \"b\" : \"x\" } ");
        T.assertEquals(1, Json.getInt(m, "a", -1), "liczba z odstępami");
        T.assertEquals("x", Json.getString(m, "b"), "napis z odstępami");
    }
}