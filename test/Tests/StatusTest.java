package Tests;

import Utils.Json;
import Utils.Status;

import java.io.IOException;
import java.util.Map;

/** Testy kodów statusów: które liczą się jako "żądanie nieprawidłowe" (wpływa na statystyki ruchu dla Forecastera). */
public class StatusTest {

    public static void testOdrzuceniaKlienta() {
        T.assertTrue(Status.isRejection(Status.BAD_REQUEST), "400 to odrzucenie");
        T.assertTrue(Status.isRejection(Status.UNAUTHORIZED), "401 to odrzucenie");
        T.assertTrue(Status.isRejection(Status.TOO_MANY_REQUESTS), "429 to odrzucenie");
    }

    public static void testAwarieIPowodzeniaNieSaOdrzuceniem() {
        T.assertFalse(Status.isRejection(Status.OK), "200 nie jest odrzuceniem");
        T.assertFalse(Status.isRejection(Status.NOT_FOUND), "404 nie jest odrzuceniem");
        T.assertFalse(Status.isRejection(Status.INTERNAL_ERROR), "500 to awaria serwera");
        T.assertFalse(Status.isRejection(Status.SERVICE_UNAVAILABLE), "503 to awaria serwera");
        T.assertFalse(Status.isRejection(Status.GATEWAY_TIMEOUT), "504 to awaria serwera");
    }

    public static void testBudowaBledu() throws IOException {
        Map<String, Object> m = Json.parse(Status.error(Status.CONFLICT, "Login zajęty"));
        T.assertEquals("Error", Json.getString(m, "type"), "typ wiadomości");
        T.assertEquals(409, Json.getInt(m, "status", -1), "kod statusu");
        T.assertEquals("Login zajęty", Json.getString(m, "message"), "treść błędu");
    }
}