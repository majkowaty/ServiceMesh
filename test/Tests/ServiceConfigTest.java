package Tests;

import Managers.ServiceConfig;

/** Testy konfiguracji skalowania: minima, maksima i pojemność używane przez Managera i planistę. */
public class ServiceConfigTest {

    public static void testApiMaMinimumDwieInstancje() {
        ServiceConfig api = ServiceConfig.forService("API");
        T.assertEquals(2, api.minInstances, "API: minimum 2 instancje");
        T.assertTrue(api.maxInstances >= api.minInstances, "API: maksimum nie może być mniejszy od minimum");
    }

    public static void testPozostaleUslugiMajaMinimumJedna() {
        T.assertEquals(1, ServiceConfig.forService("Login").minInstances, "Login: minimum 1");
        T.assertEquals(1, ServiceConfig.forService("Register").minInstances, "Register: minimum 1");
        T.assertEquals(1, ServiceConfig.forService(null).minInstances, "nieznana usługa -> konfiguracja domyślna");
    }

    public static void testSpojnoscParametrow() {
        for (String service : new String[]{"API", "Login", "Register"}) {
            ServiceConfig c = ServiceConfig.forService(service);
            T.assertTrue(c.minInstances >= 1, service + ": minimum >= 1");
            T.assertTrue(c.maxInstances >= c.minInstances, service + ": max >= min");
            T.assertTrue(c.scaleUpCooldownMs > 0, service + ": cooldown dodatni");
            T.assertTrue(c.requestsPerInstancePerSlot > 0, service + ": pojemność dodatnia");
        }
    }
}