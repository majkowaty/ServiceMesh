package Tests;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * Uruchamia wszystkie testy: w każdej klasie z listy wywołuje statyczne metody o nazwie "test*".
 * Wypisuje wynik każdego testu i podsumowanie; kod wyjścia 1 oznacza, że któryś test nie przeszedł.
 */
public class RunTests {
    private static final Class<?>[] SUITES = {
            JsonTest.class, StatusTest.class, ServiceConfigTest.class,
            SeasonalPlannerTest.class, HeartbeatMonitorTest.class, EncryptionTest.class,
            Managers.ManagerTest.class, Managers.AgentTest.class
    };

    public static void main(String[] args) {
        int passed = 0;
        int failed = 0;
        for (Class<?> suite : SUITES) {
            for (Method method : suite.getDeclaredMethods()) {
                if (!method.getName().startsWith("test")) {
                    continue;
                }
                String name = suite.getSimpleName() + "." + method.getName();
                try {
                    method.invoke(null);
                    passed++;
                    System.out.println("  OK    " + name);
                } catch (InvocationTargetException e) {
                    failed++;
                    System.out.println("  BLAD  " + name + " -> " + e.getCause());
                } catch (Exception e) {
                    failed++;
                    System.out.println("  BLAD  " + name + " -> " + e);
                }
            }
        }
        System.out.println("Testy: " + passed + " zaliczone, " + failed + " niezaliczone");
        System.exit(failed == 0 ? 0 : 1);
    }
}