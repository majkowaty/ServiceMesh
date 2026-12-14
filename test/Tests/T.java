package Tests;

import java.util.Objects;

/**
 * Minimalne asercje do testów jednostkowych (projekt nie używa JUnita ani innych bibliotek).
 * Niepowodzenie rzuca {@link AssertionError}, który łapie {@link RunTests}.
 */
public final class T {
    private T() {
    }

    public static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    public static void assertFalse(boolean condition, String message) {
        assertTrue(!condition, message);
    }

    public static void assertEquals(Object expected, Object actual, String message) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(message + " (oczekiwano: " + expected + ", jest: " + actual + ")");
        }
    }

    public static void assertNull(Object actual, String message) {
        if (actual != null) {
            throw new AssertionError(message + " (oczekiwano null, jest: " + actual + ")");
        }
    }

    /** Sprawdza, że kod rzuca wyjątek podanego typu. */
    public static void assertThrows(Class<? extends Throwable> type, ThrowingRunnable code, String message) {
        try {
            code.run();
        } catch (Throwable t) {
            if (type.isInstance(t)) {
                return;
            }
            throw new AssertionError(message + " (oczekiwano " + type.getSimpleName() + ", rzucono " + t + ")");
        }
        throw new AssertionError(message + " (nie rzucono " + type.getSimpleName() + ")");
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }
}