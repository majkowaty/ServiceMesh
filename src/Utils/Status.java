package Utils;

/**
 * Kody statusów używane w komunikacji między komponentami (wzorowane na kodach HTTP).
 */
public final class Status {
    private Status() {
    }

    public static final int OK = 200;
    public static final int BAD_REQUEST = 400;
    public static final int UNAUTHORIZED = 401;
    public static final int NOT_FOUND = 404;
    public static final int CONFLICT = 409;
    public static final int TOO_MANY_REQUESTS = 429;
    public static final int INTERNAL_ERROR = 500;
    public static final int BAD_GATEWAY = 502;
    public static final int SERVICE_UNAVAILABLE = 503;
    public static final int GATEWAY_TIMEOUT = 504;

    /**
     * Czy status oznacza odrzucone/nieprawidłowe żądanie klienta (a nie awarię serwera).
     * Takie żądania są liczone osobno jako "invalid" w statystykach ruchu.
     */
    public static boolean isRejection(int status) {
        return status == BAD_REQUEST || status == UNAUTHORIZED || status == TOO_MANY_REQUESTS;
    }

    /** Buduje gotowy JSON błędu: {"type":"Error","status":...,"message":...}. */
    public static String error(int status, String message) {
        return Json.object("type", "Error", "status", status, "message", message);
    }
}
