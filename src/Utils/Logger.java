package Utils;

public class Logger {
    public static String colorMessage(String message, int colorCode) {
        return "\u001B[38;5;" + colorCode + "m" + message + "\u001B[0m";
    }
}
