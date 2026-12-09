package Utils;

/** Pomocnicze kolorowanie logów w konsoli. */
public class Logger {
    /** Opakowuje tekst w kody ANSI (paleta 256 kolorów), aby w konsoli wyświetlił się wybranym kolorem. */
    public static String colorMessage(String message, int colorCode) {
        return "\u001B[38;5;" + colorCode + "m" + message + "\u001B[0m";
    }
}
