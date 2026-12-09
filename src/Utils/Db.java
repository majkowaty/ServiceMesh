package Utils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/** Konfiguracja i fabryka połączeń z bazą MySQL (lokalna baza "sieci"). */
public class Db {
    // Dane dostępowe zapisane na stałe - wyłącznie na potrzeby środowiska deweloperskiego
    public static final String adress = "jdbc:mysql://localhost:3306/sieci";
    public static final String user = "root";
    public static final String password = "";

    /** Otwiera nowe połączenie JDBC; wywołujący odpowiada za jego zamknięcie (try-with-resources). */
    public static Connection dbConnect() throws SQLException{
        return DriverManager.getConnection(adress, user, password);
    }

    /** Szybki test ręczny: sprawdza, czy da się połączyć z bazą. */
    public static void main(String[] args) {
        try(Connection conn = dbConnect()){
            System.out.println("dziala");
        } catch (SQLException e) {
            System.out.println("nie dziala");
        }
    }
}