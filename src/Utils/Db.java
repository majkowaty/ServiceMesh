package Utils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

public class Db {
    public static final String adress = "jdbc:mysql://localhost:3306/sieci";
    public static final String user = "root";
    public static final String password = "";

    public static Connection dbConnect() throws SQLException{
        return DriverManager.getConnection(adress, user, password);
    }

    public static void main(String[] args) {
        try(Connection conn = dbConnect()){
            System.out.println("dziala");
        } catch (SQLException e) {
            System.out.println("nie dziala");
        }
    }
}