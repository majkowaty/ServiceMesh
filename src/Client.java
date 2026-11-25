import Utils.Encryption;
import Utils.Json;
import Utils.KeyManager;

import javax.crypto.SecretKey;
import java.io.*;
import java.net.Socket;
import java.security.KeyPair;
import java.security.PublicKey;
import java.util.Map;

public class Client {

    private static Map<String, Object> parseQuietly(String response) {
        try {
            return Json.parse(response);
        } catch (IOException e) {
            return Map.of();
        }
    }

    private static boolean isOk(String response) {
        return Json.getInt(parseQuietly(response), "status", 0) == 200;
    }

    private static String describe(String response) {
        Map<String, Object> msg = parseQuietly(response);
        String text = "Status " + Json.getInt(msg, "status", 0) + ": " + Json.getString(msg, "message");
        int retry = Json.getInt(msg, "retryAfter", 0);
        return retry > 0 ? text + " (spróbuj ponownie za " + retry + " s)" : text;
    }

    public static void main(String[] args) throws Exception {
        BufferedReader console = new BufferedReader(new InputStreamReader(System.in));

        System.out.print("Podaj login: ");
        String login = console.readLine();

        KeyPair clientKeyPair;
        if (KeyManager.keysExist(login)) {
            clientKeyPair = KeyManager.loadKeyPair(login);
        } else {
            Encryption enc = new Encryption();
            clientKeyPair = enc.generateKeyPair();
            KeyManager.saveKeyPair(clientKeyPair, login);
        }

        try (Socket socket = new Socket("localhost", 11111);
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {

            PublicKey apiPublicKey = Encryption.stringToPublicKey(in.readLine());
            out.println(Encryption.publicKeyToString(clientKeyPair.getPublic()));

            Encryption enc = new Encryption();
            SecretKey aes = enc.generateKey();
            out.println(enc.encryptKey(apiPublicKey, aes));

            boolean isLoggedIn = false;
            String loggedUser = null;
            int messageID = 0;
            String response;

            while (true) {
                if (!isLoggedIn) {
                    System.out.println("Wybierz akcję:\n0 - wyjdź\n1 - zaloguj się\n2 - zarejestruj się");
                    switch (console.readLine()) {
                        case "0":
                            System.exit(0);
                            break;
                        case "1":
                            System.out.println("Login:");
                            String lLogin = console.readLine();
                            System.out.println("Hasło:");
                            String lPassword = console.readLine();
                            out.println(enc.encrypt(Json.object("type", "Login_request", "id", messageID++, "login", lLogin, "password", lPassword), aes));
                            response = Encryption.decrypt(in.readLine(), aes);
                            System.out.println(describe(response));
                            if (isOk(response)) {
                                isLoggedIn = true;
                                loggedUser = lLogin;
                            }
                            break;
                        case "2":
                            System.out.println("Login:");
                            String rLogin = console.readLine();
                            System.out.println("Hasło:");
                            String rPassword = console.readLine();
                            out.println(enc.encrypt(Json.object("type", "Register_request", "id", messageID++, "login", rLogin, "password", rPassword), aes));
                            response = Encryption.decrypt(in.readLine(), aes);
                            System.out.println(describe(response));
                            if (isOk(response)) {
                                isLoggedIn = true;
                                loggedUser = rLogin;
                            }
                            break;
                    }
                } else {
                    System.out.println("Zalogowany jako: " + loggedUser + "\n0 - wyjdź\n1 - wyloguj się");
                    switch (console.readLine()) {
                        case "0":
                            System.exit(0);
                            break;
                        case "1":
                            isLoggedIn = false;
                            loggedUser = null;
                            System.out.println("Wylogowano.");
                            break;
                    }
                }
            }
        }
    }
}