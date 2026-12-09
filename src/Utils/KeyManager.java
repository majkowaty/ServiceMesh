package Utils;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;

/**
 * Zapis i odczyt par kluczy RSA z plików na dysku (osobna para na użytkownika/komponent).
 * Klucze trzymane są w surowej postaci: prywatny w formacie PKCS#8, publiczny w X.509.
 */
public class KeyManager {
    // Katalog z kluczami zależy od tego, czy program uruchomiono z katalogu "src" czy z korzenia projektu
    private final static String DIRECTORY = System.getProperty("user.dir").endsWith("src")
            ? "../Keys/"
            : "Keys/";
    private final static String PRIVATE_KEY_FILE = "Private_key.key";
    private final static String PUBLIC_KEY_FILE = "Public_key.key";

    /** Zapisuje klucz prywatny i publiczny użytkownika do dwóch osobnych plików. */
    public static void saveKeyPair(KeyPair keyPair, String username) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(DIRECTORY+username+PRIVATE_KEY_FILE)) {
            fos.write(keyPair.getPrivate().getEncoded());
        }

        try (FileOutputStream fos = new FileOutputStream(DIRECTORY+username+PUBLIC_KEY_FILE)) {
            fos.write(keyPair.getPublic().getEncoded());
        }
    }

    /** Wczytuje bajty obu plików i odtwarza z nich obiekty kluczy RSA. */
    public static KeyPair loadKeyPair(String username) throws Exception {
        byte[] privateKeyBytes = new byte[(int) new File(DIRECTORY+username+PRIVATE_KEY_FILE).length()];
        try (FileInputStream fis = new FileInputStream(DIRECTORY+username+PRIVATE_KEY_FILE)) {
            fis.read(privateKeyBytes);
        }

        byte[] publicKeyBytes = new byte[(int) new File(DIRECTORY+username+PUBLIC_KEY_FILE).length()];
        try (FileInputStream fis = new FileInputStream(DIRECTORY+username+PUBLIC_KEY_FILE)) {
            fis.read(publicKeyBytes);
        }

        KeyFactory keyFactory = KeyFactory.getInstance("RSA");
        PrivateKey privateKey = keyFactory.generatePrivate(new java.security.spec.PKCS8EncodedKeySpec(privateKeyBytes));
        PublicKey publicKey = keyFactory.generatePublic(new java.security.spec.X509EncodedKeySpec(publicKeyBytes));

        return new KeyPair(publicKey, privateKey);
    }

    /** Sprawdza, czy istnieją oba pliki kluczy danego użytkownika. */
    public static boolean keysExist(String username) {
        return new File(DIRECTORY + username + PRIVATE_KEY_FILE).exists()
                && new File(DIRECTORY + username + PUBLIC_KEY_FILE).exists();
    }
}