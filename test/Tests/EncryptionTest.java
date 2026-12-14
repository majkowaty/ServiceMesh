package Tests;

import Utils.Encryption;

import javax.crypto.SecretKey;
import java.security.KeyPair;
import java.security.PublicKey;
import java.util.Arrays;

/** Testy szyfrowania: AES (wiadomości), RSA (wymiana klucza, tekst), podpisy i serializacja klucza publicznego. */
public class EncryptionTest {
    private static final Encryption ENC = new Encryption();

    public static void testAesSzyfrowanieIOdszyfrowanie() throws Exception {
        SecretKey key = ENC.generateKey();
        String message = "{\"type\":\"Login\",\"user\":\"jan\",\"password\":\"tajne123\"}";
        String cipher = Encryption.encrypt(message, key);
        T.assertFalse(cipher.contains("tajne123"), "szyfrogram nie zawiera jawnego tekstu");
        T.assertEquals(message, Encryption.decrypt(cipher, key), "odszyfrowanie zwraca oryginał");
    }

    public static void testAesInnyKluczNieOdszyfruje() throws Exception {
        String cipher = Encryption.encrypt("sekret", ENC.generateKey());
        SecretKey other = ENC.generateKey();
        boolean failedOrDifferent;
        try {
            failedOrDifferent = !"sekret".equals(Encryption.decrypt(cipher, other));
        } catch (Exception e) {
            failedOrDifferent = true;                       // zły klucz zwykle kończy się błędem paddingu
        }
        T.assertTrue(failedOrDifferent, "obcy klucz nie może dać oryginalnego tekstu");
    }

    public static void testKluczeSesyjneSaRozne() throws Exception {
        T.assertFalse(Arrays.equals(ENC.generateKey().getEncoded(), ENC.generateKey().getEncoded()),
                "każdy wygenerowany klucz AES jest inny");
    }

    public static void testPrzekazanieKluczaAesPrzezRsa() throws Exception {
        KeyPair pair = ENC.generateKeyPair();
        SecretKey aes = ENC.generateKey();
        String wrapped = ENC.encryptKey(pair.getPublic(), aes);
        SecretKey unwrapped = Encryption.decryptKey(pair.getPrivate(), wrapped);
        T.assertTrue(Arrays.equals(aes.getEncoded(), unwrapped.getEncoded()), "klucz AES po drodze RSA jest identyczny");
    }

    public static void testRsaTekst() throws Exception {
        KeyPair pair = ENC.generateKeyPair();
        String cipher = ENC.encryptString(pair.getPublic(), "krótki tekst");
        T.assertEquals("krótki tekst", ENC.decryptString(pair.getPrivate(), cipher), "RSA: tekst wraca bez zmian");
    }

    public static void testPodpisPoprawnyIPodrobiony() throws Exception {
        KeyPair pair = ENC.generateKeyPair();
        KeyPair stranger = ENC.generateKeyPair();
        String signature = ENC.sign("dane", pair.getPrivate());
        T.assertTrue(ENC.verify("dane", signature, pair.getPublic()), "poprawny podpis przechodzi weryfikację");
        T.assertFalse(ENC.verify("dane zmienione", signature, pair.getPublic()), "zmienione dane odrzucone");
        T.assertFalse(ENC.verify("dane", signature, stranger.getPublic()), "podpis obcym kluczem odrzucony");
    }

    public static void testSerializacjaKluczaPublicznego() throws Exception {
        KeyPair pair = ENC.generateKeyPair();
        PublicKey restored = Encryption.stringToPublicKey(Encryption.publicKeyToString(pair.getPublic()));
        T.assertEquals(pair.getPublic(), restored, "klucz po zamianie na tekst i z powrotem jest równy");
        String signature = ENC.sign("x", pair.getPrivate());
        T.assertTrue(ENC.verify("x", signature, restored), "odtworzony klucz weryfikuje podpisy");
    }

    public static void testCheckAndDecipherOdrzucaZlyPodpis() throws Exception {
        KeyPair sender = ENC.generateKeyPair();
        KeyPair stranger = ENC.generateKeyPair();
        SecretKey aes = ENC.generateKey();
        String signature = ENC.sign("dane", stranger.getPrivate()); // podpis kimś innym niż deklarowany nadawca
        T.assertEquals("Error", ENC.checkAndDecipher("dane " + signature, sender.getPublic(), aes),
                "wiadomość z nieprawidłowym podpisem jest odrzucona");
    }
}