package Utils;

import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.io.BufferedReader;
import java.io.ObjectInputStream;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

/**
 * Operacje kryptograficzne używane w protokole klient - API:
 * RSA (2048 bit) do wymiany klucza i podpisów, AES (128 bit) do szyfrowania właściwej komunikacji.
 * Schemat: strony wymieniają klucze publiczne RSA, klient losuje klucz AES i wysyła go zaszyfrowanego
 * kluczem publicznym serwera, po czym cała rozmowa jest szyfrowana AES-em.
 */
public class Encryption {
    public Encryption(){}
    /** Koduje klucz publiczny do Base64, aby można go było wysłać jako linię tekstu. */
    public static String publicKeyToString(PublicKey publicKey) {
        byte[] keyBytes = publicKey.getEncoded();
        return Base64.getEncoder().encodeToString(keyBytes);
    }
    /** Odwrotność {@link #publicKeyToString}: odtwarza klucz publiczny RSA z Base64. */
    public static PublicKey stringToPublicKey(String publicKeyString) throws Exception {
        byte[] keyBytes = Base64.getDecoder().decode(publicKeyString);
        X509EncodedKeySpec spec = new X509EncodedKeySpec(keyBytes);
        KeyFactory keyFactory = KeyFactory.getInstance("RSA");
        return keyFactory.generatePublic(spec);
    }
    /** Oczekuje wiadomości "dane podpis": weryfikuje podpis nadawcy i dopiero wtedy deszyfruje AES-em; inaczej zwraca "Error". */
    public String checkAndDecipher(String message, PublicKey clientPublicKey, SecretKey AES) throws Exception {
        String[] parts = message.split(" ");
        if (verify(parts[0],parts[1],clientPublicKey))
            return decrypt(message,AES);
        return "Error";
    }
    /** Szyfruje klucz AES kluczem publicznym RSA odbiorcy (wynik w Base64). */
    public String encryptKey(PublicKey publicKey, SecretKey aes) throws Exception {
        // RSA szyfruje tylko krótkie dane (limit zależy od rozmiaru klucza), dlatego tak przesyłamy wyłącznie 16-bajtowy klucz AES,
        // a właściwe wiadomości szyfrujemy już szybkim AES-em
        Cipher cipher = Cipher.getInstance("RSA");
        cipher.init(Cipher.ENCRYPT_MODE, publicKey);
        byte[] encryptedKey = cipher.doFinal(aes.getEncoded());
        return Base64.getEncoder().encodeToString(encryptedKey);
    }
    /** Szyfruje krótki tekst kluczem publicznym RSA (ograniczony rozmiarem klucza). */
    public String encryptString(PublicKey publicKey, String tekst) throws Exception {
        Cipher cipher = Cipher.getInstance("RSA");
        cipher.init(Cipher.ENCRYPT_MODE, publicKey);
        byte[] encryptedData = cipher.doFinal(tekst.getBytes("UTF-8"));
        return Base64.getEncoder().encodeToString(encryptedData);
    }
    /** Generuje losowy klucz sesyjny AES-128. */
    public SecretKey generateKey() throws Exception {
        KeyGenerator keyGen = KeyGenerator.getInstance("AES");
        keyGen.init(128);
        return keyGen.generateKey();
    }

    /** Generuje nową parę kluczy RSA 2048 bit. */
    public KeyPair generateKeyPair() throws Exception {
        KeyPairGenerator keyGen = KeyPairGenerator.getInstance("RSA");
        keyGen.initialize(2048);
        return keyGen.generateKeyPair();
    }

    /** Podpisuje dane kluczem prywatnym (SHA256withRSA); podpis zwracany w Base64. */
    public String sign(String data, PrivateKey privateKey) throws Exception {
        Signature signature = Signature.getInstance("SHA256withRSA");
        signature.initSign(privateKey);
        signature.update(data.getBytes());
        byte[] signedBytes = signature.sign();
        return Base64.getEncoder().encodeToString(signedBytes);
    }

    /** Sprawdza podpis (Base64) danych za pomocą klucza publicznego nadawcy. */
    public boolean verify(String data, String signature, PublicKey publicKey) throws Exception {
        Signature sig = Signature.getInstance("SHA256withRSA");
        sig.initVerify(publicKey);
        sig.update(data.getBytes());
        byte[] signatureBytes = Base64.getDecoder().decode(signature);
        return sig.verify(signatureBytes);
    }

    /** Szyfruje wiadomość kluczem sesyjnym AES i koduje wynik do Base64 (jedna linia tekstu). */
    public static String encrypt(String strToEncrypt, SecretKey secretKey) throws Exception {
        // "AES" bez podanego trybu to w praktyce AES/ECB/PKCS5Padding - wystarcza do tego projektu, ale ECB zawsze
        // szyfruje te same dane do tego samego szyfrogramu (do poważnych zastosowań lepszy byłby tryb GCM)
        Cipher cipher = Cipher.getInstance("AES");
        cipher.init(Cipher.ENCRYPT_MODE, secretKey);
        byte[] encryptedBytes = cipher.doFinal(strToEncrypt.getBytes());
        return Base64.getEncoder().encodeToString(encryptedBytes);
    }

    /** Dekoduje Base64 i deszyfruje wiadomość kluczem AES. */
    public static String decrypt(String strToDecrypt, SecretKey secretKey) throws Exception {
        Cipher cipher = Cipher.getInstance("AES");
        cipher.init(Cipher.DECRYPT_MODE, secretKey);
        byte[] decryptedBytes = cipher.doFinal(Base64.getDecoder().decode(strToDecrypt));
        return new String(decryptedBytes);
    }

    /** Odszyfrowuje klucz AES (Base64) swoim kluczem prywatnym RSA. */
    public static SecretKey decryptKey(PrivateKey privateKey, String encryptedAES) throws Exception{
        Cipher cipher = Cipher.getInstance("RSA");
        cipher.init(Cipher.DECRYPT_MODE, privateKey);
        byte[] encryptedBytes = Base64.getDecoder().decode(encryptedAES);
        byte[] decryptedKey = cipher.doFinal(encryptedBytes);
        return new SecretKeySpec(decryptedKey, "AES");
    }
    /** Odszyfrowuje tekst zaszyfrowany wcześniej {@link #encryptString} (RSA, klucz prywatny). */
    public String decryptString(PrivateKey privateKey, String string) throws Exception {
        Cipher cipher = Cipher.getInstance("RSA");
        cipher.init(Cipher.DECRYPT_MODE, privateKey);
        byte[] encryptedBytes = Base64.getDecoder().decode(string);
        byte[] decryptedBytes = cipher.doFinal(encryptedBytes);
        return new String(decryptedBytes, "UTF-8");
    }
    /** Czyta jedną linię ze strumienia i traktuje ją jako zaszyfrowany klucz AES. */
    public static SecretKey receiveKey(BufferedReader reader, PrivateKey privateKey) throws Exception {
        String temp = reader.readLine();
        return decryptKey(privateKey,temp);
    }
}
