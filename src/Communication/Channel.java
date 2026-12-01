package Communication;

import Utils.Encryption;
import Utils.Logger;

import javax.crypto.SecretKey;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

public class Channel implements AutoCloseable {
    private final Socket socket;
    private final PrintWriter out;
    private final BufferedReader in;
    private final String self;
    private volatile String peerLabel;
    private volatile int color;
    private final Object writeLock = new Object();
    private volatile SecretKey sessionKey;

    public Channel(Socket socket, String self, Peer peer) throws IOException {
        this(socket, self, peer, "");
    }

    public Channel(Socket socket, String self, Peer peer, String peerSuffix) throws IOException {
        this.socket = socket;
        this.out = new PrintWriter(socket.getOutputStream(), true);
        this.in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        this.self = self;
        this.peerLabel = peer.label + peerSuffix;
        this.color = peer.color;
    }

    public void enableEncryption(SecretKey key) {
        this.sessionKey = key;
    }

    public void send(String message) throws IOException {
        send(message, true);
    }

    public void send(String message, boolean log) throws IOException {
        String wire = encode(message);
        synchronized (writeLock) {
            out.println(wire);
            if (out.checkError()) {
                throw new IOException("Błąd zapisu do połączenia");
            }
        }
        if (log) {
            System.out.println(Logger.colorMessage("[" + self + "] -> [" + peerLabel + "]: " + message, color));
        }
    }

    public String receive() throws IOException {
        return receive(true);
    }

    public String receive(boolean log) throws IOException {
        String raw = in.readLine();
        if (raw == null) {
            return null;
        }
        String message = decode(raw);
        if (log) {
            logIncoming(message);
        }
        return message;
    }

    public void logIncoming(String message) {
        System.out.println(Logger.colorMessage("[" + peerLabel + "] -> [" + self + "]: " + message, color));
    }

    private String encode(String message) throws IOException {
        SecretKey key = sessionKey;
        if (key == null) {
            return message;
        }
        try {
            return Encryption.encrypt(message, key);
        } catch (Exception e) {
            throw new IOException("Błąd szyfrowania wiadomości", e);
        }
    }

    private String decode(String raw) throws IOException {
        SecretKey key = sessionKey;
        if (key == null) {
            return raw;
        }
        try {
            return Encryption.decrypt(raw, key);
        } catch (Exception e) {
            throw new IOException("Błąd deszyfrowania wiadomości", e);
        }
    }

    public void setPeer(Peer peer) {
        this.peerLabel = peer.label;
        this.color = peer.color;
    }

    public Socket getSocket() {
        return socket;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
