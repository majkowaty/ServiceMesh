package Managers;

import java.io.InputStream;
import java.io.OutputStream;

/** Sztuczny proces systemowy do testów: "żyje" do czasu zabicia; liczy wywołania destroy. */
public class FakeProcess extends Process {
    private volatile boolean alive = true;
    public volatile int destroyCalls = 0;

    /** Symuluje samoistny koniec procesu (awarię). */
    public void crash() {
        alive = false;
    }

    @Override
    public boolean isAlive() {
        return alive;
    }

    @Override
    public void destroy() {
        destroyCalls++;
        alive = false;
    }

    @Override
    public Process destroyForcibly() {
        destroy();
        return this;
    }

    @Override
    public OutputStream getOutputStream() {
        return OutputStream.nullOutputStream();
    }

    @Override
    public InputStream getInputStream() {
        return InputStream.nullInputStream();
    }

    @Override
    public InputStream getErrorStream() {
        return InputStream.nullInputStream();
    }

    @Override
    public int waitFor() {
        return 0;
    }

    @Override
    public int exitValue() {
        if (alive) {
            throw new IllegalThreadStateException("proces jeszcze działa");
        }
        return 1;
    }
}