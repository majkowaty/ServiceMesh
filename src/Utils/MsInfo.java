package Utils;
public class MsInfo {
    Process process;
    String ip;
    int port;
    volatile long lastHeartbeat = System.currentTimeMillis();

    public MsInfo(Process process, String ip, int port) {
        this.process = process;
        this.ip = ip;
        this.port = port;
    }
    public MsInfo(String ip, int port){
        this.ip = ip;
        this.port = port;
    }

    public Process getProcess() {
        return process;
    }

    public void setProcess(Process process) {
        this.process = process;
    }

    public String getIp() {
        return ip;
    }

    public void setIp(String ip) {
        this.ip = ip;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }
    private volatile boolean ready;
    private volatile double load;

    public boolean isReady() { return ready; }
    public void setReady(boolean ready) { this.ready = ready; }
    public double getLoad() { return load; }
    private volatile int requests;
    public int getRequests() { return requests; }
    public void setRequests(int requests) { this.requests = requests; }
    public void setLoad(double load) { this.load = load; }
    public long getLastHeartbeat() { return lastHeartbeat; }
    public void setLastHeartbeat(long lastHeartbeat) { this.lastHeartbeat = lastHeartbeat; }
}
