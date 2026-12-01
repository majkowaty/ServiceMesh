package Communication;

public enum Peer {
    API("API", 51),
    AGENT("Agent", 208),
    MANAGER("Manager", 201),
    MICROSERVICE("MS", 228),
    CLIENT("Client", 230),
    FORECASTER("Forecaster", 118);

    final String label;
    final int color;

    Peer(String label, int color) {
        this.label = label;
        this.color = color;
    }
}
