package cares.cam.ac.uk;

public class Config {
    public static final String KEYCLOAK_SERVER = System.getenv("KEYCLOAK_SERVER");
    public static final String KEYCLOAK_REALM = System.getenv("KEYCLOAK_REALM");
    public static final String DATABASE = System.getenv().getOrDefault("DATABASE", "postgres");
    public static final String NAMESPACE = System.getenv("NAMESPACE");
    public static final int MAX_CONCURRENT_GET_REQUESTS = getConcurrencyLimit();

    private static int getConcurrencyLimit() {
        String value = System.getenv().getOrDefault("MAX_CONCURRENT_GET_REQUESTS",
                System.getenv().getOrDefault("SQL_TIMELINE_MAX_CONCURRENT_REQUESTS", "4"));
        try {
            int limit = Integer.parseInt(value.trim());
            if (limit > 0) {
                return limit;
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("MAX_CONCURRENT_GET_REQUESTS must be a positive integer", e);
        }
        throw new IllegalArgumentException("MAX_CONCURRENT_GET_REQUESTS must be a positive integer");
    }
}
