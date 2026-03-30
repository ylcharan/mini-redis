package com.miniredis;

/**
 * Immutable server configuration.
 * Can be loaded from CLI args or programmatically for tests.
 */
public class ServerConfig {

    private final int port;
    private final int maxKeys;
    private final String walPath;

    public static final int    DEFAULT_PORT     = 6379;
    public static final int    DEFAULT_MAX_KEYS = 10_000;
    public static final String DEFAULT_WAL_PATH = "wal.log";

    public ServerConfig(int port, int maxKeys, String walPath) {
        this.port    = port;
        this.maxKeys = maxKeys;
        this.walPath = walPath;
    }

    /** Parse from CLI args: [port] [maxKeys] [walPath] */
    public static ServerConfig fromArgs(String[] args) {
        int    port    = DEFAULT_PORT;
        int    maxKeys = DEFAULT_MAX_KEYS;
        String walPath = DEFAULT_WAL_PATH;

        if (args.length > 0) port    = Integer.parseInt(args[0]);
        if (args.length > 1) maxKeys = Integer.parseInt(args[1]);
        if (args.length > 2) walPath = args[2];

        return new ServerConfig(port, maxKeys, walPath);
    }

    public int    getPort()    { return port;    }
    public int    getMaxKeys() { return maxKeys; }
    public String getWalPath() { return walPath; }
}
