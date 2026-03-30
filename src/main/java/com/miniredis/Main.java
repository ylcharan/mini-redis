package com.miniredis;

import com.miniredis.persistence.WALRecover;
import com.miniredis.persistence.WALWriter;
import com.miniredis.server.RedisServer;
import com.miniredis.store.InMemoryStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Entry point for Mini Redis server.
 *
 * Usage:
 *   java -jar redis-mini.jar [port] [maxKeys] [walPath]
 *
 * Defaults:
 *   port    = 6379
 *   maxKeys = 10000
 *   walPath = ./wal.log
 */
public class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        ServerConfig config = ServerConfig.fromArgs(args);

        log.info("╔══════════════════════════════════════════╗");
        log.info("║          Mini Redis Server               ║");
        log.info("╠══════════════════════════════════════════╣");
        log.info("║  Port    : {:<31}║", config.getPort());
        log.info("║  MaxKeys : {:<31}║", config.getMaxKeys());
        log.info("║  WAL     : {:<31}║", config.getWalPath());
        log.info("╚══════════════════════════════════════════╝");

        // Create the WAL writer
        WALWriter walWriter = new WALWriter(config.getWalPath());

        // Create in-memory store
        InMemoryStore store = new InMemoryStore(config.getMaxKeys());

        // Replay WAL on startup (crash recovery)
        WALRecover recover = new WALRecover(config.getWalPath(), store);
        int recovered = recover.replay();
        if (recovered > 0) {
            log.info("WAL recovery complete: {} commands replayed", recovered);
        }

        // Shutdown hook for clean teardown
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down Mini Redis...");
            try {
                walWriter.close();
                store.shutdown();
            } catch (IOException e) {
                log.error("Error during shutdown", e);
            }
        }));

        // Start the Netty TCP server
        RedisServer server = new RedisServer(config, store, walWriter);
        server.start();
    }
}
