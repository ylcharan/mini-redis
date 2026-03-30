package com.miniredis.persistence;

import com.miniredis.command.Command;
import com.miniredis.command.CommandExecutor;
import com.miniredis.command.CommandType;
import com.miniredis.store.InMemoryStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Replays the WAL file on startup to recover in-memory state after a crash.
 *
 * Corrupt or truncated lines are skipped with a warning — partial recovery
 * is better than refusing to start.
 */
public class WALRecover {

    private static final Logger log = LoggerFactory.getLogger(WALRecover.class);

    private final Path            walPath;
    private final CommandExecutor executor;

    public WALRecover(String walFilePath, InMemoryStore store) {
        this.walPath  = Path.of(walFilePath);
        // WAL recovery executor — no WAL writer (we don't re-log replayed commands)
        this.executor = new CommandExecutor(store, null);
    }

    /**
     * Read and replay the WAL file.
     * @return number of successfully replayed commands
     */
    public int replay() {
        if (!Files.exists(walPath)) {
            log.info("No WAL file found at {} — starting fresh", walPath.toAbsolutePath());
            return 0;
        }

        log.info("Replaying WAL: {}", walPath.toAbsolutePath());
        int replayed = 0;
        int skipped  = 0;

        try (BufferedReader reader = Files.newBufferedReader(walPath)) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                try {
                    Command cmd = parseLine(line);
                    if (cmd != null) {
                        executor.execute(cmd);
                        replayed++;
                    }
                } catch (Exception e) {
                    log.warn("Skipping corrupt WAL line: '{}' — {}", line, e.getMessage());
                    skipped++;
                }
            }
        } catch (IOException e) {
            log.error("Error reading WAL file: {}", walPath, e);
        }

        log.info("WAL replay: {} commands replayed, {} skipped", replayed, skipped);
        return replayed;
    }

    /**
     * Parse a WAL line:
     *   {@code <epoch-ms>|<CMD> <arg0> <arg1> ...}
     */
    private Command parseLine(String line) {
        int pipeIdx = line.indexOf('|');
        if (pipeIdx < 0) return null;

        String payload = line.substring(pipeIdx + 1).trim();
        if (payload.isEmpty()) return null;

        List<String> tokens = tokenize(payload);
        if (tokens.isEmpty()) return null;

        String name = tokens.get(0).toUpperCase();
        CommandType type;
        try {
            type = CommandType.valueOf(name);
        } catch (IllegalArgumentException e) {
            type = CommandType.UNKNOWN;
        }
        String[] args = tokens.subList(1, tokens.size()).toArray(new String[0]);
        return new Command(type, name, args);
    }

    /**
     * Simple tokenizer that handles quoted strings with escaped characters.
     */
    private List<String> tokenize(String s) {
        List<String> tokens = new ArrayList<>();
        StringBuilder cur   = new StringBuilder();
        boolean inQuote     = false;
        boolean escape      = false;

        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (escape) {
                cur.append(c);
                escape = false;
            } else if (c == '\\') {
                escape = true;
            } else if (c == '"') {
                inQuote = !inQuote;
            } else if (c == ' ' && !inQuote) {
                if (!cur.isEmpty()) {
                    tokens.add(cur.toString());
                    cur.setLength(0);
                }
            } else {
                cur.append(c);
            }
        }
        if (!cur.isEmpty()) tokens.add(cur.toString());
        return tokens;
    }
}
