package com.miniredis.command;

import com.miniredis.persistence.WALWriter;
import com.miniredis.protocol.RespEncoder;
import com.miniredis.store.InMemoryStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dispatches parsed Commands to the appropriate store operations.
 * Returns RESP-ready response objects consumed by {@link RespEncoder}.
 *
 * Thread-safe: the store itself is thread-safe; WALWriter is synchronized.
 */
public class CommandExecutor {

    private static final Logger log = LoggerFactory.getLogger(CommandExecutor.class);

    private final InMemoryStore store;
    private final WALWriter     walWriter;
    private final long          startTime;
    private final AtomicLong    commandsProcessed = new AtomicLong(0);

    public CommandExecutor(InMemoryStore store, WALWriter walWriter) {
        this.store     = store;
        this.walWriter = walWriter;
        this.startTime = System.currentTimeMillis();
    }

    /**
     * Execute a command and return a RESP-compatible response object.
     * Null means RESP null bulk string ($-1\r\n).
     */
    public Object execute(Command cmd) {
        commandsProcessed.incrementAndGet();
        log.debug("Executing: {}", cmd);

        return switch (cmd.getType()) {
            case PING      -> executePing(cmd);
            case ECHO      -> executeEcho(cmd);
            case SET       -> executeSet(cmd);
            case SETNX     -> executeSetnx(cmd);
            case GETSET    -> executeGetset(cmd);
            case MSET      -> executeMset(cmd);
            case GET       -> executeGet(cmd);
            case MGET      -> executeMget(cmd);
            case DEL       -> executeDel(cmd);
            case EXISTS    -> executeExists(cmd);
            case EXPIRE    -> executeExpire(cmd);
            case PEXPIRE   -> executePexpire(cmd);
            case EXPIREAT  -> executeExpireat(cmd);
            case PERSIST   -> executePersist(cmd);
            case TTL       -> executeTtl(cmd);
            case PTTL      -> executePttl(cmd);
            case KEYS      -> executeKeys(cmd);
            case TYPE      -> executeType(cmd);
            case STRLEN    -> executeStrlen(cmd);
            case APPEND    -> executeAppend(cmd);
            case INCR      -> executeIncr(cmd);
            case INCRBY    -> executeIncrby(cmd);
            case DECR      -> executeDecr(cmd);
            case DECRBY    -> executeDecrby(cmd);
            case RENAME    -> executeRename(cmd);
            case DBSIZE    -> executeDbsize(cmd);
            case FLUSHALL,
                 FLUSHDB   -> executeFlushAll(cmd);
            case INFO      -> executeInfo(cmd);
            case SELECT    -> executeSelect(cmd);
            case COMMAND   -> executeCommand(cmd);
            default        -> new RespEncoder.RespError("ERR unknown command '" + cmd.getRawName() + "'");
        };
    }

    // ── Server commands ───────────────────────────────────────────────────────

    private Object executePing(Command cmd) {
        if (cmd.argCount() > 0) return cmd.arg(0);
        return new RespEncoder.RespPong();
    }

    private Object executeEcho(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'echo'");
        return cmd.arg(0);
    }

    private Object executeSelect(Command cmd) {
        // We only support DB 0; accept SELECT 0 gracefully
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'select'");
        try {
            int db = Integer.parseInt(cmd.arg(0));
            if (db != 0) return new RespEncoder.RespError("ERR DB index is out of range (only DB 0 supported)");
        } catch (NumberFormatException e) {
            return new RespEncoder.RespError("ERR value is not an integer");
        }
        return new RespEncoder.RespOk();
    }

    private Object executeCommand(Command cmd) {
        // Minimal stub — redis-cli sends COMMAND DOCS on startup
        return new ArrayList<>(0);
    }

    private Object executeInfo(Command cmd) {
        long uptimeSeconds = (System.currentTimeMillis() - startTime) / 1000;
        String info = "# Server\r\n" +
                "redis_version:7.0.0-mini\r\n" +
                "redis_mode:standalone\r\n" +
                "os:Java " + System.getProperty("java.version") + "\r\n" +
                "uptime_in_seconds:" + uptimeSeconds + "\r\n" +
                "\r\n# Clients\r\n" +
                "connected_clients:1\r\n" +
                "\r\n# Memory\r\n" +
                "used_memory:" + Runtime.getRuntime().totalMemory() + "\r\n" +
                "used_memory_human:" + (Runtime.getRuntime().totalMemory() / 1024 / 1024) + "M\r\n" +
                "\r\n# Stats\r\n" +
                "total_commands_processed:" + commandsProcessed.get() + "\r\n" +
                "\r\n# Keyspace\r\n" +
                "db0:keys=" + store.size() + ",expires=" + store.expiresCount() + "\r\n";
        return info;
    }

    // ── Write commands ────────────────────────────────────────────────────────

    private Object executeSet(Command cmd) {
        if (cmd.argCount() < 2) {
            return new RespEncoder.RespError("ERR wrong number of arguments for 'set'");
        }
        String key   = cmd.arg(0);
        String value = cmd.arg(1);
        long   ttlMs = -1;

        // Parse options: EX seconds | PX millis | NX | XX
        for (int i = 2; i < cmd.argCount(); i++) {
            switch (cmd.arg(i).toUpperCase()) {
                case "EX" -> {
                    if (i + 1 >= cmd.argCount()) return new RespEncoder.RespError("ERR syntax error");
                    ttlMs = Long.parseLong(cmd.arg(++i)) * 1000L;
                }
                case "PX" -> {
                    if (i + 1 >= cmd.argCount()) return new RespEncoder.RespError("ERR syntax error");
                    ttlMs = Long.parseLong(cmd.arg(++i));
                }
                case "NX" -> {
                    if (store.exists(key)) return null; // Key exists → return nil
                }
                case "XX" -> {
                    if (!store.exists(key)) return null; // Key doesn't exist → return nil
                }
            }
        }

        store.set(key, value, ttlMs);
        appendWAL(cmd);
        return new RespEncoder.RespOk();
    }

    private Object executeSetnx(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'setnx'");
        String key   = cmd.arg(0);
        String value = cmd.arg(1);
        if (store.exists(key)) return 0L;
        store.set(key, value, -1);
        appendWAL(cmd);
        return 1L;
    }

    private Object executeGetset(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'getset'");
        String key      = cmd.arg(0);
        String old      = store.get(key);
        store.set(key, cmd.arg(1), -1);
        appendWAL(cmd);
        return old; // null → RESP nil
    }

    private Object executeMset(Command cmd) {
        if (cmd.argCount() < 2 || cmd.argCount() % 2 != 0) {
            return new RespEncoder.RespError("ERR wrong number of arguments for 'mset'");
        }
        for (int i = 0; i < cmd.argCount(); i += 2) {
            store.set(cmd.arg(i), cmd.arg(i + 1), -1);
        }
        appendWAL(cmd);
        return new RespEncoder.RespOk();
    }

    private Object executeDel(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'del'");
        long deleted = 0;
        for (String key : cmd.getArgs()) {
            if (store.delete(key)) deleted++;
        }
        appendWAL(cmd);
        return deleted;
    }

    private Object executeExpire(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'expire'");
        String key     = cmd.arg(0);
        long   seconds;
        try { seconds = Long.parseLong(cmd.arg(1)); }
        catch (NumberFormatException e) { return new RespEncoder.RespError("ERR value is not an integer or out of range"); }

        boolean set = store.expire(key, seconds * 1000L);
        appendWAL(cmd);
        return set ? 1L : 0L;
    }

    private Object executePexpire(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'pexpire'");
        String key  = cmd.arg(0);
        long   millis;
        try { millis = Long.parseLong(cmd.arg(1)); }
        catch (NumberFormatException e) { return new RespEncoder.RespError("ERR value is not an integer or out of range"); }

        boolean set = store.expire(key, millis);
        appendWAL(cmd);
        return set ? 1L : 0L;
    }

    private Object executeExpireat(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'expireat'");
        String key      = cmd.arg(0);
        long   unixSecs;
        try { unixSecs = Long.parseLong(cmd.arg(1)); }
        catch (NumberFormatException e) { return new RespEncoder.RespError("ERR value is not an integer or out of range"); }

        long ttlMs = (unixSecs * 1000L) - System.currentTimeMillis();
        if (ttlMs <= 0) {
            store.delete(key);
            return 1L;
        }
        boolean set = store.expire(key, ttlMs);
        appendWAL(cmd);
        return set ? 1L : 0L;
    }

    private Object executePersist(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'persist'");
        boolean removed = store.persist(cmd.arg(0));
        return removed ? 1L : 0L;
    }

    private Object executeRename(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'rename'");
        String src = cmd.arg(0);
        String dst = cmd.arg(1);
        String val = store.get(src);
        if (val == null) return new RespEncoder.RespError("ERR no such key");
        store.delete(src);
        store.set(dst, val, -1);
        appendWAL(cmd);
        return new RespEncoder.RespOk();
    }

    private Object executeIncr(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'incr'");
        return incrBy(cmd.arg(0), 1, cmd);
    }

    private Object executeIncrby(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'incrby'");
        try { long delta = Long.parseLong(cmd.arg(1)); return incrBy(cmd.arg(0), delta, cmd); }
        catch (NumberFormatException e) { return new RespEncoder.RespError("ERR value is not an integer or out of range"); }
    }

    private Object executeDecr(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'decr'");
        return incrBy(cmd.arg(0), -1, cmd);
    }

    private Object executeDecrby(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'decrby'");
        try { long delta = Long.parseLong(cmd.arg(1)); return incrBy(cmd.arg(0), -delta, cmd); }
        catch (NumberFormatException e) { return new RespEncoder.RespError("ERR value is not an integer or out of range"); }
    }

    private long incrBy(String key, long delta, Command cmd) {
        String current = store.get(key);
        long   value;
        try { value = (current == null) ? 0L : Long.parseLong(current); }
        catch (NumberFormatException e) { throw new IllegalStateException("ERR value is not an integer or out of range"); }
        long newVal = value + delta;
        store.set(key, String.valueOf(newVal), -1);
        appendWAL(cmd);
        return newVal;
    }

    private Object executeAppend(Command cmd) {
        if (cmd.argCount() < 2) return new RespEncoder.RespError("ERR wrong number of arguments for 'append'");
        String key    = cmd.arg(0);
        String suffix = cmd.arg(1);
        String cur    = store.get(key);
        String newVal = (cur == null ? "" : cur) + suffix;
        store.set(key, newVal, -1);
        appendWAL(cmd);
        return (long) newVal.length();
    }

    private Object executeFlushAll(Command cmd) {
        store.flushAll();
        appendWAL(cmd);
        return new RespEncoder.RespOk();
    }

    // ── Read commands ─────────────────────────────────────────────────────────

    private Object executeGet(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'get'");
        return store.get(cmd.arg(0)); // null → RESP nil
    }

    private Object executeMget(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'mget'");
        List<Object> results = new ArrayList<>(cmd.argCount());
        for (String key : cmd.getArgs()) {
            results.add(store.get(key)); // null → RESP nil element
        }
        return results;
    }

    private Object executeExists(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'exists'");
        long count = Arrays.stream(cmd.getArgs()).filter(store::exists).count();
        return count;
    }

    private Object executeTtl(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'ttl'");
        long pttl = store.pttl(cmd.arg(0));
        if (pttl == -2) return -2L; // key doesn't exist
        if (pttl == -1) return -1L; // no expiry
        return pttl / 1000L;
    }

    private Object executePttl(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'pttl'");
        return store.pttl(cmd.arg(0));
    }

    private Object executeKeys(Command cmd) {
        String pattern = (cmd.argCount() > 0) ? cmd.arg(0) : "*";
        Set<String> keys = store.keys(pattern);
        return new ArrayList<>(keys);
    }

    private Object executeType(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'type'");
        return store.exists(cmd.arg(0)) ? "string" : "none";
    }

    private Object executeStrlen(Command cmd) {
        if (cmd.argCount() < 1) return new RespEncoder.RespError("ERR wrong number of arguments for 'strlen'");
        String val = store.get(cmd.arg(0));
        return val == null ? 0L : (long) val.length();
    }

    private Object executeDbsize(Command cmd) {
        return (long) store.size();
    }

    // ── WAL helpers ───────────────────────────────────────────────────────────

    private void appendWAL(Command cmd) {
        if (walWriter != null) {
            try {
                walWriter.append(cmd);
            } catch (IOException e) {
                log.error("WAL write failed for command: {}", cmd, e);
            }
        }
    }
}
