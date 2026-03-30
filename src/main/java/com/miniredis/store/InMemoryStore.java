package com.miniredis.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * Core in-memory key-value store.
 *
 * Features:
 * - ConcurrentHashMap for thread-safe O(1) access
 * - Per-key TTL with lazy expiry on GET + periodic background sweep
 * - LRU eviction when maxKeys is exceeded
 * - Glob pattern matching for KEYS command
 */
public class InMemoryStore {

    private static final Logger log = LoggerFactory.getLogger(InMemoryStore.class);

    private final ConcurrentHashMap<String, StoreEntry> data;
    private final LRUEvictionPolicy                     lru;
    private final ScheduledExecutorService              expirySweeper;

    private static final int SWEEP_INTERVAL_SECONDS = 1;

    public InMemoryStore(int maxKeys) {
        this.data          = new ConcurrentHashMap<>();
        this.lru           = new LRUEvictionPolicy(maxKeys);
        this.expirySweeper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "expiry-sweeper");
            t.setDaemon(true);
            return t;
        });

        // Periodic sweep to remove expired keys in the background
        expirySweeper.scheduleAtFixedRate(
            this::sweepExpired,
            SWEEP_INTERVAL_SECONDS,
            SWEEP_INTERVAL_SECONDS,
            TimeUnit.SECONDS
        );
    }

    // ── Write operations ──────────────────────────────────────────────────────

    /**
     * Store a key-value pair with optional TTL.
     *
     * @param key   the key
     * @param value the value
     * @param ttlMs time-to-live in milliseconds; -1 means no expiry
     */
    public void set(String key, String value, long ttlMs) {
        long expireAt = (ttlMs > 0) ? System.currentTimeMillis() + ttlMs : -1;
        data.put(key, new StoreEntry(value, expireAt));
        lru.recordAccess(key);

        // Evict LRU entry if over capacity
        String evicted = lru.evictIfNeeded(data.size());
        if (evicted != null) {
            data.remove(evicted);
            log.debug("Evicted key '{}' via LRU policy", evicted);
        }
    }

    /**
     * Delete a key.
     * @return true if the key existed and was removed
     */
    public boolean delete(String key) {
        StoreEntry removed = data.remove(key);
        lru.remove(key);
        return removed != null;
    }

    /**
     * Set or update the expiry on an existing key.
     *
     * @param key   the key
     * @param ttlMs TTL in milliseconds from now
     * @return true if the key exists and its expiry was updated
     */
    public boolean expire(String key, long ttlMs) {
        StoreEntry entry = data.get(key);
        if (entry == null || entry.isExpired()) return false;
        entry.setExpireAt(System.currentTimeMillis() + ttlMs);
        return true;
    }

    /**
     * Remove expiry from a key (make it persistent).
     * @return true if a timeout was removed
     */
    public boolean persist(String key) {
        StoreEntry entry = data.get(key);
        if (entry == null || entry.isExpired() || entry.getExpireAt() == -1) return false;
        entry.setExpireAt(-1);
        return true;
    }

    /** Flush all keys */
    public void flushAll() {
        data.clear();
        lru.clear();
    }

    // ── Read operations ───────────────────────────────────────────────────────

    /**
     * Get the value for a key, applying lazy expiry.
     * Returns null if the key doesn't exist or has expired.
     */
    public String get(String key) {
        StoreEntry entry = data.get(key);
        if (entry == null) return null;

        if (entry.isExpired()) {
            // Lazy deletion
            data.remove(key);
            lru.remove(key);
            return null;
        }

        lru.recordAccess(key);
        return entry.getValue();
    }

    /**
     * Check if a key exists (and is not expired).
     */
    public boolean exists(String key) {
        return get(key) != null;
    }

    /**
     * Get remaining TTL in milliseconds.
     * Returns -1 if no expiry, -2 if key doesn't exist.
     */
    public long pttl(String key) {
        StoreEntry entry = data.get(key);
        if (entry == null || entry.isExpired()) return -2;
        return entry.remainingTtlMs();
    }

    /**
     * Get all keys matching a glob pattern.
     * Supports: * (any chars), ? (single char), [abc] (char set)
     */
    public Set<String> keys(String pattern) {
        String regex = globToRegex(pattern);
        Pattern p    = Pattern.compile(regex);
        Set<String> result = new HashSet<>();
        for (String key : data.keySet()) {
            StoreEntry entry = data.get(key);
            if (entry != null && !entry.isExpired() && p.matcher(key).matches()) {
                result.add(key);
            }
        }
        return result;
    }

    /** Number of non-expired keys (approximate) */
    public int size() {
        return data.size();
    }

    /** Number of keys that have an expiry set */
    public long expiresCount() {
        return data.values().stream()
            .filter(e -> e.getExpireAt() != -1 && !e.isExpired())
            .count();
    }

    // ── Background sweep ──────────────────────────────────────────────────────

    private void sweepExpired() {
        int count = 0;
        for (String key : data.keySet()) {
            StoreEntry entry = data.get(key);
            if (entry != null && entry.isExpired()) {
                data.remove(key);
                lru.remove(key);
                count++;
            }
        }
        if (count > 0) {
            log.debug("Expiry sweep removed {} keys", count);
        }
    }

    /** Shutdown background threads */
    public void shutdown() {
        expirySweeper.shutdownNow();
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /** Convert Redis glob pattern to Java regex */
    static String globToRegex(String glob) {
        StringBuilder sb  = new StringBuilder("^");
        boolean       esc = false;
        for (char c : glob.toCharArray()) {
            if (esc) {
                sb.append(Pattern.quote(String.valueOf(c)));
                esc = false;
            } else if (c == '\\') {
                esc = true;
            } else if (c == '*') {
                sb.append(".*");
            } else if (c == '?') {
                sb.append('.');
            } else if (c == '[') {
                sb.append('[');
            } else if (c == ']') {
                sb.append(']');
            } else {
                sb.append(Pattern.quote(String.valueOf(c)));
            }
        }
        sb.append('$');
        return sb.toString();
    }
}
