package com.miniredis.store;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("InMemoryStore")
class InMemoryStoreTest {

    private InMemoryStore store;

    @BeforeEach
    void setUp() {
        store = new InMemoryStore(100);
    }

    // ── Basic SET / GET ───────────────────────────────────────────────────────

    @Test @DisplayName("SET and GET a simple key")
    void setAndGet() {
        store.set("foo", "bar", -1);
        assertEquals("bar", store.get("foo"));
    }

    @Test @DisplayName("GET a missing key returns null")
    void getMissing() {
        assertNull(store.get("nonexistent"));
    }

    @Test @DisplayName("SET overwrites an existing key")
    void overwrite() {
        store.set("key", "v1", -1);
        store.set("key", "v2", -1);
        assertEquals("v2", store.get("key"));
    }

    // ── DEL / EXISTS ──────────────────────────────────────────────────────────

    @Test @DisplayName("DEL removes a key")
    void del() {
        store.set("key", "val", -1);
        assertTrue(store.delete("key"));
        assertNull(store.get("key"));
    }

    @Test @DisplayName("DEL a missing key returns false")
    void delMissing() {
        assertFalse(store.delete("ghost"));
    }

    @Test @DisplayName("EXISTS returns true for live key, false for missing")
    void exists() {
        store.set("alive", "yes", -1);
        assertTrue(store.exists("alive"));
        assertFalse(store.exists("ghost"));
    }

    // ── TTL / Expiry ──────────────────────────────────────────────────────────

    @Test @DisplayName("Key expires after TTL")
    @Timeout(3)
    void keyExpires() throws InterruptedException {
        store.set("temp", "gone", 100); // 100ms TTL
        assertEquals("gone", store.get("temp"));
        Thread.sleep(200);
        assertNull(store.get("temp")); // Should be expired
    }

    @Test @DisplayName("PTTL returns -1 for key with no expiry")
    void pttlNoExpiry() {
        store.set("key", "val", -1);
        assertEquals(-1L, store.pttl("key"));
    }

    @Test @DisplayName("PTTL returns -2 for missing key")
    void pttlMissing() {
        assertEquals(-2L, store.pttl("ghost"));
    }

    @Test @DisplayName("PTTL returns positive for key with TTL")
    void pttlWithExpiry() {
        store.set("key", "val", 5000); // 5 second TTL
        long pttl = store.pttl("key");
        assertTrue(pttl > 0 && pttl <= 5000, "Expected pttl in (0, 5000], got: " + pttl);
    }

    @Test @DisplayName("EXPIRE updates TTL on existing key")
    void expire() {
        store.set("key", "val", -1);
        assertTrue(store.expire("key", 5000));
        assertTrue(store.pttl("key") > 0);
    }

    @Test @DisplayName("EXPIRE returns false for missing key")
    void expireMissing() {
        assertFalse(store.expire("ghost", 1000));
    }

    @Test @DisplayName("PERSIST removes expiry")
    void persist() {
        store.set("key", "val", 5000);
        assertTrue(store.persist("key"));
        assertEquals(-1L, store.pttl("key"));
    }

    // ── KEYS pattern matching ─────────────────────────────────────────────────

    @Test @DisplayName("KEYS * returns all keys")
    void keysAll() {
        store.set("a", "1", -1);
        store.set("b", "2", -1);
        store.set("c", "3", -1);
        Set<String> keys = store.keys("*");
        assertTrue(keys.containsAll(Set.of("a", "b", "c")));
    }

    @Test @DisplayName("KEYS with prefix pattern")
    void keysPrefix() {
        store.set("user:1", "alice", -1);
        store.set("user:2", "bob",   -1);
        store.set("order:1", "foo",  -1);
        Set<String> keys = store.keys("user:*");
        assertEquals(Set.of("user:1", "user:2"), keys);
    }

    @Test @DisplayName("KEYS with ? wildcard")
    void keysSingleChar() {
        store.set("h1", "x", -1);
        store.set("h2", "y", -1);
        store.set("hi", "z", -1);
        Set<String> keys = store.keys("h?");
        assertTrue(keys.containsAll(Set.of("h1", "h2", "hi")));
    }

    // ── LRU Eviction ─────────────────────────────────────────────────────────

    @Test @DisplayName("LRU evicts oldest key when at capacity")
    void lruEviction() {
        InMemoryStore smallStore = new InMemoryStore(3);
        smallStore.set("k1", "v1", -1);
        smallStore.set("k2", "v2", -1);
        smallStore.set("k3", "v3", -1);
        // Access k1 and k2 to make them recently used
        smallStore.get("k1");
        smallStore.get("k2");
        // k4 triggers eviction — k3 is LRU
        smallStore.set("k4", "v4", -1);
        // k3 should have been evicted
        assertNull(smallStore.get("k3"));
        assertNotNull(smallStore.get("k4"));
        smallStore.shutdown();
    }

    // ── Concurrency ───────────────────────────────────────────────────────────

    @Test @DisplayName("Concurrent SET/GET is thread-safe")
    @Timeout(10)
    void concurrentAccess() throws InterruptedException {
        // Use a store large enough to avoid LRU eviction during this test.
        // 20 threads × 1000 unique keys = 20,000 keys needed.
        InMemoryStore bigStore = new InMemoryStore(30_000);
        int threads      = 20;
        int opsPerThread = 1000;
        CountDownLatch latch  = new CountDownLatch(threads);
        ExecutorService pool  = Executors.newFixedThreadPool(threads);
        AtomicInteger errors  = new AtomicInteger(0);

        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            pool.submit(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        String key = "key-" + threadId + "-" + i;
                        bigStore.set(key, "value-" + i, -1);
                        // Read back immediately — same thread, key is guaranteed present
                        String val = bigStore.get(key);
                        if (val == null) errors.incrementAndGet();
                    }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await(9, TimeUnit.SECONDS);
        pool.shutdown();
        bigStore.shutdown();
        assertEquals(0, errors.get(), "Thread-safety errors detected");
    }

    // ── FLUSHALL ─────────────────────────────────────────────────────────────

    @Test @DisplayName("FLUSHALL clears all keys")
    void flushAll() {
        store.set("a", "1", -1);
        store.set("b", "2", -1);
        store.flushAll();
        assertEquals(0, store.size());
    }

    // ── Glob helper ───────────────────────────────────────────────────────────

    @Test @DisplayName("globToRegex * matches anything")
    void globStar() {
        String regex = InMemoryStore.globToRegex("*");
        assertTrue("anything".matches(regex));
        assertTrue("".matches(regex));
    }

    @Test @DisplayName("globToRegex ? matches single char")
    void globQuestion() {
        String regex = InMemoryStore.globToRegex("h?");
        assertTrue("hi".matches(regex));
        assertFalse("hello".matches(regex));
    }
}
