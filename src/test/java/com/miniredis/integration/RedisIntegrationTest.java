package com.miniredis.integration;

import com.miniredis.ServerConfig;
import com.miniredis.persistence.WALWriter;
import com.miniredis.server.RedisServer;
import com.miniredis.store.InMemoryStore;
import org.junit.jupiter.api.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.SetParams;

import java.io.File;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration tests using Jedis (real Redis client).
 *
 * Starts a real Mini Redis server on port 16379 to avoid conflict with real Redis.
 * Run with: mvn test -Dtest=RedisIntegrationTest -DincludeIntegration=true
 */
@DisplayName("Integration: Mini Redis via Jedis")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RedisIntegrationTest {

    private static final int TEST_PORT = 16379;
    private static Thread serverThread;
    private static Jedis  jedis;

    @BeforeAll
    static void startServer() throws Exception {
        ServerConfig  config    = new ServerConfig(TEST_PORT, 10_000, "test-wal.log");
        WALWriter     walWriter = new WALWriter(config.getWalPath());
        InMemoryStore store     = new InMemoryStore(config.getMaxKeys());
        RedisServer   server    = new RedisServer(config, store, walWriter);

        serverThread = new Thread(() -> {
            try { server.start(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "test-server");
        serverThread.setDaemon(true);
        serverThread.start();

        // Wait for server to be ready
        Thread.sleep(500);
        jedis = new Jedis("localhost", TEST_PORT);
    }

    @AfterAll
    static void stopServer() {
        if (jedis != null) jedis.close();
        if (serverThread != null) serverThread.interrupt();
        new File("test-wal.log").delete();
    }

    @BeforeEach
    void flushBeforeEach() {
        jedis.flushAll();
    }

    // ── Basic commands ────────────────────────────────────────────────────────

    @Test @Order(1) @DisplayName("PING returns PONG")
    void ping() {
        assertEquals("PONG", jedis.ping());
    }

    @Test @Order(2) @DisplayName("PING with message returns message")
    void pingMessage() {
        assertEquals("hello", jedis.ping("hello"));
    }

    @Test @Order(3) @DisplayName("SET and GET")
    void setGet() {
        assertEquals("OK", jedis.set("foo", "bar"));
        assertEquals("bar", jedis.get("foo"));
    }

    @Test @Order(4) @DisplayName("GET missing key returns null")
    void getMissing() {
        assertNull(jedis.get("ghost"));
    }

    @Test @Order(5) @DisplayName("SET with EX expires key")
    void setWithEx() throws InterruptedException {
        jedis.set("temp", "val", SetParams.setParams().ex(1L));
        assertEquals("val", jedis.get("temp"));
        Thread.sleep(1100);
        assertNull(jedis.get("temp"));
    }

    @Test @Order(6) @DisplayName("DEL removes keys and returns count")
    void del() {
        jedis.set("k1", "v1");
        jedis.set("k2", "v2");
        assertEquals(2L, jedis.del("k1", "k2"));
        assertNull(jedis.get("k1"));
    }

    @Test @Order(7) @DisplayName("EXISTS returns 1 for existing key")
    void exists() {
        jedis.set("alive", "yes");
        assertEquals(1L, jedis.exists("alive"));
        assertEquals(0L, jedis.exists("ghost"));
    }

    @Test @Order(8) @DisplayName("EXPIRE and TTL")
    void expireAndTtl() {
        jedis.set("mykey", "myval");
        jedis.expire("mykey", 10L);
        long ttl = jedis.ttl("mykey");
        assertTrue(ttl > 0 && ttl <= 10, "TTL should be in (0, 10], got: " + ttl);
    }

    @Test @Order(9) @DisplayName("TTL returns -1 for key with no expiry")
    void ttlNoExpiry() {
        jedis.set("permanent", "yes");
        assertEquals(-1L, jedis.ttl("permanent"));
    }

    @Test @Order(10) @DisplayName("TTL returns -2 for missing key")
    void ttlMissing() {
        assertEquals(-2L, jedis.ttl("ghost"));
    }

    @Test @Order(11) @DisplayName("PERSIST removes expiry")
    void persist() {
        jedis.set("key", "val");
        jedis.expire("key", 10L);
        jedis.persist("key");
        assertEquals(-1L, jedis.ttl("key"));
    }

    @Test @Order(12) @DisplayName("KEYS * returns all keys")
    void keysAll() {
        jedis.set("a", "1");
        jedis.set("b", "2");
        jedis.set("c", "3");
        Set<String> keys = jedis.keys("*");
        assertTrue(keys.containsAll(Set.of("a", "b", "c")));
    }

    @Test @Order(13) @DisplayName("KEYS with pattern")
    void keysPattern() {
        jedis.set("user:1", "alice");
        jedis.set("user:2", "bob");
        jedis.set("order:1", "foo");
        Set<String> keys = jedis.keys("user:*");
        assertEquals(Set.of("user:1", "user:2"), keys);
    }

    @Test @Order(14) @DisplayName("INCR and INCRBY")
    void incr() {
        jedis.set("counter", "10");
        assertEquals(11L, jedis.incr("counter"));
        assertEquals(16L, jedis.incrBy("counter", 5L));
        assertEquals("16", jedis.get("counter"));
    }

    @Test @Order(15) @DisplayName("DECR and DECRBY")
    void decr() {
        jedis.set("counter", "10");
        assertEquals(9L,  jedis.decr("counter"));
        assertEquals(4L,  jedis.decrBy("counter", 5L));
    }

    @Test @Order(16) @DisplayName("MSET and MGET")
    void msetMget() {
        jedis.mset("k1", "v1", "k2", "v2", "k3", "v3");
        var vals = jedis.mget("k1", "k2", "k3", "k4"); // k4 doesn't exist
        assertEquals("v1", vals.get(0));
        assertEquals("v2", vals.get(1));
        assertEquals("v3", vals.get(2));
        assertNull(vals.get(3));
    }

    @Test @Order(17) @DisplayName("APPEND grows value")
    void append() {
        jedis.set("k", "Hello");
        jedis.append("k", ", World");
        assertEquals("Hello, World", jedis.get("k"));
    }

    @Test @Order(18) @DisplayName("STRLEN returns string length")
    void strlen() {
        jedis.set("k", "Hello");
        assertEquals(5L, jedis.strlen("k"));
    }

    @Test @Order(19) @DisplayName("SETNX only sets if key absent")
    void setnx() {
        assertEquals(1L, jedis.setnx("fresh", "val"));
        assertEquals(0L, jedis.setnx("fresh", "other")); // key exists
        assertEquals("val", jedis.get("fresh"));
    }

    @Test @Order(20) @DisplayName("RENAME renames a key")
    void rename() {
        jedis.set("src", "value");
        jedis.rename("src", "dst");
        assertNull(jedis.get("src"));
        assertEquals("value", jedis.get("dst"));
    }

    @Test @Order(21) @DisplayName("DBSIZE returns key count")
    void dbsize() {
        jedis.set("a", "1");
        jedis.set("b", "2");
        assertTrue(jedis.dbSize() >= 2);
    }

    @Test @Order(22) @DisplayName("FLUSHALL clears all keys")
    void flushAll() {
        jedis.set("a", "1");
        jedis.set("b", "2");
        jedis.flushAll();
        assertEquals(0L, jedis.dbSize());
    }

    @Test @Order(23) @DisplayName("INFO returns server info")
    void info() {
        String info = jedis.info();
        assertNotNull(info);
        assertTrue(info.contains("redis_version"));
    }

    // ── Concurrent access ─────────────────────────────────────────────────────

    @Test @Order(24) @DisplayName("Concurrent clients don't corrupt state")
    @Timeout(30)
    void concurrentClients() throws InterruptedException {
        int numClients = 10;
        int opsPerClient = 100;
        CountDownLatch latch  = new CountDownLatch(numClients);
        ExecutorService pool  = Executors.newFixedThreadPool(numClients);

        for (int c = 0; c < numClients; c++) {
            final int clientId = c;
            pool.submit(() -> {
                try (Jedis client = new Jedis("localhost", TEST_PORT)) {
                    for (int i = 0; i < opsPerClient; i++) {
                        String key = "client-" + clientId + "-key-" + i;
                        client.set(key, "value-" + i);
                        String val = client.get(key);
                        assertNotNull(val);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        assertTrue(latch.await(25, TimeUnit.SECONDS), "Not all clients finished in time");
        pool.shutdown();
    }
}
