package com.miniredis.persistence;

import com.miniredis.command.Command;
import com.miniredis.command.CommandType;
import com.miniredis.store.InMemoryStore;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("WAL Persistence")
class WALTest {

    @TempDir
    Path tempDir;

    private Path walPath;

    @BeforeEach
    void setUp() {
        walPath = tempDir.resolve("test-wal.log");
    }

    @Test @DisplayName("WAL appends commands as lines")
    void appendsCommands() throws IOException {
        try (WALWriter writer = new WALWriter(walPath.toString())) {
            Command set = new Command(CommandType.SET, "SET", new String[]{"foo", "bar"});
            Command del = new Command(CommandType.DEL, "DEL", new String[]{"baz"});
            writer.append(set);
            writer.append(del);
        }

        // Read the file and verify structure
        java.util.List<String> lines = java.nio.file.Files.readAllLines(walPath);
        assertEquals(2, lines.size());
        assertTrue(lines.get(0).contains("|SET foo bar"), "Line: " + lines.get(0));
        assertTrue(lines.get(1).contains("|DEL baz"),     "Line: " + lines.get(1));
    }

    @Test @DisplayName("WAL appends timestamped entries")
    void appendsTimestamp() throws IOException {
        long before = System.currentTimeMillis();
        try (WALWriter writer = new WALWriter(walPath.toString())) {
            writer.append(new Command(CommandType.SET, "SET", new String[]{"k", "v"}));
        }
        long after = System.currentTimeMillis();

        String line = java.nio.file.Files.readString(walPath).trim();
        long timestamp = Long.parseLong(line.split("\\|")[0]);
        assertTrue(timestamp >= before && timestamp <= after,
            "Timestamp " + timestamp + " not in [" + before + ", " + after + "]");
    }

    @Test @DisplayName("WAL recovery replays SET commands")
    void recoverSet() throws IOException {
        // Write a SET to WAL
        try (WALWriter writer = new WALWriter(walPath.toString())) {
            writer.append(new Command(CommandType.SET, "SET", new String[]{"mykey", "myvalue"}));
        }

        // Create fresh store and replay
        InMemoryStore store = new InMemoryStore(1000);
        WALRecover recover = new WALRecover(walPath.toString(), store);
        int replayed = recover.replay();

        assertEquals(1, replayed);
        assertEquals("myvalue", store.get("mykey"));
        store.shutdown();
    }

    @Test @DisplayName("WAL recovery replays DEL commands")
    void recoverDel() throws IOException {
        try (WALWriter writer = new WALWriter(walPath.toString())) {
            writer.append(new Command(CommandType.SET, "SET", new String[]{"key", "val"}));
            writer.append(new Command(CommandType.DEL, "DEL", new String[]{"key"}));
        }

        InMemoryStore store = new InMemoryStore(1000);
        WALRecover recover = new WALRecover(walPath.toString(), store);
        recover.replay();

        assertNull(store.get("key"), "Key should have been deleted via WAL replay");
        store.shutdown();
    }

    @Test @DisplayName("WAL recovery skips corrupt lines gracefully")
    void recoverSkipsCorrupt() throws IOException {
        // Write a valid line followed by a corrupt one
        java.nio.file.Files.write(walPath,
            "1234567890|SET good value\n!!CORRUPT LINE!!\n".getBytes()
        );

        InMemoryStore store = new InMemoryStore(1000);
        WALRecover recover = new WALRecover(walPath.toString(), store);
        // Should not throw; the corrupt line is skipped
        assertDoesNotThrow(() -> recover.replay());
        assertEquals("value", store.get("good"));
        store.shutdown();
    }

    @Test @DisplayName("WAL recovery handles missing file gracefully")
    void recoverMissingFile() {
        InMemoryStore store = new InMemoryStore(1000);
        WALRecover recover = new WALRecover("/nonexistent/path/wal.log", store);
        assertDoesNotThrow(() -> {
            int replayed = recover.replay();
            assertEquals(0, replayed);
        });
        store.shutdown();
    }

    @Test @DisplayName("WAL recovery handles multiple SET and FLUSHALL")
    void recoverFlushAll() throws IOException {
        try (WALWriter writer = new WALWriter(walPath.toString())) {
            writer.append(new Command(CommandType.SET,      "SET",      new String[]{"k1", "v1"}));
            writer.append(new Command(CommandType.SET,      "SET",      new String[]{"k2", "v2"}));
            writer.append(new Command(CommandType.FLUSHALL, "FLUSHALL", new String[]{}));
            writer.append(new Command(CommandType.SET,      "SET",      new String[]{"k3", "v3"}));
        }

        InMemoryStore store = new InMemoryStore(1000);
        WALRecover recover = new WALRecover(walPath.toString(), store);
        recover.replay();

        assertNull(store.get("k1"), "k1 should have been flushed");
        assertNull(store.get("k2"), "k2 should have been flushed");
        assertEquals("v3", store.get("k3"), "k3 added after flush should exist");
        store.shutdown();
    }
}
