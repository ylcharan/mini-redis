package com.miniredis.cluster;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("ConsistentHashRing")
class ConsistentHashRingTest {

    private ConsistentHashRing ring;
    private Node node1, node2, node3;

    @BeforeEach
    void setUp() {
        ring  = new ConsistentHashRing();
        node1 = new Node("127.0.0.1", 6379);
        node2 = new Node("127.0.0.1", 6380);
        node3 = new Node("127.0.0.1", 6381);
    }

    @Test @DisplayName("Ring returns null when empty")
    void emptyRing() {
        assertNull(ring.getNode("anykey"));
    }

    @Test @DisplayName("Single node owns all keys")
    void singleNode() {
        ring.addNode(node1);
        assertEquals(node1, ring.getNode("foo"));
        assertEquals(node1, ring.getNode("bar"));
        assertEquals(node1, ring.getNode("baz"));
    }

    @Test @DisplayName("All keys are assigned after adding multiple nodes")
    void allKeysAssigned() {
        ring.addNode(node1);
        ring.addNode(node2);
        ring.addNode(node3);

        String[] keys = {"alpha", "beta", "gamma", "delta", "epsilon", "zeta"};
        for (String key : keys) {
            Node node = ring.getNode(key);
            assertNotNull(node, "Key '" + key + "' should be assigned to a node");
            assertTrue(
                node.equals(node1) || node.equals(node2) || node.equals(node3),
                "Expected one of the three nodes"
            );
        }
    }

    @Test @DisplayName("Distribution is roughly even across 3 nodes")
    void evenDistribution() {
        ring.addNode(node1);
        ring.addNode(node2);
        ring.addNode(node3);

        Map<String, Integer> counts = new HashMap<>();
        counts.put(node1.getAddress(), 0);
        counts.put(node2.getAddress(), 0);
        counts.put(node3.getAddress(), 0);

        int total = 10_000;
        for (int i = 0; i < total; i++) {
            Node n = ring.getNode("key:" + i);
            counts.merge(n.getAddress(), 1, Integer::sum);
        }

        // Each node should own roughly 1/3 of keys; allow ±15% deviation
        double expectedShare = (double) total / 3;
        double tolerance     = expectedShare * 0.15;
        counts.forEach((addr, count) ->
            assertTrue(Math.abs(count - expectedShare) < tolerance,
                addr + " owns " + count + " keys (expected ~" + (int) expectedShare + " ±15%)")
        );
    }

    @Test @DisplayName("Removing a node redistributes its keys minimally")
    void nodeRemovalMinimalRemap() {
        ring.addNode(node1);
        ring.addNode(node2);
        ring.addNode(node3);

        // Record assignments before removal
        int total = 1_000;
        Map<String, String> before = new HashMap<>();
        for (int i = 0; i < total; i++) {
            String key = "k" + i;
            before.put(key, ring.getNode(key).getAddress());
        }

        // Remove node2
        ring.removeNode(node2);

        int remapped = 0;
        for (int i = 0; i < total; i++) {
            String key = "k" + i;
            String afterAddr = ring.getNode(key).getAddress();
            if (!afterAddr.equals(before.get(key))) remapped++;
        }

        // Only keys that were on node2 should remap — roughly 1/3
        double remapRate = (double) remapped / total;
        assertTrue(remapRate < 0.5, "Too many keys remapped: " + (remapRate * 100) + "%");
        assertTrue(remapRate > 0.1, "Too few keys remapped (suspicious): " + (remapRate * 100) + "%");
    }

    @Test @DisplayName("Same key always maps to same node (deterministic)")
    void deterministic() {
        ring.addNode(node1);
        ring.addNode(node2);

        Node first = ring.getNode("stable-key");
        for (int i = 0; i < 100; i++) {
            assertEquals(first, ring.getNode("stable-key"));
        }
    }

    @Test @DisplayName("Virtual node count is correct")
    void vnodeCount() {
        ring.addNode(node1);
        ring.addNode(node2);
        // Each node adds 150 vnodes
        assertEquals(300, ring.getRingSize());
    }
}
