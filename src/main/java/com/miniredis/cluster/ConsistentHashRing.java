package com.miniredis.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Consistent hash ring with virtual nodes.
 *
 * Algorithm:
 *   - Each physical node gets VNODES_PER_NODE virtual nodes on the ring.
 *   - Virtual nodes are placed by hashing "host:port#<i>" with MD5.
 *   - Key lookup: hash(key) → walk clockwise to next virtual node → physical node.
 *
 * This ensures:
 *   - Even key distribution (no hot spots)
 *   - Minimal remapping on node add/remove (only 1/N keys move)
 */
public class ConsistentHashRing {

    private static final Logger log = LoggerFactory.getLogger(ConsistentHashRing.class);

    private static final int VNODES_PER_NODE = 150;

    /** The ring: sorted map of (hash position → Node) */
    private final TreeMap<Long, Node> ring = new TreeMap<>();

    /** All registered physical nodes */
    private final List<Node> nodes = new ArrayList<>();

    /**
     * Add a physical node to the ring with VNODES_PER_NODE virtual nodes.
     */
    public synchronized void addNode(Node node) {
        nodes.add(node);
        for (int i = 0; i < VNODES_PER_NODE; i++) {
            long hash = hash(node.getAddress() + "#" + i);
            ring.put(hash, node);
        }
        log.info("Node added: {} ({} vnodes, ring size: {})",
            node.getAddress(), VNODES_PER_NODE, ring.size());
    }

    /**
     * Remove a node and all its virtual nodes from the ring.
     */
    public synchronized void removeNode(Node node) {
        nodes.remove(node);
        for (int i = 0; i < VNODES_PER_NODE; i++) {
            long hash = hash(node.getAddress() + "#" + i);
            ring.remove(hash);
        }
        log.info("Node removed: {} (ring size: {})", node.getAddress(), ring.size());
    }

    /**
     * Get the node responsible for the given key.
     * Walks clockwise from hash(key) to the next vnode.
     * Wraps around to the first node if past the end of the ring.
     *
     * @return the responsible Node, or null if ring is empty
     */
    public synchronized Node getNode(String key) {
        if (ring.isEmpty()) return null;

        long hash = hash(key);
        Map.Entry<Long, Node> entry = ring.ceilingEntry(hash);

        // Wrap around: key is past the last vnode
        if (entry == null) entry = ring.firstEntry();

        return entry.getValue();
    }

    /**
     * Get all nodes in the ring.
     */
    public List<Node> getNodes() {
        return Collections.unmodifiableList(nodes);
    }

    public int getRingSize()  { return ring.size();  }
    public int getNodeCount() { return nodes.size(); }

    /**
     * MD5-based hash, folded to a long.
     * MD5 is used for uniformity, not security.
     */
    static long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            // Take first 8 bytes as a little-endian long
            long h = 0;
            for (int i = 0; i < 8; i++) {
                h |= ((long)(digest[i] & 0xFF)) << (i * 8);
            }
            return h;
        } catch (NoSuchAlgorithmException e) {
            // MD5 is always available in JVM
            throw new RuntimeException(e);
        }
    }

    /**
     * Return a human-readable view of the ring distribution.
     */
    public String describeDistribution() {
        if (nodes.isEmpty()) return "Ring is empty";
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (Node n : nodes) counts.put(n.getAddress(), 0);
        for (Node n : ring.values()) counts.merge(n.getAddress(), 1, Integer::sum);

        StringBuilder sb = new StringBuilder("Ring distribution:\n");
        counts.forEach((addr, count) ->
            sb.append(String.format("  %-30s → %d vnodes%n", addr, count)));
        return sb.toString();
    }
}
