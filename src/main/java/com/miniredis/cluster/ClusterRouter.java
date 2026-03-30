package com.miniredis.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Client-side cluster router that uses the consistent hash ring to
 * direct commands to the correct node.
 *
 * In a full implementation this would maintain a Netty connection pool
 * to each node. This version provides the routing logic and connection
 * metadata — actual connection pooling is a natural extension.
 */
public class ClusterRouter {

    private static final Logger log = LoggerFactory.getLogger(ClusterRouter.class);

    private final ConsistentHashRing ring;

    public ClusterRouter(List<Node> initialNodes) {
        this.ring = new ConsistentHashRing();
        for (Node node : initialNodes) {
            ring.addNode(node);
        }
        log.info("ClusterRouter initialized with {} nodes", initialNodes.size());
        log.info(ring.describeDistribution());
    }

    /**
     * Route a key to the responsible node.
     *
     * @param key the key to route
     * @return the node that owns this key
     */
    public Node route(String key) {
        Node node = ring.getNode(key);
        if (node == null) {
            throw new IllegalStateException("No nodes available in cluster");
        }
        if (!node.isAlive()) {
            log.warn("Primary node {} is down — no automatic failover in this implementation", node.getAddress());
        }
        log.debug("Key '{}' → node {}", key, node.getAddress());
        return node;
    }

    /**
     * Add a new node to the ring (online expansion).
     * In a real system this triggers key migration for the affected slot range.
     */
    public void addNode(Node node) {
        ring.addNode(node);
        log.info("Node added to cluster: {}", node.getAddress());
        log.info(ring.describeDistribution());
    }

    /**
     * Remove a node from the ring (node failure or planned removal).
     * Keys it owned are redistributed to adjacent nodes.
     */
    public void removeNode(Node node) {
        node.setAlive(false);
        ring.removeNode(node);
        log.info("Node removed from cluster: {}", node.getAddress());
    }

    public ConsistentHashRing getRing()   { return ring;               }
    public List<Node>         getNodes()  { return ring.getNodes();    }
    public int                nodeCount() { return ring.getNodeCount();}
}
