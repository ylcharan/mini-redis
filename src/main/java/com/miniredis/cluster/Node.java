package com.miniredis.cluster;

import java.util.Objects;

/**
 * Represents a single physical node in the cluster.
 */
public class Node {

    private final String host;
    private final int    port;
    private volatile boolean alive = true;

    public Node(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public String  getHost()    { return host;  }
    public int     getPort()    { return port;  }
    public boolean isAlive()    { return alive; }
    public void    setAlive(boolean alive) { this.alive = alive; }

    public String getAddress() { return host + ":" + port; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Node n)) return false;
        return port == n.port && Objects.equals(host, n.host);
    }

    @Override
    public int hashCode() { return Objects.hash(host, port); }

    @Override
    public String toString() { return "Node(" + getAddress() + ", alive=" + alive + ")"; }
}
