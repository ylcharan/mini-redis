package com.miniredis.replication;

import com.miniredis.command.Command;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages replication state on the PRIMARY node.
 *
 * Design (simplified Redis replication):
 * 1. Every write command is added to the replication backlog.
 * 2. Connected replicas receive a stream of commands via their ReplicaConnection.
 * 3. Replicas send periodic REPLCONF ACK <offset> messages.
 *
 * This is an asynchronous, eventual-consistency model (not synchronous).
 */
public class ReplicationManager {

    private static final Logger log = LoggerFactory.getLogger(ReplicationManager.class);

    /** Maximum number of commands held in the replication backlog */
    private static final int BACKLOG_SIZE = 1_000_000;

    private final List<ReplicaConnection>    replicas  = new CopyOnWriteArrayList<>();
    private final LinkedBlockingQueue<String> backlog   = new LinkedBlockingQueue<>(BACKLOG_SIZE);
    private final AtomicLong                 replOffset = new AtomicLong(0);
    private final ScheduledExecutorService   heartbeat;

    public ReplicationManager() {
        heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "replication-heartbeat");
            t.setDaemon(true);
            return t;
        });
        // Send PING to replicas every second to keep connections alive
        heartbeat.scheduleAtFixedRate(this::sendHeartbeat, 1, 1, TimeUnit.SECONDS);
    }

    /**
     * Called by CommandExecutor after every write command.
     * Fan-out the command to all connected replicas.
     */
    public void propagate(Command cmd) {
        String replicationPayload = serializeForReplication(cmd);
        replOffset.addAndGet(replicationPayload.length());

        // Add to backlog for partial resync support
        if (!backlog.offer(replicationPayload)) {
            // Backlog full — drop oldest entry
            backlog.poll();
            backlog.offer(replicationPayload);
        }

        // Fan out to all connected replicas
        for (ReplicaConnection replica : replicas) {
            replica.send(replicationPayload);
        }
    }

    /**
     * Register a new replica connection (called when a replica sends PSYNC).
     */
    public void addReplica(ReplicaConnection replica) {
        replicas.add(replica);
        log.info("Replica connected: {} (total: {})", replica.getAddress(), replicas.size());
    }

    /**
     * Remove a disconnected replica.
     */
    public void removeReplica(ReplicaConnection replica) {
        replicas.remove(replica);
        log.info("Replica disconnected: {} (total: {})", replica.getAddress(), replicas.size());
    }

    public long getReplicationOffset() { return replOffset.get(); }
    public int  getReplicaCount()      { return replicas.size();  }

    private void sendHeartbeat() {
        // RESP inline: *1\r\n$4\r\nPING\r\n
        String ping = "*1\r\n$4\r\nPING\r\n";
        for (ReplicaConnection replica : replicas) {
            try { replica.send(ping); }
            catch (Exception e) {
                log.warn("Hearbeat failed for replica {}, removing", replica.getAddress());
                removeReplica(replica);
            }
        }
    }

    /**
     * Serialize a command to RESP format for the replication stream.
     */
    static String serializeForReplication(Command cmd) {
        StringBuilder sb = new StringBuilder();
        int argc = 1 + cmd.argCount();
        sb.append('*').append(argc).append("\r\n");
        appendBulkString(sb, cmd.getRawName());
        for (String arg : cmd.getArgs()) {
            appendBulkString(sb, arg);
        }
        return sb.toString();
    }

    private static void appendBulkString(StringBuilder sb, String s) {
        sb.append('$').append(s.length()).append("\r\n").append(s).append("\r\n");
    }

    public void shutdown() {
        heartbeat.shutdownNow();
    }
}
