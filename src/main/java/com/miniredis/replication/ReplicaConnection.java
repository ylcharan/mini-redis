package com.miniredis.replication;

import io.netty.channel.Channel;
import io.netty.buffer.Unpooled;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Represents a connected replica channel from the primary's perspective.
 * Wraps a Netty channel for sending the replication stream.
 */
public class ReplicaConnection {

    private final Channel channel;
    private volatile long ackOffset;

    public ReplicaConnection(Channel channel) {
        this.channel   = channel;
        this.ackOffset = 0;
    }

    /** Send raw RESP bytes to this replica */
    public void send(String respPayload) {
        if (channel.isActive()) {
            channel.writeAndFlush(
                Unpooled.copiedBuffer(respPayload, StandardCharsets.UTF_8)
            );
        }
    }

    /** Called when replica sends REPLCONF ACK <offset> */
    public void updateAckOffset(long offset) {
        this.ackOffset = offset;
    }

    public long    getAckOffset() { return ackOffset; }
    public boolean isActive()     { return channel.isActive(); }

    public String getAddress() {
        if (channel.remoteAddress() instanceof InetSocketAddress addr) {
            return addr.getHostString() + ":" + addr.getPort();
        }
        return channel.remoteAddress().toString();
    }
}
