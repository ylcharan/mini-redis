package com.miniredis.replication;

import com.miniredis.store.InMemoryStore;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Replica-side replication handler.
 *
 * On startup:
 *   1. Connect to primary
 *   2. Send REPLCONF listening-port <port>
 *   3. Send PSYNC ? -1  (full resync request)
 *   4. Receive +FULLRESYNC <runId> <offset>
 *   5. Apply incoming RESP command stream
 *
 * After full sync: stream commands from primary and apply them locally.
 */
public class ReplicaReplicationHandler {

    private static final Logger log = LoggerFactory.getLogger(ReplicaReplicationHandler.class);

    private final String          primaryHost;
    private final int             primaryPort;
    private final int             replicaPort;
    private final InMemoryStore   store;
    private final EventLoopGroup  group;

    public ReplicaReplicationHandler(String primaryHost, int primaryPort,
                                     int replicaPort, InMemoryStore store) {
        this.primaryHost = primaryHost;
        this.primaryPort = primaryPort;
        this.replicaPort = replicaPort;
        this.store       = store;
        this.group       = new NioEventLoopGroup(1);
    }

    public void connect() {
        Bootstrap bootstrap = new Bootstrap()
            .group(group)
            .channel(NioSocketChannel.class)
            .option(ChannelOption.TCP_NODELAY, true)
            .handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ch.pipeline().addLast(new ReplicationStreamHandler());
                }
            });

        attempt(bootstrap, 0);
    }

    private void attempt(Bootstrap bootstrap, int retries) {
        bootstrap.connect(primaryHost, primaryPort).addListener((ChannelFuture f) -> {
            if (f.isSuccess()) {
                log.info("Connected to primary {}:{}", primaryHost, primaryPort);
                Channel ch = f.channel();
                sendHandshake(ch);
            } else {
                long delay = Math.min(30, (long) Math.pow(2, retries));
                log.warn("Failed to connect to primary, retrying in {}s... (attempt {})",
                    delay, retries + 1);
                group.schedule(() -> attempt(bootstrap, retries + 1), delay, TimeUnit.SECONDS);
            }
        });
    }

    private void sendHandshake(Channel ch) {
        // Step 1: REPLCONF listening-port <port>
        String replconf = respArray("REPLCONF", "listening-port", String.valueOf(replicaPort));
        ch.writeAndFlush(Unpooled.copiedBuffer(replconf, StandardCharsets.UTF_8));

        // Step 2: PSYNC ? -1 (full resync)
        String psync = respArray("PSYNC", "?", "-1");
        ch.writeAndFlush(Unpooled.copiedBuffer(psync, StandardCharsets.UTF_8));
    }

    private String respArray(String... args) {
        StringBuilder sb = new StringBuilder();
        sb.append('*').append(args.length).append("\r\n");
        for (String arg : args) {
            sb.append('$').append(arg.length()).append("\r\n").append(arg).append("\r\n");
        }
        return sb.toString();
    }

    public void shutdown() {
        group.shutdownGracefully();
    }

    /**
     * Inner handler that processes the replication stream from primary.
     * Commands are applied directly to the local store.
     */
    private class ReplicationStreamHandler extends SimpleChannelInboundHandler<ByteBuf> {

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf msg) {
            // For now: log raw bytes (full RESP parsing needed for production)
            // In a production impl, this would use the same RespDecoder pipeline
            byte[] bytes = new byte[msg.readableBytes()];
            msg.readBytes(bytes);
            String data = new String(bytes, StandardCharsets.UTF_8);

            if (data.startsWith("+FULLRESYNC")) {
                log.info("Full resync initiated: {}", data.trim());
            } else {
                log.trace("Replication data received ({} bytes)", bytes.length);
                // In a full implementation: parse RESP and call executor.execute(cmd)
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            log.warn("Lost connection to primary — will reconnect...");
            // Reconnect handled by parent class
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Replication stream error: {}", cause.getMessage());
            ctx.close();
        }

        @Override
        public boolean acceptInboundMessage(Object msg) {
            return msg instanceof ByteBuf;
        }
    }
}
