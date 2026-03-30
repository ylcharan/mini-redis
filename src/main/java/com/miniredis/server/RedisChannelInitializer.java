package com.miniredis.server;

import com.miniredis.command.CommandExecutor;
import com.miniredis.persistence.WALWriter;
import com.miniredis.protocol.RespDecoder;
import com.miniredis.protocol.RespEncoder;
import com.miniredis.store.InMemoryStore;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;

/**
 * Netty channel pipeline initializer.
 *
 * Pipeline (inbound → outbound):
 *   [RespDecoder]  → bytes to Command objects
 *   [RespEncoder]  → response objects to bytes
 *   [RedisCommandHandler] → business logic
 */
public class RedisChannelInitializer extends ChannelInitializer<SocketChannel> {

    private final CommandExecutor executor;

    public RedisChannelInitializer(InMemoryStore store, WALWriter walWriter) {
        this.executor = new CommandExecutor(store, walWriter);
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();

        // Inbound: decode RESP bytes → Command
        pipeline.addLast("resp-decoder", new RespDecoder());

        // Outbound: encode response objects → RESP bytes
        pipeline.addLast("resp-encoder", new RespEncoder());

        // Business logic handler
        pipeline.addLast("command-handler", new RedisCommandHandler(executor));
    }
}
