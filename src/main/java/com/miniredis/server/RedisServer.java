package com.miniredis.server;

import com.miniredis.ServerConfig;
import com.miniredis.persistence.WALWriter;
import com.miniredis.store.InMemoryStore;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Netty TCP server — the outermost entry point for network I/O.
 *
 * Architecture:
 *   bossGroup   — 1 thread, accepts incoming connections
 *   workerGroup — N threads (default: 2 × CPU cores), handles I/O
 *
 * Configured options match Redis defaults for low-latency workloads:
 *   SO_BACKLOG=128, TCP_NODELAY=true, SO_KEEPALIVE=true
 */
public class RedisServer {

    private static final Logger log = LoggerFactory.getLogger(RedisServer.class);

    private final ServerConfig  config;
    private final InMemoryStore store;
    private final WALWriter     walWriter;

    public RedisServer(ServerConfig config, InMemoryStore store, WALWriter walWriter) {
        this.config    = config;
        this.store     = store;
        this.walWriter = walWriter;
    }

    public void start() throws InterruptedException {
        EventLoopGroup bossGroup   = new NioEventLoopGroup(1);
        EventLoopGroup workerGroup = new NioEventLoopGroup(); // defaults to 2×CPU

        try {
            ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new RedisChannelInitializer(store, walWriter))
                // Accept queue depth
                .option(ChannelOption.SO_BACKLOG, 128)
                // Disable Nagle — send immediately (matches Redis behavior)
                .childOption(ChannelOption.TCP_NODELAY, true)
                // Detect dead clients
                .childOption(ChannelOption.SO_KEEPALIVE, true);

            Channel channel = bootstrap.bind(config.getPort()).sync().channel();
            log.info("Mini Redis listening on port {}", config.getPort());
            log.info("Connect with: redis-cli -p {}", config.getPort());

            channel.closeFuture().sync();
        } finally {
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
            log.info("Netty shutdown complete");
        }
    }
}
