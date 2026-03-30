package com.miniredis.server;

import com.miniredis.command.Command;
import com.miniredis.command.CommandExecutor;
import com.miniredis.protocol.RespEncoder;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Netty channel handler — receives decoded {@link Command} objects,
 * executes them, and writes back RESP responses.
 *
 * @Sharable because the executor is stateless (all state lives in the store).
 */
@ChannelHandler.Sharable
public class RedisCommandHandler extends SimpleChannelInboundHandler<Command> {

    private static final Logger log = LoggerFactory.getLogger(RedisCommandHandler.class);

    private final CommandExecutor executor;

    public RedisCommandHandler(CommandExecutor executor) {
        this.executor = executor;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        log.debug("Client connected: {}", ctx.channel().remoteAddress());
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        log.debug("Client disconnected: {}", ctx.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Command cmd) {
        try {
            Object response = executor.execute(cmd);
            // null response → RESP null bulk ($-1\r\n), handled by RespEncoder
            ctx.writeAndFlush(response);
        } catch (Exception e) {
            log.error("Error executing command: {}", cmd, e);
            ctx.writeAndFlush(new RespEncoder.RespError("ERR " + e.getMessage()));
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Channel error from {}: {}", ctx.channel().remoteAddress(), cause.getMessage());
        ctx.close();
    }
}
