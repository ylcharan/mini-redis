package com.miniredis.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Encodes Java response objects into RESP wire format.
 *
 * Supported response types:
 *   String  → Simple string  (+OK\r\n) or Bulk string ($N\r\n...\r\n)
 *   Long    → Integer        (:N\r\n)
 *   null    → Null bulk      ($-1\r\n)
 *   List    → Array          (*N\r\n...
 *   RespError → Error        (-ERR ...\r\n)
 */
public class RespEncoder extends MessageToByteEncoder<Object> {

    private static final byte[] CRLF      = new byte[]{'\r', '\n'};
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] OK        = "+OK\r\n".getBytes(StandardCharsets.UTF_8);
    private static final byte[] PONG      = "+PONG\r\n".getBytes(StandardCharsets.UTF_8);

    @Override
    protected void encode(ChannelHandlerContext ctx, Object msg, ByteBuf out) {
        if (msg == null) {
            out.writeBytes(NULL_BULK);
        } else if (msg instanceof RespError error) {
            writeError(out, error.getMessage());
        } else if (msg instanceof RespOk) {
            out.writeBytes(OK);
        } else if (msg instanceof RespPong) {
            out.writeBytes(PONG);
        } else if (msg instanceof Long l) {
            writeInteger(out, l);
        } else if (msg instanceof Integer i) {
            writeInteger(out, i);
        } else if (msg instanceof String s) {
            writeBulkString(out, s);
        } else if (msg instanceof List<?> list) {
            writeArray(ctx, out, list);
        } else {
            writeError(out, "ERR unknown response type: " + msg.getClass().getSimpleName());
        }
    }

    public static void writeBulkString(ByteBuf out, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        writeAscii(out, "$" + bytes.length);
        out.writeBytes(CRLF);
        out.writeBytes(bytes);
        out.writeBytes(CRLF);
    }

    public static void writeInteger(ByteBuf out, long value) {
        writeAscii(out, ":" + value);
        out.writeBytes(CRLF);
    }

    public static void writeError(ByteBuf out, String message) {
        writeAscii(out, "-" + message);
        out.writeBytes(CRLF);
    }

    public static void writeSimpleString(ByteBuf out, String s) {
        writeAscii(out, "+" + s);
        out.writeBytes(CRLF);
    }

    private void writeArray(ChannelHandlerContext ctx, ByteBuf out, List<?> list) {
        writeAscii(out, "*" + list.size());
        out.writeBytes(CRLF);
        for (Object item : list) {
            if (item == null) {
                out.writeBytes(NULL_BULK);
            } else if (item instanceof String s) {
                writeBulkString(out, s);
            } else if (item instanceof Long l) {
                writeInteger(out, l);
            } else if (item instanceof Integer i) {
                writeInteger(out, i);
            } else {
                writeBulkString(out, item.toString());
            }
        }
    }

    private static void writeAscii(ByteBuf out, String s) {
        out.writeBytes(s.getBytes(StandardCharsets.US_ASCII));
    }

    // ── Sentinel response types ───────────────────────────────────────────────

    public static final class RespOk {}
    public static final class RespPong {}

    public static final class RespError {
        private final String message;
        public RespError(String message) { this.message = message; }
        public String getMessage() { return message; }
    }
}
