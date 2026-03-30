package com.miniredis.protocol;

import com.miniredis.command.Command;
import com.miniredis.command.CommandType;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Decodes Redis Serialization Protocol (RESP) bytes into {@link Command} objects.
 *
 * RESP Array format (what redis-cli sends):
 *   *<count>\r\n
 *   $<len>\r\n<bulk-string>\r\n
 *   ...
 *
 * Also handles inline commands for simple testing with telnet/netcat.
 */
public class RespDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(RespDecoder.class);

    private static final byte CR = '\r';
    private static final byte LF = '\n';
    private static final byte ARRAY_PREFIX      = '*';
    private static final byte BULK_STRING_PREFIX = '$';

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) throws Exception {
        // Need at least 1 byte to determine message type
        if (in.readableBytes() < 1) return;

        in.markReaderIndex();

        byte firstByte = in.getByte(in.readerIndex());

        if (firstByte == ARRAY_PREFIX) {
            Command cmd = decodeArray(in);
            if (cmd != null) {
                out.add(cmd);
            } else {
                // Not enough data yet — wait for more
                in.resetReaderIndex();
            }
        } else {
            // Inline command (e.g., from telnet: "PING\r\n")
            Command cmd = decodeInline(in);
            if (cmd != null) {
                out.add(cmd);
            } else {
                in.resetReaderIndex();
            }
        }
    }

    /** Parse a RESP array like: *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n */
    private Command decodeArray(ByteBuf buf) {
        // Read '*'
        buf.readByte();

        String countLine = readLine(buf);
        if (countLine == null) return null;

        int count = Integer.parseInt(countLine.trim());
        List<String> parts = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            if (buf.readableBytes() < 1) return null;
            byte prefix = buf.readByte();
            if (prefix != BULK_STRING_PREFIX) {
                throw new IllegalArgumentException("Expected '$', got: " + (char) prefix);
            }
            String lenLine = readLine(buf);
            if (lenLine == null) return null;

            int len = Integer.parseInt(lenLine.trim());
            if (len == -1) {
                parts.add(null);
                continue;
            }
            // Need len bytes + \r\n
            if (buf.readableBytes() < len + 2) return null;

            byte[] bytes = new byte[len];
            buf.readBytes(bytes);
            // consume trailing \r\n
            buf.readByte(); // \r
            buf.readByte(); // \n
            parts.add(new String(bytes, StandardCharsets.UTF_8));
        }

        return buildCommand(parts);
    }

    /** Parse inline command: "SET foo bar\r\n" */
    private Command decodeInline(ByteBuf buf) {
        String line = readLine(buf);
        if (line == null) return null;
        if (line.isBlank()) return null;

        String[] tokens = line.trim().split("\\s+");
        return buildCommand(List.of(tokens));
    }

    /** Read until \r\n, returning the content before the CRLF, or null if incomplete */
    private String readLine(ByteBuf buf) {
        int crlfIdx = findCRLF(buf, buf.readerIndex());
        if (crlfIdx < 0) return null;

        int lineLen = crlfIdx - buf.readerIndex();
        byte[] bytes = new byte[lineLen];
        buf.readBytes(bytes);
        buf.readByte(); // \r
        buf.readByte(); // \n
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Find index of \r\n starting at fromIndex, returns -1 if not found */
    private int findCRLF(ByteBuf buf, int fromIndex) {
        int writerIdx = buf.writerIndex();
        for (int i = fromIndex; i < writerIdx - 1; i++) {
            if (buf.getByte(i) == CR && buf.getByte(i + 1) == LF) {
                return i;
            }
        }
        return -1;
    }

    /** Convert a list of string tokens into a Command object */
    private Command buildCommand(List<String> parts) {
        if (parts.isEmpty()) return null;

        String name = parts.get(0).toUpperCase();
        CommandType type;
        try {
            type = CommandType.valueOf(name);
        } catch (IllegalArgumentException e) {
            type = CommandType.UNKNOWN;
        }

        String[] args = parts.subList(1, parts.size()).toArray(new String[0]);
        log.debug("Decoded command: {} {}", name, String.join(" ", args));
        return new Command(type, name, args);
    }
}
