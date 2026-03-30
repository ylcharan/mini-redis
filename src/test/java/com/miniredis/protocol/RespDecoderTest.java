package com.miniredis.protocol;

import com.miniredis.command.Command;
import com.miniredis.command.CommandType;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("RespDecoder")
class RespDecoderTest {

    private List<Command> decode(String respInput) {
        EmbeddedChannel channel = new EmbeddedChannel(new RespDecoder());
        ByteBuf buf = Unpooled.copiedBuffer(respInput, StandardCharsets.UTF_8);
        channel.writeInbound(buf);

        List<Command> commands = new ArrayList<>();
        Object msg;
        while ((msg = channel.readInbound()) != null) {
            if (msg instanceof Command cmd) commands.add(cmd);
        }
        channel.finish();
        return commands;
    }

    @Test @DisplayName("Decode PING as RESP array")
    void decodePing() {
        List<Command> cmds = decode("*1\r\n$4\r\nPING\r\n");
        assertEquals(1, cmds.size());
        assertEquals(CommandType.PING, cmds.get(0).getType());
    }

    @Test @DisplayName("Decode SET key value")
    void decodeSet() {
        List<Command> cmds = decode("*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
        assertEquals(1, cmds.size());
        Command set = cmds.get(0);
        assertEquals(CommandType.SET, set.getType());
        assertEquals("foo", set.arg(0));
        assertEquals("bar", set.arg(1));
    }

    @Test @DisplayName("Decode GET key")
    void decodeGet() {
        List<Command> cmds = decode("*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n");
        assertEquals(1, cmds.size());
        Command get = cmds.get(0);
        assertEquals(CommandType.GET, get.getType());
        assertEquals("hello", get.arg(0));
    }

    @Test @DisplayName("Decode DEL with multiple keys")
    void decodeDel() {
        List<Command> cmds = decode("*3\r\n$3\r\nDEL\r\n$1\r\na\r\n$1\r\nb\r\n");
        assertEquals(1, cmds.size());
        assertEquals(2, cmds.get(0).argCount());
    }

    @Test @DisplayName("Decode SET with EX option")
    void decodeSetWithEx() {
        List<Command> cmds = decode("*5\r\n$3\r\nSET\r\n$3\r\nkey\r\n$3\r\nval\r\n$2\r\nEX\r\n$2\r\n60\r\n");
        assertEquals(1, cmds.size());
        Command set = cmds.get(0);
        assertEquals("EX",  set.arg(2));
        assertEquals("60",  set.arg(3));
    }

    @Test @DisplayName("Decode inline PING command")
    void decodeInlinePing() {
        List<Command> cmds = decode("PING\r\n");
        assertEquals(1, cmds.size());
        assertEquals(CommandType.PING, cmds.get(0).getType());
    }

    @Test @DisplayName("Decode inline SET command")
    void decodeInlineSet() {
        List<Command> cmds = decode("SET foo bar\r\n");
        assertEquals(1, cmds.size());
        assertEquals(CommandType.SET, cmds.get(0).getType());
        assertEquals("foo", cmds.get(0).arg(0));
    }

    @Test @DisplayName("Unknown command gets UNKNOWN type")
    void unknownCommand() {
        List<Command> cmds = decode("*1\r\n$6\r\nFOOBAR\r\n");
        assertEquals(1, cmds.size());
        assertEquals(CommandType.UNKNOWN, cmds.get(0).getType());
        assertEquals("FOOBAR", cmds.get(0).getRawName());
    }

    @Test @DisplayName("Multiple commands in one buffer")
    void multipleCommandsInBuffer() {
        String input = "*1\r\n$4\r\nPING\r\n" +
                       "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
        List<Command> cmds = decode(input);
        assertEquals(2, cmds.size());
        assertEquals(CommandType.PING, cmds.get(0).getType());
        assertEquals(CommandType.GET,  cmds.get(1).getType());
    }

    @Test @DisplayName("Partial buffer waits for more data")
    void partialBuffer() {
        EmbeddedChannel channel = new EmbeddedChannel(new RespDecoder());
        // Write only part of a RESP array
        channel.writeInbound(Unpooled.copiedBuffer("*2\r\n$3\r\nGET\r\n", StandardCharsets.UTF_8));
        assertNull(channel.readInbound()); // Not yet complete
        // Write the rest
        channel.writeInbound(Unpooled.copiedBuffer("$3\r\nfoo\r\n", StandardCharsets.UTF_8));
        Object msg = channel.readInbound();
        assertNotNull(msg);
        assertEquals(CommandType.GET, ((Command) msg).getType());
        channel.finish();
    }
}
