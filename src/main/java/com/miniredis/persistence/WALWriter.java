package com.miniredis.persistence;

import com.miniredis.command.Command;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Write-Ahead Log (WAL) writer.
 *
 * Each mutating command is appended as a single line:
 *   TIMESTAMP|COMMAND_NAME ARG1 ARG2 ...\n
 *
 * Every write is immediately fsynced (DSYNC) for crash safety.
 * The WAL file grows indefinitely; compaction is not implemented (stretch goal).
 */
public class WALWriter implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(WALWriter.class);

    private final FileChannel channel;
    private final Path        walPath;

    public WALWriter(String walFilePath) throws IOException {
        this.walPath = Path.of(walFilePath);
        this.channel = FileChannel.open(
            walPath,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.APPEND,
            StandardOpenOption.DSYNC   // Kernel + disk write-back on every write
        );
        log.info("WAL opened: {}", walPath.toAbsolutePath());
    }

    /**
     * Append a command to the WAL.
     * Format: {@code <epoch-ms>|<CMD> <arg0> <arg1> ...\n}
     */
    public synchronized void append(Command cmd) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append(System.currentTimeMillis());
        sb.append('|');
        sb.append(cmd.getRawName());
        for (String arg : cmd.getArgs()) {
            sb.append(' ');
            // Escape spaces in args by URL-encoding just the space character.
            // Args with spaces are wrapped in double-quotes for readability.
            if (arg.contains(" ") || arg.contains("\r") || arg.contains("\n")) {
                sb.append('"').append(arg.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
            } else {
                sb.append(arg);
            }
        }
        sb.append('\n');

        byte[]     bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf   = ByteBuffer.wrap(bytes);
        while (buf.hasRemaining()) {
            channel.write(buf);
        }
        // DSYNC flag handles fsync on every write — no explicit force() needed
    }

    @Override
    public void close() throws IOException {
        if (channel.isOpen()) {
            channel.close();
            log.info("WAL closed: {}", walPath.toAbsolutePath());
        }
    }

    public Path getWalPath() { return walPath; }
}
