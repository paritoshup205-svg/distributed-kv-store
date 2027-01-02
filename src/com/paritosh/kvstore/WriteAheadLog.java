
package com.paritosh.kvstore;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Append-only, CRC32-checksummed Write-Ahead Log.
 *
 * Record format:
 * [op:byte][version:long][keyLen:int][valLen:int]
 * [keyBytes][valBytes][crc32:long]
 */
public final class WriteAheadLog implements AutoCloseable {

    public static final byte OP_PUT = 1;
    public static final byte OP_DELETE = 2;

    public record LogEntry(
            byte op,
            long version,
            String key,
            String value
    ) {}

    private final Path logPath;
    private final boolean syncOnWrite;

    private FileChannel channel;
    private DataOutputStream out;

    public WriteAheadLog(Path logPath, boolean syncOnWrite)
            throws IOException {

        this.logPath = logPath;
        this.syncOnWrite = syncOnWrite;

        Path parent = logPath.getParent();

        if (parent != null) {
            Files.createDirectories(parent);
        }

        openForAppend();
    }

    /**
     * Opens the WAL in append mode.
     */
    private void openForAppend() throws IOException {

        channel = FileChannel.open(
                logPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND
        );

        out = new DataOutputStream(
                new BufferedOutputStream(
                        Channels.newOutputStream(channel)
                )
        );
    }

    public synchronized void appendPut(
            long version,
            String key,
            String value
    ) throws IOException {

        writeRecord(OP_PUT, version, key, value);
    }

    public synchronized void appendDelete(
            long version,
            String key
    ) throws IOException {

        writeRecord(OP_DELETE, version, key, "");
    }

    /**
     * Writes a record to the WAL.
     */
    private void writeRecord(
            byte op,
            long version,
            String key,
            String value
    ) throws IOException {

        if (out == null || channel == null || !channel.isOpen()) {
            throw new IOException("WAL is closed");
        }

        if (key == null || value == null) {
            throw new IllegalArgumentException(
                    "Key and value cannot be null"
            );
        }

        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valBytes = value.getBytes(StandardCharsets.UTF_8);

        long crc = computeCrc(op, version, keyBytes, valBytes);

        out.writeByte(op);
        out.writeLong(version);
        out.writeInt(keyBytes.length);
        out.writeInt(valBytes.length);
        out.write(keyBytes);
        out.write(valBytes);
        out.writeLong(crc);

        if (syncOnWrite) {
            out.flush();
            channel.force(true);
        }
    }

    /**
     * Flushes buffered output.
     */
    public synchronized void flush() throws IOException {

        if (out != null) {
            out.flush();

            if (syncOnWrite && channel != null && channel.isOpen()) {
                channel.force(true);
            }
        }
    }

    /**
     * Replays valid WAL records.
     * Stops at the first incomplete or corrupted record.
     */
    public synchronized List<LogEntry> replay() throws IOException {

        if (!Files.exists(logPath)) {
            return List.of();
        }

        List<LogEntry> entries = new ArrayList<>();

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(
                        Files.newInputStream(logPath)
                ))) {

            while (true) {

                byte op;

                try {
                    op = in.readByte();
                } catch (EOFException eof) {
                    break;
                }

                long version = in.readLong();

                int keyLen = in.readInt();
                int valLen = in.readInt();

                if (keyLen < 0 || valLen < 0
                        || keyLen > 16_777_216
                        || valLen > 16_777_216) {
                    break;
                }

                byte[] keyBytes = in.readNBytes(keyLen);
                byte[] valBytes = in.readNBytes(valLen);

                if (keyBytes.length != keyLen
                        || valBytes.length != valLen) {
                    break;
                }

                long storedCrc = in.readLong();

                long computedCrc = computeCrc(
                        op,
                        version,
                        keyBytes,
                        valBytes
                );

                if (storedCrc != computedCrc) {
                    break;
                }

                if (op != OP_PUT && op != OP_DELETE) {
                    break;
                }

                entries.add(new LogEntry(
                        op,
                        version,
                        new String(keyBytes, StandardCharsets.UTF_8),
                        new String(valBytes, StandardCharsets.UTF_8)
                ));
            }

        } catch (EOFException truncatedTail) {
            // Ignore incomplete trailing record.
        }

        return entries;
    }

    /**
     * Closes the WAL safely.
     */
    @Override
    public synchronized void close() throws IOException {

        if (out != null) {

            try {
                out.flush();

                if (syncOnWrite && channel != null && channel.isOpen()) {
                    channel.force(true);
                }

            } finally {
                out.close();
                out = null;
                channel = null;
            }
        }
    }

    /**
     * Calculates CRC32 checksum.
     */
    private static long computeCrc(
            byte op,
            long version,
            byte[] keyBytes,
            byte[] valBytes
    ) {

        CRC32 crc = new CRC32();

        crc.update(op);

        for (int i = 7; i >= 0; i--) {
            crc.update(
                    (int) ((version >>> (8 * i)) & 0xFF)
            );
        }

        crc.update(keyBytes);
        crc.update(valBytes);

        return crc.getValue();
    }
}
