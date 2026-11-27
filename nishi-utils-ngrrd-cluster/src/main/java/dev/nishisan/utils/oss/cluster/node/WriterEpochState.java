/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>
 */

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochVote.Outcome;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32;

/**
 * Teto de época do escritor deste storage node (8.16.0, §3.3.6): o único estado do registrador de máximo com
 * CAS por quórum. Guarda um {@code long}, {@code ceiling}, que só sobe, em
 * {@code <volumeDir>/<volumeName>/writer-epoch.state}.
 *
 * <p><b>Formato:</b> 16 bytes — versão ({@code int}), teto ({@code long}) e CRC32 dos 12 bytes anteriores
 * ({@code int}). Gravado por arquivo temporário, {@code force}, {@code ATOMIC_MOVE} e {@code force} do
 * diretório, sob um {@link ReentrantLock}: a resposta a um pedido que sobe o teto só sai depois do fsync.</p>
 *
 * <p><b>Estados:</b></p>
 * <ul>
 *   <li>{@link Kind#READY}: arquivo legível. O nó vota em {@code PROMISE}, responde {@code READ} e {@code SYNC}
 *       e anuncia {@code writer.epoch.provider};</li>
 *   <li>{@link Kind#ABSENT}: sem arquivo (nó novo, upgrade da 8.15 ou arquivo perdido);</li>
 *   <li>{@link Kind#CORRUPT}: arquivo ilegível (tamanho, versão ou CRC). O nó <b>não</b> volta a 0: loga
 *       {@code SEVERE NGRRD_WRITER_EPOCH_STATE_CORRUPT} e fica fora até o bootstrap.</li>
 * </ul>
 * <p>Fora de {@code READY} o nó nunca vota nem grava: só {@link #bootstrap(long)}, com o teto lido dos pares,
 * cria o arquivo e o leva a {@code READY}. Assim, arquivo presente e legível significa sempre "nó votante".</p>
 */
public final class WriterEpochState {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochState.class.getName());

    /** Nome do arquivo de teto dentro do diretório do volume. */
    public static final String FILE_NAME = "writer-epoch.state";
    /** Versão do formato gravada no arquivo. */
    static final int FORMAT_VERSION = 1;
    /** Tamanho exato do arquivo: versão, teto e CRC32. */
    static final int FILE_BYTES = Integer.BYTES + Long.BYTES + Integer.BYTES;

    /** Situação do teto deste nó. */
    public enum Kind {
        /** Arquivo legível: o nó vota. */
        READY,
        /** Sem arquivo: precisa de bootstrap pelos pares. */
        ABSENT,
        /** Arquivo ilegível: precisa de bootstrap pelos pares, sem voltar a 0. */
        CORRUPT
    }

    /** Grava o teto de forma durável; a implementação de produção é {@link #fileWriter(Path)}. */
    @FunctionalInterface
    interface Writer {
        void write(long ceiling) throws IOException;
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final Writer writer;
    private volatile Kind kind;
    /** Teto durável em {@code READY}; em {@code ABSENT}/{@code CORRUPT} é 0 e nunca é anunciado. */
    private volatile long ceiling;

    WriterEpochState(Kind kind, long ceiling, Writer writer) {
        this.kind = Objects.requireNonNull(kind, "kind");
        this.ceiling = kind == Kind.READY ? ceiling : 0L;
        this.writer = Objects.requireNonNull(writer, "writer");
    }

    /**
     * Abre o teto de {@code directory}, criando o diretório se preciso. Um arquivo ilegível não impede a
     * subida do nó: o estado fica {@link Kind#CORRUPT}.
     */
    public static WriterEpochState open(Path directory) throws IOException {
        Objects.requireNonNull(directory, "directory");
        Files.createDirectories(directory);
        Path file = directory.resolve(FILE_NAME);
        Files.deleteIfExists(tmpFile(file));
        Writer writer = fileWriter(file);
        byte[] bytes;
        try {
            bytes = Files.readAllBytes(file);
        } catch (NoSuchFileException e) {
            return new WriterEpochState(Kind.ABSENT, 0L, writer);
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_CORRUPT arquivo=" + file + " causa=leitura", e);
            return new WriterEpochState(Kind.CORRUPT, 0L, writer);
        }
        long decoded = decode(bytes);
        if (decoded < 0) {
            LOGGER.severe("NGRRD_WRITER_EPOCH_STATE_CORRUPT arquivo=" + file + " bytes=" + bytes.length
                    + " — o nó não volta a 0 e só participa do registrador de época depois do bootstrap pelos pares");
            return new WriterEpochState(Kind.CORRUPT, 0L, writer);
        }
        return new WriterEpochState(Kind.READY, decoded, writer);
    }

    /** Codifica {@code ceiling} no formato do arquivo. */
    static byte[] encode(long ceiling) {
        ByteBuffer buffer = ByteBuffer.allocate(FILE_BYTES);
        buffer.putInt(FORMAT_VERSION).putLong(ceiling);
        CRC32 crc = new CRC32();
        crc.update(buffer.array(), 0, Integer.BYTES + Long.BYTES);
        buffer.putInt((int) crc.getValue());
        return buffer.array();
    }

    /** Decodifica o arquivo; {@code -1} se o tamanho, a versão, o CRC ou o valor forem inválidos. */
    static long decode(byte[] bytes) {
        if (bytes.length != FILE_BYTES) {
            return -1L;
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        int version = buffer.getInt();
        long value = buffer.getLong();
        int storedCrc = buffer.getInt();
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, Integer.BYTES + Long.BYTES);
        if (version != FORMAT_VERSION || storedCrc != (int) crc.getValue() || value < 0) {
            return -1L;
        }
        return value;
    }

    private static Path tmpFile(Path file) {
        return file.resolveSibling(file.getFileName() + ".tmp");
    }

    /** Gravação de produção: tmp, {@code force}, {@code ATOMIC_MOVE} e {@code force} do diretório. */
    static Writer fileWriter(Path file) {
        Path tmp = tmpFile(file);
        return ceiling -> {
            ByteBuffer buffer = ByteBuffer.wrap(encode(ceiling));
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            try (FileChannel directory = FileChannel.open(file.getParent(), StandardOpenOption.READ)) {
                directory.force(true);
            }
        };
    }

    /** Situação atual do teto. */
    public Kind kind() {
        return kind;
    }

    /** Se o nó tem teto válido e vota. */
    public boolean isReady() {
        return kind == Kind.READY;
    }

    /** Teto durável; 0 fora de {@link Kind#READY}. */
    public long ceiling() {
        return ceiling;
    }

    /**
     * {@code WRITER_EPOCH_PROMISE}: aceita {@code [rangeStart, rangeEnd]} só se {@code rangeStart > ceiling}, e
     * nesse caso grava {@code ceiling = rangeEnd} com fsync antes de devolver {@link Outcome#ACCEPTED}. Testar só
     * o topo do intervalo deixaria dois líderes com commit em grupo devolverem o mesmo valor.
     *
     * <p>Uma falha de gravação devolve {@link Outcome#FAILED} (não conta para a maioria) e mantém em memória o
     * teto já subido: o intervalo pode ter ficado durável, então nenhum pedido posterior pode reusá-lo.</p>
     */
    public WriterEpochVote promise(long rangeStart, long rangeEnd) {
        if (rangeStart < 1 || rangeEnd < rangeStart) {
            throw new IllegalArgumentException("intervalo de época inválido: [" + rangeStart + ", " + rangeEnd + "]");
        }
        lock.lock();
        try {
            Outcome notReady = notReadyOutcome();
            if (notReady != null) {
                return new WriterEpochVote(notReady, 0L);
            }
            long current = ceiling;
            if (rangeStart <= current) {
                return new WriterEpochVote(Outcome.REJECTED, current);
            }
            return raise(rangeEnd, Outcome.ACCEPTED);
        } finally {
            lock.unlock();
        }
    }

    /** {@code WRITER_EPOCH_READ}: devolve o teto durável, ou o estado de quem ainda não fez o bootstrap. */
    public WriterEpochVote read() {
        Outcome notReady = notReadyOutcome();
        return notReady != null ? new WriterEpochVote(notReady, 0L) : new WriterEpochVote(Outcome.OK, ceiling);
    }

    /**
     * {@code WRITER_EPOCH_SYNC}: grava {@code ceiling = max(ceiling, value)} com fsync. Idempotente: com
     * {@code value <= ceiling} responde {@link Outcome#OK} sem gravar. Fora de {@link Kind#READY} não grava nem
     * conta: o nó só entra pelo bootstrap.
     */
    public WriterEpochVote sync(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("teto de época negativo: " + value);
        }
        lock.lock();
        try {
            Outcome notReady = notReadyOutcome();
            if (notReady != null) {
                return new WriterEpochVote(notReady, 0L);
            }
            long current = ceiling;
            if (value <= current) {
                return new WriterEpochVote(Outcome.OK, current);
            }
            return raise(value, Outcome.OK);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Conclui o bootstrap com o teto {@code value} lido dos pares: grava o arquivo com fsync e passa a
     * {@link Kind#READY}. Sem efeito num nó já {@code READY}.
     *
     * @return se o nó ficou {@code READY} nesta chamada
     * @throws IOException se a gravação falhar; o nó continua fora e tenta de novo
     */
    public boolean bootstrap(long value) throws IOException {
        if (value < 0) {
            throw new IllegalArgumentException("teto de época negativo: " + value);
        }
        lock.lock();
        try {
            if (kind == Kind.READY) {
                return false;
            }
            writer.write(value);
            ceiling = value;
            kind = Kind.READY;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Sob o lock: sobe o teto para {@code value} com fsync. */
    private WriterEpochVote raise(long value, Outcome success) {
        try {
            writer.write(value);
            ceiling = value;
            return new WriterEpochVote(success, value);
        } catch (IOException e) {
            ceiling = Math.max(ceiling, value);
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED teto=" + value, e);
            return new WriterEpochVote(Outcome.FAILED, ceiling);
        }
    }

    private Outcome notReadyOutcome() {
        return switch (kind) {
            case READY -> null;
            case ABSENT -> Outcome.ABSENT;
            case CORRUPT -> Outcome.CORRUPT;
        };
    }
}
