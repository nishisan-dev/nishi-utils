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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32;

/**
 * Registrador de época do escritor deste storage node (8.16.0, §3.3.6): teto <b>e</b> configuração de votantes,
 * gravados em {@code <volumeDir>/<volumeName>/writer-epoch.state}. Implementa as regras R1–R7 da tabela da §3 do
 * desenho; nenhuma regra muda o estado sem fsync antes da resposta.
 *
 * <p><b>Formato v2</b> (big-endian): {@code int version = 2 | int payloadLength | payload | int crc32}, com o CRC
 * de {@code version} até o fim do payload. O payload é {@code incarnation, lineageBallot, lineageNonce,
 * fenceBallot, fenceNonce, ceiling, mv, ballot} ({@code long}), {@code flags} ({@code byte}: bit 0
 * {@code committed}, bit 2 {@code corruptOrigin}), {@code voters} e {@code priorVoters} ({@code int n} e
 * {@code n × (short len, nodeId UTF-8, long incarnation)}), seguidos de campos futuros. <b>Regra de formato:</b>
 * versões futuras gravam {@code version = 2} e só acrescentam campos no fim do payload, cada um com padrão seguro
 * quando ausente; esta versão os lê, ignora e descarta ao regravar.</p>
 *
 * <p><b>Gravação:</b> arquivo temporário, {@code force}, {@code ATOMIC_MOVE} e {@code force} do diretório. Uma
 * falha de gravação responde {@link Outcome#FAILED} a este e a todos os pedidos seguintes, até o nó reiniciar.</p>
 *
 * <p><b>Abertura</b> ({@link #open}): sem arquivo, cria um registrador <i>blank</i> (encarnação nova, teto 0); com
 * o arquivo v1 da 8.16 pré-release (16 bytes), migra com o teto lido e {@code mv = 0}; ilegível ou de versão
 * desconhecida, renomeia para {@code writer-epoch.state.corrupt-<ms>} e cria um blank com {@code corruptOrigin};
 * sem arquivo mas com algum {@code writer-epoch.state.corrupt-*} no diretório (queda entre o rename e a criação),
 * também blank com {@code corruptOrigin}. Em todos os casos o arquivo e o diretório recebem fsync antes de o nó
 * atender qualquer pedido.</p>
 */
public final class WriterEpochState {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochState.class.getName());

    /** Nome do arquivo do registrador dentro do diretório do volume. */
    public static final String FILE_NAME = "writer-epoch.state";
    /** Prefixo do arquivo ilegível renomeado na abertura. */
    static final String CORRUPT_PREFIX = FILE_NAME + ".corrupt-";
    /** Versão do formato gravada. */
    static final int FORMAT_VERSION = 2;
    /** Versão do formato da 8.16 pré-release (só o teto). */
    static final int LEGACY_VERSION = 1;
    /** Tamanho do arquivo v1: versão, teto e CRC32. */
    static final int LEGACY_BYTES = Integer.BYTES + Long.BYTES + Integer.BYTES;
    static final int FLAG_COMMITTED = 1;
    static final int FLAG_CORRUPT_ORIGIN = 1 << 2;
    /** Limite defensivo de membros por mapa na leitura do arquivo. */
    static final int MAX_MEMBERS = 4_096;

    /** Grava o registrador de forma durável; a implementação de produção é {@link #fileWriter(Path)}. */
    @FunctionalInterface
    interface Writer {
        void write(WriterEpochRegister register) throws IOException;
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final String self;
    private final Writer writer;
    private final LongSupplier incarnations;
    private final Set<WriterEpochMutation> mutations;
    private volatile WriterEpochRegister register;
    private volatile boolean failed;

    WriterEpochState(String self, WriterEpochRegister initial, Writer writer, LongSupplier incarnations,
            Set<WriterEpochMutation> mutations, boolean failed) {
        this.self = Objects.requireNonNull(self, "self");
        this.register = Objects.requireNonNull(initial, "initial");
        this.writer = Objects.requireNonNull(writer, "writer");
        this.incarnations = Objects.requireNonNull(incarnations, "incarnations");
        this.mutations = mutations == null || mutations.isEmpty() ? Set.of() : Set.copyOf(mutations);
        this.failed = failed;
    }

    /** Registrador em memória, sem gravação (testes, model check e simulação). */
    static WriterEpochState inMemory(String self, WriterEpochRegister initial, LongSupplier incarnations,
            Set<WriterEpochMutation> mutations) {
        return new WriterEpochState(self, initial, register -> { }, incarnations, mutations, false);
    }

    /** Operações duráveis de disco do registrador; a de produção é {@link #FILE_DISK}. Trocável nos testes. */
    interface Disk {
        /** Grava {@code bytes} em {@code file} por arquivo temporário, {@code force} e {@code ATOMIC_MOVE}. */
        void writeFile(Path file, byte[] bytes) throws IOException;

        /** {@code force} de um arquivo existente. */
        void forceFile(Path file) throws IOException;

        /** {@code force} do diretório (torna duráveis a criação e o rename). */
        void forceDirectory(Path directory) throws IOException;
    }

    /** Disco de produção. */
    static final Disk FILE_DISK = new Disk() {
        @Override
        public void writeFile(Path file, byte[] bytes) throws IOException {
            Path tmp = tmpFile(file);
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }

        @Override
        public void forceFile(Path file) throws IOException {
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
                channel.force(true);
            }
        }
    };

    /**
     * Abre o registrador de {@code directory} para o nó {@code self} (ver o Javadoc da classe). Uma falha de I/O na
     * leitura do arquivo ou na gravação (ou no fsync) inicial não impede a subida do nó: o registrador fica em
     * {@link Outcome#FAILED} até reiniciar. Já a falha ao criar o diretório, ao renomear o arquivo ilegível para
     * {@code writer-epoch.state.corrupt-<ms>} ou ao listar o diretório em busca de {@code .corrupt-*} propaga como
     * {@link IOException} e impede a subida do storage node.
     *
     * @throws IOException ao criar ou listar o diretório, ou ao renomear o arquivo ilegível
     */
    public static WriterEpochState open(Path directory, String self) throws IOException {
        SecureRandom random = new SecureRandom();
        return open(directory, self, FILE_DISK, () -> {
            long value;
            do {
                value = random.nextLong();
            } while (value == 0L);
            return value;
        });
    }

    /** Como {@link #open(Path, String)}, com o disco e a fonte de encarnações dados (testes). */
    static WriterEpochState open(Path directory, String self, Disk disk, LongSupplier incarnations)
            throws IOException {
        Objects.requireNonNull(directory, "directory");
        Files.createDirectories(directory);
        Path file = directory.resolve(FILE_NAME);
        Files.deleteIfExists(tmpFile(file));
        Writer writer = fileWriter(file, disk);
        WriterEpochRegister register;
        boolean rewrite = true;
        byte[] bytes = null;
        try {
            bytes = Files.readAllBytes(file);
        } catch (NoSuchFileException e) {
            // segue: sem arquivo
        } catch (IOException e) {
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED arquivo=" + file + " causa=leitura"
                    + " — o nó fica fora do registrador de época até reiniciar", e);
            return new WriterEpochState(self, WriterEpochRegister.blank(incarnations.getAsLong(), 0L, false), writer,
                    incarnations, Set.of(), true);
        }
        if (bytes == null) {
            boolean leftover = hasCorruptLeftover(directory);
            register = WriterEpochRegister.blank(incarnations.getAsLong(), 0L, leftover);
            if (leftover) {
                LOGGER.warning("NGRRD_WRITER_EPOCH_STATE_CORRUPT arquivo=" + file + " motivo=sobraCorrompida — sem"
                        + " arquivo de estado mas com " + CORRUPT_PREFIX + "* no diretório: registrador blank com"
                        + " corruptOrigin; saída: writer-epoch-reset --expect " + self);
            }
        } else {
            Decoded decoded = decode(bytes);
            switch (decoded.kind()) {
                case V2 -> {
                    register = decoded.register();
                    rewrite = false;
                }
                case V1 -> {
                    register = WriterEpochRegister.blank(incarnations.getAsLong(), decoded.legacyCeiling(), false);
                    LOGGER.info("NGRRD_WRITER_EPOCH_STATE_MIGRATED arquivo=" + file + " de=1 para=2 teto="
                            + decoded.legacyCeiling());
                }
                default -> {
                    Path corrupt = directory.resolve(CORRUPT_PREFIX + System.currentTimeMillis());
                    Files.move(file, corrupt, StandardCopyOption.ATOMIC_MOVE);
                    register = WriterEpochRegister.blank(incarnations.getAsLong(), 0L, true);
                    LOGGER.severe("NGRRD_WRITER_EPOCH_STATE_CORRUPT arquivo=" + file + " motivo=" + decoded.reason()
                            + " bytes=" + bytes.length + " renomeado=" + corrupt.getFileName() + " — registrador"
                            + " blank com corruptOrigin; saída: writer-epoch-reset --expect " + self);
                }
            }
        }
        boolean failed = false;
        try {
            if (rewrite) {
                writer.write(register);
            } else {
                disk.forceFile(file);
                disk.forceDirectory(directory);
            }
        } catch (IOException e) {
            failed = true;
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED arquivo=" + file + " causa=abertura"
                    + " — o nó fica fora do registrador de época até reiniciar", e);
        }
        return new WriterEpochState(self, register, writer, incarnations, Set.of(), failed);
    }

    private static boolean hasCorruptLeftover(Path directory) throws IOException {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(directory, CORRUPT_PREFIX + "*")) {
            return stream.iterator().hasNext();
        }
    }

    private static Path tmpFile(Path file) {
        return file.resolveSibling(file.getFileName() + ".tmp");
    }

    /** Gravação durável: arquivo temporário, {@code force}, {@code ATOMIC_MOVE} e {@code force} do diretório. */
    static Writer fileWriter(Path file, Disk disk) {
        return register -> {
            disk.writeFile(file, encode(register));
            disk.forceDirectory(file.getParent());
        };
    }

    // ------------------------------------------------------------------------------------------------ formato

    /** Codifica {@code register} no formato v2. */
    static byte[] encode(WriterEpochRegister register) {
        return encode(register, new byte[0]);
    }

    /** Como {@link #encode(WriterEpochRegister)}, com {@code extra} no fim do payload (campos futuros; testes). */
    static byte[] encode(WriterEpochRegister register, byte[] extra) {
        ByteBuffer payload = ByteBuffer.allocate(payloadSize(register) + extra.length);
        payload.putLong(register.incarnation())
                .putLong(register.lineage().ballot()).putLong(register.lineage().nonce())
                .putLong(register.fenceLineage().ballot()).putLong(register.fenceLineage().nonce())
                .putLong(register.ceiling()).putLong(register.mv()).putLong(register.ballot());
        int flags = (register.committed() ? FLAG_COMMITTED : 0) | (register.corruptOrigin() ? FLAG_CORRUPT_ORIGIN : 0);
        payload.put((byte) flags);
        putMembers(payload, register.voters());
        putMembers(payload, register.priorVoters());
        payload.put(extra);
        byte[] body = payload.array();
        ByteBuffer out = ByteBuffer.allocate(Integer.BYTES * 3 + body.length);
        out.putInt(FORMAT_VERSION).putInt(body.length).put(body);
        CRC32 crc = new CRC32();
        crc.update(out.array(), 0, Integer.BYTES * 2 + body.length);
        out.putInt((int) crc.getValue());
        return out.array();
    }

    private static int payloadSize(WriterEpochRegister register) {
        return Long.BYTES * 8 + 1 + membersSize(register.voters()) + membersSize(register.priorVoters());
    }

    private static int membersSize(Map<String, Long> members) {
        int size = Integer.BYTES;
        for (String node : members.keySet()) {
            size += Short.BYTES + node.getBytes(StandardCharsets.UTF_8).length + Long.BYTES;
        }
        return size;
    }

    private static void putMembers(ByteBuffer buffer, Map<String, Long> members) {
        buffer.putInt(members.size());
        for (Map.Entry<String, Long> entry : members.entrySet()) {
            byte[] id = entry.getKey().getBytes(StandardCharsets.UTF_8);
            buffer.putShort((short) id.length).put(id).putLong(entry.getValue());
        }
    }

    /** Resultado da decodificação do arquivo. */
    record Decoded(Kind kind, WriterEpochRegister register, long legacyCeiling, String reason) {
        enum Kind { V2, V1, CORRUPT }

        static Decoded corrupt(String reason) {
            return new Decoded(Kind.CORRUPT, null, 0L, reason);
        }
    }

    /** Decodifica o arquivo: v2, v1 legível, ou ilegível com o motivo ({@code crc} ou {@code formatoDesconhecido}). */
    static Decoded decode(byte[] bytes) {
        if (bytes.length < Integer.BYTES) {
            return Decoded.corrupt("crc");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        int version = buffer.getInt();
        if (version == LEGACY_VERSION) {
            if (bytes.length != LEGACY_BYTES) {
                return Decoded.corrupt("crc");
            }
            long ceiling = buffer.getLong();
            int storedCrc = buffer.getInt();
            CRC32 crc = new CRC32();
            crc.update(bytes, 0, Integer.BYTES + Long.BYTES);
            if (storedCrc != (int) crc.getValue() || ceiling < 0) {
                return Decoded.corrupt("crc");
            }
            return new Decoded(Decoded.Kind.V1, null, ceiling, null);
        }
        if (version != FORMAT_VERSION) {
            return Decoded.corrupt("formatoDesconhecido");
        }
        if (bytes.length < Integer.BYTES * 3) {
            return Decoded.corrupt("crc");
        }
        int payloadLength = buffer.getInt();
        if (payloadLength < 0 || (long) Integer.BYTES * 3 + payloadLength != bytes.length) {
            return Decoded.corrupt("crc");
        }
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, Integer.BYTES * 2 + payloadLength);
        int storedCrc = ByteBuffer.wrap(bytes, Integer.BYTES * 2 + payloadLength, Integer.BYTES).getInt();
        if (storedCrc != (int) crc.getValue()) {
            return Decoded.corrupt("crc");
        }
        ByteBuffer payload = ByteBuffer.wrap(bytes, Integer.BYTES * 2, payloadLength).slice();
        try {
            long incarnation = payload.getLong();
            WriterEpochLineage lineage = new WriterEpochLineage(payload.getLong(), payload.getLong());
            WriterEpochLineage fence = new WriterEpochLineage(payload.getLong(), payload.getLong());
            long ceiling = payload.getLong();
            long mv = payload.getLong();
            long ballot = payload.getLong();
            int flags = payload.get();
            Map<String, Long> voters = getMembers(payload);
            Map<String, Long> prior = getMembers(payload);
            if (ceiling < 0 || mv < 0 || ballot < 0 || voters == null || prior == null) {
                return Decoded.corrupt("crc");
            }
            // Bytes restantes do payload: campos futuros, ignorados (regra de formato, ausência segura).
            WriterEpochRegister register = new WriterEpochRegister(incarnation, lineage, fence, ceiling, mv, ballot,
                    (flags & FLAG_COMMITTED) != 0, (flags & FLAG_CORRUPT_ORIGIN) != 0, voters, prior);
            return new Decoded(Decoded.Kind.V2, register, 0L, null);
        } catch (BufferUnderflowException | IllegalArgumentException e) {
            return Decoded.corrupt("crc");
        }
    }

    private static Map<String, Long> getMembers(ByteBuffer buffer) {
        int n = buffer.getInt();
        if (n < 0 || n > MAX_MEMBERS) {
            return null;
        }
        Map<String, Long> members = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            int length = buffer.getShort() & 0xFFFF;
            if (length == 0 || length > buffer.remaining()) {
                return null;
            }
            byte[] id = new byte[length];
            buffer.get(id);
            members.put(new String(id, StandardCharsets.UTF_8), buffer.getLong());
        }
        return members;
    }

    // ------------------------------------------------------------------------------------------------ estado

    /** Registrador atual (instantâneo imutável). */
    public WriterEpochRegister register() {
        return register;
    }

    /** Se uma gravação falhou: o nó responde {@link Outcome#FAILED} até reiniciar. */
    public boolean failed() {
        return failed;
    }

    /** Teto atual. */
    public long ceiling() {
        return register.ceiling();
    }

    /** Nó dono deste registrador. */
    public String self() {
        return self;
    }

    private boolean mutated(WriterEpochMutation mutation) {
        return mutations.contains(mutation);
    }

    /** {@code L(x)}: o nó está na linhagem {@code lineage} ou não tem configuração. */
    private static boolean inLineage(WriterEpochRegister g, WriterEpochLineage lineage) {
        return g.mv() == 0 || g.lineage().equals(lineage);
    }

    /** {@code acceptor(s)}, com {@code L} já conferido. */
    private static boolean acceptor(WriterEpochRegister g, long slot, WriterEpochLineage lineage) {
        if (slot == 1) {
            return g.mv() == 0 || (g.mv() == 1 && !g.committed() && g.lineage().equals(lineage));
        }
        return (g.mv() == slot - 1 && g.committed()) || (g.mv() == slot && !g.committed());
    }

    /** {@code fenced(x)}: nó em {@code mv = 0} cercado por outra linhagem (cerca exclusiva pelo par). */
    private boolean fenced(WriterEpochRegister g, WriterEpochLineage lineage) {
        if (g.mv() != 0 || g.fenceLineage().none()) {
            return false;
        }
        if (mutated(WriterEpochMutation.FENCE_BY_BALLOT)) {
            return lineage.ballot() < g.fenceLineage().ballot();
        }
        return !lineage.equals(g.fenceLineage());
    }

    private static WriterEpochReply reply(Outcome outcome, WriterEpochRegister g) {
        return new WriterEpochReply(outcome, g.ceiling(), g);
    }

    /** Sob o lock: grava {@code next} com fsync e só então o publica; falha → {@link Outcome#FAILED} pegajoso. */
    private WriterEpochReply persist(WriterEpochRegister next, Outcome success, String what) {
        try {
            writer.write(next);
        } catch (IOException e) {
            failed = true;
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_EPOCH_STATE_WRITE_FAILED node=" + self + " pedido=" + what
                    + " — o nó fica fora do registrador de época até reiniciar", e);
            return WriterEpochReply.failed();
        }
        register = next;
        return reply(success, next);
    }

    /** R1: {@code READ{L, m}}. */
    public WriterEpochReply read(WriterEpochReadRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            if (!request.lineage().none() && !inLineage(g, request.lineage())) {
                return reply(Outcome.FOREIGN, g);
            }
            if (g.mv() > request.mv()) {
                return reply(Outcome.NEWER, g);
            }
            return reply(Outcome.OK, g);
        } finally {
            lock.unlock();
        }
    }

    /** R2: {@code PROMISE{L, s, a, e}} aceita só em {@code usable(s)} com {@code a > ceiling}; grava {@code ceiling = e}. */
    public WriterEpochReply promise(WriterEpochPromiseRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            long slot = request.mv();
            if (mutated(WriterEpochMutation.PROMISE_NO_MV)) {
                if (!g.committed()) {
                    return reply(Outcome.STALE, g);
                }
            } else {
                if (!inLineage(g, request.lineage())) {
                    return reply(Outcome.FOREIGN, g);
                }
                if (g.mv() > slot) {
                    return reply(Outcome.NEWER, g);
                }
                if (!(g.mv() == slot && g.committed())) {
                    return reply(Outcome.STALE, g);
                }
            }
            if (request.rangeStart() <= g.ceiling()) {
                return reply(Outcome.REJECTED, g);
            }
            return persist(g.withCeiling(request.rangeEnd()), Outcome.ACCEPTED, "promise");
        } finally {
            lock.unlock();
        }
    }

    /**
     * R3: {@code PREPARE{L, s, b, i}} aceito em {@code acceptor(s)} com {@code b > ceiling} e, no slot 1, com
     * {@code i == incarnation}. Grava {@code ceiling = b} e, no slot 1 com {@code mv = 0}, também
     * {@code fenceLineage = L} no mesmo fsync (a cerca exclusiva: um {@code init} de ballot maior a troca).
     */
    public WriterEpochReply prepare(WriterEpochPrepareRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            long slot = request.slot();
            WriterEpochLineage lineage = request.lineage();
            if (slot == 1 && !mutated(WriterEpochMutation.PREPARE_NO_INCARNATION)
                    && request.targetIncarnation() != g.incarnation()) {
                // PREPARE{1} reentregue de um init antigo (encarnação anterior do nó).
                return reply(Outcome.STALE, g);
            }
            if (!inLineage(g, lineage)) {
                return reply(Outcome.FOREIGN, g);
            }
            if (g.mv() > slot || (g.mv() == slot && g.committed())) {
                return reply(Outcome.NEWER, g);
            }
            if (!acceptor(g, slot, lineage)) {
                return reply(Outcome.STALE, g);
            }
            if (request.ballot() <= g.ceiling()) {
                return reply(Outcome.REJECTED, g);
            }
            WriterEpochRegister next = g.withCeiling(request.ballot());
            if (slot == 1 && g.mv() == 0) {
                next = next.withFence(lineage);
            }
            return persist(next, Outcome.PROMISED, "prepare");
        } finally {
            lock.unlock();
        }
    }

    /**
     * R4 ({@code s >= 2}) e R5 ({@code s = 1}): {@code ACCEPT{s, b, cfg}}. No slot {@code s >= 2} exige
     * {@code acceptor(s)}, {@code b >= ceiling} e {@code cfg.priorVoters} igual ao {@code C_{s−1}} local. No slot 1
     * exige {@code acceptor(1)}, cerca compatível, {@code b == ceiling} (a última promessa do nó foi o
     * {@code PREPARE} deste {@code init}) e a encarnação do próprio nó listada em {@code cfg.priorVoters}.
     */
    public WriterEpochReply accept(WriterEpochAcceptRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            long slot = request.slot();
            long ballot = request.ballot();
            WriterEpochConfig cfg = request.config();
            long ceiling = mutated(WriterEpochMutation.ACCEPT_IGNORES_CEILING) ? Math.min(g.ceiling(), ballot)
                    : g.ceiling();
            if (!inLineage(g, cfg.lineage())) {
                return reply(Outcome.FOREIGN, g);
            }
            if (g.mv() > slot || (g.mv() == slot && g.committed())) {
                return reply(Outcome.NEWER, g);
            }
            if (slot == 1) {
                if (fenced(g, cfg.lineage())) {
                    return reply(Outcome.FENCED, g);
                }
                if (!acceptor(g, 1, cfg.lineage()) || ballot != ceiling
                        || !Objects.equals(cfg.priorVoters().get(self), g.incarnation())) {
                    return reply(Outcome.STALE, g);
                }
            } else {
                if (!acceptor(g, slot, cfg.lineage())) {
                    return reply(Outcome.STALE, g);
                }
                Map<String, Long> localPrior = g.mv() == slot ? g.priorVoters() : g.voters();
                if (!cfg.priorVoters().equals(localPrior)) {
                    return reply(Outcome.STALE, g);
                }
                if (ballot < ceiling) {
                    return reply(Outcome.REJECTED, g);
                }
            }
            WriterEpochRegister next = g.withConfig(cfg, false, Math.max(g.ceiling(), ballot));
            return persist(next, Outcome.ACCEPTED, "accept");
        } finally {
            lock.unlock();
        }
    }

    /**
     * R6: {@code SYNC{cfg, f}} instala {@code cfg} (comprometida) num nó da linhagem, não cercado por outra, listado
     * com a própria encarnação e em slot anterior (ou no mesmo, não comprometido); sobe o teto para
     * {@code max(ceiling, f, cfg.ballot)}. No mesmo slot já comprometido só sobe o teto para {@code max(ceiling, f)}.
     */
    public WriterEpochReply sync(WriterEpochSyncRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            WriterEpochConfig cfg = request.config();
            if (!inLineage(g, cfg.lineage())) {
                return reply(Outcome.FOREIGN, g);
            }
            if (fenced(g, cfg.lineage())) {
                return reply(Outcome.FENCED, g);
            }
            boolean member = mutated(WriterEpochMutation.SYNC_NO_INCARNATION) ? cfg.voters().containsKey(self)
                    : Objects.equals(cfg.voters().get(self), g.incarnation());
            if (!member) {
                return reply(Outcome.NOT_MEMBER, g);
            }
            if (g.mv() > cfg.mv()) {
                return reply(Outcome.NEWER, g);
            }
            boolean noFloor = mutated(WriterEpochMutation.SYNC_NO_FLOOR);
            long floor = noFloor ? 0L : request.floor();
            if (g.mv() == cfg.mv() && g.committed()) {
                if (floor <= g.ceiling()) {
                    return reply(Outcome.OK, g);
                }
                return persist(g.withCeiling(floor), Outcome.OK, "sync");
            }
            long ceiling = Math.max(g.ceiling(), Math.max(floor, noFloor ? 0L : cfg.ballot()));
            return persist(g.withConfig(cfg, true, ceiling), Outcome.OK, "sync");
        } finally {
            lock.unlock();
        }
    }

    /**
     * R7: {@code RESET} apaga o registrador (encarnação nova, sem linhagem, cerca, configuração nem
     * {@code corruptOrigin}; teto preservado) só se o nó está exatamente no estado lido pelo comando
     * ({@code incarnation, lineage, mv, committed, ceiling}). Senão {@link Outcome#STALE}, sem efeito.
     */
    public WriterEpochReply reset(WriterEpochResetRequest request) {
        lock.lock();
        try {
            if (failed) {
                return WriterEpochReply.failed();
            }
            WriterEpochRegister g = register;
            boolean expected = g.incarnation() == request.incarnation() && g.lineage().equals(request.lineage())
                    && g.mv() == request.mv() && g.committed() == request.committed()
                    && g.ceiling() == request.ceiling();
            if (!expected && !mutated(WriterEpochMutation.RESET_NO_EXPECTED)) {
                return reply(Outcome.STALE, g);
            }
            long incarnation;
            do {
                incarnation = incarnations.getAsLong();
            } while (incarnation == g.incarnation() || incarnation == 0L);
            WriterEpochReply result = persist(WriterEpochRegister.blank(incarnation, g.ceiling(), false), Outcome.OK,
                    "reset");
            if (result.outcome() == Outcome.OK) {
                LOGGER.info("NGRRD_WRITER_EPOCH_RESET node=" + self + " id=" + request.resetId() + " teto="
                        + g.ceiling() + " linhagemAnterior=" + g.lineage() + " mvAnterior=" + g.mv());
            }
            return result;
        } finally {
            lock.unlock();
        }
    }

    /** Mutantes ligados (só testes). */
    Set<WriterEpochMutation> mutations() {
        return mutations.isEmpty() ? Set.of() : EnumSet.copyOf(mutations);
    }
}
