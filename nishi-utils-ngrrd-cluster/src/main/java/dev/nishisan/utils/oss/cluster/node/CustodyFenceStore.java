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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32;

/**
 * Cercamento durável da custódia (8.16.0, desenho da marca "cedida", §2.5): {@code custody-fences.wal}, ao lado de
 * {@code series-lifecycle.wal}.
 *
 * <p>O primeiro registro é o cabeçalho {@code {format, epoch, stamped}}: a época de custódia do nó e o bit que diz se o
 * journal já recebeu algum registro carimbado ({@code w}). Os demais são cercamentos {@code {key, generationId, tag,
 * atMs}}: o destino B prometeu que nunca instalará a migração {@code tag} na chave. Cada registro tem tamanho e CRC32,
 * no padrão do journal; registro com CRC inválido faz a abertura falhar, e só a cauda incompleta é truncada.</p>
 *
 * <p>Escrita: append com {@code force} antes de qualquer efeito visível do cercamento. Uma falha de I/O deixa o store
 * {@link #failed()}: os cercamentos em memória continuam valendo, e nenhum novo é aceito até o restart. O cabeçalho e a
 * coleta reescrevem o arquivo inteiro (tmp, {@code force}, {@code ATOMIC_MOVE}, {@code force} do diretório).</p>
 *
 * <p>Concorrência: escritas sob um {@link ReentrantLock} próprio, que nunca toma o lock do journal; as leituras do
 * índice são sem lock.</p>
 */
public final class CustodyFenceStore implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(CustodyFenceStore.class.getName());

    /** Nome do arquivo no diretório do volume. */
    public static final String FILE_NAME = "custody-fences.wal";
    /** Formato do cabeçalho desta versão. */
    public static final int FORMAT = 1;
    /** Teto de cercamentos vivos por chave e geração (§2.5). */
    public static final int MAX_LIVE_PER_KEY_GENERATION = 16;
    /** Com tantos cercamentos vivos na chave, o destino recusa um {@code MIGRATE_PREPARE} novo (E3). */
    public static final int PREPARE_REFUSAL_THRESHOLD = 15;

    private static final int MAX_RECORD = 64 * 1024;

    /** Cabeçalho do arquivo. */
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    public record Header(int format, long epoch, boolean stamped) {
    }

    /** Um cercamento: a migração {@code tag} nunca será instalada na chave. */
    public record Fence(String key, String generationId, long tag, long atMs) {
        public Fence {
            Objects.requireNonNull(key, "key");
        }
    }

    /** Registro de cercamento em disco (nomes curtos: um por migração abortada depois do corte). */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record FenceRecord(String k, String g, long t, long a) {
    }

    /** Resultado de {@link #fence}. */
    public enum FenceResult {
        /** Cercamento novo, durável. */
        FENCED,
        /** O tag já estava cercado na chave: nada foi gravado. */
        ALREADY_FENCED,
        /** Store em falha (I/O): nenhum cercamento novo até o restart. */
        FAILED,
        /** Teto de {@link #MAX_LIVE_PER_KEY_GENERATION} cercamentos vivos na chave e geração. */
        FULL
    }

    private final ObjectMapper mapper = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    private final Path path;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, List<Fence>> index = new ConcurrentHashMap<>();
    private FileChannel channel;
    private volatile Header header;
    private volatile boolean failed;
    /** Depois do close() nada é gravado: outra instância pode já ter aberto o arquivo. Só sob o lock. */
    private boolean closed;
    private volatile long appends;
    private volatile long rewrites;

    private CustodyFenceStore(Path path) {
        this.path = path;
    }

    /**
     * Lê o arquivo do diretório, se existir. Um arquivo ausente (ou vazio) deixa {@link #header()} nulo: quem abre
     * decide a época e chama {@link #reset}.
     *
     * @throws IOException registro corrompido (CRC inválido ou tamanho absurdo) ou cabeçalho ausente num arquivo não vazio
     */
    public static CustodyFenceStore open(Path directory) throws IOException {
        Files.createDirectories(directory);
        CustodyFenceStore store = new CustodyFenceStore(directory.resolve(FILE_NAME));
        store.load();
        return store;
    }

    private void load() throws IOException {
        if (!Files.exists(path) || Files.size(path) == 0) {
            return;
        }
        try (FileChannel input = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long valid = 0;
            boolean first = true;
            while (valid < input.size()) {
                ByteBuffer head = ByteBuffer.allocate(8);
                if (!readFully(input, head)) break;
                head.flip();
                int size = head.getInt();
                int expected = head.getInt();
                if (size <= 0 || size > MAX_RECORD) throw new IOException("invalid custody fence record length at " + valid);
                ByteBuffer payload = ByteBuffer.allocate(size);
                if (!readFully(input, payload)) break; // cauda rasgada
                CRC32 crc = new CRC32();
                crc.update(payload.array());
                if ((int) crc.getValue() != expected) throw new IOException("corrupt custody fence store at " + valid);
                if (first) {
                    Header read = mapper.readValue(payload.array(), Header.class);
                    if (read.epoch() == 0L) throw new IOException("custody fence store without epoch");
                    header = read;
                    first = false;
                } else {
                    FenceRecord record = mapper.readValue(payload.array(), FenceRecord.class);
                    if (record.k() == null) throw new IOException("custody fence record without key at " + valid);
                    add(new Fence(record.k(), record.g(), record.t(), record.a()));
                }
                valid = input.position();
            }
            if (first) throw new IOException("custody fence store without header");
            input.truncate(valid);
            input.force(true);
        }
        channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        channel.position(channel.size());
    }

    private static boolean readFully(FileChannel input, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) if (input.read(buffer) < 0) return false;
        return true;
    }

    /** Cabeçalho corrente, ou {@code null} se o arquivo não existia na abertura e ainda não foi criado. */
    public Header header() { return header; }

    /** Época de custódia corrente; {@code 0} sem cabeçalho. */
    public long epoch() {
        Header current = header;
        return current == null ? 0L : current.epoch();
    }

    /** Indica se o store está em falha (I/O): nenhum cercamento novo é aceito até o restart. */
    public boolean failed() { return failed; }

    /** Indica se o tag já está cercado na chave, em qualquer geração. Leitura sem lock. */
    public boolean isFenced(String key, long tag) {
        List<Fence> fences = index.get(key);
        if (fences == null) return false;
        for (Fence fence : fences) if (fence.tag() == tag) return true;
        return false;
    }

    /** Cercamentos vivos na chave, em todas as gerações. Leitura sem lock. */
    public int liveFences(String key) {
        List<Fence> fences = index.get(key);
        return fences == null ? 0 : fences.size();
    }

    /** Total de cercamentos vivos no nó. */
    public int size() {
        int total = 0;
        for (List<Fence> fences : index.values()) total += fences.size();
        return total;
    }

    /** Cópia dos cercamentos vivos (diagnóstico e testes). */
    public List<Fence> fences() {
        List<Fence> all = new ArrayList<>();
        index.values().forEach(all::addAll);
        return List.copyOf(all);
    }

    long appendCount() { return appends; }

    long rewriteCount() { return rewrites; }

    /**
     * Cerca {@code tag} na chave: append com {@code force} antes de devolver. Cercar de novo um tag já cercado devolve
     * {@link FenceResult#ALREADY_FENCED} sem gravar, mesmo com o store cheio ou em falha (E3).
     */
    public FenceResult fence(String key, String generationId, long tag, long atMs) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            if (isFenced(key, tag)) return FenceResult.ALREADY_FENCED;
            if (failed || closed || header == null || channel == null) return FenceResult.FAILED;
            long sameGeneration = index.getOrDefault(key, List.of()).stream()
                    .filter(fence -> Objects.equals(fence.generationId(), generationId)).count();
            if (sameGeneration >= MAX_LIVE_PER_KEY_GENERATION) return FenceResult.FULL;
            Fence fence = new Fence(key, generationId, tag, atMs);
            try {
                append(channel, fence);
                channel.force(true);
                appends++;
            } catch (IOException e) {
                failed = true;
                LOG.log(Level.SEVERE, "NGRRD_CUSTODY_FENCE_STORE_FAILED arquivo=" + path
                        + " ação='nenhum cercamento novo até o restart'", e);
                return FenceResult.FAILED;
            }
            add(fence);
            return FenceResult.FENCED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Grava um cabeçalho novo com {@code epoch} e {@code stamped=false}, mantendo ou descartando os cercamentos. Usado
     * na criação e em toda troca de época (§2.3).
     */
    public void reset(long epoch, boolean keepFences) throws IOException {
        if (epoch == 0L) throw new IllegalArgumentException("epoch must not be zero");
        lock.lock();
        try {
            if (!keepFences) index.clear();
            rewrite(new Header(FORMAT, epoch, false));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Garante o bit {@code stamped} no cabeçalho antes do primeiro append carimbado do processo (§2.3, E2). No-op se já
     * gravado.
     */
    public void ensureStamped() throws IOException {
        Header current = header;
        if (current != null && current.stamped()) return;
        lock.lock();
        try {
            current = header;
            if (current == null) throw new IOException("custody fence store without header");
            if (!current.stamped()) rewrite(new Header(current.format(), current.epoch(), true));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Coleta de lixo (§2.5): remove o cercamento com idade {@code >= retention}, ou cuja chave já está numa geração
     * diferente da do cercamento no journal com idade {@code >= tLife}. Reescreve o arquivo só se algo saiu.
     *
     * @param currentGeneration geração corrente da entrada da chave no journal, ou {@code null} sem entrada
     * @return cercamentos removidos
     */
    public int collect(long now, Duration retention, Duration tLife, Function<String, String> currentGeneration) {
        lock.lock();
        try {
            if (failed || closed || header == null) return 0;
            int removed = 0;
            for (var entry : index.entrySet()) {
                String generation = currentGeneration.apply(entry.getKey());
                List<Fence> kept = new ArrayList<>();
                for (Fence fence : entry.getValue()) {
                    long age = now - fence.atMs();
                    boolean expired = age >= retention.toMillis();
                    boolean superseded = generation != null && !generation.equals(fence.generationId())
                            && age >= tLife.toMillis();
                    if (expired || superseded) removed++;
                    else kept.add(fence);
                }
                if (kept.size() != entry.getValue().size()) {
                    if (kept.isEmpty()) index.remove(entry.getKey());
                    else index.put(entry.getKey(), List.copyOf(kept));
                }
            }
            if (removed > 0) {
                try {
                    rewrite(header);
                } catch (IOException e) {
                    failed = true;
                    LOG.log(Level.SEVERE, "NGRRD_CUSTODY_FENCE_STORE_FAILED arquivo=" + path
                            + " ação='nenhum cercamento novo até o restart'", e);
                }
            }
            return removed;
        } finally {
            lock.unlock();
        }
    }

    /** Sob o lock. Reescreve cabeçalho e cercamentos vivos; publica o cabeçalho só depois do {@code force} do diretório. */
    private void rewrite(Header next) throws IOException {
        if (closed) throw new ClosedChannelException();
        Path tmp = path.resolveSibling(FILE_NAME + ".tmp");
        try (FileChannel output = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            writeRecord(output, mapper.writeValueAsBytes(next));
            for (List<Fence> fences : index.values()) for (Fence fence : fences) append(output, fence);
            output.force(true);
        }
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel directory = FileChannel.open(path.getParent(), StandardOpenOption.READ)) {
            directory.force(true);
        }
        if (channel != null) channel.close();
        channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        channel.position(channel.size());
        header = next;
        rewrites++;
    }

    private void append(FileChannel destination, Fence fence) throws IOException {
        writeRecord(destination, mapper.writeValueAsBytes(
                new FenceRecord(fence.key(), fence.generationId(), fence.tag(), fence.atMs())));
    }

    private static void writeRecord(FileChannel destination, byte[] payload) throws IOException {
        if (payload.length > MAX_RECORD) throw new IOException("custody fence record too large");
        CRC32 crc = new CRC32();
        crc.update(payload);
        ByteBuffer buffer = ByteBuffer.allocate(8 + payload.length).putInt(payload.length)
                .putInt((int) crc.getValue()).put(payload);
        buffer.flip();
        while (buffer.hasRemaining()) destination.write(buffer);
    }

    private void add(Fence fence) {
        index.compute(fence.key(), (key, current) -> {
            List<Fence> next = current == null ? new ArrayList<>(1) : new ArrayList<>(current);
            next.add(fence);
            return List.copyOf(next);
        });
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            closed = true;
            if (channel != null) channel.close();
        } finally {
            lock.unlock();
        }
    }
}
