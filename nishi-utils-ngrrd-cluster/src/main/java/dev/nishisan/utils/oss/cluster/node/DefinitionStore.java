package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.oss.format.DefinitionHash;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Repositório local de definições (YAML) por hash, junto do volume que as séries usam.
 *
 * <p>Layout: {@code <dir>/<hash>.yaml} com o YAML e {@code <dir>/<hash>.meta} (sidecar JSON) com
 * {@code {name, geometryId, firstSeenEpochMs}}. Cada arquivo é gravado de forma atômica: arquivo temporário,
 * {@code force}, {@code ATOMIC_MOVE} e {@code force} do diretório. O YAML fica durável antes do sidecar, e o
 * sidecar sai antes do YAML na coleta.</p>
 *
 * <p><strong>Índice em memória</strong> ({@code hash → metadados} e {@code (name, geometryId) → hashes}):
 * montado na subida a partir dos sidecars e atualizado por {@link #ensure} e pela coleta. É lido sem lock.</p>
 *
 * <p><strong>Locks.</strong> Quem grava um vínculo que aponta para um hash faz {@link #ensure} e o registro
 * do vínculo dentro de {@link #referenceGuard()} (lock de leitura do store). A coleta de lixo toma o lock de
 * escrita <em>por hash</em>: reconfere, remove os dois arquivos e solta, de modo que um {@code ensure}
 * espera no máximo a remoção de um hash. O lock é justo, para que essa espera não se estenda à varredura
 * inteira. {@link #load}, {@link #meta} e {@link #hashesFor} nunca tomam o lock.</p>
 */
public final class DefinitionStore implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(DefinitionStore.class.getName());
    private static final String YAML_SUFFIX = ".yaml";
    private static final String META_SUFFIX = ".meta";
    private static final String TMP_SUFFIX = ".tmp";
    private static final int STRIPES = 64;

    /**
     * Limites do repositório.
     *
     * @param maxEntries   teto de hashes guardados; acima dele, {@link #ensure} recusa hashes novos
     * @param maxYamlBytes tamanho máximo de um YAML, em bytes UTF-8
     * @param gcGrace      idade mínima de um hash sem referência antes de ser coletado
     */
    public record Settings(int maxEntries, int maxYamlBytes, Duration gcGrace) {
        public static final int DEFAULT_MAX_ENTRIES = 10_000;
        public static final int DEFAULT_MAX_YAML_BYTES = 262_144;
        public static final Duration DEFAULT_GC_GRACE = Duration.ofHours(24);

        public Settings {
            if (maxEntries <= 0) throw new IllegalArgumentException("maxEntries must be positive");
            if (maxYamlBytes <= 0) throw new IllegalArgumentException("maxYamlBytes must be positive");
            Objects.requireNonNull(gcGrace, "gcGrace");
            if (gcGrace.isNegative()) throw new IllegalArgumentException("gcGrace must not be negative");
        }

        /** Padrões da 8.16: 10 mil hashes, 256 KiB por YAML e 24 h de carência. */
        public static Settings defaults() {
            return new Settings(DEFAULT_MAX_ENTRIES, DEFAULT_MAX_YAML_BYTES, DEFAULT_GC_GRACE);
        }
    }

    /**
     * Conteúdo do sidecar. {@code name} e {@code geometryId} podem ser nulos quando o sidecar está ausente ou
     * ilegível; nesse caso {@code firstSeenEpochMs} vem da data de modificação do YAML.
     */
    public record DefinitionMeta(String name, String geometryId, long firstSeenEpochMs) { }

    private record NameGeometry(String name, String geometryId) { }

    /** Guarda do lock de leitura do store; {@link #close()} solta o lock. */
    @FunctionalInterface
    public interface ReferenceGuard extends AutoCloseable {
        @Override void close();
    }

    private final Path directory;
    private final Settings settings;
    private final Clock clock;
    private final Function<String, String> memory;
    private final ObjectMapper mapper = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    private final Map<String, DefinitionMeta> byHash = new ConcurrentHashMap<>();
    private final Map<NameGeometry, Set<String>> byNameGeometry = new ConcurrentHashMap<>();
    // Hashes cujo arquivo foi gravado ou conferido por este processo: ensure é no-op para eles.
    private final Set<String> verified = ConcurrentHashMap.newKeySet();
    private final AtomicInteger stored = new AtomicInteger();
    private final LongAdder gcRemoved = new LongAdder();
    private final ReentrantReadWriteLock storeLock = new ReentrantReadWriteLock(true);
    // Serializa a gravação de um mesmo hash; nunca é tomado pela coleta, que já exclui todos pelo lock de escrita.
    private final ReentrantLock[] stripes = new ReentrantLock[STRIPES];
    // Uma varredura por vez (agendada ou manual).
    private final ReentrantLock sweepLock = new ReentrantLock();
    // Ciclo de vida do executor agendado; separado da varredura para que o close não espere uma varredura.
    private final ReentrantLock schedulerLock = new ReentrantLock();
    private volatile boolean full;
    private ScheduledExecutorService collector;

    /**
     * Abre o repositório e monta o índice a partir dos sidecars.
     *
     * @param directory diretório {@code <volumeDir>/<volumeName>/definitions}
     * @param memory    consulta à memória do registry ({@code definitionByHash}); devolve nulo se não houver.
     *                  Pode ser nula.
     */
    public DefinitionStore(Path directory, Settings settings, Clock clock, Function<String, String> memory)
            throws IOException {
        this.directory = Objects.requireNonNull(directory, "directory");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.memory = memory;
        for (int i = 0; i < STRIPES; i++) stripes[i] = new ReentrantLock();
        Files.createDirectories(directory);
        rebuildIndex();
    }

    private void rebuildIndex() throws IOException {
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory)) {
            for (Path file : files) {
                String name = file.getFileName().toString();
                // Temporário de uma gravação interrompida: nunca foi instalado.
                if (name.endsWith(TMP_SUFFIX)) { Files.deleteIfExists(file); continue; }
                if (!name.endsWith(YAML_SUFFIX)) continue;
                String hash = name.substring(0, name.length() - YAML_SUFFIX.length());
                if (!DefinitionBinding.isValidHash(hash)) continue;
                index(hash, readMeta(hash, file));
            }
        }
        if (stored.get() >= settings.maxEntries()) full = true;
        LOG.info("NGRRD_DEFINITION_STORE_OPENED dir=" + directory + " stored=" + stored.get()
                + " maxEntries=" + settings.maxEntries());
    }

    private DefinitionMeta readMeta(String hash, Path yaml) throws IOException {
        Path meta = metaPath(hash);
        try {
            return mapper.readValue(Files.readAllBytes(meta), DefinitionMeta.class);
        } catch (NoSuchFileException e) {
            // YAML de um ensure interrompido antes do sidecar: indexado sem nome, coletável pela carência.
            LOG.warning("NGRRD_DEFINITION_CORRUPT hash=" + hash + " motivo=sidecar_ausente");
        } catch (IOException e) {
            LOG.log(Level.WARNING, "NGRRD_DEFINITION_CORRUPT hash=" + hash + " motivo=sidecar_ilegivel", e);
        }
        return new DefinitionMeta(null, null, Files.getLastModifiedTime(yaml).toMillis());
    }

    private void index(String hash, DefinitionMeta meta) {
        if (byHash.put(hash, meta) == null) stored.incrementAndGet();
        if (meta.name() != null && meta.geometryId() != null)
            byNameGeometry.computeIfAbsent(new NameGeometry(meta.name(), meta.geometryId()),
                    ignored -> ConcurrentHashMap.newKeySet()).add(hash);
    }

    private void unindex(String hash) {
        DefinitionMeta meta = byHash.remove(hash);
        verified.remove(hash);
        if (meta == null) return;
        stored.decrementAndGet();
        if (meta.name() != null && meta.geometryId() != null)
            byNameGeometry.computeIfPresent(new NameGeometry(meta.name(), meta.geometryId()),
                    (key, hashes) -> { hashes.remove(hash); return hashes.isEmpty() ? null : hashes; });
    }

    /**
     * Toma o lock de leitura do store. {@link #ensure} e o registro do vínculo que aponta para o hash rodam
     * dentro da guarda, para que a coleta não remova o YAML entre os dois passos.
     */
    public ReferenceGuard referenceGuard() {
        var readLock = storeLock.readLock();
        readLock.lock();
        return readLock::unlock;
    }

    /**
     * Garante o YAML durável no repositório. É no-op se o hash já foi gravado ou conferido por este processo.
     *
     * @return {@code true} se o YAML está no repositório; {@code false} se o hash é novo e o repositório
     *         chegou ao teto, ou se o YAML passa de {@code maxYamlBytes} (o chamador não vincula a série)
     * @throws IllegalArgumentException se {@code hash} não é o SHA-256 de {@code yaml}
     * @throws UncheckedIOException     se a gravação falhar
     */
    public boolean ensure(String hash, String yaml, String name, String geometryId) {
        Objects.requireNonNull(yaml, "yaml");
        if (!DefinitionBinding.isValidHash(hash) || !hash.equals(DefinitionHash.hex(yaml)))
            throw new IllegalArgumentException("hash does not match the definition YAML");
        if (verified.contains(hash) && byHash.containsKey(hash)) return true;
        byte[] bytes = yaml.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > settings.maxYamlBytes()) {
            LOG.warning("NGRRD_DEFINITION_TOO_LARGE hash=" + hash + " bytes=" + bytes.length
                    + " maxYamlBytes=" + settings.maxYamlBytes());
            return false;
        }
        try (var guard = referenceGuard()) {
            ReentrantLock stripe = stripes[Math.floorMod(hash.hashCode(), STRIPES)];
            stripe.lock();
            try {
                return ensureLocked(hash, bytes, name, geometryId);
            } finally {
                stripe.unlock();
            }
        }
    }

    private boolean ensureLocked(String hash, byte[] bytes, String name, String geometryId) {
        DefinitionMeta existing = byHash.get(hash);
        if (existing != null && verified.contains(hash)) return true;
        try {
            if (existing != null) {
                // Indexado na subida, ou marcado como corrompido por um load: confere e regrava se divergir.
                if (!matchesOnDisk(hash)) writeAtomic(yamlPath(hash), bytes);
                if (existing.name() == null && name != null && geometryId != null) {
                    DefinitionMeta repaired = new DefinitionMeta(name, geometryId, existing.firstSeenEpochMs());
                    writeAtomic(metaPath(hash), mapper.writeValueAsBytes(repaired));
                    unindex(hash);
                    index(hash, repaired);
                }
                verified.add(hash);
                return true;
            }
            if (!reserveSlot()) {
                if (!full) {
                    full = true;
                    LOG.warning("NGRRD_DEFINITIONS_FULL stored=" + stored.get() + " maxEntries=" + settings.maxEntries()
                            + " ação='séries novas não ganham vínculo até a coleta liberar espaço'");
                }
                return false;
            }
            boolean indexed = false;
            try {
                DefinitionMeta meta = new DefinitionMeta(name, geometryId, clock.millis());
                writeAtomic(yamlPath(hash), bytes);
                writeAtomic(metaPath(hash), mapper.writeValueAsBytes(meta));
                byHash.put(hash, meta);
                if (name != null && geometryId != null)
                    byNameGeometry.computeIfAbsent(new NameGeometry(name, geometryId),
                            ignored -> ConcurrentHashMap.newKeySet()).add(hash);
                verified.add(hash);
                indexed = true;
                return true;
            } finally {
                if (!indexed) stored.decrementAndGet();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot store definition " + hash, e);
        }
    }

    private boolean reserveSlot() {
        while (true) {
            int current = stored.get();
            if (current >= settings.maxEntries()) return false;
            if (stored.compareAndSet(current, current + 1)) return true;
        }
    }

    private boolean matchesOnDisk(String hash) {
        return readVerified(hash).isPresent();
    }

    /**
     * Lê o YAML do hash sem tomar lock: primeiro a memória do registry, depois o disco, conferindo o SHA-256.
     *
     * @return vazio se o hash não existe, foi coletado ou o arquivo está corrompido
     */
    public Optional<String> load(String hash) {
        if (!DefinitionBinding.isValidHash(hash)) return Optional.empty();
        if (memory != null) {
            String cached = memory.apply(hash);
            if (cached != null) return Optional.of(cached);
        }
        return readVerified(hash);
    }

    private Optional<String> readVerified(String hash) {
        Path file = yamlPath(hash);
        byte[] bytes;
        try {
            if (Files.size(file) > settings.maxYamlBytes()) {
                corrupt(hash, "tamanho");
                return Optional.empty();
            }
            bytes = Files.readAllBytes(file);
        } catch (NoSuchFileException e) {
            return Optional.empty();
        } catch (IOException e) {
            LOG.log(Level.WARNING, "NGRRD_DEFINITION_READ_FAILED hash=" + hash, e);
            return Optional.empty();
        }
        String yaml = new String(bytes, StandardCharsets.UTF_8);
        if (!hash.equals(DefinitionHash.hex(yaml))) {
            corrupt(hash, "sha256");
            return Optional.empty();
        }
        return Optional.of(yaml);
    }

    private void corrupt(String hash, String reason) {
        // O próximo ensure do hash confere e regrava o arquivo.
        verified.remove(hash);
        LOG.warning("NGRRD_DEFINITION_CORRUPT hash=" + hash + " motivo=" + reason);
    }

    /** Metadados do hash, pelo índice em memória (sem I/O, sem lock). */
    public Optional<DefinitionMeta> meta(String hash) {
        return hash == null ? Optional.empty() : Optional.ofNullable(byHash.get(hash));
    }

    /** Hashes guardados com o mesmo {@code name} e {@code geometryId}, pelo índice em memória. */
    public Set<String> hashesFor(String name, String geometryId) {
        if (name == null || geometryId == null) return Set.of();
        Set<String> hashes = byNameGeometry.get(new NameGeometry(name, geometryId));
        return hashes == null ? Set.of() : Set.copyOf(hashes);
    }

    /** Número de hashes guardados ({@code definitions.stored}). */
    public int stored() { return stored.get(); }

    /** {@code 1} enquanto o repositório estiver no teto e tiver recusado um hash novo ({@code definitions.full}). */
    public int full() { return full ? 1 : 0; }

    /** Hashes removidos pela coleta ({@code definitions.gcRemoved}). */
    public long gcRemoved() { return gcRemoved.sum(); }

    /**
     * Uma varredura da coleta de lixo. São candidatos os hashes mais antigos que {@code gcGrace} para os quais
     * {@code referenced} responde {@code false}. Cada remoção roda sob o lock de escrita, com reconferência de
     * {@code referenced} e da idade, e sai primeiro o sidecar, depois o YAML, e então o {@code force} do
     * diretório. {@code onRemoved} roda sob o mesmo lock, para tirar o hash da memória do registry.
     *
     * @param referenced indica se o hash ainda é referenciado (journal, memória do registry, commits pendentes).
     *                   Roda sob o lock de escrita: não pode tomar o lock do store
     * @param onRemoved  chamado para cada hash removido
     * @return número de hashes removidos nesta varredura
     */
    public int collectGarbage(Predicate<String> referenced, Consumer<String> onRemoved) {
        Objects.requireNonNull(referenced, "referenced");
        Objects.requireNonNull(onRemoved, "onRemoved");
        sweepLock.lock();
        try {
            long cutoff = clock.millis() - settings.gcGrace().toMillis();
            int removed = 0;
            for (var candidate : byHash.entrySet()) {
                String hash = candidate.getKey();
                // Pré-filtro sem lock; a decisão é refeita sob o lock de escrita.
                if (candidate.getValue().firstSeenEpochMs() > cutoff || referenced.test(hash)) continue;
                if (removeIfUnreferenced(hash, cutoff, referenced, onRemoved)) removed++;
            }
            if (removed > 0) LOG.info("NGRRD_DEFINITION_GC removed=" + removed + " stored=" + stored.get());
            return removed;
        } finally {
            sweepLock.unlock();
        }
    }

    private boolean removeIfUnreferenced(String hash, long cutoff, Predicate<String> referenced, Consumer<String> onRemoved) {
        var writeLock = storeLock.writeLock();
        writeLock.lock();
        try {
            DefinitionMeta current = byHash.get(hash);
            if (current == null || current.firstSeenEpochMs() > cutoff || referenced.test(hash)) return false;
            Files.deleteIfExists(metaPath(hash));
            Files.deleteIfExists(yamlPath(hash));
            forceDirectory();
            unindex(hash);
            onRemoved.accept(hash);
            gcRemoved.increment();
            if (full && stored.get() < settings.maxEntries()) {
                full = false;
                LOG.info("NGRRD_DEFINITIONS_FULL_CLEARED stored=" + stored.get() + " maxEntries=" + settings.maxEntries());
            }
            return true;
        } catch (IOException e) {
            LOG.log(Level.WARNING, "NGRRD_DEFINITION_GC_FAILED hash=" + hash, e);
            return false;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Agenda a coleta de lixo num executor próprio.
     *
     * @param interval intervalo entre varreduras (1 h na configuração do nó)
     */
    public void startCollector(Duration interval, Predicate<String> referenced, Consumer<String> onRemoved) {
        Objects.requireNonNull(interval, "interval");
        if (interval.isZero() || interval.isNegative()) throw new IllegalArgumentException("interval must be positive");
        schedulerLock.lock();
        try {
            if (collector != null) throw new IllegalStateException("collector already started");
            collector = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "ngrrd-definition-gc");
                thread.setDaemon(true);
                return thread;
            });
            long millis = interval.toMillis();
            collector.scheduleWithFixedDelay(() -> {
                try {
                    collectGarbage(referenced, onRemoved);
                } catch (RuntimeException e) {
                    // Uma falha não pode cancelar as próximas varreduras do executor agendado.
                    LOG.log(Level.WARNING, "NGRRD_DEFINITION_GC_FAILED dir=" + directory, e);
                }
            }, millis, millis, TimeUnit.MILLISECONDS);
        } finally {
            schedulerLock.unlock();
        }
    }

    private Path yamlPath(String hash) { return directory.resolve(hash + YAML_SUFFIX); }

    private Path metaPath(String hash) { return directory.resolve(hash + META_SUFFIX); }

    private void writeAtomic(Path target, byte[] bytes) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + TMP_SUFFIX);
        try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) channel.write(buffer);
            channel.force(true);
        }
        Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        forceDirectory();
    }

    private void forceDirectory() throws IOException {
        try (FileChannel dir = FileChannel.open(directory, StandardOpenOption.READ)) {
            dir.force(true);
        }
    }

    /** Para a coleta agendada. Os arquivos ficam no disco. */
    @Override
    public void close() {
        ScheduledExecutorService running;
        schedulerLock.lock();
        try {
            running = collector;
            collector = null;
        } finally {
            schedulerLock.unlock();
        }
        if (running == null) return;
        running.shutdownNow();
        try {
            if (!running.awaitTermination(10, TimeUnit.SECONDS))
                LOG.warning("NGRRD_DEFINITION_GC_STOP_TIMEOUT dir=" + directory);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
