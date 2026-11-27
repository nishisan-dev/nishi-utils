package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import dev.nishisan.utils.ngrid.common.JsonFactories;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32;

/**
 * Durable local fences and hourly receipt upper bounds. Mutations are grouped before one fsync.
 *
 * <p>Desde a 8.16, cada entrada pode carregar o vínculo da série com a sua definição
 * ({@link DefinitionBinding}) e o maior {@code writerEpoch} visto na geração. Os dois campos são
 * herdados em toda gravação da mesma geração (D3) e zerados numa geração nova, de modo que as
 * transições que recriam a entrada só com os quatro campos clássicos não os apagam.</p>
 */
public final class SeriesLifecycleJournal implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(SeriesLifecycleJournal.class.getName());

    /**
     * Fase do lifecycle de uma série neste nó.
     *
     * <p><strong>Congelado (D35).</strong> A 8.15 ignora campo desconhecido no journal, mas não aceita
     * valor desconhecido deste enum: uma fase nova faria o {@code replay} dela falhar e travaria o rollback.
     * Nenhuma versão acrescenta, remove, renomeia ou reordena valores; estado novo da série vai num campo à
     * parte da {@link Entry}, serializado com {@code NON_DEFAULT}.</p>
     */
    public enum Phase { ACTIVE, PREPARED, COMMITTED, DELETED, FINISHED, QUARANTINED }

    /**
     * Estado durável de uma série.
     *
     * <p>{@code definition} e {@code writerEpoch} são opcionais e serializados com {@code NON_DEFAULT}: uma
     * entrada sem vínculo e sem epoch é gravada byte a byte igual à 8.15.</p>
     *
     * @param definition  vínculo com a definição; nulo quando a série ainda não tem vínculo persistido
     * @param writerEpoch maior epoch de escritor visto nesta geração; {@code 0} = nunca visto
     */
    public record Entry(String generationId, long receivedThrough, Phase phase, SeriesPlacement placement,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) DefinitionBinding definition,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long writerEpoch) {
        @JsonCreator
        public Entry {
            if (writerEpoch < 0) throw new IllegalArgumentException("writerEpoch must not be negative");
        }

        /**
         * Entrada sem vínculo e sem epoch próprios. Numa gravação da mesma geração, o journal herda os dois
         * da entrada corrente.
         */
        public Entry(String generationId, long receivedThrough, Phase phase, SeriesPlacement placement) {
            this(generationId, receivedThrough, phase, placement, null, 0L);
        }

        /** Cópia com outro vínculo. */
        public Entry withDefinition(DefinitionBinding binding) {
            return new Entry(generationId, receivedThrough, phase, placement, binding, writerEpoch);
        }

        /** Cópia com outro epoch. */
        public Entry withWriterEpoch(long epoch) {
            return new Entry(generationId, receivedThrough, phase, placement, definition, epoch);
        }
    }

    /**
     * Vínculo e/ou epoch a aplicar sobre a entrada {@code ACTIVE} da geração {@code generationId}.
     *
     * @param definition  vínculo novo; nulo mantém o atual (a menos que {@code clear})
     * @param writerEpoch epoch visto; o journal guarda o máximo, e {@code 0} não muda nada
     * @param clear       revoga o vínculo corrente (8.16, B1): usado quando a série foi reaberta com outra definição
     *                    que não pôde ser guardada; exclui {@code definition}
     */
    public record BindingUpdate(String generationId, DefinitionBinding definition, long writerEpoch, boolean clear) {
        public BindingUpdate {
            Objects.requireNonNull(generationId, "generationId é obrigatório");
            if (writerEpoch < 0) throw new IllegalArgumentException("writerEpoch must not be negative");
            if (clear && definition != null)
                throw new IllegalArgumentException("binding update cannot clear and set a definition");
            if (definition == null && writerEpoch == 0 && !clear)
                throw new IllegalArgumentException("binding update without definition, writerEpoch or clear");
        }

        /** Atualização sem revogação. */
        public BindingUpdate(String generationId, DefinitionBinding definition, long writerEpoch) {
            this(generationId, definition, writerEpoch, false);
        }

        /** Revogação do vínculo corrente da geração. */
        public static BindingUpdate revoke(String generationId) {
            return new BindingUpdate(generationId, null, 0L, true);
        }
    }

    private static final int MAX_RECORD = 16 * 1024 * 1024;
    private static final long COMPACT_BYTES = 16L * 1024 * 1024;
    // Snapshot keyed by series key: no field-name canonicalization/intern (see JsonFactories).
    // Campos de versões futuras são descartados na leitura, para que um rollback não falhe ao reler o journal.
    private final ObjectMapper mapper = new ObjectMapper(JsonFactories.dynamicKeys())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    // Reads on the write path (gate) never wait behind an fsync; mutations publish only after durability.
    private final Map<String, Entry> entries = new ConcurrentHashMap<>();
    // Disk I/O happens under this lock; a monitor would pin virtual-thread carriers on JDK 21.
    private final ReentrantLock lock = new ReentrantLock();
    // Tabela de canonicalização dos vínculos, com o número de entradas que usam cada um. Só sob o lock.
    private final Map<DefinitionBinding, CanonicalBinding> canonicalBindings = new HashMap<>();
    // hash → número de entradas (qualquer fase) que o referenciam. Escrito sob o lock, lido sem lock.
    private final Map<String, Integer> definitionReferences = new ConcurrentHashMap<>();
    private final Path path;
    private final long minCompactBytes;
    private FileChannel channel;
    private volatile long forces;
    private volatile long compactions;
    // Entradas ACTIVE sem vínculo; escrito sob o lock.
    private volatile long unboundActive;
    private volatile long staleBindings;
    private long compactThreshold;
    private boolean failed;
    public record Update(String key, Entry entry) { }

    /** Instância canônica de um vínculo e quantas entradas a usam. */
    private static final class CanonicalBinding {
        private final DefinitionBinding binding;
        private int uses;

        private CanonicalBinding(DefinitionBinding binding) { this.binding = binding; }
    }

    public SeriesLifecycleJournal(Path directory) throws IOException {
        this(directory, COMPACT_BYTES);
    }

    /**
     * Compaction is amortized: it runs only when the file doubles relative to the last compacted
     * size (never below {@code minCompactBytes}). A fixed threshold below the live size rewrote the
     * whole journal on every mutation once a node held tens of thousands of series.
     */
    SeriesLifecycleJournal(Path directory, long minCompactBytes) throws IOException {
        if (minCompactBytes <= 0) throw new IllegalArgumentException("minCompactBytes must be positive");
        this.minCompactBytes = minCompactBytes;
        Files.createDirectories(directory);
        path = directory.resolve("series-lifecycle.wal");
        // Snapshot replacement is atomic; an uninstalled temp file is not part of recovery.
        channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            replay();
            compactThreshold = Math.max(minCompactBytes, 2 * channel.size());
            channel.force(true);
            try (FileChannel parent = FileChannel.open(directory, StandardOpenOption.READ)) { parent.force(true); }
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    private void replay() throws IOException {
        // Durabilidade desconhecida no vínculo (versão futura): vira nula e é logada uma vez por valor, no fim.
        Map<String, String> unknownDurabilityByKey = new HashMap<>();
        List<String> recordUnknown = new ArrayList<>(1);
        ObjectReader reader = mapper.readerFor(Update.class).withAttribute(
                DefinitionBinding.UNKNOWN_DURABILITY_ATTRIBUTE, (DefinitionBinding.UnknownDurabilitySink) recordUnknown::add);
        long valid = 0;
        while (valid < channel.size()) {
            ByteBuffer head = ByteBuffer.allocate(8);
            if (!readFully(head)) break;
            head.flip();
            int size = head.getInt(), expected = head.getInt();
            if (size <= 0 || size > MAX_RECORD) throw new IOException("invalid lifecycle record length at " + valid);
            ByteBuffer payload = ByteBuffer.allocate(size);
            if (!readFully(payload)) break; // hard crash while appending a tail
            CRC32 crc = new CRC32(); crc.update(payload.array());
            if ((int) crc.getValue() != expected) throw new IOException("corrupt lifecycle journal at " + valid);
            recordUnknown.clear();
            Update update = reader.readValue(payload.array());
            if (recordUnknown.isEmpty()) unknownDurabilityByKey.remove(update.key());
            else unknownDurabilityByKey.put(update.key(), recordUnknown.get(0));
            // Cada registro é o estado completo da série: no replay não há herança.
            install(update.key(), normalize(update.entry()));
            valid = channel.position();
        }
        channel.truncate(valid);
        channel.position(valid);
        Map<String, Integer> seriesByValue = new TreeMap<>();
        unknownDurabilityByKey.values().forEach(value -> seriesByValue.merge(value, 1, Integer::sum));
        seriesByValue.forEach((value, series) -> LOG.warning("NGRRD_DEFINITION_DURABILITY_UNKNOWN valor=" + value
                + " series=" + series + " ação='reabertura usa a durabilidade padrão da definição'"));
    }

    private boolean readFully(ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) if (channel.read(buffer) < 0) return false;
        return true;
    }

    public Entry get(String key) { return entries.get(key); }
    public Map<String, Entry> snapshot() { return Map.copyOf(entries); }
    public long fsyncCount() { return forces; }
    long compactionCount() { return compactions; }

    /** Número de entradas do journal, em qualquer fase, que referenciam o hash. Leitura sem lock. */
    public int definitionReferences(String definitionHash) {
        return definitionReferences.getOrDefault(definitionHash, 0);
    }

    /** Número de hashes distintos referenciados por alguma entrada. */
    public int referencedDefinitions() { return definitionReferences.size(); }

    /** Entradas {@code ACTIVE} sem vínculo persistido. */
    public long unboundActiveSeries() { return unboundActive; }

    /** Atualizações de {@link #bindDefinitions} descartadas por fase ou geração obsoleta. */
    public long staleBindings() { return staleBindings; }

    public void put(String key, Entry entry) { putAll(Map.of(key, entry)); }

    /**
     * Grava a entrada com o vínculo exatamente como veio, inclusive nulo, sem herdar o vínculo da entrada
     * corrente. O epoch continua herdado (máximo dentro da mesma geração). Usado quando o vínculo do pedido
     * é a fonte de verdade, como no destino de uma migração (D28).
     */
    public void putWithDefinition(String key, Entry entry) { write(Map.of(key, entry), true); }

    /** Placement is only recovery evidence for non-active lifecycle phases. */
    private static Entry normalize(Entry entry) {
        return entry.phase() == Phase.ACTIVE && entry.placement() != null
                ? new Entry(entry.generationId(), entry.receivedThrough(), entry.phase(), null,
                        entry.definition(), entry.writerEpoch())
                : entry;
    }

    /**
     * Herança D3: na mesma geração, uma entrada sem vínculo herda o da entrada corrente e o epoch fica no
     * máximo dos dois. Numa geração nova, a entrada vale como veio (vínculo e epoch zerados, se ausentes).
     */
    private static Entry inherit(Entry current, Entry next, boolean explicitDefinition) {
        if (current == null || !Objects.equals(current.generationId(), next.generationId())) return next;
        DefinitionBinding definition = explicitDefinition || next.definition() != null
                ? next.definition() : current.definition();
        long epoch = Math.max(current.writerEpoch(), next.writerEpoch());
        if (definition == next.definition() && epoch == next.writerEpoch()) return next;
        return new Entry(next.generationId(), next.receivedThrough(), next.phase(), next.placement(), definition, epoch);
    }

    /** No-op updates require no disk I/O. After an I/O error, fail closed until restart. */
    public void putAll(Map<String, Entry> updates) { write(updates, false); }

    private void write(Map<String, Entry> updates, boolean explicitDefinition) {
        lock.lock();
        try {
            if (failed) throw new IllegalStateException("lifecycle journal unavailable; restart required");
            Map<String, Entry> changed = new LinkedHashMap<>();
            updates.forEach((key, entry) -> {
                Entry current = entries.get(key);
                Entry normalized = normalize(inherit(current, Objects.requireNonNull(entry, "entry"), explicitDefinition));
                if (!normalized.equals(current)) changed.put(key, normalized);
            });
            persist(changed);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Aplica vínculos e epochs em lote, com um único {@code fsync}. Cada atualização só vale se a entrada
     * corrente existir, estiver {@code ACTIVE} e tiver a mesma geração; as demais são descartadas e contadas
     * em {@link #staleBindings()}.
     *
     * @return chaves descartadas por entrada ausente, fase diferente de {@code ACTIVE} ou geração obsoleta
     */
    public Set<String> bindDefinitions(Map<String, BindingUpdate> updates) {
        lock.lock();
        try {
            if (failed) throw new IllegalStateException("lifecycle journal unavailable; restart required");
            Map<String, Entry> changed = new LinkedHashMap<>();
            Set<String> stale = new LinkedHashSet<>();
            updates.forEach((key, update) -> {
                Entry current = entries.get(key);
                if (current == null || current.phase() != Phase.ACTIVE
                        || !update.generationId().equals(current.generationId())) {
                    stale.add(key);
                    return;
                }
                DefinitionBinding definition = update.clear() ? null
                        : update.definition() != null ? update.definition() : current.definition();
                Entry next = new Entry(current.generationId(), current.receivedThrough(), Phase.ACTIVE,
                        current.placement(), definition, Math.max(current.writerEpoch(), update.writerEpoch()));
                if (!next.equals(current)) changed.put(key, next);
            });
            if (!stale.isEmpty()) staleBindings += stale.size();
            persist(changed);
            return Collections.unmodifiableSet(stale);
        } finally {
            lock.unlock();
        }
    }

    /** Caller holds the lock. Publishes only after the fsync. */
    private void persist(Map<String, Entry> changed) {
        if (changed.isEmpty()) return;
        try {
            for (var update : changed.entrySet()) append(channel, new Update(update.getKey(), update.getValue()));
            long forceStart = LOG.isLoggable(Level.FINE) ? System.nanoTime() : 0;
            channel.force(true); forces++;
            if (forceStart != 0) LOG.fine("NGRRD_LIFECYCLE_FSYNC entries=" + changed.size()
                    + " elapsedNanos=" + (System.nanoTime() - forceStart));
            changed.forEach(this::install);
            if (channel.size() >= compactThreshold) compact();
        } catch (IOException e) {
            failed = true;
            throw new UncheckedIOException("cannot persist series lifecycle", e);
        }
    }

    /**
     * Publica a entrada com o vínculo canônico e atualiza as contagens de referência. Roda sob o lock (ou no
     * construtor, antes de o journal ser publicado).
     */
    private void install(String key, Entry entry) {
        DefinitionBinding canonical = acquire(entry.definition());
        Entry stored = canonical == entry.definition() ? entry : entry.withDefinition(canonical);
        Entry previous = entries.put(key, stored);
        if (previous != null) release(previous.definition());
        long delta = (isUnboundActive(stored) ? 1 : 0) - (isUnboundActive(previous) ? 1 : 0);
        if (delta != 0) unboundActive += delta;
    }

    private static boolean isUnboundActive(Entry entry) {
        return entry != null && entry.phase() == Phase.ACTIVE && entry.definition() == null;
    }

    private DefinitionBinding acquire(DefinitionBinding binding) {
        if (binding == null) return null;
        CanonicalBinding canonical = canonicalBindings.computeIfAbsent(binding, CanonicalBinding::new);
        canonical.uses++;
        definitionReferences.merge(canonical.binding.definitionHash(), 1, Integer::sum);
        return canonical.binding;
    }

    private void release(DefinitionBinding binding) {
        if (binding == null) return;
        CanonicalBinding canonical = canonicalBindings.get(binding);
        if (canonical != null && --canonical.uses == 0) canonicalBindings.remove(binding);
        definitionReferences.computeIfPresent(binding.definitionHash(), (hash, count) -> count <= 1 ? null : count - 1);
    }

    private void append(FileChannel destination, Update update) throws IOException {
        byte[] payload = mapper.writeValueAsBytes(update);
        if (payload.length > MAX_RECORD) throw new IOException("lifecycle record too large");
        CRC32 crc = new CRC32(); crc.update(payload);
        ByteBuffer buffer = ByteBuffer.allocate(8 + payload.length).putInt(payload.length)
                .putInt((int) crc.getValue()).put(payload);
        buffer.flip();
        while (buffer.hasRemaining()) destination.write(buffer);
    }

    private void compact() throws IOException {
        long compactStart = System.nanoTime();
        long beforeBytes = channel.size();
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileChannel output = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            for (var entry : entries.entrySet()) append(output, new Update(entry.getKey(), normalize(entry.getValue())));
            output.force(true);
        }
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel directory = FileChannel.open(path.getParent(), StandardOpenOption.READ)) {
            directory.force(true);
        }
        channel.close();
        channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        channel.position(channel.size());
        compactThreshold = Math.max(minCompactBytes, 2 * channel.size());
        compactions++;
        LOG.info("NGRRD_LIFECYCLE_COMPACT entries=" + entries.size() + " beforeBytes=" + beforeBytes
                + " afterBytes=" + channel.size() + " lockHeldNanos=" + (System.nanoTime() - compactStart));
    }

    /** Ceiling, with saturation instead of overflow for malformed/future timestamps. */
    public static long upperBound(long timestamp, long interval) {
        if (interval <= 0 || timestamp < 0) throw new IllegalArgumentException("invalid receipt interval/timestamp");
        long remainder = timestamp % interval;
        if (remainder == 0) return timestamp;
        long increment = interval - remainder;
        return timestamp > Long.MAX_VALUE - increment ? Long.MAX_VALUE : timestamp + increment;
    }

    @Override public void close() throws IOException {
        lock.lock();
        try {
            channel.close();
        } finally {
            lock.unlock();
        }
    }
}
