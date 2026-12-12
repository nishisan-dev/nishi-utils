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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.UnaryOperator;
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
 *
 * <p><strong>Custódia (8.16.0, marca "cedida").</strong> A entrada carrega também a {@link Custody} da série neste nó e
 * a versão dela, {@code custodySeq}, que nunca diminui dentro de uma época. Toda gravação desta versão carimba o
 * registro com {@code w} = época de custódia do nó, guardada no cabeçalho de {@link CustodyFenceStore}. No replay,
 * um registro sem carimbo depois de um carimbado prova que outra versão escreveu neste journal: a custódia do nó
 * inteiro é invalidada e a época troca (§2.3). A custódia muda só pelas operações explícitas desta classe
 * ({@link #commitIn}, {@link #cede}, {@link #markOutgoing}, {@link #releaseCeded}, {@link #revokeIn},
 * {@link #clearInClaim}); as demais gravações herdam custódia e {@code custodySeq} na mesma geração, e numa geração
 * nova descartam a custódia e carregam o {@code custodySeq} sem incremento (E6).</p>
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
     * <p>{@code definition}, {@code writerEpoch}, {@code custody} e {@code custodySeq} são opcionais e serializados com
     * {@code NON_DEFAULT}: a 8.15 os ignora na leitura (rollback seguro).</p>
     *
     * @param definition  vínculo com a definição; nulo quando a série ainda não tem vínculo persistido
     * @param writerEpoch maior epoch de escritor visto nesta geração; {@code 0} = nunca visto
     * @param custody     custódia da série neste nó (8.16.0); nula = sem custódia conhecida
     * @param custodySeq  versão da custódia da chave nesta época: sobe a cada mudança de custódia, nunca volta
     */
    public record Entry(String generationId, long receivedThrough, Phase phase, SeriesPlacement placement,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) DefinitionBinding definition,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long writerEpoch,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) Custody custody,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long custodySeq) {
        @JsonCreator
        public Entry {
            if (writerEpoch < 0) throw new IllegalArgumentException("writerEpoch must not be negative");
            if (custodySeq < 0) throw new IllegalArgumentException("custodySeq must not be negative");
        }

        /**
         * Entrada sem custódia própria. Numa gravação da mesma geração, o journal herda custódia e versão da entrada
         * corrente.
         */
        public Entry(String generationId, long receivedThrough, Phase phase, SeriesPlacement placement,
                DefinitionBinding definition, long writerEpoch) {
            this(generationId, receivedThrough, phase, placement, definition, writerEpoch, null, 0L);
        }

        /**
         * Entrada sem vínculo, sem epoch e sem custódia próprios. Numa gravação da mesma geração, o journal herda os
         * campos da entrada corrente.
         */
        public Entry(String generationId, long receivedThrough, Phase phase, SeriesPlacement placement) {
            this(generationId, receivedThrough, phase, placement, null, 0L, null, 0L);
        }

        /** Cópia com outro vínculo. */
        public Entry withDefinition(DefinitionBinding binding) {
            return new Entry(generationId, receivedThrough, phase, placement, binding, writerEpoch, custody, custodySeq);
        }

        /** Cópia com outro epoch. */
        public Entry withWriterEpoch(long epoch) {
            return new Entry(generationId, receivedThrough, phase, placement, definition, epoch, custody, custodySeq);
        }

        /** Cópia com outra custódia e outra versão. */
        public Entry withCustody(Custody value, long seq) {
            return new Entry(generationId, receivedThrough, phase, placement, definition, writerEpoch, value, seq);
        }

        /** Indica se a custódia da entrada é válida ({@link Custody#valid()}). */
        public boolean custodyValid() {
            return custody != null && custody.valid();
        }

        /** Indica se a entrada tem custódia válida com marca "cedida" ({@code cededTag != 0}). */
        public boolean marked() {
            return custodyValid() && custody.cededTag() != 0L;
        }
    }

    /**
     * Custódia de uma série num nó (8.16.0, desenho da marca "cedida", §2.1).
     *
     * <p>Válida se, e só se, {@code format == }{@link #FORMAT}: outro valor é tratado como ausente e desconhecido, e
     * nunca prova nada.</p>
     *
     * @param format       carimbo do formato; {@link #FORMAT} nesta versão
     * @param inTag        tag do {@code MIGRATE_COMMIT} que instalou a geração aqui; {@code 0} = nenhum
     * @param inFrom       origem desse commit
     * @param inFromEpoch  época de custódia da origem no commit
     * @param cededTag     marca: migração que pode ter cedido a série; {@code 0} = sem marca
     * @param cededTo      destino da migração marcada
     * @param cededToEpoch época do destino lida antes do corte
     * @param cededToSeq   {@code custodySeq} da chave no destino lido antes do corte
     * @param cededImage   impressão de 64 bits da imagem congelada no corte
     * @param cededAtMs    instante da marca (alerta por idade)
     * @param outTag       última migração de saída cortada aqui, com ou sem custódia no par (E1); não recusa serviço
     * @param prev         custódia anterior ao commit-in, um nível
     */
    public record Custody(
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) int format,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long inTag,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) String inFrom,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long inFromEpoch,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long cededTag,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) String cededTo,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long cededToEpoch,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long cededToSeq,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long cededImage,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long cededAtMs,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) long outTag,
            @JsonInclude(JsonInclude.Include.NON_DEFAULT) Custody prev) {

        /** Formato da custódia gravada por esta versão. */
        public static final int FORMAT = 1;

        /** Custódia válida vazia: sem reivindicação, sem marca e sem migração de saída. */
        public static Custody empty() {
            return new Custody(FORMAT, 0L, null, 0L, 0L, null, 0L, 0L, 0L, 0L, 0L, null);
        }

        /** Indica se a custódia é válida (formato desta versão). */
        public boolean valid() {
            return format == FORMAT;
        }

        /** Cópia sem {@code prev} (o {@code prev} guarda só um nível). */
        public Custody withoutPrev() {
            return new Custody(format, inTag, inFrom, inFromEpoch, cededTag, cededTo, cededToEpoch, cededToSeq,
                    cededImage, cededAtMs, outTag, null);
        }

        Custody withMark(long tag, String to, long toEpoch, long toSeq, long image, long atMs) {
            return new Custody(format, inTag, inFrom, inFromEpoch, tag, to, toEpoch, toSeq, image, atMs, tag, prev);
        }

        Custody withoutMark() {
            return new Custody(format, inTag, inFrom, inFromEpoch, 0L, null, 0L, 0L, 0L, 0L, outTag, prev);
        }

        Custody withOutTag(long tag) {
            return new Custody(format, inTag, inFrom, inFromEpoch, cededTag, cededTo, cededToEpoch, cededToSeq,
                    cededImage, cededAtMs, tag, prev);
        }

        Custody withoutClaim() {
            return new Custody(format, 0L, null, 0L, cededTag, cededTo, cededToEpoch, cededToSeq, cededImage,
                    cededAtMs, outTag, null);
        }

        boolean hasClaim() {
            return inTag != 0L || inFrom != null || inFromEpoch != 0L || prev != null;
        }
    }

    /**
     * Reivindicação gravada por um commit-in com custódia ({@code custody=true} no {@code MIGRATE_COMMIT}).
     *
     * @param inTag       tag da migração recebida
     * @param inFrom      nó de origem
     * @param inFromEpoch época de custódia da origem, declarada no commit
     */
    public record CustodyIn(long inTag, String inFrom, long inFromEpoch) {
        public CustodyIn {
            if (inTag == 0L) throw new IllegalArgumentException("inTag must not be zero");
            Objects.requireNonNull(inFrom, "inFrom");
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
    // Entradas ACTIVE sem vínculo cuja chave não está em absentKeys; escrito sob o lock.
    private volatile long unboundActive;
    /**
     * Chaves com entrada {@code ACTIVE} cujo objeto não está no volume deste nó (8.17, §7.7). Só afeta a métrica
     * {@code definitions.unboundSeries}: não é persistido, começa vazio a cada abertura e só contém chaves com entrada
     * {@code ACTIVE}. Escrito sob o lock, lido sem lock.
     */
    private final Set<String> absentKeys = ConcurrentHashMap.newKeySet();
    private volatile long staleBindings;
    private long compactThreshold;
    private volatile boolean failed;
    // Cercamentos e época de custódia do nó (custody-fences.wal), aberto e decidido no construtor.
    private CustodyFenceStore fences;
    // Época de custódia: carimbo (w) de toda gravação desta versão.
    private volatile long custodyEpoch;
    // Nomes de nó canônicos nos campos de custódia; só sob o lock (ou no construtor).
    private final Map<String, String> nodeNames = new HashMap<>();
    // Replay: viu registro carimbado; viu registro sem carimbo depois de um carimbado; carimbos vistos.
    private boolean replaySawStamped;
    private boolean replaySawForeign;
    private final Set<Long> replayStamps = new HashSet<>();
    private volatile long custodyInvalidations;
    private volatile String custodyEpochChange;
    /** Gancho de teste: a próxima gravação falha no force, depois do write (só sob o lock). */
    private boolean failNextForce;

    /**
     * Registro do journal.
     *
     * @param w época de custódia do escritor (8.16.0); {@code 0} = registro sem carimbo (8.15 ou anterior)
     */
    public record Update(String key, Entry entry, @JsonInclude(JsonInclude.Include.NON_DEFAULT) long w) {
        /** Registro sem carimbo. */
        public Update(String key, Entry entry) {
            this(key, entry, 0L);
        }
    }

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
            fences = CustodyFenceStore.open(directory);
            compactThreshold = Math.max(minCompactBytes, 2 * channel.size());
            establishCustodyEpoch();
            channel.force(true);
            try (FileChannel parent = FileChannel.open(directory, StandardOpenOption.READ)) { parent.force(true); }
        } catch (IOException | RuntimeException e) {
            channel.close();
            if (fences != null) fences.close();
            throw e;
        }
    }

    /**
     * Decide a época de custódia cruzando o cabeçalho de {@code custody-fences.wal} com os carimbos do replay (§2.3).
     * Só um registro sem carimbo depois de um carimbado invalida a custódia; a perda ou a restauração do arquivo de
     * cercamentos troca a época e mantém marcas e reivindicações, recarimbadas pela compactação (E2).
     */
    private void establishCustodyEpoch() throws IOException {
        CustodyFenceStore.Header header = fences.header();
        long current = header == null ? 0L : header.epoch();
        boolean restamp = false;
        if (replaySawForeign) {
            int invalidated = invalidateAllCustody();
            fences.reset(newEpoch(current), false);
            custodyInvalidations++;
            custodyEpochChange = "foreignWriter";
            LOG.warning("NGRRD_CUSTODY_INVALIDATED motivo=foreignWriter journal=" + path + " entradas=" + invalidated
                    + " ação='custódia do nó descartada; cercamentos descartados; época nova'");
            restamp = true;
        } else if (!replaySawStamped) {
            if (header == null) {
                fences.reset(newEpoch(0L), false);
            } else if (header.stamped()) {
                // Cabeçalho já carimbou, mas o journal não tem registro carimbado: compactado por outra versão ou
                // perdido. A custódia já se perdeu com os campos; os cercamentos são descartados.
                fences.reset(newEpoch(current), false);
                custodyInvalidations++;
                custodyEpochChange = "journalWithoutStamps";
                LOG.warning("NGRRD_CUSTODY_INVALIDATED motivo=journalWithoutStamps journal=" + path
                        + " ação='cercamentos descartados; época nova'");
            }
        } else if (header == null) {
            fences.reset(newEpoch(0L), false);
            custodyEpochChange = "fenceStoreLost";
            LOG.warning("NGRRD_CUSTODY_INVALIDATED motivo=fenceStoreLost journal=" + path
                    + " ação='custódia mantida e recarimbada; cercamentos perdidos; época nova'");
            restamp = true;
        } else if (replayStamps.size() != 1 || !replayStamps.contains(current)) {
            fences.reset(newEpoch(current), true);
            custodyEpochChange = "fenceStoreMismatch";
            LOG.warning("NGRRD_CUSTODY_INVALIDATED motivo=fenceStoreMismatch journal=" + path
                    + " ação='custódia mantida e recarimbada; cercamentos mantidos; época nova'");
            restamp = true;
        }
        custodyEpoch = fences.epoch();
        if (restamp) compact();
    }

    private static long newEpoch(long previous) {
        long epoch;
        do {
            epoch = ThreadLocalRandom.current().nextLong(1L, Long.MAX_VALUE);
        } while (epoch == previous);
        return epoch;
    }

    /** Descarta a custódia de todas as entradas (escritor estrangeiro). Roda no construtor. */
    private int invalidateAllCustody() {
        int invalidated = 0;
        for (var entry : entries.entrySet()) {
            Entry value = entry.getValue();
            if (value.custody() != null) {
                entries.put(entry.getKey(), value.withCustody(null, value.custodySeq()));
                invalidated++;
            }
        }
        return invalidated;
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
            if (update.w() != 0L) {
                replaySawStamped = true;
                replayStamps.add(update.w());
            } else if (replaySawStamped) {
                replaySawForeign = true;
            }
            if (recordUnknown.isEmpty()) unknownDurabilityByKey.remove(update.key());
            else unknownDurabilityByKey.put(update.key(), recordUnknown.get(0));
            // Cada registro é o estado completo da série: no replay não há herança.
            install(update.key(), normalize(canonicalNames(update.entry())));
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

    /** Época de custódia deste nó: carimbo de toda gravação desta versão (§2.3). */
    public long custodyEpoch() { return custodyEpoch; }

    /** Cercamentos duráveis deste volume (§2.5). */
    public CustodyFenceStore fences() { return fences; }

    /** Indica se o journal está em falha fechada (I/O) até o restart. */
    public boolean isFailed() { return failed; }

    /** Gancho de teste: a próxima gravação escreve o registro e falha no {@code force}, como um erro de I/O. */
    void failNextForceForTests() {
        lock.lock();
        try {
            failNextForce = true;
        } finally {
            lock.unlock();
        }
    }

    /** Quantas vezes a custódia do nó foi invalidada na abertura deste processo (0 ou 1). */
    public long custodyInvalidations() { return custodyInvalidations; }

    /** Motivo da troca de época na abertura ({@code foreignWriter}, {@code fenceStoreLost}...), ou {@code null}. */
    public String custodyEpochChange() { return custodyEpochChange; }
    public Map<String, Entry> snapshot() { return Map.copyOf(entries); }
    public long fsyncCount() { return forces; }
    long compactionCount() { return compactions; }

    /** Número de entradas do journal, em qualquer fase, que referenciam o hash. Leitura sem lock. */
    public int definitionReferences(String definitionHash) {
        return definitionReferences.getOrDefault(definitionHash, 0);
    }

    /** Número de hashes distintos referenciados por alguma entrada. */
    public int referencedDefinitions() { return definitionReferences.size(); }

    /**
     * Entradas {@code ACTIVE} sem vínculo persistido cuja série tem objeto no volume do nó (8.17, §7.7): as chaves de
     * {@link #staleActiveEntries()} não contam.
     */
    public long unboundActiveSeries() { return unboundActive; }

    /**
     * Entradas {@code ACTIVE} cujo objeto não está no volume deste nó ({@code definitions.staleActiveEntries}, 8.17):
     * resíduo de migrações de saída, que o journal não remove. Em memória; zera a cada abertura.
     */
    public int staleActiveEntries() { return absentKeys.size(); }

    /** Indica se a chave está no conjunto de entradas {@code ACTIVE} sem objeto no volume. */
    public boolean isAbsent(String key) { return absentKeys.contains(key); }

    /**
     * Percorre as entradas {@code ACTIVE} sem vínculo persistido, o mesmo predicado de {@link #unboundActiveSeries()},
     * mas <strong>sem</strong> descontar as chaves de {@link #staleActiveEntries()} (8.17, §7.5 passo 2). Sem lock: a
     * visão é a do mapa concorrente durante a passada, e quem usa reconfere cada chave depois.
     */
    public void forEachUnboundActive(java.util.function.BiConsumer<String, Entry> action) {
        Objects.requireNonNull(action, "action");
        entries.forEach((key, entry) -> {
            if (isUnboundActive(entry)) action.accept(key, entry);
        });
    }

    /**
     * Chaves de todas as entradas {@code ACTIVE}, sem lock (conferência do journal contra o volume, §7.5 passo 7).
     */
    public Set<String> activeKeys() {
        Set<String> keys = new HashSet<>();
        entries.forEach((key, entry) -> {
            if (entry.phase() == Phase.ACTIVE) keys.add(key);
        });
        return keys;
    }

    /**
     * Marca que o objeto da chave não está mais no volume deste nó (fim da migração de saída, ciclo do reconciliador).
     * Só vale para entrada {@code ACTIVE} e, com {@code expected} não nulo, só se a entrada corrente ainda é essa mesma
     * instância: uma entrada instalada depois da conferência do volume não entra no conjunto. Só muda a métrica.
     *
     * @return {@code true} se a chave entrou no conjunto agora
     */
    public boolean markAbsent(String key, Entry expected) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            Entry current = entries.get(key);
            if (current == null || current.phase() != Phase.ACTIVE || (expected != null && current != expected)
                    || !absentKeys.add(key)) {
                return false;
            }
            if (current.definition() == null) unboundActive--;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Como {@link #markAbsent(String, Entry)}, sem conferir a instância da entrada. */
    public boolean markAbsent(String key) {
        return markAbsent(key, null);
    }

    /**
     * Tira a chave do conjunto de entradas sem objeto: o objeto voltou ao volume. Só muda a métrica.
     *
     * @return {@code true} se a chave estava no conjunto
     */
    public boolean markPresent(String key) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            return unmarkAbsentLocked(key, entries.get(key));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Recalcula o conjunto de entradas {@code ACTIVE} sem objeto a partir de uma listagem do volume (fim do ciclo do
     * reconciliador local, 8.17, §7.7). Entra a chave {@code ACTIVE} fora da listagem cujo objeto também não existe na
     * reconferência ({@code objectExists}), desde que a entrada seja a mesma da passada; sai a chave do conjunto cujo
     * objeto voltou à listagem e continua na reconferência. Só as chaves listadas são reconferidas para sair: o
     * conjunto inteiro não é reconferido a cada ciclo (uma consulta ao volume por chave). A listagem e as
     * reconferências rodam fora do lock; cada mudança passa por {@link #markAbsent(String, Entry)} ou
     * {@link #markPresent(String)}.
     *
     * <p><strong>Janela conhecida.</strong> A conferência não é atômica com a criação de série: se um {@code OPEN}
     * que cria instala a entrada {@code ACTIVE} antes de o objeto existir no volume e a reconferência cai entre os
     * dois passos, a série recém-criada entra no conjunto e some de {@code definitions.unboundSeries} até o ciclo
     * seguinte do reconciliador (ou até a vinculação em lote reconferi-la no volume). O erro é só na métrica, e para
     * menos; nenhuma fase, custódia ou vínculo depende do conjunto.</p>
     *
     * @param volumeKeys   chaves de série listadas no volume
     * @param objectExists reconferência da existência do objeto da chave, agora
     */
    public void reconcileAbsent(Set<String> volumeKeys, java.util.function.Predicate<String> objectExists) {
        Objects.requireNonNull(volumeKeys, "volumeKeys");
        Objects.requireNonNull(objectExists, "objectExists");
        for (String key : List.copyOf(absentKeys)) {
            if (volumeKeys.contains(key) && objectExists.test(key)) markPresent(key);
        }
        Map<String, Entry> candidates = new HashMap<>();
        entries.forEach((key, entry) -> {
            if (entry.phase() == Phase.ACTIVE && !volumeKeys.contains(key) && !absentKeys.contains(key)) {
                candidates.put(key, entry);
            }
        });
        candidates.forEach((key, entry) -> {
            if (!objectExists.test(key)) markAbsent(key, entry);
        });
    }

    /** Sob o lock: tira a chave de {@code absentKeys} e devolve a entrada {@code ACTIVE} sem vínculo à contagem. */
    private boolean unmarkAbsentLocked(String key, Entry current) {
        if (!absentKeys.remove(key)) return false;
        if (isUnboundActive(current)) unboundActive++;
        return true;
    }

    /** Atualizações de {@link #bindDefinitions} descartadas por fase ou geração obsoleta. */
    public long staleBindings() { return staleBindings; }

    public void put(String key, Entry entry) { putAll(Map.of(key, entry)); }

    /**
     * Commit-in sem custódia ({@link #commitIn} com {@code in == null}): o vínculo do pedido é a fonte de verdade
     * (D28), inclusive nulo, e a custódia vira {@link Custody#empty()} com {@code custodySeq + 1}.
     */
    public void putWithDefinition(String key, Entry entry) { commitIn(key, entry, null); }

    /**
     * Grava a entrada instalada por um {@code MIGRATE_COMMIT} no destino (commit-in), num único registro com fsync.
     *
     * <ul>
     *   <li>O vínculo vale exatamente como veio, inclusive nulo, sem herdar o da entrada corrente (D28). O epoch fica no
     *       máximo dentro da mesma geração.</li>
     *   <li>Com {@code in}: custódia {@code Custody(inTag, inFrom, inFromEpoch)}, sem marca, com {@code prev} = a
     *       custódia válida corrente da mesma geração, sem o {@code prev} dela.</li>
     *   <li>Sem {@code in} (origem sem custódia): custódia vazia, o que apaga o conhecimento anterior.</li>
     *   <li>Nos dois casos, {@code custodySeq} sobe 1 (D3, E6).</li>
     * </ul>
     */
    public void commitIn(String key, Entry entry, CustodyIn in) {
        Objects.requireNonNull(entry, "entry");
        mutate(key, current -> {
            // Chegada de migração (8.17, §7.7), sob o lock: a série volta a ter objeto neste nó, mesmo na mesma
            // geração (A → B → A).
            unmarkAbsentLocked(key, current);
            Entry inherited = inherit(current, entry, true);
            Custody previous = current != null && Objects.equals(current.generationId(), entry.generationId())
                    && current.custodyValid() ? current.custody().withoutPrev() : null;
            Custody custody = in == null ? Custody.empty()
                    : new Custody(Custody.FORMAT, in.inTag(), in.inFrom(), in.inFromEpoch(), 0L, null, 0L, 0L, 0L, 0L,
                            0L, previous);
            return inherited.withCustody(custody, seqOf(current) + 1);
        });
    }

    /**
     * Grava a marca "cedida" da migração {@code tag} para {@code to} no corte (§3.1), com {@code outTag = tag} no mesmo
     * registro e fsync. Sem entrada, cria {@code template} (a geração do {@code MIGRATING}) com a marca.
     *
     * @return {@code false} se a geração local diverge de {@code generationId} ou se a série já tem marca
     */
    public boolean cede(String key, Entry template, String generationId, long tag, String to, long toEpoch,
            long toSeq, long image, long atMs) {
        if (tag == 0L) throw new IllegalArgumentException("tag must not be zero");
        Objects.requireNonNull(to, "to");
        return mutate(key, current -> {
            Entry base = current != null ? current : birth(template, generationId);
            if (!Objects.equals(base.generationId(), generationId) || base.marked()) return null;
            Custody custody = (base.custodyValid() ? base.custody() : Custody.empty())
                    .withMark(tag, to, toEpoch, toSeq, image, atMs);
            return base.withCustody(custody, seqOf(current) + 1);
        }) != null;
    }

    /**
     * Grava {@code outTag = tag} no corte de uma migração de saída para um par sem custódia (E1), sem marca. Sem entrada,
     * cria {@code template}.
     *
     * @return {@code false} se a geração local diverge ou se a série tem marca
     */
    public boolean markOutgoing(String key, Entry template, String generationId, long tag) {
        if (tag == 0L) throw new IllegalArgumentException("tag must not be zero");
        return mutate(key, current -> {
            Entry base = current != null ? current : birth(template, generationId);
            if (!Objects.equals(base.generationId(), generationId) || base.marked()) return null;
            Custody custody = (base.custodyValid() ? base.custody() : Custody.empty()).withOutTag(tag);
            return base.withCustody(custody, seqOf(current) + 1);
        }) != null;
    }

    /**
     * Libera a marca (CAS): só se a entrada ainda está na geração, com a marca {@code tag} e com {@code expectedSeq}.
     * Zera os campos da marca e sobe {@code custodySeq}; o {@code outTag} fica.
     *
     * @return {@code false} se o CAS falhou
     */
    public boolean releaseCeded(String key, String generationId, long tag, long expectedSeq) {
        return mutate(key, current -> current == null || !Objects.equals(current.generationId(), generationId)
                || !current.marked() || current.custody().cededTag() != tag || current.custodySeq() != expectedSeq
                ? null : current.withCustody(current.custody().withoutMark(), current.custodySeq() + 1)) != null;
    }

    /**
     * Liberação administrativa (§4, D6): CAS só sobre a marca {@code tag}, em qualquer geração. Zera a marca e sobe
     * {@code custodySeq}.
     *
     * @return {@code false} se a marca corrente não é {@code tag}
     */
    public boolean releaseCededAdmin(String key, long tag) {
        return mutate(key, current -> current == null || !current.marked() || current.custody().cededTag() != tag
                ? null : current.withCustody(current.custody().withoutMark(), current.custodySeq() + 1)) != null;
    }

    /**
     * Desfaz o commit-in {@code tag} (CAS, F8): só sem marca ({@code cededTag == 0}, D5), com {@code inTag == tag} na
     * geração e com {@code expectedSeq}. Restaura {@code prev} (ou a custódia vazia) e sobe {@code custodySeq}.
     *
     * @return {@code true} se teve efeito
     */
    public boolean revokeIn(String key, String generationId, long tag, long expectedSeq) {
        return mutate(key, current -> {
            if (current == null || !Objects.equals(current.generationId(), generationId) || !current.custodyValid()
                    || current.custody().inTag() != tag || current.custody().cededTag() != 0L
                    || current.custodySeq() != expectedSeq) return null;
            Custody restored = current.custody().prev() != null ? current.custody().prev() : Custody.empty();
            return current.withCustody(restored, current.custodySeq() + 1);
        }) != null;
    }

    /**
     * Zera a reivindicação de holder ({@code inTag}, {@code inFrom}, {@code prev}) depois do FINISH de uma migração sem
     * marca (§2.2). Sem reivindicação, ou com marca, não grava nada.
     *
     * @return {@code true} se teve efeito
     */
    public boolean clearInClaim(String key, String generationId) {
        return mutate(key, current -> current == null || !Objects.equals(current.generationId(), generationId)
                || !current.custodyValid() || current.marked() || !current.custody().hasClaim()
                ? null : current.withCustody(current.custody().withoutClaim(), current.custodySeq() + 1)) != null;
    }

    private static long seqOf(Entry current) {
        return current == null ? 0L : current.custodySeq();
    }

    private static Entry birth(Entry template, String generationId) {
        Objects.requireNonNull(template, "template");
        if (!Objects.equals(template.generationId(), generationId))
            throw new IllegalArgumentException("template generation differs");
        return template.withCustody(null, 0L);
    }

    /**
     * Mudança explícita de custódia sob o lock: {@code mutation} recebe a entrada corrente (ou {@code null}) e devolve
     * a próxima, já com a custódia e a versão finais, ou {@code null} para não gravar nada (CAS falhou).
     *
     * @return a entrada publicada, ou {@code null}
     */
    private Entry mutate(String key, UnaryOperator<Entry> mutation) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            if (failed) throw new IllegalStateException("lifecycle journal unavailable; restart required");
            Entry current = entries.get(key);
            Entry next = mutation.apply(current);
            if (next == null) return null;
            Entry normalized = normalize(canonicalNames(next));
            if (!normalized.equals(current)) persist(Map.of(key, normalized));
            return normalized;
        } finally {
            lock.unlock();
        }
    }

    /** Sob o lock: nomes de nó canônicos nos campos de custódia. */
    private Entry canonicalNames(Entry entry) {
        Custody custody = entry.custody();
        if (custody == null) return entry;
        return entry.withCustody(canonicalNames(custody), entry.custodySeq());
    }

    private Custody canonicalNames(Custody custody) {
        if (custody == null) return null;
        return new Custody(custody.format(), custody.inTag(), nodeName(custody.inFrom()), custody.inFromEpoch(),
                custody.cededTag(), nodeName(custody.cededTo()), custody.cededToEpoch(), custody.cededToSeq(),
                custody.cededImage(), custody.cededAtMs(), custody.outTag(), canonicalNames(custody.prev()));
    }

    private String nodeName(String name) {
        return name == null ? null : nodeNames.computeIfAbsent(name, n -> n);
    }

    /** Placement is only recovery evidence for non-active lifecycle phases. */
    private static Entry normalize(Entry entry) {
        return entry.phase() == Phase.ACTIVE && entry.placement() != null
                ? new Entry(entry.generationId(), entry.receivedThrough(), entry.phase(), null,
                        entry.definition(), entry.writerEpoch(), entry.custody(), entry.custodySeq())
                : entry;
    }

    /**
     * Herança D3 e da custódia (M11). Na mesma geração, uma entrada sem vínculo herda o da entrada corrente, o epoch
     * fica no máximo dos dois, e custódia e {@code custodySeq} vêm da corrente. Numa geração nova, vínculo e epoch
     * valem como vieram, a custódia é descartada e {@code custodySeq} é carregado sem incremento (E6). No nascimento,
     * a entrada começa sem custódia e com {@code custodySeq = 0}. A custódia de {@code next} nunca é usada: ela só
     * muda pelas operações explícitas.
     */
    private static Entry inherit(Entry current, Entry next, boolean explicitDefinition) {
        if (current == null) return next.withCustody(null, 0L);
        if (!Objects.equals(current.generationId(), next.generationId()))
            return next.withCustody(null, current.custodySeq());
        DefinitionBinding definition = explicitDefinition || next.definition() != null
                ? next.definition() : current.definition();
        long epoch = Math.max(current.writerEpoch(), next.writerEpoch());
        return new Entry(next.generationId(), next.receivedThrough(), next.phase(), next.placement(), definition, epoch,
                current.custody(), current.custodySeq());
    }

    /** No-op updates require no disk I/O. After an I/O error, fail closed until restart. */
    public void putAll(Map<String, Entry> updates) {
        lock.lock();
        try {
            if (failed) throw new IllegalStateException("lifecycle journal unavailable; restart required");
            Map<String, Entry> changed = new LinkedHashMap<>();
            updates.forEach((key, entry) -> {
                Entry current = entries.get(key);
                Entry normalized = normalize(inherit(current, Objects.requireNonNull(entry, "entry"), false));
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
                        current.placement(), definition, Math.max(current.writerEpoch(), update.writerEpoch()),
                        current.custody(), current.custodySeq());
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
            // E2: o bit stamped fica durável antes do primeiro append carimbado do processo.
            fences.ensureStamped();
            for (var update : changed.entrySet()) append(channel, new Update(update.getKey(), update.getValue(), custodyEpoch));
            if (failNextForce) {
                failNextForce = false;
                throw new IOException("falha injetada no force (teste)");
            }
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
        boolean wasCounted = isUnboundActive(previous) && !absentKeys.contains(key);
        // §7.7: uma entrada nova para a chave (nascimento, outra geração ou volta a ACTIVE) tira a chave do conjunto
        // de entradas sem objeto; só a mesma entrada ACTIVE, regravada, continua nele.
        if (stored.phase() != Phase.ACTIVE || previous == null || previous.phase() != Phase.ACTIVE
                || !Objects.equals(previous.generationId(), stored.generationId())) {
            absentKeys.remove(key);
        }
        boolean counted = isUnboundActive(stored) && !absentKeys.contains(key);
        long delta = (counted ? 1 : 0) - (wasCounted ? 1 : 0);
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
        fences.ensureStamped();
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        try (FileChannel output = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            for (var entry : entries.entrySet())
                append(output, new Update(entry.getKey(), normalize(entry.getValue()), custodyEpoch));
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
            try {
                channel.close();
            } finally {
                fences.close();
            }
        } finally {
            lock.unlock();
        }
    }
}
