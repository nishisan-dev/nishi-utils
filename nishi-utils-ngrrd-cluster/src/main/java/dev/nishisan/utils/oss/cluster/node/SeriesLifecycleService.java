package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.*;
import dev.nishisan.utils.oss.cluster.catalog.*;
import dev.nishisan.utils.oss.cluster.protocol.*;
import dev.nishisan.utils.oss.cluster.rpc.*;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.format.SeriesMetadataReader;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.*;

/** All methods touching a series execute under registry.operationLock, before the handle lock. */
public final class SeriesLifecycleService {
    private static final Logger LOG = Logger.getLogger(SeriesLifecycleService.class.getName());
    private final SeriesLifecycleJournal journal;
    private final BlobVolume volume;
    private final CatalogView catalog;
    private final SeriesHandleRegistry registry;
    private final String self, prefix;
    private final Clock clock;
    private final long interval;
    private final LongAdder deleted = new LongAdder();
    private final LongAdder receiptForces = new LongAdder();
    private final Map<DeleteStatus, LongAdder> outcomes = new java.util.concurrent.ConcurrentHashMap<>();
    /** Respostas devolvidas a pedidos de cliente, por status (uma por chave pedida). */
    private final Map<DeleteStatus, LongAdder> requestOutcomes = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<DeleteFailureCause, LongAdder> attemptFailures = new java.util.concurrent.ConcurrentHashMap<>();
    private final LongAdder deletesCompleted = new LongAdder();
    private final LongAdder deletesCancelled = new LongAdder();
    private final LongAdder recoveryAttempts = new LongAdder();
    private final java.util.concurrent.atomic.AtomicLong pendingDeletes = new java.util.concurrent.atomic.AtomicLong();
    /** Participantes pulados pelo líder por não terem a geração em exclusão (8.16). */
    private final LongAdder participantsSkipped = new LongAdder();
    /** Exclusões pendentes cuja última tentativa terminou em conflito de geração (8.16). */
    private final java.util.concurrent.atomic.AtomicLong conflictedDeletes = new java.util.concurrent.atomic.AtomicLong();
    /** Cerca por escritor (8.16); {@code null} sem ela (testes e montagens sem o committer). */
    private volatile WriterFencing fencing;
    /** Gatilho do resolvedor da custódia (8.16.0, marca "cedida"); no-op sem ele. */
    private volatile java.util.function.Consumer<String> custodyResolver = key -> { };
    private final LongAdder custodyRefusals = new LongAdder();
    /** Intervalo mínimo entre dois {@code NGRRD_DELETED_UNCONFIRMED} deste nó. */
    static final long UNCONFIRMED_LOG_WINDOW_MS = 60_000L;
    /** Pedidos de geração que o journal não serve e cuja exclusão não está provada (8.16). */
    private final LongAdder unconfirmedDeletions = new LongAdder();
    /** Instante ({@link #clock}) a partir do qual o próximo aviso sai; {@code Long.MIN_VALUE} = já. */
    private final java.util.concurrent.atomic.AtomicLong unconfirmedLogDueMs =
            new java.util.concurrent.atomic.AtomicLong(Long.MIN_VALUE);
    private final java.util.concurrent.atomic.AtomicLong unconfirmedSuppressed = new java.util.concurrent.atomic.AtomicLong();

    public SeriesLifecycleService(SeriesLifecycleJournal journal, BlobVolume volume, CatalogView catalog,
            SeriesHandleRegistry registry, String self, String prefix, Clock clock, long interval) {
        if (interval <= 0) throw new IllegalArgumentException("receipt interval must be positive");
        this.journal = journal; this.volume = volume; this.catalog = catalog; this.registry = registry;
        this.self = self; this.prefix = prefix; this.clock = clock; this.interval = interval;
    }
    String objectKey(String key) { return SeriesObjectKeys.objectKey(prefix, key); }
    public SeriesLifecycleJournal journal() { return journal; }
    /** Liga a cerca por escritor ({@code writerEpoch}) sobre este journal. */
    public void fencing(WriterFencing value) { this.fencing = value; }
    /** Cerca por escritor, ou {@code null} se não ligada. */
    public WriterFencing fencing() { return fencing; }
    /** Liga o gatilho do resolvedor da custódia (8.16.0). */
    public void custodyResolver(java.util.function.Consumer<String> resolver) {
        this.custodyResolver = Objects.requireNonNull(resolver, "resolver");
    }

    /** Enfileira o resolvedor da custódia da série (deduplicado por quem o implementa). */
    public void requestCustodyResolution(String key) {
        custodyResolver.accept(key);
    }

    /**
     * Indica se a custódia da entrada recusa serviço (I4): marca "cedida" válida na entrada {@code ACTIVE}. Numa fase de
     * exclusão a fase já bloqueia, e uma geração nova descarta a marca.
     */
    public static boolean custodyBlocks(SeriesLifecycleJournal.Entry entry) {
        return entry != null && entry.marked() && entry.phase() == ACTIVE;
    }

    /** Indica se a série tem marca "cedida" que recusa serviço neste nó. */
    public boolean custodyBlocks(String key) {
        return custodyBlocks(journal.get(key));
    }

    /**
     * Recusa da custódia (§5.1): com a réplica local em {@code ACTIVE} noutro dono, {@code WRONG_OWNER} (a dica vem de
     * {@link #custodyOwnerHint}); senão {@code MIGRATING}, e o resolvedor entra na fila. {@code null} sem marca.
     */
    public SeriesStatus custodyRefusal(String key) {
        if (!custodyBlocks(journal.get(key))) return null;
        custodyRefusals.increment();
        String other = custodyOwnerHint(key);
        if (other != null) return SeriesStatus.WRONG_OWNER;
        requestCustodyResolution(key);
        return SeriesStatus.MIGRATING;
    }

    /** Dono {@code ACTIVE} diferente deste nó na réplica local, ou {@code null}. */
    public String custodyOwnerHint(String key) {
        try {
            return catalog.placementLocal(key)
                    .filter(p -> p.state() == PlacementState.ACTIVE && !p.isOwnedBy(self))
                    .map(SeriesPlacement::ownerNodeId).orElse(null);
        } catch (RuntimeException e) {
            return null;
        }
    }

    public long seriesDeleted() { return deleted.sum(); }
    public Map<DeleteStatus, Long> refusalCounts() {
        Map<DeleteStatus, Long> result = new EnumMap<>(DeleteStatus.class);
        outcomes.forEach((status, count) -> result.put(status, count.sum()));
        return Map.copyOf(result);
    }
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("seriesDeleted", deleted.sum());
        metrics.putAll(deleteMetrics());
        metrics.put("receiptFsyncs", receiptForces.sum());
        metrics.put("lifecycleFsyncs", journal.fsyncCount());
        metrics.put("custody.refusals", custodyRefusals.sum());
        metrics.put("custody.invalidated", journal.custodyInvalidations());
        metrics.put("custody.fences", journal.fences() == null ? 0L : (long) journal.fences().size());
        long count = 0, bytes = 0;
        for (var entry : journal.snapshot().entrySet()) {
            if (entry.getValue().phase() != QUARANTINED) continue;
            try (var guard = CoordinationLocks.acquire(registry.operationLock(entry.getKey()))) {
                var current = journal.get(entry.getKey());
                if (current.phase() == QUARANTINED && volume.storage().exists(objectKey(entry.getKey()))) {
                    count++;
                    try (var channel = volume.storage().openSeries(objectKey(entry.getKey()))) { bytes += channel.size(); }
                }
            }
        }
        metrics.put("quarantinedSeries", count);
        metrics.put("quarantinedBytes", bytes);
        WriterFencing currentFencing = fencing;
        if (currentFencing != null) metrics.putAll(currentFencing.metrics());
        return Map.copyOf(metrics);
    }

    /**
     * Métricas de exclusão de série. As chaves {@code seriesDelete.<STATUS>} (sem prefixo) contam tentativas,
     * inclusive as da recuperação, e são obsoletas até a 9.0; valem as chaves {@code seriesDelete.requests.*},
     * {@code completed}, {@code cancelled}, {@code attemptFailed.*}, {@code recoveryAttempts} e {@code pending}.
     * A 8.16 acrescenta {@code participantSkipped} e {@code unconfirmed} (contadores) e {@code conflicted} (gauge).
     */
    Map<String, Long> deleteMetrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        outcomes.forEach((status, count) -> metrics.put("seriesDelete." + status.name(), count.sum()));
        requestOutcomes.forEach((status, count) -> metrics.put("seriesDelete.requests." + status.name(), count.sum()));
        metrics.put("seriesDelete.completed", deletesCompleted.sum());
        metrics.put("seriesDelete.cancelled", deletesCancelled.sum());
        for (DeleteFailureCause cause : DeleteFailureCause.values()) {
            LongAdder count = attemptFailures.get(cause);
            metrics.put("seriesDelete.attemptFailed." + cause.name(), count == null ? 0L : count.sum());
        }
        metrics.put("seriesDelete.recoveryAttempts", recoveryAttempts.sum());
        metrics.put("seriesDelete.pending", pendingDeletes.get());
        metrics.put("seriesDelete.participantSkipped", participantsSkipped.sum());
        metrics.put("seriesDelete.conflicted", conflictedDeletes.get());
        metrics.put("seriesDelete.unconfirmed", unconfirmedDeletions.sum());
        return metrics;
    }
    /**
     * Pedido recusado sem prova de que a geração dele foi apagada e sem outro dono a indicar, ou seja, com as amostras
     * retidas no cliente: conta e avisa com {@code NGRRD_DELETED_UNCONFIRMED}, no máximo uma vez por
     * {@link #UNCONFIRMED_LOG_WINDOW_MS} no nó. O limite é do nó, não por série: três contadores, seja qual for o número
     * de séries.
     *
     * @param entry    entrada local, ou {@code null} se o journal não conhece a série
     * @param owner    dono da decisão, {@code nenhum} (sem placement) ou {@code desconhecido} (a consulta ao líder falhou)
     * @param byLeader se a decisão veio agora do líder ({@code false} = réplica local, cache ou líder indisponível)
     */
    void recordUnconfirmedDeletion(String key, String generation, SeriesLifecycleJournal.Entry entry,
            SeriesStatus answer, String owner, boolean byLeader) {
        unconfirmedDeletions.increment();
        long now = clock.millis();
        long due = unconfirmedLogDueMs.get();
        // Um prazo além da janela só acontece com relógio que recuou: vale como vencido.
        boolean waiting = now < due && due - now <= UNCONFIRMED_LOG_WINDOW_MS;
        if (waiting || !unconfirmedLogDueMs.compareAndSet(due, now + UNCONFIRMED_LOG_WINDOW_MS)) {
            unconfirmedSuppressed.incrementAndGet();
            return;
        }
        LOG.warning("NGRRD_DELETED_UNCONFIRMED série=" + key + " geraçãoPedido=" + generation + " geraçãoLocal="
                + (entry == null ? "nenhuma" : entry.generationId()) + " fase=" + (entry == null ? "nenhuma" : entry.phase())
                + " resposta=" + answer + " dono=" + owner
                + " fonteDono=" + (byLeader ? "líder" : "réplica") + " suprimidos=" + unconfirmedSuppressed.getAndSet(0)
                + " ação='se repetir por mais de 5 min sem migração da série, reabra-a na aplicação (descarta as amostras"
                + " retidas); ver doc/oss/ngrrd-cluster-operacao.md#série-apagada-sem-prova-no-nó'");
    }
    /** Resposta devolvida a um pedido de cliente. */
    void recordRequest(DeleteStatus status) { requestOutcomes.computeIfAbsent(status, ignored -> new LongAdder()).increment(); }
    /** Exclusão concluída (placement removido), venha do cliente ou da recuperação. */
    void recordCompleted() { deletesCompleted.increment(); }
    /** Reserva cancelada porque um participante recusou o prepare. */
    void recordCancelled() { deletesCancelled.increment(); }
    void recordAttemptFailed(DeleteFailureCause cause) { attemptFailures.computeIfAbsent(cause, ignored -> new LongAdder()).increment(); }
    void recordRecoveryAttempt() { recoveryAttempts.increment(); }
    /** Placements com exclusão pendente vistos no último ciclo de recuperação. */
    void pendingDeletes(long count) { pendingDeletes.set(count); }
    /** Participante pulado pelo líder: sem bytes e sem entrada da geração em exclusão. */
    void recordParticipantSkipped() { participantsSkipped.increment(); }
    /** Exclusões pendentes cuja última tentativa terminou em conflito de geração, na visão do líder. */
    void conflictedDeletes(long count) { conflictedDeletes.set(count); }

    /** Contador obsoleto (tentativas por status, inclusive da recuperação); mantido até a 9.0. */
    public void record(DeleteStatus status) {
        if (status != DeleteStatus.DELETED && status != DeleteStatus.NOT_FOUND)
            outcomes.computeIfAbsent(status, ignored -> new LongAdder()).increment();
    }

    /** Never treats a failed strong read as an absent placement. */
    public SeriesInspectResponse inspect(String key) {
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            boolean exists = volume.storage().exists(objectKey(key));
            var entry = journal.get(key);
            var placement = catalog.placementStrong(key);
            if (exists && placement.isEmpty() && (entry == null || entry.phase() != COMMITTED)) {
                quarantine(key, entry);
                entry = journal.get(key);
            }
            if (exists && placement.isPresent() && entry != null && entry.phase() == ACTIVE
                    && !placement.get().generationId().equals(entry.generationId())) {
                quarantine(key, entry);
                entry = journal.get(key);
            }
            return new SeriesInspectResponse(exists, exists && entry != null && entry.phase() == QUARANTINED,
                    entry == null ? null : entry.generationId(), entry != null && (entry.phase() == PREPARED || entry.phase() == COMMITTED),
                    entry == null ? null : entry.phase().name());
        }
    }

    public void quarantine(String key, SeriesLifecycleJournal.Entry old) {
        if (old != null && old.phase() == QUARANTINED) return;
        journal.put(key, new SeriesLifecycleJournal.Entry(old == null ? null : old.generationId(),
                old == null ? 0 : old.receivedThrough(), QUARANTINED, old == null ? null : old.placement()));
        LOG.warning("NGRRD_SERIES_QUARANTINED série=" + key + " nó=" + self
                + " motivo=NO_PLACEMENT ação='ngrrd-admin reconcile " + self + " --adopt'");
    }

    /**
     * Recusa do gate local, distinguindo a exclusão provada da não provada: quem responde ao cliente resolve as não
     * provadas pela decisão de dono ({@code StorageRequestHandler}).
     */
    enum GateRefusal {
        /** Marca "cedida" com outro dono conhecido na réplica local. */
        CUSTODY_WRONG_OWNER(SeriesStatus.WRONG_OWNER),
        /** Marca "cedida" ainda sem outro dono conhecido. */
        CUSTODY_MIGRATING(SeriesStatus.MIGRATING),
        QUARANTINED(SeriesStatus.QUARANTINED),
        /** Exclusão em curso neste nó, ainda sem o objeto removido. */
        DELETING(SeriesStatus.MIGRATING),
        /** Lápide confirmada da geração pedida. */
        DELETED(SeriesStatus.SERIES_DELETED),
        /** O journal é de outra geração, ou a entrada foi removida sem exclusão confirmada: nada prova a exclusão. */
        DELETED_UNCONFIRMED(SeriesStatus.MIGRATING);

        /** Resposta sem nenhuma consulta de dono. */
        private final SeriesStatus status;

        GateRefusal(SeriesStatus status) { this.status = status; }
        SeriesStatus status() { return status; }
    }

    /** Local gate is cheap on the steady write path. Tokens fence delayed requests after recreation. */
    public SeriesStatus gate(String key, String generation) {
        GateRefusal refusal = gateRefusal(key, generation);
        return refusal == null ? null : refusal.status();
    }

    /** Como {@link #gate}, com o motivo da recusa; {@code null} = segue. Só lê o journal e nunca aloca. */
    GateRefusal gateRefusal(String key, String generation) {
        var entry = journal.get(key);
        if (entry == null) return null;
        if (custodyBlocks(entry)) {
            SeriesStatus custody = custodyRefusal(key);
            return custody == null ? null
                    : custody == SeriesStatus.WRONG_OWNER ? GateRefusal.CUSTODY_WRONG_OWNER : GateRefusal.CUSTODY_MIGRATING;
        }
        if (entry.phase() == QUARANTINED) return GateRefusal.QUARANTINED;
        if (entry.phase() == PREPARED || entry.phase() == COMMITTED) return GateRefusal.DELETING;
        if (entry.phase() == DELETED || entry.phase() == FINISHED)
            return provenDeleted(entry, generation) ? GateRefusal.DELETED : GateRefusal.DELETED_UNCONFIRMED;
        return generation != null && !generation.equals(entry.generationId()) ? GateRefusal.DELETED_UNCONFIRMED : null;
    }

    /**
     * Prova positiva de que {@code generation} foi apagada: a lápide local dela, gravada por uma exclusão confirmada. O
     * {@code DELETED} do {@code PURGE} (sem placement) só diz que a cópia daqui saiu: a série pode estar viva noutro nó.
     */
    private static boolean provenDeleted(SeriesLifecycleJournal.Entry entry, String generation) {
        return entry != null && generation != null && (entry.phase() == DELETED || entry.phase() == FINISHED)
                && generation.equals(entry.generationId())
                && entry.placement() != null && generation.equals(entry.placement().generationId())
                && entry.placement().deletion() != null && entry.placement().deletion().committed();
    }

    /**
     * Se a cópia de {@code placement} saiu deste nó sem exclusão confirmada, por um {@code PURGE}, e o catálogo voltou a
     * mostrar a mesma geração aqui. O {@code OPEN} é recusado com {@code MIGRATING}, porque criar uma série vazia
     * esconderia a que pode existir noutro nó. As demais operações usam esta mesma condição para não responder
     * {@code NOT_OPEN}, que mandaria o cliente repetir um {@code OPEN} sem saída.
     */
    static boolean removedWithoutProof(SeriesLifecycleJournal.Entry entry, SeriesPlacement placement) {
        return entry != null && (entry.phase() == DELETED || entry.phase() == FINISHED)
                && placement.generationId().equals(entry.generationId())
                && !provenDeleted(entry, placement.generationId());
    }

    /**
     * Resultado de {@link #gateWithoutEntry}: {@code status} recusa a escrita ({@code null} = segue), e
     * {@code placement} é o placement lido no gate ({@code null} = não foi lido, ou a leitura falhou quando há
     * {@code status}; vazio = sem placement), que {@link #receipts(Collection, Map, Map)} usa para criar a entrada
     * inicial sem uma segunda leitura.
     */
    public record EntryGate(SeriesStatus status, Optional<SeriesPlacement> placement) {
        static final EntryGate NOT_READ = new EntryGate(null, null);
    }

    /**
     * Gate de geração de uma série ainda sem entrada no journal, contra o placement com que {@link #receipts} criará a
     * entrada inicial: uma escrita de outra geração é recusada antes de {@code receipts()}, sem criar a entrada nem
     * semear nela o {@code writerEpoch} do lote (D7: a geração nova começa em 0). O placement lido aqui segue para
     * {@code receipts()} ({@link EntryGate#placement()}): uma só leitura forte, de modo que um delete e uma recriação
     * entre o gate e a criação da entrada não semeiam a geração seguinte. Com entrada, ou só com escritas sem geração,
     * não lê nada.
     *
     * <p>Sem entrada não há prova de exclusão, e a recusa é sempre retentável: {@code WRONG_OWNER} se o placement de
     * outra geração tem outro dono; {@code MIGRATING} se é deste nó, se não há placement (a ausência não prova nada) ou
     * se a leitura falhou.</p>
     */
    public EntryGate gateWithoutEntry(String key, Collection<String> generations) {
        if (journal.get(key) != null || generations.stream().allMatch(Objects::isNull)) {
            return EntryGate.NOT_READ;
        }
        Optional<SeriesPlacement> placement;
        try {
            placement = catalog.placementStrong(key);
        } catch (RuntimeException e) {
            LOG.log(Level.FINE, e, () -> "leitura do placement falhou no gate: série=" + key);
            return new EntryGate(SeriesStatus.MIGRATING, null);
        }
        if (placement.isEmpty()) {
            return new EntryGate(SeriesStatus.MIGRATING, placement);
        }
        String current = placement.get().generationId();
        if (generations.stream().allMatch(g -> g == null || g.equals(current))) {
            return new EntryGate(null, placement);
        }
        return new EntryGate(ownedByOther(placement.get()) ? SeriesStatus.WRONG_OWNER : SeriesStatus.MIGRATING, placement);
    }

    public String ownerHint(String key) {
        return catalog.placementStrong(key).map(SeriesPlacement::ownerNodeId).orElse(null);
    }

    /** Placement {@code ACTIVE} noutro nó. */
    private boolean ownedByOther(SeriesPlacement placement) {
        return placement.state() == PlacementState.ACTIVE && !placement.isOwnedBy(self);
    }

    public String message(SeriesStatus status, String key) {
        return status == SeriesStatus.QUARANTINED
                ? "QUARANTINED série=" + key + " nó=" + self + "; execute ngrrd-admin reconcile " + self + " --adopt"
                : status + " série=" + key + " nó=" + self;
    }

    /** {@link #message(SeriesStatus, String)} com a causa da recusa, se houver. */
    String message(SeriesStatus status, String key, String detail) {
        return detail == null ? message(status, key) : message(status, key) + ": " + detail;
    }

    /** O que o líder mostra da série, para a causa de uma recusa; {@code null} = não foi possível consultar. */
    static String leaderView(Optional<SeriesPlacement> placement) {
        if (placement == null) return "líder indisponível para conferir a geração";
        return placement.map(p -> "o líder mostra a geração " + p.generationId()).orElse("sem placement no líder");
    }

    /** Explicit OPEN can bind a fresh generation, but may never adopt quarantined bytes. */
    public SeriesStatus beforeOpen(String key, String generation) {
        return beforeOpen(key, generation, 0L);
    }

    /**
     * Como {@link #beforeOpen(String, String)}, com o {@code writerEpoch} do OPEN (8.16). Quando este OPEN cria ou
     * renasce a entrada, ela já nasce com o epoch no mesmo {@code put} (um {@code fsync}); com a entrada existente, o
     * epoch não é tocado aqui: a subida passa pelo {@link WriterFencing#onOpen} e pelo commit durável (D27).
     *
     * @param writerEpoch epoch do OPEN; {@code <= 0} cria a entrada sem epoch (cliente sem cerca ou cerca desligada)
     */
    public SeriesStatus beforeOpen(String key, String generation, long writerEpoch) {
        OpenRefusal refusal = openRefusal(key, generation, writerEpoch);
        return refusal == null ? null : refusal.status();
    }

    /**
     * Recusa de um {@code OPEN}.
     *
     * @param owner  dono lido no líder; só com {@code WRONG_OWNER}, e {@code null} se a série não tem placement
     * @param detail causa acrescentada à mensagem, ou {@code null}
     */
    record OpenRefusal(SeriesStatus status, String owner, String detail) {
        static OpenRefusal of(SeriesStatus status) { return new OpenRefusal(status, null, null); }
        static OpenRefusal wrongOwner(String owner) { return new OpenRefusal(SeriesStatus.WRONG_OWNER, owner, null); }
        static OpenRefusal unconfirmed(String detail) { return new OpenRefusal(SeriesStatus.MIGRATING, null, detail); }
    }

    /**
     * Como {@link #beforeOpen(String, String, long)}, com o dono e a causa da recusa ({@code null} = segue).
     * {@code SERIES_DELETED} só sai com prova: a lápide confirmada da geração pedida, ou a entrada {@code ACTIVE} daqui
     * na geração que o líder mostra. A ausência de placement e a geração diferente, sozinhas, são retentáveis.
     */
    OpenRefusal openRefusal(String key, String generation, long writerEpoch) {
        var current = catalog.placementStrong(key);
        var entry = journal.get(key);
        // §5.1 (fecha a 4b): a marca é conferida antes de qualquer initialize ou criação. Outro dono forte leva a
        // WRONG_OWNER (a dica vem do forte); ACTIVE(self) ou ausência, a MIGRATING com o resolvedor na fila.
        if (custodyBlocks(entry)) {
            custodyRefusals.increment();
            if (current.isPresent() && ownedByOther(current.get()))
                return OpenRefusal.wrongOwner(current.get().ownerNodeId());
            requestCustodyResolution(key);
            return OpenRefusal.of(SeriesStatus.MIGRATING);
        }
        if (entry != null && entry.phase() == QUARANTINED) {
            // A cópia em quarentena não importa se a série é servida por outro nó.
            if (current.isPresent() && ownedByOther(current.get()))
                return OpenRefusal.wrongOwner(current.get().ownerNodeId());
            if (current.isPresent() && (current.get().state() == PlacementState.MIGRATING || current.get().deletion() != null))
                return OpenRefusal.of(SeriesStatus.MIGRATING);
            return OpenRefusal.of(SeriesStatus.QUARANTINED);
        }
        if (current.isEmpty()) {
            if (volume.storage().exists(objectKey(key))) { quarantine(key, entry); return OpenRefusal.of(SeriesStatus.QUARANTINED); }
            if (generation == null) return OpenRefusal.wrongOwner(null);
            return provenDeleted(entry, generation) ? OpenRefusal.of(SeriesStatus.SERIES_DELETED)
                    : OpenRefusal.unconfirmed(leaderView(current));
        }
        var placement = current.get();
        if (placement.deletion() != null || (entry != null && (entry.phase() == COMMITTED || entry.phase() == PREPARED)))
            return OpenRefusal.of(SeriesStatus.MIGRATING);
        if (generation != null && !generation.equals(placement.generationId())) {
            if (provenDeleted(entry, generation)) return OpenRefusal.of(SeriesStatus.SERIES_DELETED);
            if (ownedByOther(placement)) return OpenRefusal.wrongOwner(placement.ownerNodeId());
            if (placement.state() == PlacementState.ACTIVE && entry != null && entry.phase() == ACTIVE
                    && placement.generationId().equals(entry.generationId()))
                return OpenRefusal.of(SeriesStatus.SERIES_DELETED);
            return OpenRefusal.unconfirmed(leaderView(current));
        }
        if (entry != null && !placement.generationId().equals(entry.generationId())
                && volume.storage().exists(objectKey(key))) {
            quarantine(key, entry);
            return OpenRefusal.of(SeriesStatus.QUARANTINED);
        }
        if (!placement.isOwnedBy(self)) return OpenRefusal.wrongOwner(placement.ownerNodeId());
        if (removedWithoutProof(entry, placement))
            return OpenRefusal.unconfirmed("a cópia da geração " + placement.generationId()
                    + " foi removida deste nó sem exclusão confirmada");
        if (provenDeleted(entry, placement.generationId())) return OpenRefusal.of(SeriesStatus.SERIES_DELETED);
        if (entry == null || !placement.generationId().equals(entry.generationId()))
            initialize(key, placement, Math.max(0L, writerEpoch));
        return null;
    }

    private SeriesLifecycleJournal.Entry initialEntry(String key, SeriesPlacement placement) {
        return initialEntry(key, placement, 0L);
    }

    private SeriesLifecycleJournal.Entry initialEntry(String key, SeriesPlacement placement, long writerEpoch) {
        long timestamp = clock.millis();
        if (volume.storage().exists(objectKey(key))) {
            try (var channel = volume.storage().openSeries(objectKey(key))) {
                long persisted = SeriesMetadataReader.lastUpdate(channel);
                if (persisted > 0) timestamp = persisted;
            }
        }
        var old = journal.get(key);
        long upper = SeriesLifecycleJournal.upperBound(timestamp, interval);
        if (old != null && old.phase() == QUARANTINED) upper = Math.max(upper, old.receivedThrough());
        return new SeriesLifecycleJournal.Entry(placement.generationId(), upper, ACTIVE, null, null, writerEpoch);
    }
    public void initialize(String key, SeriesPlacement placement) { journal.put(key, initialEntry(key, placement)); }

    private void initialize(String key, SeriesPlacement placement, long writerEpoch) {
        journal.put(key, initialEntry(key, placement, writerEpoch));
    }

    /** Caller holds the sorted operation locks of all series in this batch. */
    public void receipts(Collection<String> keys) { receipts(keys, Map.of()); }

    /**
     * Como {@link #receipts(Collection)}, adotando no mesmo {@code putAll} (um {@code fsync}) o {@code writerEpoch} das
     * séries de {@code adoptEpochs} que for maior que o da entrada (8.16, §3.3.1). O epoch nunca diminui: a herança do
     * journal guarda o máximo na mesma geração.
     */
    public void receipts(Collection<String> keys, Map<String, Long> adoptEpochs) {
        receipts(keys, adoptEpochs, Map.of());
    }

    /**
     * Como {@link #receipts(Collection, Map)}, criando a entrada inicial de uma série sem entrada com o placement já
     * lido pelo gate ({@link #gateWithoutEntry}) em {@code gatePlacements}, em vez de ler de novo: a geração da entrada
     * e o epoch adotado nela são os que o gate conferiu. Série sem placement no mapa é lida aqui, como antes.
     */
    public void receipts(Collection<String> keys, Map<String, Long> adoptEpochs,
            Map<String, Optional<SeriesPlacement>> gatePlacements) {
        Map<String, SeriesLifecycleJournal.Entry> updates = new LinkedHashMap<>();
        long upper = SeriesLifecycleJournal.upperBound(clock.millis(), interval);
        for (String key : keys) {
            var entry = journal.get(key);
            if (entry == null) {
                Optional<SeriesPlacement> known = gatePlacements.get(key);
                var placement = (known != null ? known : catalog.placementStrong(key))
                        .orElseThrow(() -> new IllegalStateException("no placement: " + key));
                entry = initialEntry(key, placement);
            }
            if (entry.phase() != ACTIVE) throw new IllegalStateException("series not active: " + key);
            long adopt = adoptEpochs.getOrDefault(key, 0L);
            boolean raise = adopt > entry.writerEpoch();
            if (upper > entry.receivedThrough() || journal.get(key) == null || raise)
                updates.put(key, new SeriesLifecycleJournal.Entry(entry.generationId(), Math.max(upper, entry.receivedThrough()),
                        ACTIVE, null, null, raise ? adopt : 0L));
        }
        journal.putAll(updates);
        if (!updates.isEmpty()) receiptForces.increment();
    }

    public DeleteResult prepare(DeleteControlRequest request) {
        String key = request.seriesKey(); var placement = request.placement();
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            verifyReservation(request, false);
            if (registry.isMigrating(key) || registry.isCopying(key)) return DeleteResult.of(DeleteStatus.REFUSED_MIGRATING, placement.ownerNodeId());
            var entry = journal.get(key);
            // §5.5: o dono da reserva com marca "cedida" não exclui a série (I4); como participante, segue como antes.
            if (placement.isOwnedBy(self) && custodyBlocks(entry)) {
                requestCustodyResolution(key);
                return DeleteResult.of(DeleteStatus.REFUSED_MIGRATING, placement.ownerNodeId());
            }
            if (entry != null && entry.phase() == QUARANTINED)
                return DeleteResult.error(ErrorCode.QUARANTINED, message(SeriesStatus.QUARANTINED, key));
            if (entry != null && entry.phase() == DELETED && entry.generationId().equals(placement.generationId()))
                return DeleteResult.of(DeleteStatus.DELETED, placement.ownerNodeId());
            if (entry != null && entry.phase() == ACTIVE && !placement.generationId().equals(entry.generationId())
                    && volume.storage().exists(objectKey(key))) {
                quarantine(key, entry);
                return DeleteResult.error(ErrorCode.QUARANTINED, "catalog generation differs from durable volume: " + key);
            }
            if (entry == null || !placement.generationId().equals(entry.generationId())) {
                entry = initialEntry(key, placement);
            }
            if (entry.phase() == COMMITTED || entry.phase() == DELETED || entry.phase() == FINISHED)
                return DeleteResult.of(DeleteStatus.DELETED, placement.ownerNodeId());
            if (placement.isOwnedBy(self) && entry.receivedThrough() >= placement.deletion().lastWriteBefore()) {
                return new DeleteResult(DeleteStatus.REFUSED_RECENT_WRITE, self, entry.receivedThrough(), null, null);
            }
            journal.put(key, new SeriesLifecycleJournal.Entry(placement.generationId(), entry.receivedThrough(), PREPARED, placement));
            registry.invalidateOwnership(key);
            return DeleteResult.of(DeleteStatus.DELETED, placement.ownerNodeId());
        }
    }

    private void verifyReservation(DeleteControlRequest request, boolean requireCommit) {
        var proposed = request.placement();
        var current = catalog.placementStrong(request.seriesKey()).orElseThrow(() -> new IllegalStateException("deletion reservation missing"));
        if (!current.generationId().equals(proposed.generationId()) || current.deletion() == null
                || !current.deletion().operationId().equals(proposed.deletion().operationId())
                || (requireCommit && !current.deletion().committed()))
            throw new IllegalStateException("stale deletion operation");
    }

    public DeleteResult commit(DeleteControlRequest request) {
        try (var guard = CoordinationLocks.acquire(registry.operationLock(request.seriesKey()))) {
            verifyReservation(request, true);
            var entry = journal.get(request.seriesKey());
            if (entry == null || !request.placement().generationId().equals(entry.generationId()))
                throw new IllegalStateException("local deletion preparation missing");
            if (entry.phase() != DELETED && entry.phase() != FINISHED)
                journal.put(request.seriesKey(), new SeriesLifecycleJournal.Entry(entry.generationId(), entry.receivedThrough(), COMMITTED, request.placement()));
            return DeleteResult.of(DeleteStatus.DELETED, request.placement().ownerNodeId());
        }
    }

    public DeleteResult apply(DeleteControlRequest request) {
        String key = request.seriesKey();
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            verifyReservation(request, true);
            var entry = journal.get(key);
            if (entry == null || !request.placement().generationId().equals(entry.generationId())
                    || (entry.phase() != COMMITTED && entry.phase() != DELETED && entry.phase() != FINISHED))
                throw new IllegalStateException("local deletion commit missing");
            if (entry.phase() != DELETED && entry.phase() != FINISHED) {
                registry.closeForDeletion(key);
                volume.storage().delete(objectKey(key));
                registry.recordObjectWrite(key);
                if (volume.storage().exists(objectKey(key))) throw new IllegalStateException("series still exists after delete");
                journal.put(key, new SeriesLifecycleJournal.Entry(entry.generationId(), entry.receivedThrough(), DELETED, request.placement()));
                if (request.placement().isOwnedBy(self)) {
                    deleted.increment();
                    LOG.info("NGRRD_SERIES_DELETED série=" + key + " dono=" + self);
                }
            }
            registry.invalidateOwnership(key);
            return DeleteResult.of(DeleteStatus.DELETED, request.placement().ownerNodeId());
        }
    }

    public DeleteResult abort(DeleteControlRequest request) {
        String key = request.seriesKey();
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            var entry = journal.get(key);
            if (entry == null || entry.phase() != PREPARED || !entry.generationId().equals(request.placement().generationId())
                    || !entry.placement().deletion().operationId().equals(request.placement().deletion().operationId()))
                return DeleteResult.of(DeleteStatus.NOT_FOUND, self);
            var current = catalog.placementStrong(key);
            if (current.isPresent() && current.get().deletion() != null) throw new IllegalStateException("reservation not cancelled");
            journal.put(key, new SeriesLifecycleJournal.Entry(entry.generationId(), entry.receivedThrough(), ACTIVE, null));
            registry.invalidateOwnership(key);
            return DeleteResult.of(DeleteStatus.NOT_FOUND, self);
        }
    }

    public DeleteResult finish(DeleteControlRequest request) {
        String key = request.seriesKey();
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            var entry = journal.get(key);
            if (entry != null && entry.phase() == DELETED && entry.generationId().equals(request.placement().generationId())
                    && entry.placement() != null && entry.placement().deletion() != null
                    && entry.placement().deletion().operationId().equals(request.placement().deletion().operationId()))
                journal.put(key, new SeriesLifecycleJournal.Entry(entry.generationId(), entry.receivedThrough(), FINISHED, entry.placement()));
            registry.invalidateOwnership(key);
            return DeleteResult.of(DeleteStatus.DELETED, self);
        }
    }

    /** Custódia válida com marca ou com reivindicação de holder: informação que ADOPT/PURGE apagariam (N6). */
    private static boolean carriesCustody(SeriesLifecycleJournal.Entry entry) {
        return entry != null && entry.custodyValid()
                && (entry.custody().cededTag() != 0L || entry.custody().inTag() != 0L);
    }

    public ReconcileResponse reconcile(ReconcileRequest request, ClusterRpc rpc) {
        Map<String, String> results = new LinkedHashMap<>(); long bytes = 0;
        for (String object : volume.storage().list(SeriesObjectKeys.prefixWithSlash(prefix))) {
            var keyOpt = SeriesObjectKeys.seriesKeyOf(object, prefix);
            if (keyOpt.isEmpty() || (request.seriesKey() != null && !request.seriesKey().equals(keyOpt.get()))) continue;
            String key = keyOpt.get();
            try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
                if (!inspect(key).quarantined()) continue;
                try (var channel = volume.storage().openSeries(object)) { bytes += channel.size(); }
                if (request.action() == ReconcileRequest.Action.REPORT) { results.put(key, "QUARANTINED"); continue; }
                // N6 (§5.10): ADOPT e PURGE não apagam em silêncio uma marca ou uma reivindicação de custódia; a saída é
                // ngrrd-admin custody.
                if (carriesCustody(journal.get(key))) { results.put(key, "REFUSED_CUSTODY"); continue; }
                var current = catalog.placementStrong(key);
                if (request.action() == ReconcileRequest.Action.ADOPT && current.isPresent()
                        && current.get().isOwnedBy(self) && current.get().state() == PlacementState.ACTIVE
                        && current.get().deletion() == null && !registry.isMigrating(key) && !registry.isCopying(key)) {
                    initialize(key, current.get());
                    registry.invalidateOwnership(key);
                    results.put(key, "ADOPTED");
                    continue;
                }
                boolean confirmedOtherCopy = false;
                if (request.action() == ReconcileRequest.Action.PURGE && current.isPresent()
                        && !current.get().isOwnedBy(self) && current.get().state() == PlacementState.ACTIVE
                        && current.get().deletion() == null) {
                    confirmedOtherCopy = rpc.call(NodeId.of(current.get().ownerNodeId()), Commands.SERIES_EXISTS,
                            new SeriesExistsRequest(key), SeriesExistsResponse.class).exists();
                    // A failed or changed authoritative placement never authorizes local collection.
                    confirmedOtherCopy &= current.equals(catalog.placementStrong(key));
                }
                if ((current.isPresent() && !confirmedOtherCopy) || registry.isMigrating(key) || registry.isCopying(key)) {
                    results.put(key, "REFUSED_PLACED_OR_MIGRATING"); continue;
                }
                if (request.action() == ReconcileRequest.Action.PURGE) {
                    registry.closeForDeletion(key);
                    volume.storage().delete(object);
                    registry.recordObjectWrite(key);
                    if (volume.storage().exists(object)) throw new IllegalStateException("orphan still exists");
                    var old = journal.get(key);
                    journal.put(key, new SeriesLifecycleJournal.Entry(old.generationId(), old.receivedThrough(), DELETED, null));
                    results.put(key, "PURGED");
                } else {
                    NodeId leader = rpc.leaderId().orElseThrow(() -> new IllegalStateException("no leader"));
                    PlaceResponse placed = rpc.call(leader, Commands.PLACE,
                            new PlaceRequest(key, null, self, null, null, true), PlaceResponse.class);
                    if (placed.status() != SeriesStatus.OK || !placed.placement().isOwnedBy(self)) {
                        results.put(key, "REFUSED_PLACEMENT"); continue;
                    }
                    initialize(key, placed.placement());
                    registry.invalidateOwnership(key);
                    results.put(key, "ADOPTED");
                }
            } catch (RuntimeException e) { results.put(key, "ERROR: " + e.getMessage()); }
        }
        return new ReconcileResponse(results, bytes);
    }
}
