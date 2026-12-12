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

import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindRequest;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.GroupReport;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.JournalConsistency;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse.State;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.definition.NgrrdDefinition;
import dev.nishisan.utils.oss.format.DefinitionHash;
import dev.nishisan.utils.oss.format.SeriesFileCodec;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import dev.nishisan.utils.oss.format.SeriesHeader;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Trabalho de vinculação em lote das séries sem vínculo de definição deste nó (8.17, §7.5).
 *
 * <p>Roda numa thread própria e percorre, uma vez, as entradas {@code ACTIVE} do journal sem definição e sem vínculo
 * pendente no {@link BindingCommitter} ({@link SeriesLifecycleJournal#forEachUnboundActive}, o predicado da métrica
 * {@code definitions.unboundSeries} sem descontar as entradas de séries que o nó não guarda). Em lotes de até
 * {@value #LOOKUP_BATCH} chaves, confirma no líder ({@code ngrrd.catalog.lookup}) o placement de cada série, escolhe o
 * candidato pela regra de §7.2, lê o cabeçalho fixo do objeto fora do stripe e grava pelo
 * {@link SeriesHandleRegistry#bindColdDefinition}, que reconfere tudo sob o stripe. Depois, confere o journal contra
 * o volume (passo 7), sem mudar nada.</p>
 *
 * <p>A série não é aberta e a época da cerca não muda (D15). O estado do trabalho é só em memória: um restart o perde,
 * e a operação é idempotente.</p>
 */
public final class DefinitionBindJob {
    private static final Logger LOGGER = Logger.getLogger(DefinitionBindJob.class.getName());

    /** Chaves por consulta ao líder. */
    static final int LOOKUP_BATCH = 2000;
    /** Espera máxima pelos commits em grupo dos vínculos de um lote. */
    static final Duration COMMIT_WAIT = Duration.ofMinutes(2);

    /** Consulta do placement no líder; lança {@link RuntimeException} em qualquer falha. */
    @FunctionalInterface
    public interface LeaderLookup {
        /**
         * @return placement de cada chave achada no líder; chave ausente = sem placement
         */
        Map<String, SeriesPlacement> placements(List<String> seriesKeys);
    }

    /** Contadores do nó acumulados por todos os trabalhos ({@code definitions.bindJob.bound|skipped}). */
    interface Counters {
        void bound();

        void skipped();
    }

    /**
     * YAML candidato já lido e conferido.
     *
     * @param hash         SHA-256 do YAML
     * @param name         {@code metadata.name}
     * @param geometryId   id da geometria ({@link GeometryDescriptor#id()})
     * @param geometryHash hash da geometria, o que o cabeçalho do objeto guarda
     */
    record Candidate(String hash, String yaml, String name, String geometryId, byte[] geometryHash) {
    }

    /** Série enumerada: chave e geração da entrada {@code ACTIVE}. */
    private record Item(String key, String generationId) {
    }

    /** Grupo do relatório: {@code (definitionName, geometryId)} do placement. */
    private record GroupKey(String definitionName, String geometryId) {
    }

    /** Acumulador de um grupo; só sob {@link #reportLock}. */
    private static final class GroupAcc {
        private final Map<String, Long> outcomes = new TreeMap<>();
        private final List<String> candidateHashes;
        private final List<String> sampleKeys = new ArrayList<>();

        private GroupAcc(List<String> candidateHashes) {
            this.candidateHashes = candidateHashes;
        }
    }

    /** Vínculo submetido ao committer, à espera do commit em grupo. */
    private record PendingCommit(String key, GroupKey group, CompletableFuture<Void> commit) {
    }

    private final String jobId;
    private final String nodeId;
    private final SeriesHandleRegistry registry;
    private final SeriesLifecycleJournal journal;
    private final BindingCommitter committer;
    private final BlobVolume volume;
    private final String seriesObjectPrefix;
    private final LeaderLookup leaderLookup;
    private final List<Candidate> candidates;
    private final boolean confirm;
    private final boolean allowMissingName;
    private final int seriesPerSecond;
    private final String requestedBy;
    private final Counters counters;

    private final AtomicLong total = new AtomicLong();
    private final AtomicLong processed = new AtomicLong();
    private final ReentrantLock reportLock = new ReentrantLock();
    private final Map<String, Long> outcomes = new TreeMap<>();
    private final Map<GroupKey, GroupAcc> groups = new LinkedHashMap<>();
    private volatile String state = State.RUNNING;
    private volatile String message;
    private volatile JournalConsistency journalConsistency;
    private volatile boolean cancelRequested;
    private long nextSlotNanos;
    /**
     * Gancho <strong>só para teste</strong>: roda na conferência do journal contra o volume, entre as duas leituras e a
     * reconferência das divergências. Nulo em produção.
     */
    volatile Runnable beforeConsistencyRecheck;
    /**
     * Gancho <strong>só para teste</strong>: recebe cada chave visitada pelos três laços da conferência, depois da
     * checagem do cancelamento. Nulo em produção.
     */
    volatile Consumer<String> onConsistencyKey;

    DefinitionBindJob(String jobId, String nodeId, SeriesHandleRegistry registry, BindingCommitter committer,
            BlobVolume volume, String seriesObjectPrefix, LeaderLookup leaderLookup, List<Candidate> candidates,
            DefinitionBindRequest request, Counters counters) {
        this.jobId = Objects.requireNonNull(jobId, "jobId");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.journal = Objects.requireNonNull(registry.lifecycle(), "lifecycle").journal();
        this.committer = Objects.requireNonNull(committer, "committer");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.seriesObjectPrefix = Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        this.leaderLookup = Objects.requireNonNull(leaderLookup, "leaderLookup");
        this.candidates = List.copyOf(candidates);
        this.confirm = request.confirm();
        this.allowMissingName = request.allowMissingName();
        this.seriesPerSecond = request.effectiveSeriesPerSecond();
        this.requestedBy = request.requestedBy();
        this.counters = Objects.requireNonNull(counters, "counters");
    }

    // ------------------------------------------------------------------ validação (§7.5, passo 1)

    /** Pedido recusado na validação, com a mensagem do {@code ERROR}. */
    static final class InvalidRequestException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        InvalidRequestException(String message) {
            super(message);
        }
    }

    /**
     * Valida um {@code START} e lê os YAMLs: limites de §7.4, YAML legível com nome e geometria, sem duplicata, e
     * {@code stored + novos <= maxEntries} no repositório.
     *
     * @throws InvalidRequestException com o motivo da recusa
     */
    static List<Candidate> validate(DefinitionBindRequest request, DefinitionStore store) {
        Objects.requireNonNull(store, "store");
        List<String> yamls = request.yamls();
        if (yamls.isEmpty()) throw new InvalidRequestException("nenhum YAML no pedido");
        if (yamls.size() > DefinitionBindRequest.MAX_YAMLS)
            throw new InvalidRequestException("YAMLs demais: " + yamls.size() + " (máximo "
                    + DefinitionBindRequest.MAX_YAMLS + ")");
        int rate = request.effectiveSeriesPerSecond();
        if (rate < DefinitionBindRequest.MIN_SERIES_PER_SECOND || rate > DefinitionBindRequest.MAX_SERIES_PER_SECOND)
            throw new InvalidRequestException("maxSeriesPerSecond fora da faixa ["
                    + DefinitionBindRequest.MIN_SERIES_PER_SECOND + ", " + DefinitionBindRequest.MAX_SERIES_PER_SECOND
                    + "]: " + request.maxSeriesPerSecond());
        long totalBytes = 0;
        List<Candidate> parsed = new ArrayList<>(yamls.size());
        Set<String> hashes = new HashSet<>();
        int newHashes = 0;
        for (int i = 0; i < yamls.size(); i++) {
            String yaml = yamls.get(i);
            if (yaml == null || yaml.isBlank()) throw new InvalidRequestException("YAML " + i + " vazio");
            int bytes = yaml.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > store.maxYamlBytes())
                throw new InvalidRequestException("YAML " + i + " com " + bytes + " bytes passa de "
                        + "ngrrd.definitions.maxYamlBytes=" + store.maxYamlBytes());
            totalBytes += bytes;
            if (totalBytes > DefinitionBindRequest.MAX_TOTAL_YAML_BYTES)
                throw new InvalidRequestException("YAMLs somam mais de " + DefinitionBindRequest.MAX_TOTAL_YAML_BYTES
                        + " bytes");
            Candidate candidate = parse(i, yaml);
            if (!hashes.add(candidate.hash()))
                throw new InvalidRequestException("YAML " + i + " duplicado (hash " + candidate.hash() + ")");
            if (store.meta(candidate.hash()).isEmpty()) newHashes++;
            parsed.add(candidate);
        }
        if ((long) store.stored() + newHashes > store.maxEntries())
            throw new InvalidRequestException("repositório de definições cheio: stored=" + store.stored() + " novos="
                    + newHashes + " maxEntries=" + store.maxEntries());
        return parsed;
    }

    private static Candidate parse(int index, String yaml) {
        try {
            NgrrdDefinition definition = NgrrdYamlLoader.parse(yaml, System::getenv);
            SeriesGeometry geometry = new SeriesGeometry(definition);
            String name = definition.metadata().name();
            if (name == null || name.isBlank()) throw new InvalidRequestException("YAML " + index + " sem metadata.name");
            return new Candidate(DefinitionHash.hex(yaml), yaml, name, GeometryDescriptor.from(geometry).id(),
                    geometry.geometryHash());
        } catch (InvalidRequestException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new InvalidRequestException("YAML " + index + " ilegível: " + e.getMessage());
        }
    }

    // ------------------------------------------------------------------ execução

    /** Identificador do trabalho. */
    public String jobId() {
        return jobId;
    }

    /** Indica se o trabalho ainda roda. */
    public boolean running() {
        return State.RUNNING.equals(state);
    }

    /** Pede o cancelamento: o trabalho para entre duas séries e termina {@code CANCELLED}, sem a conferência. */
    void cancel() {
        cancelRequested = true;
    }

    /** Corpo do trabalho, na thread dele. */
    void run() {
        String outcomeState = State.FAILED;
        try {
            List<Item> items = enumerate();
            total.set(items.size());
            logJob("start", null);
            nextSlotNanos = System.nanoTime();
            for (int from = 0; from < items.size() && !cancelRequested; from += LOOKUP_BATCH) {
                processLot(items.subList(from, Math.min(items.size(), from + LOOKUP_BATCH)));
            }
            JournalConsistency consistency = cancelRequested ? null : checkJournalAgainstVolume();
            if (consistency == null || cancelRequested) {
                outcomeState = State.CANCELLED;
            } else {
                journalConsistency = consistency;
                outcomeState = State.DONE;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            message = "interrompido";
            outcomeState = State.CANCELLED;
        } catch (RuntimeException e) {
            message = e.getClass().getSimpleName() + ": " + e.getMessage();
            LOGGER.log(Level.WARNING, "Falha no trabalho de vinculação " + jobId + " do nó " + nodeId, e);
        } finally {
            state = outcomeState;
            logAmbiguousGroups();
            logJob("end", journalConsistency);
        }
    }

    /** Passo 2: uma passada pelo journal, sem as chaves com vínculo pendente no committer; ordem por chave. */
    private List<Item> enumerate() {
        List<Item> items = new ArrayList<>();
        journal.forEachUnboundActive((key, entry) -> {
            if (committer.pendingDefinition(key, entry.generationId()).isEmpty()) {
                items.add(new Item(key, entry.generationId()));
            }
        });
        items.sort(Comparator.comparing(Item::key));
        return items;
    }

    /** Passos 3 a 6 para um lote: placement no líder, decisão por série e espera dos commits do lote. */
    private void processLot(List<Item> lot) throws InterruptedException {
        Map<String, SeriesPlacement> placements;
        try {
            placements = leaderLookup.placements(lot.stream().map(Item::key).toList());
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Trabalho de vinculação " + jobId + ": consulta ao líder falhou para um lote de "
                    + lot.size() + " séries; elas saem como ERROR", e);
            for (Item item : lot) record(item.key(), new GroupKey(null, null), Outcome.ERROR);
            return;
        }
        List<PendingCommit> commits = new ArrayList<>();
        for (Item item : lot) {
            if (cancelRequested) break;
            pace();
            if (cancelRequested) break;
            processOne(item, placements.get(item.key()), commits);
        }
        awaitCommits(commits);
    }

    /** Passos 3 a 5 para uma série. */
    private void processOne(Item item, SeriesPlacement placement, List<PendingCommit> commits) {
        GroupKey group = placement == null ? new GroupKey(null, null)
                : new GroupKey(placement.definitionName(), placement.geometryId());
        String outcome;
        try {
            outcome = decide(item, placement, group, commits);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Trabalho de vinculação " + jobId + ": falha na série " + item.key(), e);
            outcome = Outcome.ERROR;
        }
        if (outcome != null) record(item.key(), group, outcome);
    }

    /**
     * Desfecho da série, ou {@code null} quando o vínculo foi submetido e o desfecho sai da espera do commit, ou quando
     * o cancelamento chegou antes da gravação e a série não conta como processada.
     */
    private String decide(Item item, SeriesPlacement placement, GroupKey group, List<PendingCommit> commits) {
        if (placement == null) return Outcome.NOT_OWNER;
        if (placement.deletion() != null) return Outcome.BUSY;
        if (placement.state() == PlacementState.MIGRATING) {
            return nodeId.equals(placement.ownerNodeId()) || nodeId.equals(placement.targetNodeId())
                    ? Outcome.BUSY : Outcome.NOT_OWNER;
        }
        if (placement.state() != PlacementState.ACTIVE || !placement.isOwnedBy(nodeId)
                || !item.generationId().equals(placement.generationId())) {
            return Outcome.NOT_OWNER;
        }
        String objectKey = SeriesObjectKeys.objectKey(seriesObjectPrefix, item.key());
        if (!volume.storage().exists(objectKey)) return Outcome.OBJECT_MISSING;
        if (placement.definitionName() == null && !allowMissingName) return Outcome.UNKNOWN_NAME;
        List<Candidate> matching = candidatesFor(group);
        if (matching.isEmpty()) return Outcome.NO_CANDIDATE;
        if (matching.size() > 1) return Outcome.AMBIGUOUS;
        Candidate candidate = matching.get(0);
        Optional<byte[]> section = volume.storage().seriesStaticSection(objectKey);
        if (section.isEmpty()) return Outcome.OBJECT_MISSING;
        SeriesHeader header = SeriesFileCodec.decodeFixedHeader(section.get());
        if (!Arrays.equals(header.definitionHash(), candidate.geometryHash())) return Outcome.GEOMETRY_MISMATCH;
        SeriesHandleRegistry.ColdBind bind = registry.bindColdDefinition(item.key(), objectKey, item.generationId(),
                candidate.hash(), candidate.yaml(), candidate.name(), candidate.geometryId(), confirm,
                () -> cancelRequested);
        if (bind.cancelled()) return null;
        if (Outcome.BOUND.equals(bind.outcome()) && bind.commit() != null) {
            commits.add(new PendingCommit(item.key(), group, bind.commit()));
            return null;
        }
        return bind.outcome();
    }

    /**
     * Candidatos do grupo (§7.2): mesmo {@code definitionName} e {@code geometryId} do placement; sem nome, com
     * {@code --allow-missing-name}, só pelo {@code geometryId}. Placement sem {@code geometryId} não tem candidato.
     */
    private List<Candidate> candidatesFor(GroupKey group) {
        if (group.geometryId() == null) return List.of();
        List<Candidate> matching = new ArrayList<>(1);
        for (Candidate candidate : candidates) {
            if (candidate.geometryId().equals(group.geometryId())
                    && (group.definitionName() == null || candidate.name().equals(group.definitionName()))) {
                matching.add(candidate);
            }
        }
        return matching;
    }

    /** Espera os commits em grupo do lote, fora do stripe. Vínculo descartado pelo committer sai {@code BUSY}. */
    private void awaitCommits(List<PendingCommit> commits) throws InterruptedException {
        long deadline = System.nanoTime() + COMMIT_WAIT.toNanos();
        for (PendingCommit pending : commits) {
            String outcome;
            try {
                pending.commit().get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                outcome = Outcome.BOUND;
            } catch (ExecutionException e) {
                outcome = e.getCause() instanceof BindingCommitter.StaleBindingException ? Outcome.BUSY : Outcome.ERROR;
                LOGGER.log(Level.FINE, "Trabalho de vinculação " + jobId + ": commit do vínculo de " + pending.key()
                        + " não ficou durável", e.getCause());
            } catch (TimeoutException e) {
                outcome = Outcome.ERROR;
                LOGGER.log(Level.FINE, "Trabalho de vinculação " + jobId + ": commit do vínculo de " + pending.key()
                        + " passou de " + COMMIT_WAIT);
            }
            record(pending.key(), pending.group(), outcome);
        }
    }

    /** Passo 6: limitador de séries por segundo, entre as séries. */
    private void pace() {
        long interval = 1_000_000_000L / seriesPerSecond;
        long now = System.nanoTime();
        long wait = nextSlotNanos - now;
        while (wait > 0 && !cancelRequested) {
            try {
                Thread.sleep(Duration.ofNanos(Math.min(wait, 100_000_000L)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                cancelRequested = true;
                message = "interrompido";
                return;
            }
            now = System.nanoTime();
            wait = nextSlotNanos - now;
        }
        nextSlotNanos = Math.max(nextSlotNanos, now) + interval;
    }

    private void record(String key, GroupKey group, String outcome) {
        reportLock.lock();
        try {
            outcomes.merge(outcome, 1L, Long::sum);
            GroupAcc acc = groups.computeIfAbsent(group, g -> new GroupAcc(
                    candidatesFor(g).stream().map(Candidate::hash).sorted().toList()));
            acc.outcomes.merge(outcome, 1L, Long::sum);
            if (acc.sampleKeys.size() < DefinitionBindResponse.MAX_SAMPLE_KEYS) acc.sampleKeys.add(key);
            processed.incrementAndGet();
        } finally {
            reportLock.unlock();
        }
        if (confirm && Outcome.BOUND.equals(outcome)) counters.bound();
        else counters.skipped();
    }

    // ------------------------------------------------------------------ conferência do journal (§7.5, passo 7)

    /**
     * Compara as chaves de série do volume com as entradas {@code ACTIVE} do journal e reconfere cada divergência uma
     * vez (journal e volume de novo) antes de contá-la. Só relata. Observa o cancelamento entre as chaves.
     *
     * @return a conferência, ou {@code null} se o trabalho foi cancelado durante ela
     */
    private JournalConsistency checkJournalAgainstVolume() {
        Consumer<String> visited = onConsistencyKey;
        Set<String> volumeKeys = new HashSet<>();
        for (String objectKey : volume.storage().list(SeriesObjectKeys.prefixWithSlash(seriesObjectPrefix))) {
            if (cancelRequested) return null;
            if (visited != null) visited.accept(objectKey);
            SeriesObjectKeys.seriesKeyOf(objectKey, seriesObjectPrefix).ifPresent(volumeKeys::add);
        }
        Set<String> activeKeys = journal.activeKeys();
        List<String> volumeOnly = new ArrayList<>();
        for (String key : volumeKeys) {
            if (!activeKeys.contains(key)) volumeOnly.add(key);
        }
        List<String> journalOnly = new ArrayList<>();
        for (String key : activeKeys) {
            if (!volumeKeys.contains(key)) journalOnly.add(key);
        }
        Runnable hook = beforeConsistencyRecheck;
        if (hook != null) hook.run();
        // As duas leituras não são atômicas: só conta a divergência que continua na reconferência.
        List<String> withoutEntry = new ArrayList<>();
        for (String key : volumeOnly) {
            if (cancelRequested) return null;
            if (visited != null) visited.accept(key);
            if (!isActive(key) && objectExists(key)) withoutEntry.add(key);
        }
        List<String> withoutSeries = new ArrayList<>();
        for (String key : journalOnly) {
            if (cancelRequested) return null;
            if (visited != null) visited.accept(key);
            if (isActive(key) && !objectExists(key)) withoutSeries.add(key);
        }
        withoutEntry.sort(null);
        withoutSeries.sort(null);
        return new JournalConsistency(withoutEntry.size(), sample(withoutEntry), withoutSeries.size(),
                sample(withoutSeries));
    }

    private boolean isActive(String key) {
        SeriesLifecycleJournal.Entry entry = journal.get(key);
        return entry != null && entry.phase() == SeriesLifecycleJournal.Phase.ACTIVE;
    }

    private boolean objectExists(String key) {
        return volume.storage().exists(SeriesObjectKeys.objectKey(seriesObjectPrefix, key));
    }

    private static List<String> sample(List<String> keys) {
        return List.copyOf(keys.subList(0, Math.min(keys.size(), DefinitionBindResponse.MAX_SAMPLE_KEYS)));
    }

    // ------------------------------------------------------------------ relatório e logs

    /** Estado e relatório do trabalho agora. */
    DefinitionBindResponse snapshot() {
        reportLock.lock();
        try {
            List<GroupReport> reports = new ArrayList<>(groups.size());
            groups.forEach((key, acc) -> reports.add(new GroupReport(key.definitionName(), key.geometryId(),
                    acc.outcomes, acc.candidateHashes, acc.sampleKeys)));
            reports.sort(Comparator.comparing(GroupReport::definitionName, Comparator.nullsFirst(String::compareTo))
                    .thenComparing(GroupReport::geometryId, Comparator.nullsFirst(String::compareTo)));
            String current = state;
            return new DefinitionBindResponse(SeriesStatus.OK, message, jobId, current, total.get(), processed.get(),
                    outcomes, reports, State.RUNNING.equals(current) ? null : journalConsistency);
        } finally {
            reportLock.unlock();
        }
    }

    private long count(String outcome) {
        reportLock.lock();
        try {
            return outcomes.getOrDefault(outcome, 0L);
        } finally {
            reportLock.unlock();
        }
    }

    private void logJob(String phase, JournalConsistency consistency) {
        long bound = count(Outcome.BOUND);
        long ambiguous = count(Outcome.AMBIGUOUS);
        long noCandidate = count(Outcome.NO_CANDIDATE);
        long others = processed.get() - bound - ambiguous - noCandidate;
        LOGGER.warning("NGRRD_DEFINITION_BIND_JOB nodeId=" + nodeId + " jobId=" + jobId + " fase=" + phase
                + " confirm=" + confirm + " total=" + total.get() + " bound=" + bound + " ambiguous=" + ambiguous
                + " noCandidate=" + noCandidate + " outros=" + others
                + " semEntrada=" + (consistency == null ? "-" : consistency.seriesWithoutEntry())
                + " entradaSemSerie=" + (consistency == null ? "-" : consistency.activeEntriesWithoutSeries())
                + " requestedBy=" + requestedBy + ("end".equals(phase) ? " estado=" + state : ""));
    }

    private void logAmbiguousGroups() {
        reportLock.lock();
        try {
            groups.forEach((key, acc) -> {
                Long series = acc.outcomes.get(Outcome.AMBIGUOUS);
                if (series != null && series > 0) {
                    LOGGER.warning("NGRRD_DEFINITION_BIND_AMBIGUOUS nome=" + key.definitionName() + " geometryId="
                            + key.geometryId() + " candidatos=" + acc.candidateHashes + " séries=" + series);
                }
            });
        } finally {
            reportLock.unlock();
        }
    }
}
