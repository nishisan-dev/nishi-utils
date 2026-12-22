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

package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.CloseBudget;
import dev.nishisan.utils.oss.cluster.node.CustodyFenceStore;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.node.SeriesHandleRegistry;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleService;
import dev.nishisan.utils.oss.cluster.node.StagedClose;
import dev.nishisan.utils.oss.cluster.node.WriterFencing;
import dev.nishisan.utils.oss.definition.ObjectNaming;
import dev.nishisan.utils.oss.storage.StorageKey;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.CustodyOutcome;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseRequest;
import dev.nishisan.utils.oss.cluster.protocol.CustodyReleaseResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateChunkRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigratePatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateCommitRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigratePrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCustodyResponse;
import dev.nishisan.utils.oss.cluster.rpc.CancellableRpc;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Executa, no nó, os dois lados do protocolo de migração de uma série
 * ({@link Commands#MIGRATION_COMMANDS}): origem ({@link Role#SOURCE}, que lê a
 * imagem do volume local e a transfere em chunks) e destino ({@link Role#TARGET},
 * que acumula os chunks e ativa a cópia após validar o SHA-256).
 *
 * <p>Estado por migração (chave {@code migrationId}, não {@code seriesKey}: os
 * dois lados de uma mesma migração guardam entradas independentes, um em papel
 * {@code SOURCE} e outro em {@code TARGET}) em {@link #states}, sujeito a
 * varredura periódica ({@link #sweepExpiredStates(Duration)}) — entradas fora de
 * {@link MigratePhase#STARTED}/{@link MigratePhase#TRANSFERRING} (isto é, que já
 * chegaram a um resultado) expiram depois de um TTL: a origem só precisa da
 * entrada até {@code MIGRATE_FINISH} chegar (ou nunca chegar — nesse caso a
 * cópia órfã é responsabilidade do reconciliador do M4, não deste mapa em
 * memória) e o destino só até o próximo ciclo de rebalanceamento decidir o que
 * fazer com a série.</p>
 */
public final class MigrationExecutor extends RequestHandlerSupport implements StagedClose {

    private static final Logger LOGGER = Logger.getLogger(MigrationExecutor.class.getName());
    /** Espera máxima do {@link #close()} pelas transferências em curso. */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /** Papel deste nó numa migração específica. */
    public enum Role {
        /** Este nó é o dono atual da série, lendo a imagem e enviando os chunks. */
        SOURCE,
        /** Este nó é o destino, acumulando os chunks recebidos. */
        TARGET
    }

    /** Fase de uma migração, do ponto de vista de um dos dois lados. */
    public enum MigratePhase {
        /** {@code MIGRATE_START} aceito; a transferência ainda não começou de fato. */
        STARTED,
        /** Chunks em trânsito (origem) ou sendo recebidos (destino). */
        TRANSFERRING,
        /** SHA-256 confirmado; a cópia no destino está ativa. */
        COMMITTED,
        /** A migração falhou (transporte, hash divergente, ou erro de aplicação). */
        FAILED,
        /** A migração foi abortada explicitamente pelo coordenador. */
        ABORTED,
        /** ({@code SOURCE} apenas) {@code MIGRATE_FINISH} processado: cópia local apagada. */
        FINISHED
    }

    /**
     * Estado local (de um dos dois lados) de uma migração em curso ou concluída.
     *
     * @param storageKey chave física do objeto no {@code BlobStorage} (ex.: {@code series/<seriesKey>.ngrr})
     *                   — resolvida pela origem a partir do prefixo configurado no nó; {@code null} até
     *                   ser conhecida (origem: desde {@code MIGRATE_START}; destino: só a partir do
     *                   {@code MIGRATE_COMMIT}, que é a primeira mensagem a carregá-la)
     */
    public record MigrationState(String seriesKey, String migrationId, Role role, MigratePhase phase,
            int chunksReceived, int chunksExpected, long bytes, String sha256Hex, String storageKey, String message,
            long updatedAtMs) {
    }

    /** Contagem de migrações concluídas com sucesso, por papel, ainda presentes em {@link #states}. */
    public record ExecutorMetrics(long migrationsIn, long migrationsOut) {
    }

    private final SeriesHandleRegistry registry;
    private final BlobVolume volume;
    private final ClusterRpc rpc;
    /** RPCs da origem que o {@link #close()} pode acordar; o commit usa {@link #rpc} (ver {@link #transfer}). */
    private final CancellableRpc cancellableRpc;
    private final CatalogView catalog;
    private final NodeId self;
    private final ObjectNaming objectNaming;
    private final long migrationChunkBytes;
    private final long maxSeriesBytes;
    /** Cota dura deste nó como destino ({@code ngrrd.quota.*}, issue #167 item 3); {@code 0} = sem limite. */
    private final long quotaMaxSeries;
    private final long quotaMaxBytes;
    private final Clock clock;
    private final MigrationBandwidth bandwidth;
    private final ExecutorService transferExecutor;
    private volatile Duration closeTimeout = CLOSE_TIMEOUT;
    private volatile boolean closed;
    /** Se a espera do {@link #closeWithin(CloseBudget)} já foi feita. */
    private volatile boolean closeAwaited;

    // Shared with OPEN and physical metadata inspection; transfers release it before network chunks.
    private Object seriesLock(String seriesKey) {
        return registry.operationLock(seriesKey);
    }

    private final ConcurrentMap<String, MigrationState> states = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, StagingBuffer> staging = new ConcurrentHashMap<>();

    /**
     * Custódia do destino lida no {@code MIGRATE_PREPARE}, por {@code migrationId} (8.16.0, §3.1). Ausente (ou sem
     * época) = destino sem a capacidade: a migração segue sem marca e o commit vai sem custódia.
     */
    private record PeerCustody(long epoch, long seq) {
        boolean capable() {
            return epoch != 0L;
        }
    }

    private final ConcurrentMap<String, PeerCustody> peerCustody = new ConcurrentHashMap<>();
    /** Resolvedor e limpeza do abort da custódia (8.16.0); {@code null} sem a custódia ligada. */
    private volatile CustodyWorker custodyWorker;
    /** Prazo da releitura de {@code {eB, sB}} antes do corte (E7): {@code placementInspectTimeout} do nó. */
    private volatile Duration custodyReadTimeout = Duration.ofSeconds(2);
    /** Pontos de intercepção da custódia, só para testes de intercalação. */
    private volatile CustodyHooks custodyHooks = CustodyHooks.NONE;
    private final LongAdder cededCount = new LongAdder();
    private final LongAdder finishIdentityMismatches = new LongAdder();
    private final LongAdder commitRestores = new LongAdder();

    /**
     * Pontos de intercepção da custódia (8.16.0), usados só pelos testes de intercalação determinística. Não é API
     * estável.
     */
    public interface CustodyHooks {
        /** Na origem, logo depois do PREPARE responder e antes de retomar o stripe (janela do D4). */
        default void afterPrepare(String seriesKey, String migrationId) {
        }

        /** Na origem, com a marca durável e antes de enviar o {@code MIGRATE_COMMIT} (ponto F1). */
        default void afterCede(String seriesKey, String migrationId) {
        }

        /** No destino, entre a troca do objeto e a gravação do journal do commit-in (Q1/D2). */
        default void afterCommitSwap(String seriesKey, String migrationId) {
        }

        CustodyHooks NONE = new CustodyHooks() {
        };
    }

    /** Liga o resolvedor e a limpeza do abort da custódia (8.16.0). */
    public void custodyWorker(CustodyWorker worker) {
        this.custodyWorker = worker;
    }

    /** Prazo da releitura da custódia do destino antes do corte ({@code placementInspectTimeout}, E7). */
    public void custodyReadTimeout(Duration timeout) {
        this.custodyReadTimeout = Objects.requireNonNull(timeout, "timeout");
    }

    /** Gancho de teste: pontos de intercepção da custódia. */
    public void custodyHooks(CustodyHooks hooks) {
        this.custodyHooks = Objects.requireNonNull(hooks, "hooks");
    }

    public MigrationExecutor(Transport transport, SeriesHandleRegistry registry, BlobVolume volume, ClusterRpc rpc,
            CatalogView catalog, NodeId self, long migrationChunkBytes, long maxSeriesBytes, Clock clock) {
        this(transport, registry, volume, rpc, catalog, self, "series", migrationChunkBytes, maxSeriesBytes, clock);
    }

    /** Uses the node's naming contract, including for series never opened in this process. */
    public MigrationExecutor(Transport transport, SeriesHandleRegistry registry, BlobVolume volume, ClusterRpc rpc,
            CatalogView catalog, NodeId self, String seriesObjectPrefix, long migrationChunkBytes,
            long maxSeriesBytes, Clock clock) {
        this(transport, registry, volume, rpc, catalog, self, seriesObjectPrefix, migrationChunkBytes,
                maxSeriesBytes, MigrationBandwidth.DEFAULT_BYTES_PER_SECOND, clock);
    }

    /** Uses an aggregate byte budget for all outgoing transfers on this node. */
    public MigrationExecutor(Transport transport, SeriesHandleRegistry registry, BlobVolume volume, ClusterRpc rpc,
            CatalogView catalog, NodeId self, String seriesObjectPrefix, long migrationChunkBytes,
            long maxSeriesBytes, long migrationBytesPerSecond, Clock clock) {
        this(transport, registry, volume, rpc, catalog, self, seriesObjectPrefix, migrationChunkBytes, maxSeriesBytes,
                migrationBytesPerSecond, clock, 0L, 0L);
    }

    /**
     * @param quotaMaxSeries cota dura de séries deste nó (issue #167, item 3): um {@code MIGRATE_PREPARE} é
     *                       recusado com {@link MigrateStatus#QUOTA_EXCEEDED} quando as entradas do volume mais
     *                       os alvos de migração abertos já a atingem; {@code 0} = sem limite
     * @param quotaMaxBytes  cota dura de bytes: recusa quando usados + reservados + pedidos a ultrapassam;
     *                       {@code 0} = sem limite
     */
    public MigrationExecutor(Transport transport, SeriesHandleRegistry registry, BlobVolume volume, ClusterRpc rpc,
            CatalogView catalog, NodeId self, String seriesObjectPrefix, long migrationChunkBytes,
            long maxSeriesBytes, long migrationBytesPerSecond, Clock clock, long quotaMaxSeries, long quotaMaxBytes) {
        super(transport, handledCommands());
        if (quotaMaxSeries < 0 || quotaMaxBytes < 0) {
            throw new IllegalArgumentException("quota deve ser >= 0 (0 = sem limite)");
        }
        this.quotaMaxSeries = quotaMaxSeries;
        this.quotaMaxBytes = quotaMaxBytes;
        this.bandwidth = new MigrationBandwidth(migrationBytesPerSecond);
        this.registry = Objects.requireNonNull(registry, "registry");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.cancellableRpc = new CancellableRpc(rpc);
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.self = Objects.requireNonNull(self, "self");
        Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        if (seriesObjectPrefix.isBlank()) {
            throw new IllegalArgumentException("seriesObjectPrefix não pode ser vazio");
        }
        this.objectNaming = new ObjectNaming(null, null, seriesObjectPrefix);
        if (migrationChunkBytes <= 0) {
            throw new IllegalArgumentException("migrationChunkBytes deve ser > 0: " + migrationChunkBytes);
        }
        this.migrationChunkBytes = migrationChunkBytes;
        if (maxSeriesBytes <= 0) {
            throw new IllegalArgumentException("maxSeriesBytes deve ser > 0: " + maxSeriesBytes);
        }
        this.maxSeriesBytes = maxSeriesBytes;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.transferExecutor = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable, "ngrrd-migration-src");
            thread.setDaemon(true);
            return thread;
        });
    }

    private static java.util.Set<String> handledCommands() {
        java.util.Set<String> commands = new HashSet<>(Commands.MIGRATION_COMMANDS);
        commands.addAll(Commands.CUSTODY_NODE_COMMANDS);
        return commands;
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        String seriesKey = switch (body) {
            case MigrateStartRequest r -> r.seriesKey();
            case MigratePrepareRequest r -> r.seriesKey();
            case MigrateChunkRequest r -> r.seriesKey();
            case MigratePatchRequest r -> r.seriesKey();
            case MigrateCommitRequest r -> r.seriesKey();
            case MigrateControlRequest r -> r.seriesKey();
            case SeriesCustodyRequest r -> r.seriesKey();
            case CustodyReleaseRequest r -> r.seriesKey();
            default -> throw new IllegalArgumentException("Corpo de migração inválido");
        };
        if (Commands.MIGRATE_START.equals(command)) {
            // D4 (trilha A): o START solta o stripe durante o MIGRATE_PREPARE; ele mesmo toma o stripe nas etapas.
            return handleStart((MigrateStartRequest) body);
        }
        try (var guard = CoordinationLocks.acquire(seriesLock(seriesKey))) {
            return dispatch(command, body);
        }
    }

    private Object dispatch(String command, Object body) {
        return switch (command) {
            case Commands.MIGRATE_PREPARE -> handlePrepare((MigratePrepareRequest) body);
            case Commands.MIGRATE_START -> handleStart((MigrateStartRequest) body);
            case Commands.MIGRATE_CHUNK -> handleChunk((MigrateChunkRequest) body);
            case Commands.MIGRATE_PATCH -> handlePatch((MigratePatchRequest) body);
            case Commands.MIGRATE_COMMIT -> handleCommit((MigrateCommitRequest) body);
            case Commands.MIGRATE_ABORT -> handleAbort((MigrateControlRequest) body);
            case Commands.MIGRATE_FINISH -> handleFinish((MigrateControlRequest) body);
            case Commands.MIGRATE_STATUS -> handleStatus((MigrateControlRequest) body);
            case Commands.SERIES_CUSTODY -> handleCustody((SeriesCustodyRequest) body);
            case Commands.CUSTODY_RELEASE -> handleCustodyRelease((CustodyReleaseRequest) body);
            default -> throw new IllegalArgumentException("Comando não suportado por MigrationExecutor: " + command);
        };
    }

    // ---------------------------------------------------------------- origem (SOURCE)

    /**
     * {@code MIGRATE_START} na origem, em duas etapas (8.16.0, D4, trilha A): o {@code MIGRATE_PREPARE} ao destino sai
     * sem o stripe da série.
     *
     * <ol>
     *   <li>Sob o stripe: as validações de sempre, a recusa de série com marca "cedida" ({@code ceded=true}, I4), a cópia
     *       online e a reserva em memória com identidade ({@code token} em {@link #states}).</li>
     *   <li>Sem stripe: {@code MIGRATE_PREPARE}. A resposta traz a época e o {@code seq} de custódia do destino.</li>
     *   <li>Sob o stripe: um PREPARE que falhou (ou foi recusado) remove o token e limpa a cópia (E7). Um token trocado
     *       na janela (ABORT antecipado, FAILED) limpa a cópia sem transferir. Só então a transferência começa.</li>
     * </ol>
     *
     * <p>Um START duplicado na janela encontra o token e responde OK (idempotente); um START de outra migração da mesma
     * chave responde {@code ERROR}.</p>
     */
    private MigrateResponse handleStart(MigrateStartRequest request) {
        String seriesKey = request.seriesKey();
        String migrationId = request.migrationId();
        MigrationState token;
        String storageKey;
        byte[] bytes;
        try (var guard = CoordinationLocks.acquire(seriesLock(seriesKey))) {
            MigrationState previous = states.get(migrationId);
            if (previous != null) {
                if (!previous.seriesKey().equals(seriesKey) || previous.role() != Role.SOURCE
                        || previous.phase() == MigratePhase.ABORTED || previous.phase() == MigratePhase.FINISHED
                        || previous.phase() == MigratePhase.FAILED) {
                    return MigrateResponse.of(MigrateStatus.ERROR, "migração encerrada ou identidade divergente");
                }
                return MigrateResponse.of(MigrateStatus.OK, null);
            }
            Optional<MigrationState> activeOther = activeSourceStateFor(seriesKey);
            if (activeOther.isPresent()) {
                if (!activeOther.get().migrationId().equals(migrationId)) {
                    return MigrateResponse.of(MigrateStatus.ERROR,
                            "já existe migração ativa para a série " + seriesKey);
                }
                // Reenvio idempotente do mesmo START — já em andamento (ou concluído) sob este id.
                return MigrateResponse.of(MigrateStatus.OK, null);
            }
            SeriesLifecycleJournal.Entry entry = journalEntry(seriesKey);
            if (SeriesLifecycleService.custodyBlocks(entry)) {
                // I4: um nó marcado nunca migra a série. O resolvedor decide; o coordenador aborta e bloqueia a chave.
                requestResolution(seriesKey);
                return new MigrateResponse(MigrateStatus.ERROR, "série com marca de custódia (cedida a "
                        + entry.custody().cededTo() + "): " + seriesKey, 0L, null, null, Boolean.TRUE, null);
            }
            Optional<byte[]> image;
            try {
                registry.beginMigrationCopy(seriesKey);
                storageKey = resolveStorageKey(seriesKey);
                String key = storageKey;
                image = Optional.ofNullable(registry.migrationSnapshot(seriesKey,
                        () -> volume.storage().get(key).orElse(null)));
            } catch (RuntimeException e) {
                registry.clearMigrating(seriesKey);
                return MigrateResponse.of(MigrateStatus.ERROR,
                        "falha ao preparar a imagem de " + seriesKey + ": " + describe(e));
            }
            if (image.isEmpty()) {
                registry.clearMigrating(seriesKey);
                return MigrateResponse.of(MigrateStatus.ERROR, "série ausente no volume local: " + seriesKey);
            }
            bytes = image.get();
            if (bytes.length > maxSeriesBytes) {
                registry.clearMigrating(seriesKey);
                return MigrateResponse.of(MigrateStatus.ERROR,
                        "série (" + bytes.length + " bytes) excede maxSeriesBytes (" + maxSeriesBytes + ")");
            }
            token = new MigrationState(seriesKey, migrationId, Role.SOURCE, MigratePhase.STARTED, 0,
                    chunkCount(bytes.length), bytes.length, null, storageKey, null, clock.millis());
            states.put(migrationId, token);
        }
        // Etapa 2, sem stripe: nenhuma RPC entre nós de storage segura um stripe (§7.5).
        MigrateResponse prepared = null;
        String failure = null;
        try {
            prepared = cancellableRpc.call(NodeId.of(request.targetNodeId()), Commands.MIGRATE_PREPARE,
                    new MigratePrepareRequest(seriesKey, migrationId, storageKey, bytes.length, true), MigrateResponse.class);
            if (prepared.status() != MigrateStatus.COPY_READY) {
                failure = "destination must support live copy: " + prepared.status() + " " + prepared.message();
            }
        } catch (RuntimeException e) {
            failure = "destination reservation failed: " + describe(e);
        }
        custodyHooks.afterPrepare(seriesKey, migrationId);
        try (var guard = CoordinationLocks.acquire(seriesLock(seriesKey))) {
            if (failure != null) {
                // E7: o token sai e a cópia online é desfeita, para que uma nova migração da chave possa começar.
                states.remove(migrationId, token);
                clearCopyIfIdle(seriesKey);
                Boolean fenceLimit = prepared != null && prepared.declaresFenceLimit() ? Boolean.TRUE : null;
                return new MigrateResponse(MigrateStatus.ERROR, failure, 0L, null, null, null, fenceLimit);
            }
            if (states.get(migrationId) != token) {
                // ABORT antecipado (ou outro desfecho) na janela do PREPARE: nada é transferido.
                clearCopyIfIdle(seriesKey);
                return MigrateResponse.of(MigrateStatus.ERROR, "migração encerrada durante o MIGRATE_PREPARE");
            }
            if (prepared.custodyEpoch() != null && prepared.custodyEpoch() != 0L && prepared.custodySeq() != null) {
                peerCustody.put(migrationId, new PeerCustody(prepared.custodyEpoch(), prepared.custodySeq()));
            }
            String sha256Hex = sha256Hex(bytes);
            // The runnable must not retain the initial full image after catch-up replaces it.
            var pendingImage = new java.util.concurrent.atomic.AtomicReference<>(bytes);
            String key = storageKey;
            transferExecutor.execute(() -> transfer(request.targetNodeId(), seriesKey, migrationId,
                    pendingImage.getAndSet(null), sha256Hex, key));
        }
        return MigrateResponse.of(MigrateStatus.OK, null);
    }

    /** Sob o stripe: desfaz a cópia online se nenhuma migração de saída da chave segue ativa. */
    private void clearCopyIfIdle(String seriesKey) {
        if (activeSourceStateFor(seriesKey).isEmpty()) {
            registry.clearMigrating(seriesKey);
        }
    }

    /** Entrada do journal da série, ou {@code null} sem journal. */
    private SeriesLifecycleJournal.Entry journalEntry(String seriesKey) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        return lifecycle == null ? null : lifecycle.journal().get(seriesKey);
    }

    private void requestResolution(String seriesKey) {
        CustodyWorker worker = custodyWorker;
        if (worker != null) {
            worker.resolve(seriesKey);
        }
    }

    /** The configured prefix is shared by OPEN, reconciliation and migration; no cached YAML is needed. */
    private String resolveStorageKey(String seriesKey) {
        return StorageKey.series(objectNaming, seriesKey);
    }

    /** Roda em {@code ngrrd-migration-src}: envia os chunks em ordem, depois o commit. */
    private void transfer(String targetNodeId, String seriesKey, String migrationId, byte[] bytes,
            String sha256Hex, String storageKey) {
        updatePhase(migrationId, MigratePhase.TRANSFERRING, null);
        NodeId target = NodeId.of(targetNodeId);
        int total = chunkCount(bytes.length);
        for (int seq = 0; seq < total; seq++) {
            if (!transferActive(migrationId)) {
                return;
            }
            int start = (int) Math.min((long) seq * migrationChunkBytes, bytes.length);
            int end = (int) Math.min((long) start + migrationChunkBytes, bytes.length);
            if (!bandwidth.acquire(end - start, () -> transferActive(migrationId))) { return; }
            byte[] chunk = Arrays.copyOfRange(bytes, start, end);
            MigrateResponse response;
            try {
                response = cancellableRpc.call(target, Commands.MIGRATE_CHUNK,
                        new MigrateChunkRequest(seriesKey, migrationId, seq, total, chunk), MigrateResponse.class);
            } catch (NgrrdClusterException e) {
                LOGGER.log(Level.WARNING, "Falha de transporte ao enviar o chunk " + seq + "/" + total
                        + " da série " + seriesKey + " (migração " + migrationId + ") para " + targetNodeId, e);
                updatePhase(migrationId, MigratePhase.FAILED,
                        "falha de transporte no chunk " + seq + ": " + e.getMessage());
                return;
            }
            if (response.status() != MigrateStatus.OK) {
                updatePhase(migrationId, MigratePhase.FAILED,
                        "destino recusou o chunk " + seq + ": " + response.status()
                                + (response.message() != null ? " (" + response.message() + ")" : ""));
                return;
            }
        }
        if (!transferActive(migrationId)) {
            return;
        }
        // Catch up once while writes are still admitted, then freeze only the final dirty ranges.
        String generationId;
        try {
            byte[] current = snapshotWhileCopying(seriesKey, migrationId, storageKey);
            int patchSequence = sendPatches(target, seriesKey, migrationId, bytes, current, 0, false);
            bytes = current;
            // §3.1: fora do stripe, o forte precisa ainda ser MIGRATING(X) com este nó como dono e o alvo como destino;
            // a geração dele é a que a marca vai carregar.
            generationId = cutoverGeneration(seriesKey, migrationId, targetNodeId);
            byte[] frozen;
            try (var guard = CoordinationLocks.acquire(seriesLock(seriesKey))) {
                if (!transferActive(migrationId)) { return; }
                registry.markMigrating(seriesKey);
                frozen = volume.storage().get(storageKey).orElseThrow();
            }
            var finalRanges = changedRanges(current, frozen);
            long finalBytes = finalRanges.stream().mapToLong(PatchRange::length).sum();
            if (finalBytes > 256 * 1024L) {
                throw new IllegalStateException("series changed too fast for a bounded cutover; retry migration later");
            }
            // A série já está congelada aqui (clientes recebendo MIGRATING): estes são os ÚNICOS
            // patches urgentes — não podem esperar atrás dos chunks de 256 KiB de outras cópias na
            // mesma banda do nó. Continuam contando no orçamento (acquireUrgent debita, só não espera
            // a vez); os chunks concorrentes absorvem o atraso.
            sendPatches(target, seriesKey, migrationId, current, frozen, patchSequence, true);
            bytes = frozen;
            sha256Hex = sha256Hex(frozen);
        } catch (RuntimeException e) {
            updatePhase(migrationId, MigratePhase.FAILED, "live-copy catch-up failed: " + describe(e));
            return;
        }
        if (!transferActive(migrationId)) { return; }
        MigrateCommitRequest commitRequest;
        try {
            commitRequest = commitRequest(seriesKey, migrationId, sha256Hex, bytes.length, storageKey);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao montar o commit da série " + seriesKey + " (migração " + migrationId
                    + "): vínculo ou epoch da origem ilegível", e);
            updatePhase(migrationId, MigratePhase.FAILED, "falha ao ler o vínculo da origem: " + describe(e));
            return;
        }
        commitRequest = cede(target, seriesKey, migrationId, generationId, bytes, commitRequest);
        if (commitRequest == null) {
            return;
        }
        custodyHooks.afterCede(seriesKey, migrationId);
        MigrateResponse commitResponse;
        try {
            // Com a marca durável, o commit sai mesmo com o executor fechando: sem ele a série ficaria recusada nos dois
            // nós até o resolvedor decidir na próxima subida. Por isso a espera dele não é cancelável.
            commitResponse = rpc.call(target, Commands.MIGRATE_COMMIT, commitRequest, MigrateResponse.class);
        } catch (NgrrdClusterException e) {
            LOGGER.log(Level.WARNING, "Falha de transporte no commit da série " + seriesKey
                    + " (migração " + migrationId + ") em " + targetNodeId, e);
            updatePhase(migrationId, MigratePhase.FAILED, "falha de transporte no commit: " + e.getMessage());
            return;
        }
        if (commitResponse.status() == MigrateStatus.COMMITTED) {
            updatePhase(migrationId, MigratePhase.COMMITTED, null);
        } else {
            updatePhase(migrationId, MigratePhase.FAILED,
                    "commit recusado pelo destino: " + commitResponse.status()
                            + (commitResponse.message() != null ? " (" + commitResponse.message() + ")" : ""));
        }
    }

    /**
     * Geração do placement forte, que precisa estar {@code MIGRATING(migrationId)} com este nó como dono e
     * {@code targetNodeId} como destino (8.16.0, §3.1). Lê o catálogo fora do stripe.
     *
     * @throws IllegalStateException se o forte divergir (a migração falha antes do corte)
     */
    private String cutoverGeneration(String seriesKey, String migrationId, String targetNodeId) {
        SeriesPlacement placement = catalog.placementStrong(seriesKey).orElseThrow(
                () -> new IllegalStateException("placement ausente no líder antes do corte"));
        if (placement.state() != PlacementState.MIGRATING || !migrationId.equals(placement.migrationId())
                || !placement.isOwnedBy(self.value()) || !targetNodeId.equals(placement.targetNodeId())) {
            throw new IllegalStateException("placement forte não confirma a migração antes do corte: " + placement);
        }
        return placement.generationId();
    }

    /**
     * Grava, com fsync e antes de qualquer byte do commit sair, a marca "cedida" (par com custódia) ou só o
     * {@code outTag} (par sem custódia) — §3.1, I1, E1. Com custódia, relê antes {@code {eB, sB}} sem cercamento, com o
     * prazo {@link #custodyReadTimeout} (E7): uma época diferente da do PREPARE, ou um erro, faz a migração falhar sem
     * commit.
     *
     * @return o commit a enviar (com {@code custody=true} quando houver marca), ou {@code null} se a migração falhou
     */
    private MigrateCommitRequest cede(NodeId target, String seriesKey, String migrationId, String generationId,
            byte[] frozen, MigrateCommitRequest commitRequest) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) {
            return commitRequest; // sem journal (montagens de teste): sem custódia, como antes da 8.16
        }
        PeerCustody peer = peerCustody.get(migrationId);
        boolean withCustody = peer != null && peer.capable();
        long destinationSeq = 0L;
        if (withCustody) {
            SeriesCustodyResponse reread;
            try {
                reread = cancellableRpc.call(target, Commands.SERIES_CUSTODY,
                        new SeriesCustodyRequest(seriesKey, generationId, 0L), SeriesCustodyResponse.class, custodyReadTimeout);
            } catch (RuntimeException e) {
                updatePhase(migrationId, MigratePhase.FAILED, "releitura da custódia do destino falhou: " + describe(e));
                return null;
            }
            if (reread == null || reread.outcome() == CustodyOutcome.ERROR || reread.epoch() != peer.epoch()) {
                updatePhase(migrationId, MigratePhase.FAILED, "época de custódia do destino mudou ou é desconhecida: "
                        + (reread == null ? "sem resposta" : reread.outcome() + " época=" + reread.epoch()));
                return null;
            }
            destinationSeq = reread.seq();
        }
        long tag = MigrationTag.of(migrationId);
        long image = MigrationTag.image(frozen);
        SeriesLifecycleJournal journal = lifecycle.journal();
        try (var guard = CoordinationLocks.acquire(seriesLock(seriesKey))) {
            if (!transferActive(migrationId)) {
                return null;
            }
            SeriesLifecycleJournal.Entry current = journal.get(seriesKey);
            if (current != null && !generationId.equals(current.generationId())) {
                LOGGER.warning("NGRRD_CUSTODY_GENERATION_MISMATCH série=" + seriesKey + " migrationId=" + migrationId
                        + " local=" + current.generationId() + " catálogo=" + generationId
                        + " ação='migração falha antes do commit'");
                updatePhase(migrationId, MigratePhase.FAILED, "geração local divergente do placement");
                return null;
            }
            SeriesLifecycleJournal.Entry template = new SeriesLifecycleJournal.Entry(generationId,
                    SeriesLifecycleJournal.upperBound(clock.millis(), 3_600_000L), SeriesLifecycleJournal.Phase.ACTIVE,
                    null);
            boolean written;
            try {
                written = withCustody
                        ? journal.cede(seriesKey, template, generationId, tag, target.value(), peer.epoch(),
                                destinationSeq, image, clock.millis())
                        : journal.markOutgoing(seriesKey, template, generationId, tag);
            } catch (RuntimeException e) {
                updatePhase(migrationId, MigratePhase.FAILED, "falha ao gravar a custódia do corte: " + describe(e));
                return null;
            }
            if (!written) {
                updatePhase(migrationId, MigratePhase.FAILED, "custódia do corte recusada (geração ou marca)");
                return null;
            }
            if (withCustody) {
                cededCount.increment();
                LOGGER.info("NGRRD_CUSTODY_CEDED série=" + seriesKey + " migrationId=" + migrationId + " destino="
                        + target.value() + " épocaDestino=" + peer.epoch() + " seqDestino=" + destinationSeq);
            }
        }
        if (!withCustody) {
            return commitRequest;
        }
        return new MigrateCommitRequest(commitRequest.seriesKey(), commitRequest.migrationId(), commitRequest.sha256Hex(),
                commitRequest.totalBytes(), commitRequest.storageKey(), commitRequest.receivedThrough(),
                commitRequest.definitionYaml(), commitRequest.durability(), commitRequest.writerEpoch(), Boolean.TRUE,
                journal.custodyEpoch());
    }

    /**
     * Monta o {@code MIGRATE_COMMIT} depois do corte: com a série congelada ({@code markMigrating}), nenhum OPEN muda o
     * vínculo nem o epoch até aqui. Leva {@code receivedThrough}, o vínculo corrente (memória primeiro, depois o
     * journal, §2.3.6) e o epoch do escritor (o maior entre o durável e o pendente, que só cerca mais). Roda fora do
     * lock da série: o YAML pode vir do disco.
     */
    private MigrateCommitRequest commitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes,
            String storageKey) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        SeriesLifecycleJournal.Entry entry = lifecycle == null ? null : lifecycle.journal().get(seriesKey);
        Long receivedThrough = entry == null ? null : entry.receivedThrough();
        long epoch = 0L;
        if (lifecycle != null) {
            WriterFencing fencing = lifecycle.fencing();
            epoch = fencing != null ? fencing.currentEpoch(seriesKey) : entry == null ? 0L : entry.writerEpoch();
        }
        Optional<SeriesHandleRegistry.MigrationDefinition> definition = registry.migrationDefinition(seriesKey);
        return new MigrateCommitRequest(seriesKey, migrationId, sha256Hex, totalBytes, storageKey, receivedThrough,
                definition.map(SeriesHandleRegistry.MigrationDefinition::yaml).orElse(null),
                definition.map(SeriesHandleRegistry.MigrationDefinition::durability).orElse(null),
                epoch > 0L ? epoch : null);
    }

    private byte[] snapshotWhileCopying(String key, String migrationId, String storageKey) {
        try (var guard = CoordinationLocks.acquire(seriesLock(key))) {
            if (!transferActive(migrationId)) { throw new IllegalStateException("migration ended"); }
            return registry.migrationSnapshot(key, () -> volume.storage().get(storageKey).orElseThrow());
        }
    }

    private record PatchRange(int offset, int length) { }

    private java.util.List<PatchRange> changedRanges(byte[] before, byte[] after) {
        if (before.length != after.length) { throw new IllegalStateException("geometry changed during live copy"); }
        var ranges = new java.util.ArrayList<PatchRange>();
        int block = (int) Math.min(4096, migrationChunkBytes);
        for (int offset = 0; offset < after.length; offset += block) {
            int end = Math.min(after.length, offset + block);
            if (Arrays.mismatch(before, offset, end, after, offset, end) >= 0) {
                if (!ranges.isEmpty()) {
                    PatchRange last = ranges.getLast();
                    if (last.offset() + last.length() == offset && end - last.offset() <= migrationChunkBytes) {
                        ranges.set(ranges.size() - 1, new PatchRange(last.offset(), end - last.offset()));
                        continue;
                    }
                }
                ranges.add(new PatchRange(offset, end - offset));
            }
        }
        return ranges;
    }

    /**
     * Envia os patches de {@code before} para {@code after}. {@code urgent} distingue os dois momentos
     * do cutover: {@code false} para o catch-up (série ainda recebendo escrita, chunks/patches disputam
     * a banda em pé de igualdade via {@link MigrationBandwidth#acquire}); {@code true} só para os
     * patches enviados DEPOIS de {@code markMigrating} (série já congelada), que usam {@link
     * MigrationBandwidth#acquireUrgent} — furam a fila sem esperar, mas continuam debitando o orçamento.
     *
     * <p>Visibilidade de pacote (não {@code private}) só para {@code MigrationExecutorTest} poder
     * exercitar o laço isoladamente, com um {@link ClusterRpc} fake; não é API estável do cliente.</p>
     */
    int sendPatches(NodeId target, String key, String id, byte[] before, byte[] after, int sequence,
            boolean urgent) {
        for (PatchRange range : changedRanges(before, after)) {
            if (urgent) {
                // acquireUrgent nunca espera, então não há ponto natural de checagem de "migração ainda
                // ativa" como no acquire (que recebe transferActive como BooleanSupplier do laço de
                // espera) — sem esta checagem explícita, um abort concorrente durante o cutover final
                // não interrompia o envio dos patches restantes, gastando RPCs inúteis contra um destino
                // que já não espera por eles.
                if (!transferActive(id)) {
                    throw new IllegalStateException("migration ended while pacing patches");
                }
                bandwidth.acquireUrgent(range.length());
            } else if (!bandwidth.acquire(range.length(), () -> transferActive(id))) {
                throw new IllegalStateException("migration ended while pacing patches");
            }
            byte[] changed = Arrays.copyOfRange(after, range.offset(), range.offset() + range.length());
            MigrateResponse response = cancellableRpc.call(target, Commands.MIGRATE_PATCH,
                    new MigratePatchRequest(key, id, sequence++, range.offset(), changed), MigrateResponse.class);
            if (response.status() != MigrateStatus.OK) {
                throw new IllegalStateException("patch refused: " + response.status() + " " + response.message());
            }
        }
        return sequence;
    }

    private MigrateResponse handleStatus(MigrateControlRequest request) {
        MigrationState state = states.get(request.migrationId());
        if (state == null) {
            return statusFromCustody(request.seriesKey(), request.migrationId());
        }
        return switch (state.phase()) {
            case COMMITTED -> new MigrateResponse(MigrateStatus.COMMITTED, null, state.bytes());
            case STARTED, TRANSFERRING -> MigrateResponse.of(MigrateStatus.PARTIAL, null);
            case FAILED, ABORTED -> MigrateResponse.of(MigrateStatus.ERROR, state.message());
            case FINISHED -> MigrateResponse.of(MigrateStatus.UNKNOWN, null);
        };
    }

    /**
     * E1 (8.16.0, §5.7): sem estado em memória (TTL ou restart), responde pela custódia durável, sem ler o catálogo.
     * {@code COMMITTED} quando a custódia é válida com {@code inTag == tag(X)}, a entrada está {@code ACTIVE} e o objeto
     * existe; {@code ERROR} quando X está cercado; senão {@code UNKNOWN}, como antes.
     */
    private MigrateResponse statusFromCustody(String seriesKey, String migrationId) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) {
            return MigrateResponse.of(MigrateStatus.UNKNOWN, null);
        }
        long tag = MigrationTag.of(migrationId);
        CustodyFenceStore fences = lifecycle.journal().fences();
        if (fences != null && fences.isFenced(seriesKey, tag)) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração cercada");
        }
        SeriesLifecycleJournal.Entry entry = lifecycle.journal().get(seriesKey);
        String storageKey = resolveStorageKey(seriesKey);
        if (entry != null && entry.custodyValid() && entry.custody().inTag() == tag
                && entry.phase() == SeriesLifecycleJournal.Phase.ACTIVE && volume.storage().exists(storageKey)) {
            // Tamanho real da imagem (o canal da série expõe a região alinhada). Caminho raro: só sem estado em memória.
            long size = volume.storage().get(storageKey).map(image -> (long) image.length).orElse(0L);
            return new MigrateResponse(MigrateStatus.COMMITTED, null, size);
        }
        return MigrateResponse.of(MigrateStatus.UNKNOWN, null);
    }

    /** Records even an early abort, so delayed chunks cannot resurrect its staging. */
    private MigrateResponse handleAbort(MigrateControlRequest request) {
        String seriesKey = request.seriesKey();
        String migrationId = request.migrationId();
        MigrationState state = states.get(migrationId);
        if (state == null) {
            updateState(migrationId, seriesKey, Role.TARGET, MigratePhase.ABORTED, null, "abort antecipado");
            return abortReply(seriesKey, migrationId);
        }
        if (!state.seriesKey().equals(seriesKey)) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migrationId pertence a outra série");
        }
        if (state.phase() == MigratePhase.ABORTED || state.phase() == MigratePhase.FINISHED) {
            return abortReply(seriesKey, migrationId);
        }
        Optional<SeriesPlacement> current = catalog.placementStrong(seriesKey);
        if (current.isPresent() && current.get().state() == PlacementState.MIGRATING
                && !migrationId.equals(current.get().migrationId())) {
            // A delayed abort must not clear a newer source's guard or delete its target image.
            staging.remove(migrationId);
            volume.storage().releaseReservation(migrationId);
            updateState(migrationId, seriesKey, state.role(), MigratePhase.ABORTED, state.storageKey(), null);
            return abortReply(seriesKey, migrationId);
        }
        if (state.role() == Role.SOURCE) {
            // §5.6: a marca (se houver) fica; o resolvedor decide a liberação.
            registry.clearMigrating(seriesKey);
            updateState(migrationId, seriesKey, Role.SOURCE, MigratePhase.ABORTED, state.storageKey(), null);
        } else {
            staging.remove(migrationId);
            volume.storage().releaseReservation(migrationId);
            if (state.phase() == MigratePhase.COMMITTED && state.storageKey() != null) {
                // Achado bloqueante do Refuter (perda de dados): um ABORT pode chegar depois que esta
                // migração já foi dada como concluída de verdade por outro líder (dual-leader/partição —
                // ver Javadoc de MigrationCoordinator#abort). Só a cópia confirmada como ativa pelo líder
                // fica intocada aqui.
                Optional<SeriesPlacement> strong = catalog.placementStrong(seriesKey);
                if (strong.isPresent() && strong.get().isOwnedBy(self.value())) {
                    LOGGER.log(Level.WARNING, "MIGRATE_ABORT (destino, COMMITTED) para " + seriesKey
                            + " (migrationId=" + migrationId + "): líder confirma ACTIVE(self) — recusando "
                            + "apagar a cópia já ativa");
                    updateState(migrationId, seriesKey, Role.TARGET, MigratePhase.ABORTED, state.storageKey(), null);
                    return MigrateResponse.of(MigrateStatus.OK, null);
                }
                // 8.16.0 (§5.6, F8/F9): o handler nunca apaga a cópia nem faz RPC. Com a reivindicação desta migração,
                // a limpeza em duas etapas (AbortCleanup) exige a prova da origem; sem ela, a cópia fica para o
                // reconciliador, como órfã comum.
                SeriesLifecycleJournal.Entry entry = journalEntry(seriesKey);
                if (entry != null && entry.custodyValid() && entry.custody().inTag() == MigrationTag.of(migrationId)) {
                    CustodyWorker worker = custodyWorker;
                    if (worker != null) {
                        worker.abortCleanup(seriesKey, migrationId);
                    }
                } else {
                    LOGGER.log(Level.WARNING, "MIGRATE_ABORT (destino, COMMITTED) para " + seriesKey
                            + " (migrationId=" + migrationId + "): sem reivindicação desta migração na custódia — "
                            + "a cópia fica para o reconciliador");
                }
            }
            updateState(migrationId, seriesKey, Role.TARGET, MigratePhase.ABORTED, state.storageKey(), null);
        }
        return abortReply(seriesKey, migrationId);
    }

    /**
     * Resposta do ABORT: com marca "cedida" da série neste nó, enfileira o resolvedor e devolve {@code ceded=true}, para
     * o coordenador pôr a chave em backoff (E3).
     */
    private MigrateResponse abortReply(String seriesKey, String migrationId) {
        SeriesLifecycleJournal.Entry entry = journalEntry(seriesKey);
        if (SeriesLifecycleService.custodyBlocks(entry)) {
            requestResolution(seriesKey);
            return new MigrateResponse(MigrateStatus.OK, null, 0L, null, null, Boolean.TRUE, null);
        }
        return MigrateResponse.of(MigrateStatus.OK, null);
    }

    private MigrateResponse handleFinish(MigrateControlRequest request) {
        String seriesKey = request.seriesKey();
        String migrationId = request.migrationId();
        MigrationState state = states.get(migrationId);
        String storageKey = state != null && state.storageKey() != null
                ? state.storageKey() : resolveStorageKey(seriesKey);
        // Mesmo achado bloqueante do Refuter que motivou o guard de handleAbort (destino): um FINISH
        // atrasado/duplicado não pode esquecer nem apagar a cópia local se o líder, na leitura FORTE,
        // ainda confirma que ESTE nó é o dono ativo — nesse caso o flip para o destino nunca aconteceu
        // de verdade (ou foi revertido), e apagar aqui deixaria a série sem NENHUMA cópia.
        Optional<SeriesPlacement> strong = catalog.placementStrong(seriesKey);
        if (strong.isPresent() && strong.get().isOwnedBy(self.value())) {
            LOGGER.log(Level.WARNING, "MIGRATE_FINISH para " + seriesKey + " (migrationId=" + migrationId
                    + "): líder confirma ACTIVE(self) — recusando esquecer/apagar a cópia local");
            registry.clearMigrating(seriesKey);
            updateState(migrationId, seriesKey, Role.SOURCE, MigratePhase.FINISHED, storageKey, null);
            return MigrateResponse.of(MigrateStatus.OK, null);
        }
        if (!finishIdentityMatches(seriesKey, migrationId)) {
            // Responde OK para o coordenador parar de reenviar; a cópia fica para o reconciliador.
            return MigrateResponse.of(MigrateStatus.OK, null);
        }
        applyFinishLocally(seriesKey, migrationId, storageKey);
        return MigrateResponse.of(MigrateStatus.OK, null);
    }

    /**
     * Identidade do FINISH (8.16.0, D7/E1): com custódia válida, o FINISH(X) só age se o {@code outTag} gravado no corte
     * for {@code tag(X)}. O commit-in zera o {@code outTag}, então um FINISH de uma migração antiga não apaga uma imagem
     * recém-instalada. Sem custódia (série anterior à 8.16), o comportamento é o de antes.
     */
    private boolean finishIdentityMatches(String seriesKey, String migrationId) {
        SeriesLifecycleJournal.Entry entry = journalEntry(seriesKey);
        if (entry == null || !entry.custodyValid() || entry.custody().outTag() == MigrationTag.of(migrationId)) {
            return true;
        }
        finishIdentityMismatches.increment();
        LOGGER.warning("NGRRD_FINISH_IDENTITY_MISMATCH série=" + seriesKey + " migrationId=" + migrationId
                + " outTag=" + entry.custody().outTag() + " ação='nada apagado; a cópia fica para o reconciliador'");
        return false;
    }

    /**
     * Efetivamente esquece e apaga a cópia local da origem — extraído de {@link #handleFinish} para ser
     * reusado por {@link #healStuckMigrations} (achado dos MÉDIOS do Refuter: um {@code MIGRATE_FINISH}
     * que nunca chega deixa a origem presa em {@code markMigrating} para sempre; a autocura aplica esta
     * MESMA limpeza depois de confirmar, ela própria, {@code ACTIVE(outro)} via {@code placementStrong}).
     */
    private void applyFinishLocally(String seriesKey, String migrationId, String storageKey) {
        // forget (não discard): além de soltar o handle, ESQUECE a definição desta série neste nó. Com
        // discard, o YAML/opções continuavam em cache e a auto-cura de StorageRequestHandler
        // (reopenIfKnown) RECRIAVA o arquivo — vazio — assim que chegasse uma escrita atrasada do
        // cliente enquanto a réplica local do catálogo ainda apontasse para cá, deixando uma órfã
        // permanente no dono antigo. Ver Javadoc de SeriesHandleRegistry#forget.
        // Idempotente: forget e storage().delete não fazem nada se já não há nada a apagar.
        registry.forget(seriesKey);
        if (storageKey != null) {
            volume.storage().delete(storageKey);
            registry.recordObjectWrite(seriesKey);
            // Confere o próprio delete: se a imagem ainda existir logo em seguida (mesma thread, sem
            // concorrência possível sobre esta chave — só MIGRATE_FINISH apaga), é sinal de que
            // BlobStorage#delete não fez o que prometeu (achado ao investigar RebalanceClusterTest:
            // imagem nunca some no dono antigo mesmo com este handler respondendo OK). WARNING só nesse
            // caso anômalo — o caminho normal fica em FINE para não poluir o log de produção.
            if (volume.storage().get(storageKey).isPresent()) {
                LOGGER.log(Level.WARNING, "MIGRATE_FINISH: storage().delete(" + storageKey + ") não removeu a "
                        + "imagem de " + seriesKey + " (migrationId=" + migrationId + ")");
            } else {
                LOGGER.log(Level.FINE, "MIGRATE_FINISH apagou " + storageKey + " (seriesKey=" + seriesKey + ")");
            }
        }
        updateState(migrationId, seriesKey, Role.SOURCE, MigratePhase.FINISHED, storageKey, null);
        // §2.2/§3.2: com marca, a marca fica (a série já foi cedida). Sem marca (par sem custódia), a reivindicação de
        // holder deste nó sai: ele não guarda mais a geração.
        SeriesLifecycleJournal.Entry entry = journalEntry(seriesKey);
        if (entry != null && entry.custodyValid() && !entry.marked()) {
            try {
                registry.lifecycle().journal().clearInClaim(seriesKey, entry.generationId());
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao zerar a reivindicação de custódia de " + seriesKey
                        + " depois do FINISH (migrationId=" + migrationId + ")", e);
            }
        }
        // A partir daqui o catálogo já aponta para o novo dono. Sair de "migrating" é seguro porque a
        // série está esquecida: sem um OPEN explícito (que só acontece com o dono confirmado pelo
        // líder), nada reabre nem recria a cópia local.
        registry.clearMigrating(seriesKey);
    }

    // ---------------------------------------------------------------- destino (TARGET)

    private MigrateResponse handlePrepare(MigratePrepareRequest request) {
        MigrationState previous = states.get(request.migrationId());
        if (previous != null && (!previous.seriesKey().equals(request.seriesKey()) || previous.role() != Role.TARGET
                || isTerminal(previous.phase()))) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migration ended or identity mismatch");
        }
        CustodyFenceStore fences = fences();
        if (fences != null && fences.isFenced(request.seriesKey(), MigrationTag.of(request.migrationId()))) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração cercada");
        }
        if (!isCurrentTarget(request.seriesKey(), request.migrationId())
                || !resolveStorageKey(request.seriesKey()).equals(request.storageKey())) {
            return MigrateResponse.of(MigrateStatus.ERROR, "reservation not authorized by catalog");
        }
        if (!destinationActive()) {
            return failTarget(request.seriesKey(), request.migrationId(), "destination is not ACTIVE");
        }
        if (request.totalBytes() <= 0 || request.totalBytes() > maxSeriesBytes) {
            return failTarget(request.seriesKey(), request.migrationId(), "invalid migration size");
        }
        for (MigrationState other : states.values()) {
            if (other.role() == Role.TARGET && other.seriesKey().equals(request.seriesKey())
                    && !other.migrationId().equals(request.migrationId()) && !isTerminal(other.phase())) {
                failTarget(other.seriesKey(), other.migrationId(), "superseded by current catalog migration");
            }
        }
        StagingBuffer old = staging.get(request.migrationId());
        if (old != null) {
            return old.expectedBytes == request.totalBytes() && old.storageKey.equals(request.storageKey())
                    && old.liveCopy == request.liveCopy()
                    ? prepared(request.seriesKey(), old.liveCopy ? MigrateStatus.COPY_READY : MigrateStatus.OK)
                    : MigrateResponse.of(MigrateStatus.ERROR, "reservation identity mismatch");
        }
        // E3: com cercamentos vivos demais na chave, a migração é recusada antes de qualquer staging; a última vaga do
        // teto sobra para a migração em voo.
        if (fences != null && fences.liveFences(request.seriesKey()) >= CustodyFenceStore.PREPARE_REFUSAL_THRESHOLD) {
            String message = "cercamentos demais na série (" + fences.liveFences(request.seriesKey()) + ")";
            updateState(request.migrationId(), request.seriesKey(), Role.TARGET, MigratePhase.FAILED, null, message);
            LOGGER.warning("NGRRD_CUSTODY_FENCE_LIMIT série=" + request.seriesKey() + " migrationId="
                    + request.migrationId() + " cercamentos=" + fences.liveFences(request.seriesKey()));
            return new MigrateResponse(MigrateStatus.ERROR, message, 0L, null, null, null, Boolean.TRUE);
        }
        // Issue #167 (item 3): a cota é do PRÓPRIO destino (config local), rechecada aqui porque o líder
        // decide com um status possivelmente defasado. Só migrações novas chegam aqui (o re-PREPARE
        // idempotente já retornou acima).
        Optional<String> quota = quotaRefusal(request);
        if (quota.isPresent()) {
            return failTarget(request.seriesKey(), request.migrationId(), MigrateStatus.QUOTA_EXCEEDED, quota.get());
        }
        try {
            volume.storage().reserve(request.migrationId(), request.storageKey(), request.totalBytes());
        } catch (RuntimeException e) {
            return failTarget(request.seriesKey(), request.migrationId(), describe(e));
        }
        staging.put(request.migrationId(), new StagingBuffer(request.totalBytes(), request.storageKey(), request.liveCopy(), clock.millis()));
        states.put(request.migrationId(), new MigrationState(request.seriesKey(), request.migrationId(), Role.TARGET,
                MigratePhase.STARTED, 0, 0, request.totalBytes(), null, request.storageKey(), null, clock.millis()));
        return prepared(request.seriesKey(), request.liveCopy() ? MigrateStatus.COPY_READY : MigrateStatus.OK);
    }

    /**
     * Resposta positiva do PREPARE com a época e o {@code custodySeq} da chave, lidos sob o stripe (F7, D3). Sem
     * journal, ou com ele em falha, os campos vão nulos e a migração segue sem marca.
     */
    private MigrateResponse prepared(String seriesKey, MigrateStatus status) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null || lifecycle.journal().isFailed()) {
            return MigrateResponse.of(status, null);
        }
        SeriesLifecycleJournal journal = lifecycle.journal();
        SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
        return new MigrateResponse(status, null, 0L, journal.custodyEpoch(), entry == null ? 0L : entry.custodySeq(),
                null, null);
    }

    /** Cercamentos duráveis deste nó, ou {@code null} sem journal. */
    private CustodyFenceStore fences() {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        return lifecycle == null ? null : lifecycle.journal().fences();
    }

    private boolean destinationActive() {
        var status = catalog.nodeStatusStrong(self.value());
        // Destino em manutenção recusa também migrações já enfileiradas (§4.3.4): o líder as cura depois.
        return !(catalog.geometryTrackingEnabled() && status.isEmpty())
                && status.filter(n -> n.state() != dev.nishisan.utils.oss.cluster.catalog.NodeState.ACTIVE
                        || n.inMaintenance()).isEmpty();
    }

    private MigrateResponse failTarget(String seriesKey, String migrationId, String message) {
        return failTarget(seriesKey, migrationId, MigrateStatus.ERROR, message);
    }

    private MigrateResponse failTarget(String seriesKey, String migrationId, MigrateStatus status, String message) {
        staging.remove(migrationId);
        volume.storage().releaseReservation(migrationId);
        updateState(migrationId, seriesKey, Role.TARGET, MigratePhase.FAILED, null, message);
        return MigrateResponse.of(status, message);
    }

    /**
     * Motivo de cota pelo qual este destino recusa a reserva: séries = entradas vivas do volume + alvos de
     * migração ainda abertos (excluindo esta) {@code >= quotaMaxSeries}; bytes = usados + reservados +
     * {@code totalBytes} {@code > quotaMaxBytes}. Vazio sem cota ou com folga.
     */
    private Optional<String> quotaRefusal(MigratePrepareRequest request) {
        if (quotaMaxSeries <= 0 && quotaMaxBytes <= 0) {
            return Optional.empty();
        }
        var stats = volume.stats();
        if (quotaMaxSeries > 0) {
            long openTargets = states.values().stream()
                    .filter(s -> s.role() == Role.TARGET && !isTerminal(s.phase())
                            && !s.migrationId().equals(request.migrationId()))
                    .count();
            long effective = stats.catalogEntryCount() + openTargets;
            if (effective >= quotaMaxSeries) {
                return Optional.of("quota_series(" + (effective + 1) + "/" + quotaMaxSeries + ")");
            }
        }
        if (quotaMaxBytes > 0) {
            long used = Arrays.stream(stats.shardUsedBytes()).sum();
            long effective = used + volume.storage().reservedBytes() + request.totalBytes();
            if (effective > quotaMaxBytes) {
                return Optional.of("quota_bytes(" + effective + "/" + quotaMaxBytes + ")");
            }
        }
        return Optional.empty();
    }

    private MigrateResponse handleChunk(MigrateChunkRequest request) {
        CustodyFenceStore fences = fences();
        if (fences != null && fences.isFenced(request.seriesKey(), MigrationTag.of(request.migrationId()))) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração cercada");
        }
        MigrationState existing = states.get(request.migrationId());
        if (existing != null && (!existing.seriesKey().equals(request.seriesKey())
                || existing.role() != Role.TARGET || isTerminal(existing.phase()))) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração encerrada ou identidade divergente");
        }
        if (existing == null && !isCurrentTarget(request.seriesKey(), request.migrationId())) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração não autorizada pelo catálogo");
        }
        StagingBuffer buffer = staging.get(request.migrationId());
        if (buffer == null) {
            return MigrateResponse.of(MigrateStatus.ERROR, "MIGRATE_PREPARE required before chunks");
        }
        if (buffer.image != null) {
            return MigrateResponse.of(MigrateStatus.ERROR, "base image is already complete");
        }
        if (request.total() <= 0 || request.seq() < 0 || request.seq() >= request.total() || request.data() == null) {
            return failTarget(request.seriesKey(), request.migrationId(), "invalid chunk");
        }
        int chunksReceived;
        int totalExpected;
        int bufferedBytes;
        synchronized (buffer) {
            if (request.seq() != buffer.chunksReceived) {
                return failTarget(request.seriesKey(), request.migrationId(),
                        "chunk fora de ordem para " + request.migrationId() + ": esperado "
                                + buffer.chunksReceived + ", recebido " + request.seq());
            }
            if (buffer.totalExpected < 0) {
                buffer.totalExpected = request.total();
            } else if (buffer.totalExpected != request.total()) {
                return failTarget(request.seriesKey(), request.migrationId(),
                        "total de chunks inconsistente para " + request.migrationId());
            }
            if ((long) buffer.out.size() + request.data().length > buffer.expectedBytes) {
                return failTarget(request.seriesKey(), request.migrationId(),
                        "staging de " + request.migrationId() + " excede maxSeriesBytes (" + maxSeriesBytes + ")");
            }
            buffer.out.write(request.data(), 0, request.data().length);
            buffer.chunksReceived++;
            chunksReceived = buffer.chunksReceived;
            totalExpected = buffer.totalExpected;
            bufferedBytes = buffer.out.size();
        }
        states.put(request.migrationId(), new MigrationState(request.seriesKey(), request.migrationId(),
                Role.TARGET, MigratePhase.TRANSFERRING, chunksReceived, totalExpected, bufferedBytes, null, null,
                null, clock.millis()));
        return MigrateResponse.of(MigrateStatus.OK, null);
    }

    private MigrateResponse handlePatch(MigratePatchRequest request) {
        MigrationState state = states.get(request.migrationId());
        if (state == null || state.role() != Role.TARGET || !state.seriesKey().equals(request.seriesKey())
                || isTerminal(state.phase())) {
            return MigrateResponse.of(MigrateStatus.ERROR, "patch identity is not active");
        }
        StagingBuffer buffer = staging.get(request.migrationId());
        if (buffer == null || !buffer.liveCopy || buffer.totalExpected < 0
                || buffer.chunksReceived != buffer.totalExpected || request.data() == null
                || request.data().length == 0 || request.offset() < 0
                || (long) request.offset() + request.data().length > buffer.expectedBytes) {
            return failTarget(request.seriesKey(), request.migrationId(), "invalid patch or incomplete base image");
        }
        if (request.sequence() == buffer.patchSequence - 1 && buffer.lastPatch != null
                && request.offset() == buffer.lastPatch.offset()
                && Arrays.equals(request.data(), buffer.lastPatch.data())) {
            return MigrateResponse.of(MigrateStatus.OK, null);
        }
        if (request.sequence() != buffer.patchSequence) {
            return failTarget(request.seriesKey(), request.migrationId(), "patch out of order");
        }
        System.arraycopy(request.data(), 0, buffer.image(), request.offset(), request.data().length);
        buffer.lastPatch = new MigratePatchRequest(request.seriesKey(), request.migrationId(), request.sequence(),
                request.offset(), request.data().clone());
        buffer.patchSequence++;
        return MigrateResponse.of(MigrateStatus.OK, null);
    }

    private MigrateResponse handleCommit(MigrateCommitRequest request) {
        MigrationState existing = states.get(request.migrationId());
        if (existing != null && (!existing.seriesKey().equals(request.seriesKey())
                || existing.role() != Role.TARGET)) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migrationId pertence a outra série ou papel");
        }
        if (existing != null && existing.phase() == MigratePhase.COMMITTED) {
            // Reenvio idempotente do mesmo COMMIT depois de já confirmado.
            return new MigrateResponse(MigrateStatus.COMMITTED, null, existing.bytes());
        }
        if (existing != null && isTerminal(existing.phase())) {
            return MigrateResponse.of(MigrateStatus.ERROR, "migração encerrada");
        }
        // I5: o cercamento é conferido antes de tudo, inclusive antes do catálogo.
        CustodyFenceStore fences = fences();
        if (fences != null && fences.isFenced(request.seriesKey(), MigrationTag.of(request.migrationId()))) {
            staging.remove(request.migrationId());
            volume.storage().releaseReservation(request.migrationId());
            return MigrateResponse.of(MigrateStatus.ERROR, "migração cercada");
        }
        // Strong validation is required even after tombstone expiry or a process restart.
        // Under the series lock, no newer local commit can pass this check and install first.
        // Q1: o placement forte é lido uma vez, aqui, antes de qualquer troca do objeto; a geração gravada vem dele.
        SeriesPlacement placement = catalog.placementStrong(request.seriesKey()).filter(p -> isCurrentTarget(p,
                request.migrationId())).orElse(null);
        if (placement == null) {
            staging.remove(request.migrationId());
            volume.storage().releaseReservation(request.migrationId());
            return MigrateResponse.of(MigrateStatus.ERROR, "migração não autorizada pelo catálogo");
        }
        StagingBuffer buffer = staging.get(request.migrationId());
        if (buffer == null) {
            return MigrateResponse.of(MigrateStatus.ERROR,
                    "nenhum staging em andamento para " + request.migrationId());
        }
        if (!buffer.storageKey.equals(request.storageKey())) {
            return failTarget(request.seriesKey(), request.migrationId(), "physical key differs from reservation");
        }
        byte[] bytes;
        synchronized (buffer) {
            bytes = buffer.image();
        }
        if (bytes.length != request.totalBytes() || bytes.length != buffer.expectedBytes
                || buffer.chunksReceived != buffer.totalExpected) {
            staging.remove(request.migrationId());
            volume.storage().releaseReservation(request.migrationId());
            updateState(request.migrationId(), request.seriesKey(), Role.TARGET, MigratePhase.FAILED,
                    request.storageKey(), "tamanho recebido (" + bytes.length + ") difere do esperado ("
                            + request.totalBytes() + ")");
            return MigrateResponse.of(MigrateStatus.HASH_MISMATCH, "tamanho divergente");
        }
        String actualSha256Hex = sha256Hex(bytes);
        if (!actualSha256Hex.equalsIgnoreCase(request.sha256Hex())) {
            staging.remove(request.migrationId());
            volume.storage().releaseReservation(request.migrationId());
            updateState(request.migrationId(), request.seriesKey(), Role.TARGET, MigratePhase.FAILED,
                    request.storageKey(), "SHA-256 divergente");
            return MigrateResponse.of(MigrateStatus.HASH_MISMATCH, "SHA-256 divergente");
        }
        if (!destinationActive()) {
            return failTarget(request.seriesKey(), request.migrationId(), "destination stopped accepting migrations");
        }
        // Descarta qualquer handle antigo desta série ANTES de sobrescrever a imagem por baixo — nunca
        // deixar um NgrrdHandle em memória sobreviver à substituição do arquivo (ver Javadoc de
        // SeriesHandleRegistry#discard).
        byte[] previousImage = null;
        boolean swapped = false;
        try {
            registry.discard(request.seriesKey());
            registry.noteMigratedIn(request.seriesKey());
            // Q1: a imagem anterior (depois do discard, já com o último checkpoint) é guardada para ser restaurada se o
            // journal falhar depois da troca.
            previousImage = volume.storage().get(request.storageKey()).orElse(null);
            volume.storage().atomicReplaceReserved(request.storageKey(), bytes, request.migrationId());
            swapped = true;
            registry.recordObjectWrite(request.seriesKey());
            custodyHooks.afterCommitSwap(request.seriesKey(), request.migrationId());
            if (registry.lifecycle() != null) {
                long upper = request.receivedThrough() != null ? request.receivedThrough()
                        : SeriesLifecycleJournal.upperBound(clock.millis(), 3_600_000L);
                long epoch = request.writerEpoch() != null && request.writerEpoch() > 0L ? request.writerEpoch() : 0L;
                // D28: o vínculo do pedido é a fonte de verdade; sem definição no pedido (origem 8.15 ou sem
                // vínculo), o vínculo fica nulo, sem herdar o de uma entrada antiga deste nó (ida e volta A → B → A).
                // O epoch fica no máximo entre o local e o recebido, na mesma geração. YAML e entrada vão juntos, sob
                // o lock de leitura do repositório de definições. Custódia (8.16.0): com custody=true, a reivindicação
                // inTag = tag(X) com a origem e a época dela; sem, a custódia vazia. As duas sobem o custodySeq.
                SeriesLifecycleJournal.CustodyIn custodyIn = request.carriesCustody()
                        ? new SeriesLifecycleJournal.CustodyIn(MigrationTag.of(request.migrationId()),
                                placement.ownerNodeId(), request.sourceCustodyEpoch())
                        : null;
                registry.commitMigratedEntry(request.seriesKey(), new SeriesLifecycleJournal.Entry(
                        placement.generationId(), upper, SeriesLifecycleJournal.Phase.ACTIVE, placement, null, epoch),
                        request.definitionYaml(), request.durability(), custodyIn);
            }
        } catch (RuntimeException e) {
            if (swapped) {
                if (commitCertainlyNotDurable(request)) {
                    restoreAfterFailedCommit(request, previousImage, e);
                } else {
                    // O registro do commit-in pode ter ficado durável (fsync feito antes da compactação, ou journal em
                    // falha depois do write): a imagem de X fica, e o E1 decide no restart. Restaurar aqui deixaria a
                    // imagem velha sob uma custódia que prova X.
                    LOGGER.log(Level.WARNING, "NGRRD_MIGRATE_COMMIT_KEPT série=" + request.seriesKey()
                            + " migrationId=" + request.migrationId() + " causa='" + describe(e)
                            + "' ação='imagem de X mantida; o journal decide no restart'");
                }
            }
            return failTarget(request.seriesKey(), request.migrationId(), describe(e));
        }
        staging.remove(request.migrationId());
        volume.storage().releaseReservation(request.migrationId());
        states.put(request.migrationId(), new MigrationState(request.seriesKey(), request.migrationId(),
                Role.TARGET, MigratePhase.COMMITTED, 0, 0, bytes.length, actualSha256Hex, request.storageKey(), null,
                clock.millis()));
        return new MigrateResponse(MigrateStatus.COMMITTED, null, bytes.length);
    }

    /**
     * Q1 com o journal durável (A1): só é certo que o commit-in não ficou durável se o journal não está em falha (uma
     * falha de I/O pode ter vindo depois do write ou do fsync, por exemplo na compactação) e a entrada em memória não
     * mostra a reivindicação {@code inTag == tag(X)}. Sem journal, nada foi gravado.
     */
    private boolean commitCertainlyNotDurable(MigrateCommitRequest request) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) {
            return true;
        }
        SeriesLifecycleJournal journal = lifecycle.journal();
        if (journal.isFailed()) {
            return false;
        }
        SeriesLifecycleJournal.Entry entry = journal.get(request.seriesKey());
        return entry == null || !entry.custodyValid() || entry.custody().inTag() != MigrationTag.of(request.migrationId());
    }

    /**
     * Q1: o commit-in falhou depois da troca do objeto, e é certo que o journal não o registrou. A imagem anterior volta (ou o objeto sai, se não
     * havia), sob o mesmo stripe. Se a restauração também falhar, o objeto fica com a imagem recebida e a custódia
     * (marca com impressão diferente, D2) leva a série a AMBIGUOUS, nunca a dois aceitantes.
     */
    private void restoreAfterFailedCommit(MigrateCommitRequest request, byte[] previousImage, RuntimeException cause) {
        try {
            if (previousImage != null) {
                volume.storage().atomicReplace(request.storageKey(), previousImage);
            } else {
                volume.storage().delete(request.storageKey());
            }
            registry.recordObjectWrite(request.seriesKey());
            commitRestores.increment();
            LOGGER.log(Level.WARNING, "NGRRD_MIGRATE_COMMIT_RESTORED série=" + request.seriesKey() + " migrationId="
                    + request.migrationId() + " imagemAnterior=" + (previousImage != null)
                    + " causa='" + describe(cause) + "'");
        } catch (RuntimeException restoreFailure) {
            registry.recordObjectWrite(request.seriesKey());
            cause.addSuppressed(restoreFailure);
            LOGGER.log(Level.SEVERE, "NGRRD_MIGRATE_COMMIT_RESTORE_FAILED série=" + request.seriesKey()
                    + " migrationId=" + request.migrationId()
                    + " ação='objeto fica com a imagem recebida; a custódia decide (AMBIGUOUS)'", restoreFailure);
        }
    }

    // ---------------------------------------------------------------- custódia (8.16.0)

    /**
     * {@code ngrrd.series.custody} (§6.1), sob o stripe da série e sem RPC de saída. Com {@code fenceTag != 0}: se a
     * custódia válida tem {@code inTag == fenceTag} na geração, {@code RECEIVED}; senão cerca X de forma durável
     * (append com {@code force} antes de qualquer efeito), põe X em {@code ABORTED}, remove o staging e a reserva, e
     * responde {@code NOT_RECEIVED_FENCED} com o {@code seq} corrente. Journal ou store em falha, ou teto de
     * cercamentos: {@code ERROR}.
     */
    private SeriesCustodyResponse handleCustody(SeriesCustodyRequest request) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) {
            return SeriesCustodyResponse.error(0L, "nó sem journal de lifecycle");
        }
        SeriesLifecycleJournal journal = lifecycle.journal();
        if (journal.isFailed()) {
            return SeriesCustodyResponse.error(journal.custodyEpoch(), "journal de lifecycle em falha");
        }
        String seriesKey = request.seriesKey();
        SeriesLifecycleJournal.Entry entry = journal.get(seriesKey);
        CustodyOutcome outcome = CustodyOutcome.QUERIED;
        if (request.fenceTag() != 0L) {
            if (entry != null && entry.custodyValid() && entry.custody().inTag() == request.fenceTag()
                    && Objects.equals(entry.generationId(), request.generationId())) {
                outcome = CustodyOutcome.RECEIVED;
            } else {
                CustodyFenceStore.FenceResult fenced = journal.fences().fence(seriesKey, request.generationId(),
                        request.fenceTag(), clock.millis());
                if (fenced == CustodyFenceStore.FenceResult.FAILED || fenced == CustodyFenceStore.FenceResult.FULL) {
                    LOGGER.warning("NGRRD_CUSTODY_FENCE_REFUSED série=" + seriesKey + " tag=" + request.fenceTag()
                            + " motivo=" + fenced);
                    return SeriesCustodyResponse.error(journal.custodyEpoch(), "cercamento recusado: " + fenced);
                }
                for (MigrationState state : List.copyOf(states.values())) {
                    if (state.role() == Role.TARGET && state.seriesKey().equals(seriesKey)
                            && MigrationTag.of(state.migrationId()) == request.fenceTag()) {
                        staging.remove(state.migrationId());
                        volume.storage().releaseReservation(state.migrationId());
                        updateState(state.migrationId(), seriesKey, Role.TARGET, MigratePhase.ABORTED, state.storageKey(),
                                "cercada pela custódia");
                    }
                }
                outcome = CustodyOutcome.NOT_RECEIVED_FENCED;
                LOGGER.info("NGRRD_CUSTODY_FENCED série=" + seriesKey + " tag=" + request.fenceTag() + " geração="
                        + request.generationId() + " resultado=" + fenced);
                entry = journal.get(seriesKey);
            }
        }
        return custodyResponse(journal, seriesKey, entry, outcome);
    }

    private SeriesCustodyResponse custodyResponse(SeriesLifecycleJournal journal, String seriesKey,
            SeriesLifecycleJournal.Entry entry, CustodyOutcome outcome) {
        SeriesLifecycleJournal.Custody custody = entry != null && entry.custodyValid() ? entry.custody() : null;
        boolean present = volume.storage().exists(resolveStorageKey(seriesKey));
        return new SeriesCustodyResponse(journal.custodyEpoch(), entry == null ? 0L : entry.custodySeq(),
                entry == null ? null : entry.generationId(), entry == null ? null : entry.phase().name(),
                custody != null,
                custody == null ? 0L : custody.inTag(), custody == null ? null : custody.inFrom(),
                custody == null ? 0L : custody.inFromEpoch(),
                custody == null || custody.prev() == null ? 0L : custody.prev().inTag(),
                custody == null ? 0L : custody.cededTag(), custody == null ? null : custody.cededTo(),
                custody == null ? 0L : custody.cededToEpoch(), custody == null ? 0L : custody.cededToSeq(),
                custody == null ? 0L : custody.outTag(), present, registry.isOpen(seriesKey), outcome, null);
    }

    /** {@code ngrrd.custody.release} (líder → nó marcado, §4): CAS local da marca, sob o stripe. */
    private CustodyReleaseResponse handleCustodyRelease(CustodyReleaseRequest request) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        if (lifecycle == null) {
            return new CustodyReleaseResponse(false, "nó sem journal de lifecycle");
        }
        boolean released = lifecycle.journal().releaseCededAdmin(request.seriesKey(), request.cededTag());
        if (released) {
            registry.invalidateOwnership(request.seriesKey());
            LOGGER.severe("NGRRD_CUSTODY_RELEASED série=" + request.seriesKey() + " tag=" + request.cededTag()
                    + " origem=admin");
        }
        return new CustodyReleaseResponse(released, released ? null : "marca diferente ou ausente");
    }

    /** Métricas da custódia na origem e no destino ({@code custody.*}). */
    public Map<String, Long> custodyMetrics() {
        return Map.of("custody.ceded", cededCount.sum(), "custody.finishIdentityMismatch",
                finishIdentityMismatches.sum(), "custody.commitRestored", commitRestores.sum());
    }

    // ---------------------------------------------------------------- observabilidade

    /** Snapshot das migrações concluídas com sucesso ainda presentes em {@link #states}, por papel. */
    public ExecutorMetrics metricsSnapshot() {
        long in = 0L;
        long out = 0L;
        for (MigrationState state : states.values()) {
            if (state.role() == Role.TARGET && state.phase() == MigratePhase.COMMITTED) {
                in++;
            } else if (state.role() == Role.SOURCE && state.phase() == MigratePhase.FINISHED) {
                out++;
            }
        }
        return new ExecutorMetrics(in, out);
    }

    /** Expires even unfinished transfers, releasing their admission reservations. */
    public void expireReservations(Duration timeout) {
        long threshold = clock.millis() - timeout.toMillis();
        for (var entry : states.entrySet()) {
            MigrationState state = entry.getValue();
            try (var guard = CoordinationLocks.acquire(seriesLock(state.seriesKey()))) {
                StagingBuffer buffer = staging.get(entry.getKey());
                if (buffer != null && buffer.createdAtMs < threshold) {
                    failTarget(state.seriesKey(), entry.getKey(), "migration reservation expired");
                }
            }
        }
    }

    /**
     * Remove entradas de {@link #states} (e o staging associado) que já chegaram a um resultado —
     * qualquer fase exceto {@link MigratePhase#STARTED}/{@link MigratePhase#TRANSFERRING} — há mais de
     * {@code ttl}. Chamado periodicamente pelo {@code NodeStatusReporter} (mesmo tick de
     * {@code registry.closeIdle()}).
     *
     * <p>Achado do Refuter (r2, MÉDIO): nunca remove uma entrada cuja série ainda está {@code
     * registry.isMigrating} — mesmo terminal (ex.: {@code SOURCE}/{@link MigratePhase#COMMITTED}, a
     * transferência terminou mas o {@code MIGRATE_FINISH} nunca confirmou aqui). Apagar a entrada SEM
     * antes liberar a marca deixaria a série bloqueada para sempre, sem nenhum registro em {@link
     * #states} para {@link #healStuckMigrations} encontrar e resolver depois.</p>
     *
     * @return quantas entradas foram removidas
     */
    public int sweepExpiredStates(Duration ttl) {
        long threshold = clock.millis() - ttl.toMillis();
        int removed = 0;
        for (Map.Entry<String, MigrationState> entry : states.entrySet()) {
            MigrationState state = entry.getValue();
            try (var guard = CoordinationLocks.acquire(seriesLock(state.seriesKey()))) {
                if (states.get(entry.getKey()) != state) {
                    continue;
                }
                if (isTerminal(state.phase()) && state.updatedAtMs() < threshold
                        && !registry.isMigrating(state.seriesKey())) {
                    if (states.remove(entry.getKey(), state)) {
                        peerCustody.remove(entry.getKey());
                        staging.remove(entry.getKey());
                        volume.storage().releaseReservation(entry.getKey());
                        removed++;
                    }
                }
            }
        }
        return removed;
    }

    /**
     * Autocura séries presas em {@code markMigrating} (papel {@link Role#SOURCE}, {@code
     * registry.isMigrating} ainda bloqueando {@code OPEN}/{@code withHandle}) sem atualização há mais
     * de {@code timeout}.
     *
     * <p>Candidatas: fase {@link MigratePhase#STARTED}/{@link MigratePhase#TRANSFERRING} (a migração
     * nem começou a transferir, ou está no meio), {@link MigratePhase#COMMITTED} e {@link
     * MigratePhase#FAILED} — nenhuma delas limpa {@code markMigrating} sozinha, só {@code
     * MIGRATE_ABORT}/{@code MIGRATE_FINISH} fazem isso, e é justamente a entrega deles que pode se
     * perder. {@code COMMITTED} (achado do Refuter r2, MÉDIO): a transferência terminou com sucesso e o
     * destino já confirmou (ver {@link #transfer}), mas sem {@code MIGRATE_FINISH} a marca fica —
     * "transferência concluída, FINISH perdido". {@code FAILED} (achado do Refuter r3): a transferência
     * falhou (chunk/commit recusado, falha de transporte — ver {@link #transfer}) e o coordenador
     * decide abortar, mas sem o {@code MIGRATE_ABORT} chegar aqui a marca também fica presa — com a
     * revalidação do item 1 da rodada anterior (r2), isso pode acontecer mesmo SEM perda de rede, se a
     * reversão do catálogo em {@code MigrationCoordinator#abort} não for gravada (precondição falhou):
     * nesse caso nenhum ABORT é enviado a lugar nenhum, de propósito. Nenhuma das duas é terminal do
     * ponto de vista de {@code markMigrating} continuar bloqueando a série, mesmo sendo terminal para
     * {@link #isTerminal} (que rege só {@link #sweepExpiredStates}).</p>
     *
     * <p>Achado dos MÉDIOS do Refuter: se o {@code MIGRATE_ABORT} ou o {@code MIGRATE_FINISH} do
     * coordenador nunca chegam a este nó (rede, nó reiniciado entre o envio e a entrega), a série fica
     * bloqueada para sempre — mesmo depois de o catálogo já ter um desfecho definitivo. Chamado
     * periodicamente pelo {@code NodeStatusReporter} (mesmo tick de {@link #sweepExpiredStates}),
     * consulta {@code placementStrong} — NUNCA a réplica local — para decidir: {@code ACTIVE(self)} → o
     * ABORT se perdeu, {@link SeriesHandleRegistry#clearMigrating} libera a série de volta ao serviço
     * normal aqui; {@code ACTIVE(outro)} → o FINISH se perdeu, aplica a MESMA limpeza de {@link
     * #handleFinish} (via {@link #applyFinishLocally}), agora com a confirmação forte já em mãos.
     * Qualquer outro resultado ({@code MIGRATING}, ausente) não mexe: o desfecho real ainda não está
     * definido, agir seria um chute.</p>
     *
     * <p>Com o fechamento sinalizado, a varredura para antes da próxima série; a resolução já começada termina.</p>
     *
     * @return quantas séries presas foram resolvidas (nos dois sentidos combinados)
     */
    public int healStuckMigrations(Duration timeout) {
        long threshold = clock.millis() - timeout.toMillis();
        int healed = 0;
        for (Map.Entry<String, MigrationState> entry : states.entrySet()) {
            if (closed) {
                break;
            }
            MigrationState state = entry.getValue();
            try (var guard = CoordinationLocks.acquire(seriesLock(state.seriesKey()))) {
                if (states.get(entry.getKey()) != state) {
                    continue;
                }
                if (state.role() != Role.SOURCE || !isStuckCandidatePhase(state.phase())
                        || state.updatedAtMs() >= threshold) {
                    continue;
                }
                String seriesKey = state.seriesKey();
                if (!registry.isMigrating(seriesKey)) {
                    // Já resolvida por outro caminho (ex.: MIGRATE_ABORT/FINISH chegou entre esta varredura
                    // e a anterior) — nada a curar.
                    continue;
                }
                Optional<SeriesPlacement> strong = catalog.placementStrong(seriesKey);
                if (closed) {
                    break; // a leitura forte pode demorar: nada de gravação nova depois do sinal
                }
                if (strong.isEmpty() || strong.get().state() != PlacementState.ACTIVE) {
                    // MIGRATING (ainda em curso de verdade, ou outra migração já a sucedeu) ou ausente: o
                    // desfecho real ainda não está definido — não é seguro agir.
                    continue;
                }
                SeriesPlacement placement = strong.get();
                String migrationId = entry.getKey();
                if (placement.isOwnedBy(self.value())) {
                    LOGGER.log(Level.INFO, "Autocura de " + seriesKey + " (migrationId=" + migrationId + "): presa em "
                            + "markMigrating há mais de " + timeout + " sem MIGRATE_ABORT — líder confirma "
                            + "ACTIVE(self), liberando de volta ao serviço normal");
                    registry.clearMigrating(seriesKey);
                    SeriesLifecycleJournal.Entry marked = journalEntry(seriesKey);
                    if (marked != null && marked.marked()) {
                        requestResolution(seriesKey); // a marca continua recusando até o resolvedor decidir
                    }
                    updateState(migrationId, seriesKey, Role.SOURCE, MigratePhase.ABORTED, state.storageKey(),
                            "autocura: MIGRATE_ABORT nunca chegou, placement forte confirma ACTIVE(self)");
                } else {
                    if (!finishIdentityMatches(seriesKey, migrationId)) {
                        // Mesma identidade do FINISH: sem outTag desta migração, não apaga; só libera a marca de
                        // migração em memória (a custódia durável continua recusando, se houver marca).
                        registry.clearMigrating(seriesKey);
                        updateState(migrationId, seriesKey, Role.SOURCE, MigratePhase.FINISHED, state.storageKey(),
                                "autocura: identidade do FINISH não confere");
                        healed++;
                        continue;
                    }
                    LOGGER.log(Level.WARNING, "Autocura de " + seriesKey + " (migrationId=" + migrationId + "): presa "
                            + "em markMigrating há mais de " + timeout + " sem MIGRATE_FINISH — líder confirma "
                            + "ACTIVE(" + placement.ownerNodeId() + "), aplicando o FINISH local agora");
                    applyFinishLocally(seriesKey, migrationId, state.storageKey());
                }
                healed++;
            }
        }
        return healed;
    }

    /**
     * Encerra as transferências ({@code ngrrd-migration-src}) sem interromper gravação: a thread grava a marca "cedida" no
     * journal, e uma interrupção ali fecharia o canal para o nó inteiro. Sinaliza o cancelamento, visto por
     * {@link #transferActive} entre as etapas e dentro da espera de banda, acorda só a espera por outro nó
     * ({@link CancellableRpc}); o {@link #close()} espera até {@link #CLOSE_TIMEOUT} e libera as reservas de entrada. Uma
     * thread que passe do limite sai na próxima checagem, sem marca nova; a que já gravou a marca só envia o commit e
     * atualiza o estado em memória. Não fecha o volume nem o registry.
     */
    @Override
    public void signalClose() {
        if (closed) {
            return;
        }
        closed = true;
        cancellableRpc.cancel();
        transferExecutor.shutdown();
    }

    @Override
    public void closeWithin(CloseBudget budget) {
        if (closeAwaited) {
            return;
        }
        closeAwaited = true;
        signalClose();
        budget.await(transferExecutor, closeTimeout, LOGGER, "Transferências de migração do nó " + self);
        // Depois da espera: as transferências de saída não usam as reservas de entrada, e as admitidas durante ela saem aqui.
        staging.keySet().forEach(volume.storage()::releaseReservation);
        staging.clear();
    }

    @Override
    public void close() {
        closeWithin(new CloseBudget(closeTimeout));
    }

    /** Gancho de teste: teto da espera do {@link #close()}. */
    void closeTimeoutForTests(Duration timeout) {
        this.closeTimeout = Objects.requireNonNull(timeout, "timeout");
    }

    // ---------------------------------------------------------------- internos

    private Optional<MigrationState> activeSourceStateFor(String seriesKey) {
        return states.values().stream()
                .filter(state -> state.role() == Role.SOURCE && state.seriesKey().equals(seriesKey)
                        && (!isTerminal(state.phase())
                            || state.phase() == MigratePhase.COMMITTED && registry.isMigrating(seriesKey)))
                .findFirst();
    }

    private static boolean isTerminal(MigratePhase phase) {
        return phase != MigratePhase.STARTED && phase != MigratePhase.TRANSFERRING;
    }

    /**
     * Fases candidatas a {@link #healStuckMigrations} — ver Javadoc do método para o porquê de
     * COMMITTED e FAILED entrarem (nenhuma delas é {@link #isTerminal} do ponto de vista de {@code
     * markMigrating} continuar bloqueando a série: só {@code MIGRATE_ABORT}/{@code MIGRATE_FINISH}
     * limpam a marca, e é exatamente a chegada deles que pode se perder).
     */
    private static boolean isStuckCandidatePhase(MigratePhase phase) {
        return phase == MigratePhase.STARTED || phase == MigratePhase.TRANSFERRING
                || phase == MigratePhase.COMMITTED || phase == MigratePhase.FAILED;
    }

    private void updateState(String migrationId, String seriesKey, Role role, MigratePhase phase, String storageKey,
            String message) {
        states.compute(migrationId, (id, old) -> new MigrationState(seriesKey, migrationId, role, phase,
                old != null ? old.chunksReceived() : 0, old != null ? old.chunksExpected() : 0,
                old != null ? old.bytes() : 0L, old != null ? old.sha256Hex() : null,
                storageKey != null ? storageKey : (old != null ? old.storageKey() : null), message, clock.millis()));
    }

    private boolean isCurrentTarget(String seriesKey, String migrationId) {
        return catalog.placementStrong(seriesKey).filter(p -> isCurrentTarget(p, migrationId)).isPresent();
    }

    private boolean isCurrentTarget(SeriesPlacement placement, String migrationId) {
        return placement.state() == PlacementState.MIGRATING && migrationId.equals(placement.migrationId())
                && self.value().equals(placement.targetNodeId());
    }

    private boolean transferActive(String migrationId) {
        MigrationState state = states.get(migrationId);
        return !closed && state != null
                && state.role() == Role.SOURCE && !isTerminal(state.phase());
    }

    private void updatePhase(String migrationId, MigratePhase phase, String message) {
        states.computeIfPresent(migrationId, (id, old) -> isTerminal(old.phase()) ? old
                : new MigrationState(old.seriesKey(), old.migrationId(), old.role(), phase,
                        old.chunksReceived(), old.chunksExpected(), old.bytes(), old.sha256Hex(),
                        old.storageKey(), message, clock.millis()));
    }

    private static String describe(RuntimeException e) {
        String message = e.getMessage();
        return e.getClass().getSimpleName() + (message != null ? ": " + message : "");
    }

    private int chunkCount(long totalBytes) {
        if (totalBytes <= 0) {
            return 1;
        }
        return (int) ((totalBytes + migrationChunkBytes - 1) / migrationChunkBytes);
    }

    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível na JVM", e);
        }
    }

    /** Acumulador de chunks recebidos por uma migração em curso no destino. */
    private static final class StagingBuffer {
        private final long expectedBytes;
        private final String storageKey;
        private final long createdAtMs;
        private final boolean liveCopy;
        private byte[] image;
        private int patchSequence;
        private MigratePatchRequest lastPatch;
        private StagingBuffer(long expectedBytes, String storageKey, boolean liveCopy, long createdAtMs) {
            this.expectedBytes = expectedBytes;
            this.storageKey = storageKey;
            this.createdAtMs = createdAtMs;
            this.liveCopy = liveCopy;
        }
        private byte[] image() {
            if (image == null) {
                image = out.toByteArray();
                out = null;
            }
            return image;
        }
        private ByteArrayOutputStream out = new ByteArrayOutputStream();
        private int chunksReceived;
        private int totalExpected = -1;
    }
}
