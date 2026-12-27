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

import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.metrics.LatencyHistogram;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.definition.NgrrdDefinition;
import dev.nishisan.utils.oss.definition.ObjectNaming;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Atende, no dono da série, os comandos {@link Commands#OWNER_COMMANDS}:
 * {@code open}, {@code writeBatch}, {@code checkpoint}, {@code flush},
 * {@code read}, {@code readPreset} e {@code close}.
 *
 * <p>Toda operação passa antes por {@link #ownership} ({@link #ownershipBatch} no
 * {@code writeBatch}), que decide se este nó é mesmo o dono segundo sua cópia local
 * (eventual) do catálogo — cobrindo o caso de corrida líder→dono (via
 * {@code placementHint}) e o de catálogo local atrasado (via
 * {@link SeriesHandleRegistry#isOpen}). Desde a issue #177, um redirecionamento
 * ({@code WRONG_OWNER}/{@code MIGRATING}) tirado da réplica local só sai depois de
 * confirmado no líder (ver {@link #ownershipBatch}).</p>
 *
 * <p>Nenhum método aqui manuseia um {@link NgrrdHandle} bruto: toda operação
 * passa por {@link SeriesHandleRegistry#withHandle}, que serializa contra
 * fechamentos concorrentes (ver Javadoc de {@link SeriesHandleRegistry}). Todos
 * os comandos que usam o handle — {@code writeBatch}, {@code checkpoint},
 * {@code flush}, {@code read} e {@code readPreset} — passam por
 * {@link #withHandleSelfHealing}, que se auto-cura de um fechamento por
 * ociosidade/LRU tentando {@link SeriesHandleRegistry#reopenIfKnown} antes de
 * desistir. Desde a 8.16, com a definição persistida ligada, a auto-cura também
 * reabre pelo vínculo do journal — depois de um restart ou de um {@code CLOSE}
 * explícito (D4) —, sempre depois da barreira de dono no líder
 * ({@link #ownerBarrier}); sem vínculo persistido, um {@code CLOSE} continua
 * levando a {@code NOT_OPEN} até um novo {@code open}.</p>
 *
 * <p><b>Escopo de lock do {@code checkpoint}/{@code flush} (8.14.0).</b> O gate de lifecycle, a
 * checagem de dono, a auto-cura e o <em>enfileiramento</em> do checkpoint
 * ({@link SeriesHandleRegistry.SeriesAccess#checkpointAsync()}) continuam sob o stripe de operação da
 * série e sob o lock dela, como antes. A espera pelo checkpoint (fila da série + fsync no pool de
 * writers) acontece depois de soltar os dois: um {@code writeBatch} que pega o mesmo stripe, ou que
 * escreve na mesma série, não espera mais o I/O de durabilidade de um checkpoint em curso. A auto-cura
 * nunca sai do stripe: ela corre contra {@code closeForDeletion} (delete) e contra
 * {@code discard}+{@code atomicReplaceReserved} ({@code MIGRATE_COMMIT}), que também o seguram.</p>
 */
public final class StorageRequestHandler extends RequestHandlerSupport {

    /**
     * Consulta de placement consumida por este handler — isola a dependência
     * de {@code CatalogService} para permitir testes com fake, sem subir um
     * {@code NGrid} real.
     */
    public interface PlacementLookup {
        /** Leitura eventual (replicada localmente); pode estar vazia/atrasada logo após um restart. */
        Optional<SeriesPlacement> placementLocal(String seriesKey);

        /**
         * Leitura forte (round-trip ao líder). Usada como último recurso em
         * {@link #ownership} quando a réplica local não tem a entrada — nunca
         * responder {@code WRONG_OWNER} com dono desconhecido só porque a
         * cópia local ainda não convergiu.
         */
        Optional<SeriesPlacement> placementStrong(String seriesKey);

        /**
         * Placements de {@code seriesKeys} no líder, numa consulta em lote com prazo total {@code maxWait}
         * (issue #177) — usada para confirmar todo redirecionamento derivado da réplica local. Chaves
         * ausentes no líder ficam fora do mapa. Nunca deve bloquear além de {@code maxWait}: o adaptador de
         * produção usa {@code ngrrd.catalog.lookup}, não {@link #placementStrong} (que, num seguidor, pode
         * bloquear por muito mais que o prazo dentro do core).
         *
         * <p>O default consulta {@link #placementStrong} chave a chave e não respeita o prazo — existe só
         * para implementações de teste que não se importam com isso.</p>
         *
         * @throws RuntimeException em qualquer falha da consulta (sem líder, prazo esgotado, transporte);
         *         nunca resposta parcial
         */
        default Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys, Duration maxWait) {
            Map<String, SeriesPlacement> found = new LinkedHashMap<>();
            for (String seriesKey : seriesKeys) {
                placementStrong(seriesKey).ifPresent(placement -> found.put(seriesKey, placement));
            }
            return found;
        }

        /**
         * Se a réplica local do catálogo já é a autoritativa — este nó é o líder — e um redirecionamento
         * derivado dela dispensa a confirmação de {@link #placementsAtLeader}.
         */
        default boolean localIsAuthoritative() {
            return false;
        }

        /**
         * Se este nó conhece um líder a quem perguntar. Sem líder (eleição em curso), um redirecionamento
         * derivado da réplica local é respondido por ela na hora, sem pagar o prazo de
         * {@link #placementsAtLeader} para descobrir o óbvio.
         */
        default boolean leaderKnown() {
            return true;
        }
    }

    /**
     * Snapshot das métricas deste handler, incluindo latência (M2) de
     * {@code writeBatch}/{@code checkpoint}/leitura ({@code read}+{@code readPreset}
     * somados no mesmo histograma).
     *
     * @param samplesFailed amostras descartadas por {@link SeriesStatus#ERROR} — não inclui
     *                      pendências rejeitadas por {@code WRONG_OWNER}/{@code NOT_OPEN}/
     *                      {@code MIGRATING} (essas são retentadas pelo cliente, não perdidas)
     * @param flushes       total de requisições {@code flush} atendidas com sucesso
     * @param leaderConfirmations       leituras fortes de placement feitas no líder para confirmar o dono
     *                                  de uma série sem objeto no volume, antes de criá-la ou de responder
     *                                  {@code NOT_FOUND} a um {@code OPEN} (issue #174) — inclui as que
     *                                  falharam no transporte
     * @param leaderConfirmationLatency latência dessas leituras fortes
     * @param redirectConfirmations        séries cujo redirecionamento derivado da réplica local foi enviado
     *                                     ao líder para confirmação (issue #177), incluindo as consultas que
     *                                     falharam
     * @param redirectOverrides            redirecionamentos em que a resposta do líder divergiu da réplica
     *                                     local (a réplica estava atrasada)
     * @param redirectConfirmationFailures redirecionamentos respondidos pela réplica local porque a
     *                                     confirmação no líder falhou ou estava em cooldown após uma falha
     * @param redirectCacheHits            redirecionamentos respondidos por uma confirmação recente do líder
     *                                     em cache
     */
    public record StorageHandlerMetrics(
            long writeBatches,
            long samplesWritten,
            long samplesFailed,
            long reads,
            long checkpoints,
            long flushes,
            Map<SeriesStatus, Long> errorsByStatus,
            LatencySnapshot writeBatchLatency,
            LatencySnapshot checkpointLatency,
            LatencySnapshot readLatency,
            long leaderConfirmations,
            LatencySnapshot leaderConfirmationLatency,
            long redirectConfirmations,
            long redirectOverrides,
            long redirectConfirmationFailures,
            long redirectCacheHits) {

        public StorageHandlerMetrics {
            errorsByStatus = Map.copyOf(Objects.requireNonNullElse(errorsByStatus, Map.of()));
            writeBatchLatency = Objects.requireNonNullElse(writeBatchLatency, LatencySnapshot.EMPTY);
            checkpointLatency = Objects.requireNonNullElse(checkpointLatency, LatencySnapshot.EMPTY);
            readLatency = Objects.requireNonNullElse(readLatency, LatencySnapshot.EMPTY);
            leaderConfirmationLatency = Objects.requireNonNullElse(leaderConfirmationLatency, LatencySnapshot.EMPTY);
        }

        /** Assinatura anterior à 8.6.0, sem as métricas de confirmação no líder (zeradas). */
        public StorageHandlerMetrics(long writeBatches, long samplesWritten, long samplesFailed, long reads,
                long checkpoints, long flushes, Map<SeriesStatus, Long> errorsByStatus,
                LatencySnapshot writeBatchLatency, LatencySnapshot checkpointLatency, LatencySnapshot readLatency) {
            this(writeBatches, samplesWritten, samplesFailed, reads, checkpoints, flushes, errorsByStatus,
                    writeBatchLatency, checkpointLatency, readLatency, 0L, LatencySnapshot.EMPTY);
        }

        /** Assinatura da 8.6.0, sem as métricas de confirmação de redirecionamento (zeradas). */
        public StorageHandlerMetrics(long writeBatches, long samplesWritten, long samplesFailed, long reads,
                long checkpoints, long flushes, Map<SeriesStatus, Long> errorsByStatus,
                LatencySnapshot writeBatchLatency, LatencySnapshot checkpointLatency, LatencySnapshot readLatency,
                long leaderConfirmations, LatencySnapshot leaderConfirmationLatency) {
            this(writeBatches, samplesWritten, samplesFailed, reads, checkpoints, flushes, errorsByStatus,
                    writeBatchLatency, checkpointLatency, readLatency, leaderConfirmations, leaderConfirmationLatency,
                    0L, 0L, 0L, 0L);
        }
    }

    private static final Logger LOGGER = Logger.getLogger(StorageRequestHandler.class.getName());

    /** Prazo do cache negativo de {@code placementStrong}: evita martelar o líder por chave. */
    private static final Duration NEGATIVE_LOOKUP_CACHE_TTL = Duration.ofSeconds(5);
    /**
     * Prazo total da confirmação no líder dos redirecionamentos derivados da réplica local (issue #177) —
     * uma consulta por requisição. Curto de propósito: o {@code OPEN} confirma segurando um lock de
     * coordenação da série, e uma escrita em lote espera por ela antes de responder.
     */
    private static final Duration OWNER_CONFIRMATION_TIMEOUT = Duration.ofSeconds(2);
    /** Validade de uma confirmação do líder no {@link #confirmedPlacements}. */
    private static final Duration CONFIRMED_PLACEMENT_TTL = Duration.ofSeconds(5);
    /** Teto de entradas do {@link #confirmedPlacements}. */
    private static final int CONFIRMED_PLACEMENT_MAX_ENTRIES = 100_000;
    /**
     * Depois de uma falha da confirmação no líder, os redirecionamentos seguem a réplica local (o
     * comportamento da 8.6.0) por este tempo, sem nova consulta — com o líder indisponível, cada
     * requisição pagaria o prazo inteiro de {@link #OWNER_CONFIRMATION_TIMEOUT}.
     */
    private static final Duration REDIRECT_CONFIRMATION_COOLDOWN = Duration.ofSeconds(1);
    /**
     * Uma confirmação no líder em curso há mais que isto é tratada como "presa" (líder lento ou
     * inalcançável): enquanto ela não termina, as requisições seguintes respondem pela réplica local em vez
     * de abrir outra consulta que também esperaria o prazo inteiro. No caminho saudável a consulta leva
     * milissegundos e nunca chega aqui. Por desenho, uma confirmação legitimamente lenta (acima do limiar)
     * também faz as requisições concorrentes responderem pela réplica local até ela terminar — no máximo
     * {@link #OWNER_CONFIRMATION_TIMEOUT}.
     */
    private static final Duration STALLED_CONFIRMATION_THRESHOLD = Duration.ofMillis(500);
    /** Séries por consulta em {@link #confirmRemovedCopies}: cabem no prazo de uma. */
    private static final int REMOVED_COPY_CONFIRMATION_BATCH = 500;
    /** Faixas do contador de geração de posse ({@link #ownershipGenerations}). */
    private static final int OWNERSHIP_GENERATION_STRIPES = 1024;

    /**
     * {@link Commands#SERIES_EXISTS} e {@link Commands#SERIES_EXISTS_BATCH} não passam pela checagem de
     * {@link #ownership} — não têm dono.
     */
    private static final Set<String> HANDLED_COMMANDS = Stream
            .concat(Commands.OWNER_COMMANDS.stream(), Stream.of(Commands.SERIES_EXISTS, Commands.SERIES_EXISTS_BATCH))
            .collect(Collectors.toUnmodifiableSet());

    /** Gate de uma série sem entrada no journal num lote em que o líder já falhou: recusa retentável, sem ler nada. */
    private static final SeriesLifecycleService.EntryGate LEADER_FAILED_GATE =
            new SeriesLifecycleService.EntryGate(SeriesStatus.MIGRATING, null);

    /** Prazo padrão da espera do OPEN pelo commit síncrono (vínculo ou epoch): o {@code requestTimeout} padrão do nó. */
    static final Duration DEFAULT_DURABILITY_TIMEOUT = Duration.ofSeconds(20);
    private volatile Duration durabilityTimeout = DEFAULT_DURABILITY_TIMEOUT;

    /**
     * Prazo da espera do OPEN, fora do stripe, pelo commit síncrono do vínculo ou do epoch; o nó usa o
     * {@code requestTimeout}. No estouro, o OPEN responde {@code ERROR}, mas o commit já enfileirado não é desfeito e
     * pode concluir depois: o epoch ou o vínculo fica durável sem que nenhum OK tenha saído. Isso só cerca mais (um
     * epoch maior durável recusa escritores menores) e o cliente, que recebeu {@code ERROR}, reabre a série.
     */
    public void durabilityTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) throw new IllegalArgumentException("timeout deve ser > 0");
        this.durabilityTimeout = timeout;
    }

    private GeometryService geometryService;
    /** Enables replicated geometry tracking in a fully wired storage node. */
    public void geometryService(GeometryService service) { this.geometryService = service; }
    private final PlacementLookup placementLookup;
    private final SeriesHandleRegistry registry;
    private final BlobVolume volume;
    private final String seriesObjectPrefix;
    private final NodeId self;
    private final Durability defaultDurability;
    private final OnGeometryChange defaultOnGeometryChange;
    private final Clock clock;

    private final LongAdder writeBatchesCount = new LongAdder();
    private final LongAdder samplesWrittenCount = new LongAdder();
    private final LongAdder samplesFailedCount = new LongAdder();
    private final LongAdder readsCount = new LongAdder();
    private final LongAdder checkpointsCount = new LongAdder();
    private final LongAdder flushesCount = new LongAdder();
    private final ConcurrentMap<SeriesStatus, LongAdder> errorsByStatus = new ConcurrentHashMap<>();
    private final LatencyHistogram writeBatchLatency = new LatencyHistogram();
    private final LatencyHistogram checkpointLatency = new LatencyHistogram();
    private final LatencyHistogram readLatency = new LatencyHistogram();
    private final LongAdder leaderConfirmationsCount = new LongAdder();
    private final LatencyHistogram leaderConfirmationLatency = new LatencyHistogram();
    private final ConcurrentMap<String, Long> negativeLookupCacheExpiryMs = new ConcurrentHashMap<>();
    private final LongAdder redirectConfirmationsCount = new LongAdder();
    private final LongAdder redirectOverridesCount = new LongAdder();
    private final LongAdder redirectConfirmationFailuresCount = new LongAdder();
    private final LongAdder redirectCacheHitsCount = new LongAdder();
    /**
     * Cache positivo das confirmações do líder (issue #177), por série. Uma entrada só vale dentro do prazo
     * e enquanto a réplica local não tiver avançado além dela ({@code updatedAtEpochMs} local maior que o
     * confirmado — os dois carimbados pelo relógio do líder). Invalidada por
     * {@link SeriesHandleRegistry#addOwnershipChangeListener} a cada mudança local de posse.
     */
    private final ConcurrentMap<String, ConfirmedPlacement> confirmedPlacements = new ConcurrentHashMap<>();
    /** Até quando (relógio {@link #clock}) os redirecionamentos seguem a réplica local após uma falha. */
    private volatile long redirectConfirmationCooldownUntilMs;
    /**
     * Se a última confirmação no líder terminou em falha. Enquanto verdadeiro, passado o cooldown, só UMA
     * consulta de sonda ({@link #confirmationProbeInFlight}) vai ao líder por vez; as demais respondem pela
     * réplica local. Com o líder saudável ({@code false}) as confirmações correm em paralelo, sem trava.
     */
    private volatile boolean leaderConfirmationDegraded;
    private final AtomicBoolean confirmationProbeInFlight = new AtomicBoolean();
    /** Confirmações no líder em curso: ficha → instante de início (relógio {@link #clock}). */
    private final ConcurrentMap<Long, Long> confirmationsInFlight = new ConcurrentHashMap<>();
    private final AtomicLong confirmationTokens = new AtomicLong();
    /**
     * Geração de posse por faixa de {@code seriesKey}, incrementada a cada mudança local de posse
     * ({@link SeriesHandleRegistry#addOwnershipChangeListener}). Uma confirmação lê a geração antes da
     * consulta ao líder e só grava no {@link #confirmedPlacements} se ela não mudou — senão uma consulta em
     * voo durante a mudança ressuscitaria no cache a posse anterior. Colisão de faixa só faz deixar de
     * cachear (nunca cacheia a mais).
     */
    private final AtomicLongArray ownershipGenerations = new AtomicLongArray(OWNERSHIP_GENERATION_STRIPES);
    /** Respostas do líder sobre cópias removidas ({@link #removedCopyOwnership}); velhas, ainda valem até a renovação. */
    private final ConcurrentMap<String, RemovedCopyAnswer> removedCopyAnswers = new ConcurrentHashMap<>();
    /** Cópias removidas a confirmar, com o placement da réplica local na hora do pedido. */
    private final ConcurrentMap<String, SeriesPlacement> removedCopiesToConfirm = new ConcurrentHashMap<>();
    private final AtomicBoolean removedCopyConfirmationRunning = new AtomicBoolean();
    private volatile long removedCopyCooldownUntilMs;

    public StorageRequestHandler(Transport transport, PlacementLookup placementLookup,
            SeriesHandleRegistry registry, BlobVolume volume, String seriesObjectPrefix, NodeId self,
            Durability defaultDurability, OnGeometryChange defaultOnGeometryChange, Clock clock) {
        super(transport, HANDLED_COMMANDS);
        this.placementLookup = Objects.requireNonNull(placementLookup, "placementLookup");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.seriesObjectPrefix = Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        this.self = Objects.requireNonNull(self, "self");
        this.defaultDurability = Objects.requireNonNull(defaultDurability, "defaultDurability");
        this.defaultOnGeometryChange = Objects.requireNonNull(defaultOnGeometryChange, "defaultOnGeometryChange");
        this.clock = Objects.requireNonNull(clock, "clock");
        registry.addOwnershipChangeListener(this::onOwnershipChanged);
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        // OPEN: o stripe já foi solto quando handleOpen devolve; um commit síncrono do vínculo é esperado só agora.
        if (command.equals(Commands.OPEN)) return awaitIfPending(handleOpen((OpenRequest) body));
        if (command.equals(Commands.WRITE_BATCH)) return handleWriteBatch((WriteBatchRequest) body);
        String key = body instanceof SeriesCommandRequest r ? r.seriesKey()
                : body instanceof ReadRequest r ? r.seriesKey() : body instanceof ReadPresetRequest r ? r.seriesKey() : null;
        String generation = body instanceof SeriesCommandRequest r ? r.generationId()
                : body instanceof ReadRequest r ? r.generationId() : body instanceof ReadPresetRequest r ? r.generationId() : null;
        if (key == null) return awaitIfPending(dispatch(command, body));
        Object result;
        try (var guard = CoordinationLocks.acquire(registry.operationLock(key))) {
            SeriesLifecycleService.GateRefusal gate = registry.lifecycle() == null ? null
                    : registry.lifecycle().gateRefusal(key, generation);
            if (gate != null) {
                // CLOSE não consulta o dono: fechar uma série que não está mais aqui não precisa de prova.
                Refusal refusal = command.equals(Commands.CLOSE) ? closeRefusal(key, gate)
                        : gateRefusal(key, generation, gate, needsOwnership(gate)
                                ? removedCopyOwnership(key, ownershipOrUnknown(key)) : null);
                SeriesStatus blocked = refusal.status();
                recordRefusal(key, blocked);
                // WRONG_OWNER leva a dica do dono, como o redirecionamento comum.
                String owner = blocked == SeriesStatus.WRONG_OWNER ? refusal.owner() : self.value();
                if (body instanceof ReadRequest) return new ReadResponse(blocked, owner, null, refusal.message());
                if (body instanceof ReadPresetRequest) return new ReadPresetResponse(blocked, owner, null, refusal.message());
                return new SeriesStatusResponse(blocked, owner, refusal.message());
            }
            result = dispatch(command, body);
        }
        // Checkpoint/flush: o stripe (e o lock da série) já foram soltos; só agora espera o writer.
        return awaitIfPending(result);
    }

    private static Object awaitIfPending(Object result) {
        if (result instanceof PendingCheckpoint pending) return pending.await();
        if (result instanceof PendingOpen pending) return pending.await();
        return result;
    }

    private Object dispatch(String command, Object body) {
        return switch (command) {
            case Commands.CHECKPOINT -> handleCheckpoint((SeriesCommandRequest) body);
            case Commands.FLUSH -> handleFlush((SeriesCommandRequest) body);
            case Commands.READ -> handleRead((ReadRequest) body);
            case Commands.READ_PRESET -> handleReadPreset((ReadPresetRequest) body);
            case Commands.CLOSE -> handleClose((SeriesCommandRequest) body);
            case Commands.SERIES_EXISTS -> handleSeriesExists((SeriesExistsRequest) body);
            case Commands.SERIES_EXISTS_BATCH -> handleSeriesExistsBatch((SeriesExistsBatchRequest) body);
            default -> throw new IllegalArgumentException(command);
        };
    }

    /**
     * ALTO-1 do M4: responde se este nó possui fisicamente o objeto da série no seu volume local, sem
     * abrir handle nenhum e sem checagem de dono — quem chama já decidiu, via catálogo, que este é o nó
     * a perguntar (tipicamente o dono forte).
     *
     * <p>BAIXO-E do Refuter: só {@code volume.storage().exists(key)} — nunca {@code get(key)}, que
     * carregaria o objeto inteiro (potencialmente dezenas de MB) na memória só para medir o tamanho.
     * {@code BlobStorage}/{@code NgrrdStorage} não expõe uma API barata de tamanho (só {@code exists}
     * booleano ou {@code get} que lê tudo), então {@code bytes} é sempre {@code -1} quando
     * {@code exists=true} — documentado em {@link SeriesExistsResponse#bytes()}.</p>
     */
    private SeriesExistsResponse handleSeriesExists(SeriesExistsRequest request) {
        String objectKey = SeriesObjectKeys.objectKey(seriesObjectPrefix, request.seriesKey());
        boolean exists = volume.storage().exists(objectKey);
        // E2 (8.16.0, §5.8): uma série com marca "cedida" não confirma posse a quem pergunta (reconciliadores e PURGE):
        // a cópia daqui pode não ser a válida. O _BATCH responde a presença física, sem mudança (R-C3).
        if (exists && registry.lifecycle() != null && registry.lifecycle().custodyBlocks(request.seriesKey())) {
            exists = false;
        }
        return new SeriesExistsResponse(exists, exists ? -1L : 0L);
    }

    /**
     * Variante em lote de {@link #handleSeriesExists}: mesma checagem barata ({@code exists}, sem
     * {@code get}), sem abrir handle e sem checagem de dono, usada pela verificação física em lote do
     * cliente. Pedidos acima de {@link SeriesExistsBatchRequest#MAX_KEYS} são recusados com
     * {@link SeriesStatus#ERROR} em vez de processados parcialmente.
     */
    private SeriesExistsBatchResponse handleSeriesExistsBatch(SeriesExistsBatchRequest request) {
        if (request.seriesKeys().size() > SeriesExistsBatchRequest.MAX_KEYS) {
            return SeriesExistsBatchResponse.error("lote com " + request.seriesKeys().size()
                    + " chaves excede o máximo de " + SeriesExistsBatchRequest.MAX_KEYS);
        }
        Set<String> present = request.seriesKeys().stream()
                .filter(seriesKey -> volume.storage().exists(SeriesObjectKeys.objectKey(seriesObjectPrefix, seriesKey)))
                .collect(Collectors.toUnmodifiableSet());
        return SeriesExistsBatchResponse.ok(present);
    }

    /** Snapshot atual das métricas do handler. */
    public StorageHandlerMetrics metricsSnapshot() {
        Map<SeriesStatus, Long> errors = errorsByStatus.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().sum()));
        return new StorageHandlerMetrics(writeBatchesCount.sum(), samplesWrittenCount.sum(), samplesFailedCount.sum(),
                readsCount.sum(), checkpointsCount.sum(), flushesCount.sum(), errors, writeBatchLatency.snapshot(),
                checkpointLatency.snapshot(), readLatency.snapshot(), leaderConfirmationsCount.sum(),
                leaderConfirmationLatency.snapshot(), redirectConfirmationsCount.sum(), redirectOverridesCount.sum(),
                redirectConfirmationFailuresCount.sum(), redirectCacheHitsCount.sum());
    }

    /** Detecção de chave com barra na borda (Q2, 8.16.0). */
    private volatile SeriesKeyAudit seriesKeyAudit = new SeriesKeyAudit(Clock.systemUTC());

    /** Usa o auditor de chaves compartilhado pelo nó (OPEN e PLACE contam no mesmo {@code seriesKey.slashEdge}). */
    public void seriesKeyAudit(SeriesKeyAudit audit) {
        this.seriesKeyAudit = Objects.requireNonNull(audit, "audit");
    }

    /**
     * Sob o stripe da série. Devolve a resposta, ou um {@link PendingOpen} quando o OK depende de um commit síncrono
     * do vínculo (troca de hash na mesma geração, §2.3.2), esperado por {@link #handle} depois de soltar o stripe.
     */
    private Object handleOpen(OpenRequest request) {
        seriesKeyAudit.check(request.seriesKey(), "OPEN");
        try (var guard = CoordinationLocks.acquire(registry.operationLock(request.seriesKey()))) {
            if (registry.lifecycle() != null) {
                String generation = request.placementHint() == null ? null : request.placementHint().generationId();
                // 8.16: com a cerca ligada, a entrada criada por este OPEN já nasce com o epoch (um fsync só).
                // Série em migração responde MIGRATING sem tocar o epoch (MigrationExecutor.commitRequest): a entrada
                // criada aqui nasce com epoch 0, como antes. A leitura é feita sob o mesmo stripe da checagem de
                // MIGRATING logo abaixo, onde markMigrating e a cópia online também rodam.
                long bornEpoch = fencing() != null && hasWriterEpoch(request) && !registry.isMigrating(request.seriesKey())
                        ? request.writerEpoch() : 0L;
                SeriesLifecycleService.OpenRefusal refusal = registry.lifecycle().openRefusal(request.seriesKey(),
                        generation, bornEpoch);
                if (refusal != null) {
                    recordError(refusal.status());
                    String owner = refusal.status() == SeriesStatus.WRONG_OWNER ? refusal.owner() : self.value();
                    return new SeriesStatusResponse(refusal.status(), owner, registry.lifecycle().message(
                            refusal.status(), request.seriesKey(), refusal.detail()));
                }
            }
            if (registry.isMigrating(request.seriesKey())) {
                return new SeriesStatusResponse(SeriesStatus.MIGRATING, self.value(), null);
            }
            // 8.16 (§3.3.1): o gate de writerEpoch roda antes de qualquer coisa tocar a imagem (geometria, abertura,
            // MIGRATE/RECREATE). Um OPEN cercado responde FENCED com o epoch corrente.
            WriterFencing fencing = fencing();
            WriterFencing.OpenDecision fence = fencing == null ? null
                    : fencing.onOpen(request.seriesKey(), request.writerEpoch());
            if (fence != null && fence.fenced()) {
                recordError(SeriesStatus.FENCED);
                return new SeriesStatusResponse(SeriesStatus.FENCED, self.value(),
                        WriterFencing.fencedMessage(request.seriesKey(), request.writerEpoch(), fence.epoch()), null,
                        null, fence.epoch());
            }
            return openWithMetadata(request, fence);
        }
    }

    /** Cerca por escritor do lifecycle, ou {@code null} (sem lifecycle ou sem a cerca ligada). */
    private WriterFencing fencing() {
        return registry.lifecycle() == null ? null : registry.lifecycle().fencing();
    }

    /** Indica se o pedido trouxe um {@code writerEpoch} de verdade ({@code > 0}). */
    private static boolean hasWriterEpoch(OpenRequest request) {
        return request.writerEpoch() != null && request.writerEpoch() > 0;
    }

    private Object openWithMetadata(OpenRequest request, WriterFencing.OpenDecision fence) {
        Ownership ownership = ownership(request.seriesKey(), request.placementHint());
        if (ownership.status() != SeriesStatus.OK) {
            recordError(ownership.status());
            return new SeriesStatusResponse(ownership.status(), ownership.owner(), null);
        }
        try {
            String definitionPrefix = seriesPrefixOf(request.yaml());
            if (!seriesObjectPrefix.equals(definitionPrefix)) {
                recordError(SeriesStatus.ERROR);
                return new SeriesStatusResponse(SeriesStatus.ERROR, self.value(),
                        "definição da série usa storage.objectNaming.seriesPrefix='" + definitionPrefix
                                + "', mas este nó está configurado com seriesObjectPrefix='" + seriesObjectPrefix
                                + "' — todas as definições servidas por um cluster ngrrd devem usar o mesmo prefixo "
                                + "(ver Javadoc de StorageNodeConfig.seriesObjectPrefix)");
            }
            if (!registry.isOpen(request.seriesKey())
                    && !volume.storage().exists(SeriesObjectKeys.objectKey(seriesObjectPrefix, request.seriesKey()))) {
                if (!request.createIfMissingOrDefault()) {
                    return confirmSeriesNotFound(request.seriesKey());
                }
                if (!ownership.confirmedByLeader()) {
                    // Issue #174: réplica local ACTIVE(self) com o objeto ausente tem a mesma assinatura de
                    // "série recém-colocada" e de "origem de migração reiniciada com a réplica atrasada" —
                    // só o líder distingue. Sem esta confirmação, o OPEN recriaria a série vazia no dono
                    // antigo e as escritas da janela iriam para uma órfã.
                    Optional<SeriesStatusResponse> redirect = confirmOwnerWithLeader(request.seriesKey());
                    if (redirect.isPresent()) {
                        return redirect.get();
                    }
                }
            }
            Durability durability = request.durability() != null ? request.durability() : defaultDurability;
            // Handle somente leitura (sem criar) nunca migra nem recria a série: com geometria divergente
            // o leitor recebe erro e o arquivo fica como está, qualquer que seja a política pedida. Se a
            // série já estiver aberta, o registry devolve o handle existente e a política nem é usada.
            OnGeometryChange onGeometryChange = !request.createIfMissingOrDefault()
                    ? OnGeometryChange.FAIL
                    : request.onGeometryChange() != null ? request.onGeometryChange() : defaultOnGeometryChange;
            // Só um OPEN que pode criar (ou reescrever) o objeto invalida a confirmação de geometria antes
            // de abrir; sem criar, a geometria gravada nunca muda (FAIL acima), então um leitor não
            // derruba a confirmação nem gera uma escrita replicada extra — só confirma depois do sucesso.
            if (geometryService != null && request.createIfMissingOrDefault()) {
                geometryService.beforeOpen(request.seriesKey());
            }
            registry.open(request.seriesKey(), request.yaml(), Ngrrd.OpenOptions.of(durability, onGeometryChange)
                    .withCreateIfMissing(request.createIfMissingOrDefault()));
            if (geometryService != null) { geometryService.afterOpen(request.seriesKey()); }
            // 8.16: YAML durável e vínculo no journal; a troca de hash na mesma geração devolve o commit síncrono.
            Optional<CompletableFuture<Void>> durableBinding = registry.bindDefinition(request.seriesKey(),
                    request.durability());
            // Confirma ao cliente que um OPEN sem criar foi honrado — um storage anterior responderia OK
            // sem este campo, e o cliente saberia que o createIfMissing=false pode ter sido ignorado. Da mesma forma,
            // writerEpochAccepted=TRUE confirma que o epoch foi honrado (o cliente 8.16 exige o campo).
            boolean epochHonored = fence != null && hasWriterEpoch(request);
            SeriesStatusResponse ok = new SeriesStatusResponse(SeriesStatus.OK, self.value(), null,
                    request.createIfMissingOrDefault() ? null : Boolean.TRUE, epochHonored ? Boolean.TRUE : null,
                    epochHonored ? fence.epoch() : null);
            // D27: nenhum OK se apoia num epoch (ou numa troca de hash) ainda não durável.
            List<CompletableFuture<Void>> durable = new java.util.ArrayList<>(2);
            durableBinding.ifPresent(durable::add);
            if (epochHonored && fence.durable() != null) durable.add(fence.durable());
            return durable.isEmpty() ? ok : new PendingOpen(this, List.copyOf(durable), ok);
        } catch (SeriesNotFoundException e) {
            // Defesa em profundidade: o objeto sumiu entre a checagem acima e o open() propriamente dito
            // (corrida com uma limpeza externa, por exemplo) — o writer recusa criar e sinaliza aqui.
            return confirmSeriesNotFound(e.seriesKey());
        } catch (GeometryService.PublicationException e) {
            recordError(e.response().status());
            return e.response();
        } catch (RuntimeException e) {
            recordError(SeriesStatus.ERROR);
            return new SeriesStatusResponse(SeriesStatus.ERROR, self.value(), describe(e));
        }
    }

    /**
     * Responde {@code NOT_FOUND} a um {@code OPEN} sem criar só depois de {@link #confirmOwnerWithLeader}
     * confirmar {@code ACTIVE(self)}: a série é deste nó e o arquivo não existe. {@code NOT_FOUND} (que o
     * cliente reporta como {@code MISSING_ON_OWNER}) nunca sai com base só na réplica local, que pode
     * estar atrasada logo após um restart.
     */
    private SeriesStatusResponse confirmSeriesNotFound(String seriesKey) {
        Optional<SeriesStatusResponse> redirect = confirmOwnerWithLeader(seriesKey);
        if (redirect.isPresent()) {
            return redirect.get();
        }
        recordError(SeriesStatus.NOT_FOUND);
        return new SeriesStatusResponse(SeriesStatus.NOT_FOUND, self.value(), "série inexistente: " + seriesKey);
    }

    /**
     * Confirma com o líder ({@link PlacementLookup#placementStrong}) que a série é deste nó antes de
     * agir sobre um objeto ausente no volume — responder {@code NOT_FOUND} a um {@code OPEN} sem criar
     * ou criar a série num {@code OPEN} com criação. A réplica local pode estar atrasada logo após um
     * restart: a marca {@link SeriesHandleRegistry#isForgotten} é só em memória, então se a origem de
     * uma migração reiniciar pouco depois do {@code FINISH}, a réplica local ainda pode dizer
     * {@code ACTIVE(self)} com o objeto já apagado (issue #174).
     *
     * @return vazio quando o líder confirma {@code ACTIVE(self)}; senão a resposta de redirecionamento:
     *         outro dono → {@code WRONG_OWNER} com o dono; {@code MIGRATING} → {@code MIGRATING};
     *         ausente no líder → {@code WRONG_OWNER} SEM dono (não cabe a este nó responder por uma
     *         série sem placement: o cliente re-resolve pelo catálogo); falha da consulta →
     *         {@code ERROR} (nunca vira {@code NOT_FOUND} nem criação às cegas)
     */
    private Optional<SeriesStatusResponse> confirmOwnerWithLeader(String seriesKey) {
        Optional<SeriesPlacement> strong;
        leaderConfirmationsCount.increment();
        long startNanos = System.nanoTime();
        try {
            strong = placementLookup.placementStrong(seriesKey);
        } catch (RuntimeException e) {
            recordError(SeriesStatus.ERROR);
            return Optional.of(new SeriesStatusResponse(SeriesStatus.ERROR, self.value(), describe(e)));
        } finally {
            leaderConfirmationLatency.record(System.nanoTime() - startNanos);
        }
        if (strong.isEmpty()) {
            recordError(SeriesStatus.WRONG_OWNER);
            return Optional.of(new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, null, null));
        }
        SeriesPlacement current = strong.get();
        if (current.state() == PlacementState.MIGRATING) {
            recordError(SeriesStatus.MIGRATING);
            return Optional.of(new SeriesStatusResponse(SeriesStatus.MIGRATING, current.ownerNodeId(), null));
        }
        if (!current.isOwnedBy(self.value())) {
            recordError(SeriesStatus.WRONG_OWNER);
            return Optional.of(new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, current.ownerNodeId(), null));
        }
        return Optional.empty();
    }

    /** {@code storage.objectNaming.seriesPrefix} efetivo (com o default do oss aplicado) da definição YAML. */
    private static String seriesPrefixOf(String yaml) {
        NgrrdDefinition definition = NgrrdYamlLoader.parse(yaml, System::getenv);
        ObjectNaming naming = definition.spec().storage().objectNaming();
        return naming != null ? naming.seriesPrefixOrDefault() : new ObjectNaming(null, null, null).seriesPrefixOrDefault();
    }

    private WriteBatchResponse handleWriteBatch(WriteBatchRequest request) {
        boolean diagnostics = LOGGER.isLoggable(Level.FINE);
        long started = diagnostics ? System.nanoTime() : 0;
        long forcesBefore = diagnostics && registry.lifecycle() != null
                ? registry.lifecycle().journal().fsyncCount() : 0;
        java.util.List<CoordinationLocks.Guard> locks = new java.util.ArrayList<>();
        try {
            for (Object lock : registry.operationLocks(request.writes().stream().map(SeriesWrite::seriesKey).toList()))
                locks.add(CoordinationLocks.acquire(lock));
            return handleWriteBatchLocked(request);
        } finally {
            for (int i = locks.size() - 1; i >= 0; i--) locks.get(i).close();
            if (diagnostics) {
                long forcesAfter = registry.lifecycle() == null ? 0 : registry.lifecycle().journal().fsyncCount();
                LOGGER.fine("NGRRD_WRITE_BATCH_TOTAL samples=" + request.writes().size()
                        + " elapsedNanos=" + (System.nanoTime() - started)
                        + " lifecycleFsyncDelta=" + (forcesAfter - forcesBefore));
            }
        }
    }

    private WriteBatchResponse handleWriteBatchLocked(WriteBatchRequest request) {
        writeBatchesCount.increment();
        Map<String, SeriesStatus> statusBySeries = new LinkedHashMap<>();
        Map<String, String> ownerBySeries = new LinkedHashMap<>();
        Map<String, String> errorBySeries = new LinkedHashMap<>();

        Map<String, List<SeriesWrite>> writesBySeries = request.writes().stream()
                .collect(Collectors.groupingBy(SeriesWrite::seriesKey, LinkedHashMap::new, Collectors.toList()));

        // Dono de todas as séries do lote de uma vez: os redirecionamentos que precisam de confirmação no
        // líder saem numa única consulta (issue #177).
        Map<String, Ownership> ownerships = ownershipBatch(writesBySeries.keySet(), null, true);
        // Gating do lote numa passada: o estado de cada série fica em vetores indexados pela posição dela no lote (a
        // ordem do LinkedHashMap), com uma consulta a ownerships por série. Os vetores de dono (owners), de admissão
        // (admittedAt) e a lista de admitidas são sempre alocados; só os vetores e mapas de recusa, adoção e
        // placement nascem no primeiro uso.
        int size = writesBySeries.size();
        Ownership[] owners = new Ownership[size];
        int index = 0;
        // Uma consulta ao líder já falhou neste lote: nenhuma outra leitura forte é tentada nele.
        boolean leaderFailed = false;
        for (String key : writesBySeries.keySet()) {
            Ownership ownership = ownerships.get(key);
            leaderFailed |= ownership == Ownership.UNKNOWN;
            owners[index++] = ownership;
        }
        Refusal[] gates = null;
        WriterFencing.WriteDecision[] fenced = null;
        Map<String, Ownership> barrierRefusals = Map.of();
        WriterFencing fencing = fencing();
        // null = cliente 8.15 (recebe ERROR numa série cercada); vazio = cliente 8.16 (recebe FENCED).
        Map<String, Long> writerEpochs = request.writerEpochs();
        // Lote sem nenhuma época (escritores sem cerca): nenhuma consulta por série ao mapa.
        boolean hasEpochValues = writerEpochs != null && !writerEpochs.isEmpty();
        if (registry.lifecycle() != null) {
            Map<String, Optional<SeriesPlacement>> gatePlacements = null;
            index = 0;
            for (var series : writesBySeries.entrySet()) {
                int i = index++;
                RefusedWrite refused = refusedWrite(series.getKey(), series.getValue());
                Refusal blocked = refused == null ? null : gateRefusal(series.getKey(), refused,
                        removedCopyOwnership(series.getKey(), owners[i]));
                if (blocked == null) {
                    // Sem entrada no journal, receipts() cria a da geração do placement (e adota o epoch do lote nela):
                    // uma escrita de outra geração é recusada antes, sem criar nem semear a entrada, e o placement lido
                    // aqui é o mesmo com que receipts() cria a entrada (uma leitura só).
                    // Com a entrada já no journal (o caso comum) o gate não lê nada: o conjunto de gerações nem é montado.
                    // Depois de uma falha do líder neste lote, a leitura nem é tentada: a espera não se soma por série.
                    SeriesLifecycleService.EntryGate entryGate = registry.lifecycle().journal().get(series.getKey()) != null
                            ? SeriesLifecycleService.EntryGate.NOT_READ
                            : leaderFailed ? LEADER_FAILED_GATE
                            : registry.lifecycle().gateWithoutEntry(series.getKey(),
                                    series.getValue().stream().map(SeriesWrite::generationId)
                                            .collect(Collectors.toSet()));
                    boolean readFailed = entryGate.status() != null && entryGate.placement() == null;
                    leaderFailed |= readFailed;
                    // Sem a leitura, só continua valendo um redirecionamento já decidido que diz o dono: a ausência em
                    // cache (WRONG_OWNER sem dono) não prova nada e responde MIGRATING.
                    if (entryGate.status() != null && (!readFailed || owners[i].status() == SeriesStatus.OK
                            || owners[i].owner() == null)) {
                        blocked = entryRefusal(series.getKey(), entryGate);
                        if (blocked.status() != SeriesStatus.WRONG_OWNER) {
                            registry.lifecycle().recordUnconfirmedDeletion(series.getKey(),
                                    series.getValue().getFirst().generationId(), null, blocked.status(),
                                    readFailed ? "desconhecido" : entryGate.placement()
                                            .map(SeriesPlacement::ownerNodeId).orElse("nenhum"), !readFailed);
                        }
                    }
                    if (entryGate.placement() != null) {
                        if (gatePlacements == null) gatePlacements = new HashMap<>();
                        gatePlacements.put(series.getKey(), entryGate.placement());
                    }
                }
                if (blocked != null) {
                    if (gates == null) gates = new Refusal[size];
                    gates[i] = blocked;
                }
            }
            // §3.3.1: gate de writerEpoch logo depois do gate de lifecycle, sob os stripes; a adoção de um epoch maior
            // que o durável vai no mesmo putAll de receipts() (um fsync).
            long[] adopt = null;
            if (fencing != null) {
                index = 0;
                for (String key : writesBySeries.keySet()) {
                    int i = index++;
                    if ((gates != null && gates[i] != null) || owners[i].status() != SeriesStatus.OK) continue;
                    // Uma leitura da época por série do lote (a chave do mapa vem do fio e não é a mesma String).
                    Long batchEpoch = hasEpochValues ? writerEpochs.get(key) : null;
                    WriterFencing.WriteDecision decision = fencing.onWrite(key, batchEpoch, writerEpochs != null);
                    if (decision.status() != null) {
                        if (fenced == null) fenced = new WriterFencing.WriteDecision[size];
                        fenced[i] = decision;
                    } else if (decision.adopt() > 0) {
                        if (adopt == null) adopt = new long[size];
                        adopt[i] = decision.adopt();
                    }
                }
            }
            // Candidatas à barreira: sem gate, sem cerca e com dono OK, na ordem do lote.
            boolean[] admittedAt = new boolean[size];
            List<String> admitted = new ArrayList<>(size);
            index = 0;
            for (String key : writesBySeries.keySet()) {
                int i = index++;
                if ((gates == null || gates[i] == null) && (fenced == null || fenced[i] == null)
                        && owners[i].status() == SeriesStatus.OK) {
                    admittedAt[i] = true;
                    admitted.add(key);
                }
            }
            // D26: a barreira de dono da reabertura vinda do journal roda antes de receipts(), numa consulta só;
            // uma série recusada nunca avança receivedThrough.
            barrierRefusals = ownerBarrier(admitted);
            if (!barrierRefusals.isEmpty()) {
                index = 0;
                for (String key : writesBySeries.keySet()) {
                    int i = index++;
                    if (admittedAt[i] && barrierRefusals.containsKey(key)) admittedAt[i] = false;
                }
                admitted.removeIf(barrierRefusals::containsKey);
            }
            // Adoção só das admitidas (a recusada pela barreira não adota).
            Map<String, Long> adoptEpochs = Map.of();
            if (adopt != null) {
                adoptEpochs = new HashMap<>();
                index = 0;
                for (String key : writesBySeries.keySet()) {
                    int i = index++;
                    if (admittedAt[i] && adopt[i] > 0) adoptEpochs.put(key, adopt[i]);
                }
            }
            try {
                registry.lifecycle().receipts(admitted, adoptEpochs, gatePlacements == null ? Map.of() : gatePlacements);
                if (fencing != null) fencing.recordAdopted(adoptEpochs.size());
                // A legacy writer may have had no local journal yet. Check its tokens against
                // the generation initialized by the authoritative placement before admitting samples.
                index = 0;
                for (var series : writesBySeries.entrySet()) {
                    int i = index++;
                    if (!admittedAt[i]) continue;
                    RefusedWrite refused = refusedWrite(series.getKey(), series.getValue());
                    if (refused != null) {
                        if (gates == null) gates = new Refusal[size];
                        gates[i] = gateRefusal(series.getKey(), refused, owners[i]);
                    }
                }
            }
            catch (RuntimeException e) {
                if (gates == null) gates = new Refusal[size];
                Refusal failure = new Refusal(SeriesStatus.ERROR, null, describe(e), true);
                for (int i = 0; i < size; i++) {
                    if (admittedAt[i]) gates[i] = failure;
                }
            }
        }
        index = 0;
        for (Map.Entry<String, List<SeriesWrite>> entry : writesBySeries.entrySet()) {
            int i = index++;
            String seriesKey = entry.getKey();
            Refusal blocked = gates == null ? null : gates[i];
            if (blocked != null) {
                statusBySeries.put(seriesKey, blocked.status());
                if (blocked.owner() != null) ownerBySeries.put(seriesKey, blocked.owner());
                errorBySeries.put(seriesKey, blocked.message());
                recordRefusal(seriesKey, blocked.status());
                if (blocked.countsAsFailed()) samplesFailedCount.add(entry.getValue().size());
                continue;
            }
            WriterFencing.WriteDecision fence = fenced == null ? null : fenced[i];
            if (fence != null) {
                // Terminal para as amostras deste epoch: contam como falha, como os demais gates.
                statusBySeries.put(seriesKey, fence.status());
                errorBySeries.put(seriesKey, fence.message());
                recordError(fence.status());
                samplesFailedCount.add(entry.getValue().size());
                continue;
            }
            Ownership refusal = barrierRefusals.get(seriesKey);
            if (refusal != null) {
                statusBySeries.put(seriesKey, refusal.status());
                if (refusal.owner() != null) {
                    ownerBySeries.put(seriesKey, refusal.owner());
                }
                String cause = barrierCause(refusal);
                if (cause != null) {
                    errorBySeries.put(seriesKey, registry.lifecycle().message(refusal.status(), seriesKey, cause));
                }
                recordRefusal(seriesKey, refusal.status());
                continue;
            }
            Ownership ownership = owners[i];
            if (ownership.status() != SeriesStatus.OK) {
                statusBySeries.put(seriesKey, ownership.status());
                if (ownership.owner() != null) {
                    ownerBySeries.put(seriesKey, ownership.owner());
                }
                recordError(ownership.status());
                continue;
            }
            // Contador mutável capturado pela lambda: se `handle.write` lançar no meio do lote, as
            // amostras já gravadas antes da falha continuam contando em `samplesWritten` (o lote não
            // é atômico por série — ver Javadoc de WriteBatchResponse).
            long[] writtenSoFar = {0L};
            long startNanos = System.nanoTime();
            try {
                ReopenOutcome<Long> written = withSeriesSelfHealing(seriesKey, access -> {
                    NgrrdHandle handle = access.handle();
                    for (SeriesWrite write : entry.getValue()) {
                        handle.write(write.dsName(), new Sample(write.tsEpochMs(), write.value()));
                        // Escrita admitida (já na fila do writer): a série fica suja para o checkpoint local.
                        access.recordWrite();
                        writtenSoFar[0]++;
                    }
                    return writtenSoFar[0];
                });
                writeBatchLatency.record(System.nanoTime() - startNanos);
                if (!written.isOk()) {
                    statusBySeries.put(seriesKey, written.status());
                    if (written.ownerNodeId() != null) {
                        ownerBySeries.put(seriesKey, written.ownerNodeId());
                    }
                    recordRefusal(seriesKey, written.status());
                } else {
                    samplesWrittenCount.add(written.value());
                    statusBySeries.put(seriesKey, SeriesStatus.OK);
                }
            } catch (RuntimeException e) {
                writeBatchLatency.record(System.nanoTime() - startNanos);
                samplesWrittenCount.add(writtenSoFar[0]);
                samplesFailedCount.add(entry.getValue().size() - writtenSoFar[0]);
                statusBySeries.put(seriesKey, SeriesStatus.ERROR);
                errorBySeries.put(seriesKey, describe(e));
                recordError(SeriesStatus.ERROR);
            }
        }
        // D40: eco da cerca para o lote inteiro, só a quem mandou writerEpochs (cliente 8.16) e com o gate ativo.
        return new WriteBatchResponse(statusBySeries, ownerBySeries, errorBySeries,
                writerEpochs != null && fencing != null ? Boolean.TRUE : null);
    }

    private Object handleCheckpoint(SeriesCommandRequest request) {
        return startCheckpoint(request.seriesKey(), checkpointLatency, checkpointsCount);
    }

    /**
     * {@code flush} e {@code checkpoint} são a mesma operação no formato de série única do oss
     * ({@code NgrrdWriter.flush()} e {@code checkpoint()} chamam o mesmo {@code sync()}); os dois usam
     * {@link SeriesHandleRegistry.SeriesAccess#checkpointAsync()} e diferem só nas métricas.
     */
    private Object handleFlush(SeriesCommandRequest request) {
        return startCheckpoint(request.seriesKey(), null, flushesCount);
    }

    /**
     * Fase sob o stripe do {@code checkpoint}/{@code flush}: dono, auto-cura e enfileiramento do
     * checkpoint, tudo sob o lock da série (via {@link #withSeriesSelfHealing}). Não espera o writer:
     * devolve um {@link PendingCheckpoint} que {@link #handle} conclui depois de soltar o stripe. As
     * respostas imediatas (dono errado, {@code NOT_OPEN}, falha ao enfileirar) saem direto.
     *
     * @param latency   histograma alimentado com a duração de ponta a ponta, incluindo a espera pelo
     *                  writer; {@code null} = não medir (ex.: {@code flush}, sem campo dedicado em
     *                  {@link StorageHandlerMetrics})
     * @param successes contador incrementado quando o checkpoint conclui com sucesso
     */
    private Object startCheckpoint(String seriesKey, LatencyHistogram latency, LongAdder successes) {
        Ownership ownership = ownership(seriesKey, null);
        if (ownership.status() != SeriesStatus.OK) {
            recordError(ownership.status());
            return new SeriesStatusResponse(ownership.status(), ownership.owner(), null);
        }
        long startNanos = System.nanoTime();
        try {
            // O primeiro checkpoint depois do abandono do writer falha, mesmo com a série reaberta pela autocura:
            // amostras confirmadas antes do abandono podem ter sido perdidas. A marca é conferida sob o lock da série.
            // Uma reabertura recusada (barreira de dono, NOT_OPEN) não roda a função e não consome a marca.
            ReopenOutcome<CompletableFuture<Void>> pending = withSeriesSelfHealing(seriesKey,
                    access -> registry.consumeAbandonedCheckpoint(seriesKey)
                            ? CompletableFuture.<Void>failedFuture(abandonedWriterFailure(seriesKey))
                            : access.checkpointAsync());
            if (!pending.isOk()) {
                recordLatency(latency, startNanos);
                recordRefusal(seriesKey, pending.status());
                return new SeriesStatusResponse(pending.status(), ownerOf(pending), pending.message());
            }
            return new PendingCheckpoint(this, pending.value(), startNanos, latency, successes);
        } catch (RuntimeException e) {
            recordLatency(latency, startNanos);
            recordError(SeriesStatus.ERROR);
            return new SeriesStatusResponse(SeriesStatus.ERROR, self.value(), describe(e));
        }
    }

    /**
     * Falha do primeiro {@code checkpoint}/{@code flush} depois do abandono do writer. Vira {@link SeriesStatus#ERROR},
     * que o cliente trata como falha do checkpoint, sem retentativa.
     */
    private static IllegalStateException abandonedWriterFailure(String seriesKey) {
        return new IllegalStateException("writer da série " + seriesKey + " foi abandonado no fechamento (force "
                + "preso): amostras confirmadas desde o último checkpoint podem ter sido perdidas; o próximo "
                + "checkpoint segue normal");
    }

    private static void recordLatency(LatencyHistogram latency, long startNanos) {
        if (latency != null) {
            latency.record(System.nanoTime() - startNanos);
        }
    }

    /**
     * Checkpoint já enfileirado sob o stripe, à espera de ser concluído fora dele. Nunca sai do
     * handler: {@link #handle} sempre o troca pela resposta. A espera não tem prazo próprio, como o
     * {@code checkpoint()} síncrono de antes: quem limita é o {@code requestTimeout} do cliente.
     */
    private record PendingCheckpoint(StorageRequestHandler owner, CompletableFuture<Void> future, long startNanos,
            LatencyHistogram latency, LongAdder successes) {

        SeriesStatusResponse await() {
            try {
                future.get();
                recordLatency(latency, startNanos);
                successes.increment();
                return new SeriesStatusResponse(SeriesStatus.OK, owner.self.value(), null);
            } catch (ExecutionException e) {
                recordLatency(latency, startNanos);
                owner.recordError(SeriesStatus.ERROR);
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                return new SeriesStatusResponse(SeriesStatus.ERROR, owner.self.value(), describe(cause));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                recordLatency(latency, startNanos);
                owner.recordError(SeriesStatus.ERROR);
                return new SeriesStatusResponse(SeriesStatus.ERROR, owner.self.value(), describe(e));
            }
        }
    }

    private ReadResponse handleRead(ReadRequest request) {
        Ownership ownership = ownership(request.seriesKey(), null);
        if (ownership.status() != SeriesStatus.OK) {
            recordError(ownership.status());
            return new ReadResponse(ownership.status(), ownership.owner(), null, null);
        }
        // m7: só conta a leitura depois que a checagem de dono passou.
        readsCount.increment();
        long startNanos = System.nanoTime();
        try {
            ReopenOutcome<SeriesResult> result = withHandleSelfHealing(request.seriesKey(), handle ->
                    request.endExclusiveEpochMs() != null
                            ? handle.read(request.dsName(), request.toViewQuery(), request.endExclusiveEpochMs())
                            : handle.read(request.dsName(), request.toViewQuery()));
            readLatency.record(System.nanoTime() - startNanos);
            if (!result.isOk()) {
                recordRefusal(request.seriesKey(), result.status());
                return new ReadResponse(result.status(), ownerOf(result), null, result.message());
            }
            return new ReadResponse(SeriesStatus.OK, self.value(), result.value(), null);
        } catch (RuntimeException e) {
            readLatency.record(System.nanoTime() - startNanos);
            recordError(SeriesStatus.ERROR);
            return new ReadResponse(SeriesStatus.ERROR, self.value(), null, describe(e));
        }
    }

    private ReadPresetResponse handleReadPreset(ReadPresetRequest request) {
        Ownership ownership = ownership(request.seriesKey(), null);
        if (ownership.status() != SeriesStatus.OK) {
            recordError(ownership.status());
            return new ReadPresetResponse(ownership.status(), ownership.owner(), null, null);
        }
        // m7: só conta a leitura depois que a checagem de dono passou.
        readsCount.increment();
        long startNanos = System.nanoTime();
        try {
            ReopenOutcome<Map<String, SeriesResult>> results = withHandleSelfHealing(request.seriesKey(), handle ->
                    request.endExclusiveEpochMs() != null
                            ? handle.read(request.presetName(), request.endExclusiveEpochMs())
                            : handle.read(request.presetName()));
            readLatency.record(System.nanoTime() - startNanos);
            if (!results.isOk()) {
                recordRefusal(request.seriesKey(), results.status());
                return new ReadPresetResponse(results.status(), ownerOf(results), null, results.message());
            }
            return new ReadPresetResponse(SeriesStatus.OK, self.value(), results.value(), null);
        } catch (RuntimeException e) {
            readLatency.record(System.nanoTime() - startNanos);
            recordError(SeriesStatus.ERROR);
            return new ReadPresetResponse(SeriesStatus.ERROR, self.value(), null, describe(e));
        }
    }

    private SeriesStatusResponse handleClose(SeriesCommandRequest request) {
        registry.close(request.seriesKey());
        return new SeriesStatusResponse(SeriesStatus.OK, self.value(), null);
    }

    /**
     * {@link SeriesHandleRegistry#withHandle}; se a série não estiver aberta,
     * tenta {@link SeriesHandleRegistry#reopenIfKnown} (reabre pela definição
     * conhecida) e tenta de novo — a operação em si sempre roda dentro do lock
     * de {@code withHandle}, nunca sobre o {@link NgrrdHandle} bruto devolvido
     * por {@code reopenIfKnown}.
     */
    private <R> ReopenOutcome<R> withHandleSelfHealing(String seriesKey, Function<NgrrdHandle, R> fn) {
        return withSeriesSelfHealing(seriesKey, access -> fn.apply(access.handle()));
    }

    /**
     * Como {@link #withHandleSelfHealing}, entregando o {@link SeriesHandleRegistry.SeriesAccess}. Se a reabertura
     * dependeria do vínculo do journal sem posse confirmada neste processo, passa antes pela barreira de dono no líder
     * ({@link #ownerBarrier}, uma consulta por série). Uma recusa volta com o status e a dica de dono, sem rodar
     * {@code fn} (D26).
     */
    private <R> ReopenOutcome<R> withSeriesSelfHealing(String seriesKey,
            Function<SeriesHandleRegistry.SeriesAccess, R> fn) {
        Optional<R> result = registry.withSeries(seriesKey, fn);
        if (result.isPresent()) {
            return ReopenOutcome.ok(result.get());
        }
        Ownership refusal = ownerBarrier(List.of(seriesKey)).get(seriesKey);
        if (refusal != null) {
            String cause = barrierCause(refusal);
            return ReopenOutcome.refused(refusal.status(), refusal.owner(), cause == null ? null
                    : registry.lifecycle().message(refusal.status(), seriesKey, cause));
        }
        if (registry.reopenIfKnown(seriesKey).isEmpty()) {
            return ReopenOutcome.notOpen();
        }
        return registry.withSeries(seriesKey, fn).map(ReopenOutcome::ok).orElseGet(ReopenOutcome::notOpen);
    }

    /**
     * Barreira de dono da reabertura vinda do journal (§2.3.3, D18/D26). Para as séries de {@code seriesKeys} cuja
     * reabertura dependeria do vínculo persistido sem posse confirmada neste processo
     * ({@link SeriesHandleRegistry#needsOwnerBarrier}), consulta o líder numa única chamada a
     * {@link PlacementLookup#placementsAtLeader} e exige {@code ACTIVE(self)}, sem {@code deletion} e com a geração do
     * journal. Caminho próprio e <strong>fail-closed</strong>: não passa pelo cooldown nem pela sonda dos
     * redirecionamentos, e sem líder ou com falha da consulta recusa com {@code NOT_OPEN}, nunca com a réplica local.
     * Roda sob os stripes das séries.
     *
     * @return as recusas, por série; as confirmadas ficam marcadas no registro e não voltam a consultar
     */
    Map<String, Ownership> ownerBarrier(Collection<String> seriesKeys) {
        List<String> needing = needingOwnerBarrier(seriesKeys);
        if (needing == null) {
            return Map.of();
        }
        Map<String, Ownership> refusals = new LinkedHashMap<>();
        Map<String, SeriesPlacement> atLeader;
        try {
            if (!placementLookup.leaderKnown()) {
                throw new IllegalStateException("nenhum líder conhecido");
            }
            atLeader = placementLookup.placementsAtLeader(needing, OWNER_CONFIRMATION_TIMEOUT);
            if (atLeader == null) {
                throw new IllegalStateException("consulta ao líder devolveu null");
            }
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "NGRRD_REOPEN_OWNER_UNCONFIRMED séries=" + needing.size()
                    + " motivo=líder indisponível; respondendo NOT_OPEN");
            for (String seriesKey : needing) {
                refusals.put(seriesKey, Ownership.leader(SeriesStatus.NOT_OPEN, null));
            }
            registry.recordOwnerRefused(needing.size());
            return refusals;
        }
        for (String seriesKey : needing) {
            Ownership refusal = barrierRefusal(atLeader.get(seriesKey), registry.journalGeneration(seriesKey));
            if (refusal == null) {
                registry.markOwnerConfirmed(seriesKey);
            } else {
                refusals.put(seriesKey, refusal);
            }
        }
        if (!refusals.isEmpty()) {
            registry.recordOwnerRefused(refusals.size());
        }
        return refusals;
    }

    /**
     * Séries de {@code seriesKeys} que precisam da barreira de dono ({@link SeriesHandleRegistry#needsOwnerBarrier}),
     * na ordem recebida, ou {@code null} se nenhuma precisa. O caso comum (todas abertas ou já confirmadas) é uma
     * passada pelos predicados, sem stream nem lista: a lista só nasce na primeira série que precisa da barreira.
     */
    private List<String> needingOwnerBarrier(Collection<String> seriesKeys) {
        List<String> needing = null;
        for (String seriesKey : seriesKeys) {
            if (registry.needsOwnerBarrier(seriesKey)) {
                if (needing == null) needing = new ArrayList<>();
                needing.add(seriesKey);
            }
        }
        return needing;
    }

    /**
     * Recusa da barreira de dono para o placement do líder, ou {@code null} se ele confirma a reabertura.
     *
     * <p>Uma exclusão em curso ({@code deletion != null}) ainda pode ser abortada, então responde {@code MIGRATING}
     * (retentável), como o gate local e o {@code beforeOpen} do lifecycle. {@code SERIES_DELETED} nunca sai daqui: nem a
     * ausência de placement nem outra geração no líder provam que a geração do journal foi apagada (o líder pode estar
     * atrasado), e as duas também respondem {@code MIGRATING}.</p>
     */
    private Ownership barrierRefusal(SeriesPlacement atLeader, String journalGeneration) {
        if (atLeader == null || atLeader.deletion() != null || atLeader.state() == PlacementState.MIGRATING) {
            return Ownership.leader(SeriesStatus.MIGRATING, atLeader);
        }
        if (!atLeader.isOwnedBy(self.value())) {
            return Ownership.leader(SeriesStatus.WRONG_OWNER, atLeader);
        }
        if (journalGeneration == null || !journalGeneration.equals(atLeader.generationId())) {
            return Ownership.leader(SeriesStatus.MIGRATING, atLeader);
        }
        return null;
    }

    /**
     * Causa de uma recusa {@code MIGRATING} da barreira que não é migração nem exclusão em curso (sem placement, ou
     * outra geração no líder), ou {@code null}.
     */
    private static String barrierCause(Ownership refusal) {
        if (refusal.status() != SeriesStatus.MIGRATING) {
            return null;
        }
        SeriesPlacement atLeader = refusal.placement();
        return atLeader == null || (atLeader.deletion() == null && atLeader.state() == PlacementState.ACTIVE)
                ? SeriesLifecycleService.leaderView(Optional.ofNullable(atLeader)) : null;
    }

    /**
     * Resposta de uma recusa do lifecycle.
     *
     * @param owner          dono a informar ({@code null} = nenhum); só com {@code WRONG_OWNER}
     * @param countsAsFailed se as amostras contam em {@code samplesFailed}; as recusas sem prova de exclusão não contam,
     *                       porque o cliente reenvia as amostras
     */
    private record Refusal(SeriesStatus status, String owner, String message, boolean countsAsFailed) {
    }

    /** Se a resposta a {@code gate} depende da decisão de dono. */
    private static boolean needsOwnership(SeriesLifecycleService.GateRefusal gate) {
        return gate == SeriesLifecycleService.GateRefusal.DELETED_UNCONFIRMED
                || gate == SeriesLifecycleService.GateRefusal.QUARANTINED;
    }

    /**
     * {@link #ownership} sem propagar a falha da consulta: {@link Ownership#UNKNOWN} no lugar dela. Roda com o lock da
     * série preso, como a consulta de toda operação aceita.
     */
    private Ownership ownershipOrUnknown(String seriesKey) {
        return ownershipBatch(List.of(seriesKey), null, true).get(seriesKey);
    }

    /**
     * Decisão de dono para a resposta de uma operação já recusada pelo gate, sem esperar o líder.
     *
     * <p>Quando a réplica local mostra neste nó a geração cuja cópia saiu daqui sem exclusão confirmada, vale a última
     * resposta do líder, mesmo velha, e uma renovação em segundo plano serve ao próximo pedido: as travas do lote nunca
     * esperam por ela. Sem resposta guardada fica a decisão da réplica, que dá {@code MIGRATING}. Não basta esperar a
     * réplica alcançar o líder, porque um tópico retido contra ele pode mantê-la parada sem prazo.</p>
     *
     * <p>A resposta guardada nunca sai com {@code confirmedByLeader} e só escolhe entre as recusas retentáveis: não prova
     * exclusão nem admite escrita.</p>
     */
    private Ownership removedCopyOwnership(String seriesKey, Ownership decision) {
        SeriesPlacement replica = decision.placement();
        if (decision.status() != SeriesStatus.OK || decision.confirmedByLeader() || replica == null
                || !SeriesLifecycleService.removedWithoutProof(registry.lifecycle().journal().get(seriesKey), replica)
                || placementLookup.localIsAuthoritative()) {
            return decision;
        }
        RemovedCopyAnswer answer = removedCopyAnswers.get(seriesKey);
        if (answer != null && !answer.replica().equals(replica)) {
            // A réplica mudou desde a pergunta: a resposta pode ser anterior a ela.
            removedCopyAnswers.remove(seriesKey, answer);
            answer = null;
        }
        long now = clock.millis();
        if (answer == null || now < answer.askedAtMs()
                || now - answer.askedAtMs() >= CONFIRMED_PLACEMENT_TTL.toMillis()) {
            if (removedCopiesToConfirm.size() < CONFIRMED_PLACEMENT_MAX_ENTRIES) {
                removedCopiesToConfirm.put(seriesKey, replica);
            }
            startRemovedCopyConfirmation();
        }
        if (answer == null) {
            return decision;
        }
        return answer.atLeader() == null ? Ownership.local(SeriesStatus.WRONG_OWNER, null)
                : ownershipFromLeader(seriesKey, answer.atLeader(), false);
    }

    /** Inicia a confirmação das cópias removidas, se há o que perguntar, a quem, e nenhuma está em curso. */
    private void startRemovedCopyConfirmation() {
        if (removedCopiesToConfirm.isEmpty() || clock.millis() < removedCopyCooldownUntilMs
                || !placementLookup.leaderKnown() || !removedCopyConfirmationRunning.compareAndSet(false, true)) {
            return;
        }
        boolean started = false;
        try {
            Thread.ofVirtual().name("ngrrd-removed-copy-confirm").start(this::confirmRemovedCopies);
            started = true;
        } finally {
            if (!started) removedCopyConfirmationRunning.set(false);
        }
    }

    /**
     * Pergunta ao líder pelas cópias removidas pendentes, em lotes, até não sobrar nenhuma ou uma consulta falhar. O
     * cooldown é só daqui: uma falha não desliga as confirmações de redirecionamento das outras séries.
     */
    private void confirmRemovedCopies() {
        try {
            while (!removedCopiesToConfirm.isEmpty()) {
                Map<String, SeriesPlacement> asked = new HashMap<>();
                for (Map.Entry<String, SeriesPlacement> pending : removedCopiesToConfirm.entrySet()) {
                    asked.put(pending.getKey(), pending.getValue());
                    if (asked.size() == REMOVED_COPY_CONFIRMATION_BATCH) break;
                }
                long askedAt = clock.millis();
                try {
                    Map<String, SeriesPlacement> atLeader =
                            placementLookup.placementsAtLeader(asked.keySet(), OWNER_CONFIRMATION_TIMEOUT);
                    if (atLeader == null) {
                        throw new IllegalStateException("consulta ao líder devolveu null");
                    }
                    if (removedCopyAnswers.size() + asked.size() > CONFIRMED_PLACEMENT_MAX_ENTRIES) {
                        removedCopyAnswers.clear();
                    }
                    asked.forEach((key, replica) -> removedCopyAnswers.put(key,
                            new RemovedCopyAnswer(atLeader.get(key), replica, askedAt)));
                } finally {
                    // Só agora, para os pedidos que chegam durante a consulta não a repetirem.
                    asked.forEach(removedCopiesToConfirm::remove);
                }
            }
        } catch (RuntimeException e) {
            removedCopyCooldownUntilMs = clock.millis() + REDIRECT_CONFIRMATION_COOLDOWN.toMillis();
            LOGGER.log(Level.FINE, "Falha ao confirmar no líder o dono de cópias removidas", e);
        } finally {
            removedCopyConfirmationRunning.set(false);
        }
        // Uma série que entrou entre a última volta e o fim acima não iniciou outra confirmação.
        startRemovedCopyConfirmation();
    }

    /**
     * Última resposta do líder sobre uma cópia removida.
     *
     * @param atLeader placement no líder, ou {@code null} se ele não conhece a série
     * @param replica  placement da réplica local na hora da pergunta; outro na réplica descarta a resposta
     */
    private record RemovedCopyAnswer(SeriesPlacement atLeader, SeriesPlacement replica, long askedAtMs) {
    }

    /** A primeira escrita de {@code writes} barrada pelo gate do lifecycle, ou {@code null} (nada é alocado). */
    private RefusedWrite refusedWrite(String seriesKey, List<SeriesWrite> writes) {
        for (SeriesWrite write : writes) {
            SeriesLifecycleService.GateRefusal gate = registry.lifecycle().gateRefusal(seriesKey, write.generationId());
            if (gate != null) {
                return new RefusedWrite(write.generationId(), gate);
            }
        }
        return null;
    }

    /** Resposta à escrita {@code refused}, barrada pelo gate ({@link #refusedWrite}). */
    private Refusal gateRefusal(String seriesKey, RefusedWrite refused, Ownership decision) {
        return gateRefusal(seriesKey, refused.generationId(), refused.gate(), decision);
    }

    /** Geração da escrita barrada pelo gate do lifecycle e o motivo. */
    private record RefusedWrite(String generationId, SeriesLifecycleService.GateRefusal gate) {
    }

    /**
     * Resposta a uma recusa do gate. {@code SERIES_DELETED} é terminal no cliente (descarta as amostras), então só sai com
     * prova positiva: a lápide confirmada ({@code DELETED}) ou a sucessora em serviço neste nó
     * ({@link #unconfirmedStatus}). A quarentena só é terminal enquanto nada aponta outro dono.
     *
     * @param decision decisão de dono da série; só é lida se {@link #needsOwnership}
     */
    private Refusal gateRefusal(String seriesKey, String generation, SeriesLifecycleService.GateRefusal gate,
            Ownership decision) {
        SeriesLifecycleService lifecycle = registry.lifecycle();
        return switch (gate) {
            case CUSTODY_WRONG_OWNER -> new Refusal(gate.status(), lifecycle.custodyOwnerHint(seriesKey),
                    lifecycle.message(gate.status(), seriesKey), true);
            case CUSTODY_MIGRATING, DELETING, DELETED -> new Refusal(gate.status(), null,
                    lifecycle.message(gate.status(), seriesKey), true);
            case QUARANTINED -> {
                SeriesStatus status = quarantinedStatus(decision);
                yield new Refusal(status, status == SeriesStatus.WRONG_OWNER ? decision.owner() : null,
                        lifecycle.message(status, seriesKey), status == SeriesStatus.QUARANTINED);
            }
            case DELETED_UNCONFIRMED -> {
                SeriesLifecycleJournal.Entry entry = lifecycle.journal().get(seriesKey);
                SeriesStatus status = unconfirmedStatus(seriesKey, generation, entry, decision);
                boolean proven = status == SeriesStatus.SERIES_DELETED;
                if (!proven && status != SeriesStatus.WRONG_OWNER) {
                    lifecycle.recordUnconfirmedDeletion(seriesKey, generation, entry, status,
                            decision == Ownership.UNKNOWN ? "desconhecido"
                                    : Objects.requireNonNullElse(decision.owner(), "nenhum"),
                            decision.confirmedByLeader());
                }
                yield new Refusal(status, status == SeriesStatus.WRONG_OWNER ? decision.owner() : null,
                        lifecycle.message(status, seriesKey, proven ? null : unconfirmedCause(generation, entry, decision)),
                        proven);
            }
        };
    }

    /** Resposta de um {@code CLOSE} recusado pelo gate, sem consultar o dono. */
    private Refusal closeRefusal(String seriesKey, SeriesLifecycleService.GateRefusal gate) {
        SeriesStatus status = gate == SeriesLifecycleService.GateRefusal.DELETED_UNCONFIRMED
                ? SeriesStatus.SERIES_DELETED : gate.status();
        return new Refusal(status, status == SeriesStatus.WRONG_OWNER ? registry.lifecycle().custodyOwnerHint(seriesKey)
                : null, registry.lifecycle().message(status, seriesKey), false);
    }

    /** Recusa de uma série sem entrada no journal ({@link SeriesLifecycleService#gateWithoutEntry}), com a causa. */
    private Refusal entryRefusal(String seriesKey, SeriesLifecycleService.EntryGate gate) {
        String owner = gate.status() == SeriesStatus.WRONG_OWNER
                ? gate.placement().map(SeriesPlacement::ownerNodeId).orElse(null) : null;
        return new Refusal(gate.status(), owner, registry.lifecycle().message(gate.status(), seriesKey,
                SeriesLifecycleService.leaderView(gate.placement())), false);
    }

    /** Status de uma série em quarentena neste nó: retentável só se a decisão aponta outro dono ou uma mudança em curso. */
    private static SeriesStatus quarantinedStatus(Ownership decision) {
        if (decision == Ownership.UNKNOWN) {
            return SeriesStatus.QUARANTINED;
        }
        if (decision.status() == SeriesStatus.WRONG_OWNER && decision.owner() != null) {
            return SeriesStatus.WRONG_OWNER;
        }
        boolean deleting = decision.placement() != null && decision.placement().deletion() != null;
        return decision.status() == SeriesStatus.MIGRATING || deleting ? SeriesStatus.MIGRATING : SeriesStatus.QUARANTINED;
    }

    /**
     * Status de um pedido que o journal local não serve e cuja exclusão ele não prova. {@code SERIES_DELETED} só com a
     * sucessora em serviço aqui: entrada {@code ACTIVE} de outra geração, com o placement da decisão na mesma geração
     * dela, sem exclusão em curso, e com a posse confirmada: pelo líder nesta mesma decisão, ou neste processo, que
     * serve a série com a definição em memória (só entra lá por um OPEN ou por uma reabertura confirmada no líder). Uma
     * entrada que só veio do journal não basta, tenha ou não vínculo persistido. O resto segue a decisão de dono e é
     * sempre retentável; a ausência de placement não prova nada. {@code NOT_OPEN} manda o cliente reabrir, então não sai
     * para a cópia removida cujo {@code OPEN} seria recusado ({@link SeriesLifecycleService#removedWithoutProof}).
     */
    private SeriesStatus unconfirmedStatus(String seriesKey, String generation, SeriesLifecycleJournal.Entry entry,
            Ownership decision) {
        SeriesPlacement placement = decision.placement();
        if (decision.status() == SeriesStatus.WRONG_OWNER && decision.owner() != null) {
            return SeriesStatus.WRONG_OWNER;
        }
        if (decision.status() != SeriesStatus.OK || placement == null) {
            return SeriesStatus.MIGRATING;
        }
        if (generation != null && entry.phase() == SeriesLifecycleJournal.Phase.ACTIVE && placement.deletion() == null
                && placement.generationId().equals(entry.generationId())
                && (decision.confirmedByLeader() || registry.cachedYaml(seriesKey).isPresent())) {
            return SeriesStatus.SERIES_DELETED;
        }
        if (placement.deletion() != null || placement.state() == PlacementState.MIGRATING
                || SeriesLifecycleService.removedWithoutProof(entry, placement)) {
            return SeriesStatus.MIGRATING;
        }
        // Este nó é o dono: sem geração no pedido, ou com a que o catálogo mostra, basta reabrir.
        return generation == null || generation.equals(placement.generationId())
                ? SeriesStatus.NOT_OPEN : SeriesStatus.MIGRATING;
    }

    private static String unconfirmedCause(String generation, SeriesLifecycleJournal.Entry entry, Ownership decision) {
        SeriesPlacement placement = decision.placement();
        String decided = decision == Ownership.UNKNOWN ? "indisponível" : decision.status() + (placement == null
                ? "(sem placement)" : "(" + placement.ownerNodeId() + ", geração=" + placement.generationId() + ")");
        return "exclusão " + (generation == null ? "não confirmada para um pedido sem geração"
                : "da geração " + generation + " não confirmada") + " (geração local=" + entry.generationId() + ", fase="
                + entry.phase() + ", decisão=" + decided + ")";
    }

    /** Dono a informar numa recusa: o da barreira, ou este nó para {@code NOT_OPEN}. */
    private String ownerOf(ReopenOutcome<?> outcome) {
        return outcome.status() == SeriesStatus.NOT_OPEN ? self.value() : outcome.ownerNodeId();
    }

    /** Conta a recusa de uma operação: {@code NOT_OPEN} por causa, os demais por status. */
    private void recordRefusal(String seriesKey, SeriesStatus status) {
        if (status == SeriesStatus.NOT_OPEN) {
            recordNotOpen(seriesKey);
        } else {
            recordError(status);
        }
    }

    /**
     * OPEN aberto sob o stripe cujo OK depende de um commit síncrono do vínculo; {@link #handle} o conclui fora do
     * stripe. Falha do commit vira {@link SeriesStatus#ERROR}.
     */
    private record PendingOpen(StorageRequestHandler owner, List<CompletableFuture<Void>> durable,
            SeriesStatusResponse ok) {

        SeriesStatusResponse await() {
            Duration timeout = owner.durabilityTimeout;
            try {
                CompletableFuture.allOf(durable.toArray(CompletableFuture[]::new))
                        .get(timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
                return ok;
            } catch (java.util.concurrent.TimeoutException e) {
                // O commit segue na fila: se concluir, o vínculo/epoch fica durável sem nenhum OK ter saído (o epoch em
                // memória só cerca mais). O cliente trata ERROR como falha do OPEN.
                owner.recordError(SeriesStatus.ERROR);
                return new SeriesStatusResponse(SeriesStatus.ERROR, owner.self.value(),
                        "vínculo da definição ou epoch do escritor não ficou durável em " + timeout.toMillis() + " ms");
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                if (cause instanceof BindingCommitter.StaleBindingException) {
                    // O vínculo deste OPEN foi descartado (escrita direta no journal, como uma revogação ou um vínculo
                    // recebido por migração, ou geração substituída): nunca OK. MIGRATING leva o cliente a repetir o
                    // OPEN; NOT_OPEN num OPEN é tratado como erro remoto pelo cliente 8.15.
                    owner.recordError(SeriesStatus.MIGRATING);
                    return new SeriesStatusResponse(SeriesStatus.MIGRATING, owner.self.value(),
                            "vínculo substituído antes do commit; repita o OPEN: " + describe(cause));
                }
                owner.recordError(SeriesStatus.ERROR);
                return new SeriesStatusResponse(SeriesStatus.ERROR, owner.self.value(),
                        "vínculo da definição ou epoch do escritor não ficou durável: " + describe(cause));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                owner.recordError(SeriesStatus.ERROR);
                return new SeriesStatusResponse(SeriesStatus.ERROR, owner.self.value(), describe(e));
            }
        }
    }

    private Ownership ownership(String seriesKey, SeriesPlacement placementHint) {
        return ownershipBatch(List.of(seriesKey), placementHint, false).get(seriesKey);
    }

    /**
     * Decide o dono de cada série de {@code seriesKeys} ({@link #localOwnership} por chave, na ordem de
     * sempre) e confirma no líder, numa ÚNICA consulta em lote, todo redirecionamento derivado da réplica
     * local — {@code ACTIVE(outro)} e {@code MIGRATING} fora da cópia online da própria origem (issue #177).
     *
     * <p>Defeito que isto corrige: o destino de uma migração com a réplica atrasada ({@code ACTIVE(origem)})
     * respondia {@code WRONG_OWNER(origem)}, enquanto a origem (esquecida, que já consulta o líder)
     * respondia {@code WRONG_OWNER(destino)} — o cliente ficava em pingue-pongue por minutos. Agora, por
     * redirecionamento a confirmar:</p>
     * <ul>
     *   <li>este nó é o líder ({@link PlacementLookup#localIsAuthoritative}) → resposta local;</li>
     *   <li>confirmação válida em {@link #confirmedPlacements} → resposta por ela, SEM
     *       {@code confirmedByLeader} (nunca autoriza criar uma série);</li>
     *   <li>sem autorização de {@link #tryBeginConfirmation} (sem líder conhecido, cooldown após falha,
     *       consulta presa ou sonda já em curso) → resposta local (8.6.0);</li>
     *   <li>senão entra no lote de {@link PlacementLookup#placementsAtLeader}: encontrado → decisão do
     *       líder (e cache); ausente → {@code WRONG_OWNER} sem dono (e cache negativo); falha → resposta
     *       local e cooldown.</li>
     * </ul>
     *
     * <p>Se o líder confirmar {@code ACTIVE(self)} sem handle aberto (destino logo após o
     * {@code MIGRATE_COMMIT}, que descarta o handle), a decisão é {@code OK}: a auto-cura não tem definição
     * para reabrir e a operação responde {@code NOT_OPEN}; o cliente reabre e o {@code OPEN} abre o objeto
     * já commitado (presente no volume, nada é criado).</p>
     *
     * <p><strong>Custo com o líder fora.</strong> A consulta roda com os locks das séries do pedido presos, e uma falha
     * da leitura forte não abre cooldown (só a da confirmação em lote abre). Num lote com uma série retida sem prova de
     * exclusão e sem placement na réplica local, cada {@code WRITE_BATCH} paga uma consulta que falha (até o prazo
     * da operação no NGrid), e as outras séries do lote esperam por ela.</p>
     *
     * @param hintForSingle   {@code placementHint} de um {@code OPEN} (só faz sentido com uma chave)
     * @param tolerateFailure {@code true}: a falha da leitura forte de uma série vira {@link Ownership#UNKNOWN} nela, em
     *                        vez de derrubar as demais, e depois da primeira o líder não é mais consultado nesta chamada
     *                        (as séries que dependeriam dele também ficam {@code UNKNOWN}, e os redirecionamentos, com a
     *                        réplica local); {@code false}: a exceção sai para quem chamou
     */
    private Map<String, Ownership> ownershipBatch(Collection<String> seriesKeys, SeriesPlacement hintForSingle,
            boolean tolerateFailure) {
        Map<String, Ownership> decisions = new LinkedHashMap<>();
        Map<String, SeriesPlacement> toConfirm = new LinkedHashMap<>();
        long now = clock.millis();
        Boolean authoritative = null;
        boolean leaderFailed = false;
        for (String seriesKey : seriesKeys) {
            LocalDecision local;
            try {
                local = localOwnership(seriesKey, hintForSingle, !leaderFailed);
            } catch (RuntimeException e) {
                if (!tolerateFailure) {
                    throw e;
                }
                leaderFailed = true;
                LOGGER.log(Level.FINE, e, () -> "Falha ao decidir o dono de " + seriesKey
                        + "; sem consultar o líder para o resto do lote");
                local = LocalDecision.UNKNOWN;
            }
            decisions.put(seriesKey, local.ownership());
            if (local.redirectPlacement() == null) {
                continue;
            }
            if (authoritative == null) {
                authoritative = placementLookup.localIsAuthoritative();
            }
            if (authoritative) {
                continue;
            }
            Ownership cached = cachedConfirmation(seriesKey, local.redirectPlacement(), now);
            if (cached != null) {
                redirectCacheHitsCount.increment();
                decisions.put(seriesKey, cached);
            } else {
                toConfirm.put(seriesKey, local.redirectPlacement());
            }
        }
        if (toConfirm.isEmpty()) {
            return decisions;
        }
        ConfirmationPermit permit = leaderFailed ? null : tryBeginConfirmation();
        if (permit == null) {
            // Sem líder conhecido, em cooldown, com uma consulta presa ou com a sonda já em curso: a réplica
            // local responde (comportamento da 8.6.0) sem pagar o prazo da consulta.
            redirectConfirmationFailuresCount.add(toConfirm.size());
            return decisions;
        }
        confirmRedirectsAtLeader(toConfirm, decisions, permit);
        return decisions;
    }

    /**
     * Autoriza uma confirmação no líder agora, ou {@code null} se ela deve ser pulada: nenhum líder
     * conhecido; dentro do {@link #REDIRECT_CONFIRMATION_COOLDOWN} após uma falha; alguma confirmação em
     * curso há mais que {@link #STALLED_CONFIRMATION_THRESHOLD}; ou, com a última confirmação falha, outra
     * requisição já sondando o líder. No caminho saudável não há trava: confirmações concorrentes correm em
     * paralelo. Toda autorização concedida precisa terminar em {@link #finishConfirmation}.
     */
    private ConfirmationPermit tryBeginConfirmation() {
        // Relógio lido aqui, não no início da requisição: a parte local (leitura forte dos caminhos de série
        // esquecida/réplica vazia/hint) pode ter levado mais que o limiar, e uma consulta carimbada com o
        // instante antigo nasceria "presa", fazendo as requisições concorrentes pularem a confirmação.
        long now = clock.millis();
        if (!placementLookup.leaderKnown() || now < redirectConfirmationCooldownUntilMs) {
            return null;
        }
        long stalledIfStartedBefore = now - STALLED_CONFIRMATION_THRESHOLD.toMillis();
        for (long startedAt : confirmationsInFlight.values()) {
            if (startedAt <= stalledIfStartedBefore) {
                return null;
            }
        }
        boolean probe = leaderConfirmationDegraded;
        if (probe && !confirmationProbeInFlight.compareAndSet(false, true)) {
            return null;
        }
        long token = confirmationTokens.incrementAndGet();
        confirmationsInFlight.put(token, now);
        return new ConfirmationPermit(token, probe);
    }

    /** Encerra uma confirmação autorizada por {@link #tryBeginConfirmation}, atualizando o estado do líder. */
    private void finishConfirmation(ConfirmationPermit permit, boolean succeeded) {
        confirmationsInFlight.remove(permit.token());
        if (succeeded) {
            leaderConfirmationDegraded = false;
        } else {
            leaderConfirmationDegraded = true;
            redirectConfirmationCooldownUntilMs = clock.millis() + REDIRECT_CONFIRMATION_COOLDOWN.toMillis();
        }
        if (permit.probe()) {
            confirmationProbeInFlight.set(false);
        }
    }

    /**
     * Aviso de {@link SeriesHandleRegistry} de que a posse local de {@code seriesKey} pode ter mudado:
     * avança a geração ANTES de remover a entrada do cache — a ordem que {@link #putConfirmedPlacement}
     * precisa para nunca deixar uma confirmação anterior à mudança no cache.
     */
    private void onOwnershipChanged(String seriesKey) {
        ownershipGenerations.incrementAndGet(generationStripe(seriesKey));
        confirmedPlacements.remove(seriesKey);
        negativeLookupCacheExpiryMs.remove(seriesKey);
        removedCopyAnswers.remove(seriesKey);
    }

    private static int generationStripe(String seriesKey) {
        return Math.floorMod(seriesKey.hashCode(), OWNERSHIP_GENERATION_STRIPES);
    }

    /**
     * Decisão de dono só com informação local (réplica eventual do catálogo e registry), ou a consulta
     * forte dos caminhos que já a faziam (série esquecida, réplica vazia). Um redirecionamento derivado
     * da réplica local volta marcado para confirmação no líder ({@link #ownershipBatch}).
     *
     * @param askLeader {@code false} = o líder acabou de falhar neste lote: onde a consulta forte seria feita, a decisão
     *                  é {@link LocalDecision#UNKNOWN}
     */
    private LocalDecision localOwnership(String seriesKey, SeriesPlacement placementHint, boolean askLeader) {
        if (registry.isMigrationFrozen(seriesKey)) {
            return LocalDecision.decided(Ownership.local(SeriesStatus.MIGRATING, null));
        }
        Optional<SeriesPlacement> placement = placementLookup.placementLocal(seriesKey);
        if (registry.isForgotten(seriesKey)) {
            if (placement.isEmpty() || placement.get().isOwnedBy(self.value())) {
                return askLeader ? LocalDecision.decided(ownershipForgotten(seriesKey)) : LocalDecision.UNKNOWN;
            }
            // Issue #174: a réplica local já mostra outro dono — convergiu para além do FINISH, então a
            // marca não protege mais nada. Descarta e segue pelo caminho normal (redirecionamento pela
            // réplica local, confirmado no líder desde a issue #177).
            registry.dropForgotten(seriesKey);
        }
        if (placement.isPresent()) {
            SeriesPlacement current = placement.get();
            if (current.state() == PlacementState.MIGRATING) {
                if (self.value().equals(current.ownerNodeId()) && registry.isCopying(seriesKey)) {
                    return LocalDecision.decided(Ownership.local(SeriesStatus.OK, current));
                }
                return LocalDecision.redirect(SeriesStatus.MIGRATING, current);
            }
            if (!current.isOwnedBy(self.value())) {
                return LocalDecision.redirect(SeriesStatus.WRONG_OWNER, current);
            }
            return LocalDecision.decided(Ownership.local(SeriesStatus.OK, current));
        }
        if (registry.isOpen(seriesKey)) {
            // Réplica local vazia com a série aberta aqui: OK sem placement.
            return LocalDecision.decided(Ownership.local(SeriesStatus.OK, null));
        }
        // Seção 0 do M3 (achado do Refuter do M2, reproduzido A/B): sob churn de liderança, o líder
        // pode não encontrar no catálogo uma série já colocada (réplica local do novo líder ainda
        // convergindo) e criar um placement NOVO noutro nó; o cliente então abre a série aqui com um
        // placementHint que, se aceito de cara, faz este open() criar uma cópia VAZIA no lugar errado
        // — o catálogo passa a apontar para ela e os dados reais ficam órfãos no dono antigo. Por isso
        // o hint NUNCA é aceito por si só: serve apenas de atalho para consultar o líder já sabendo
        // qual dono verificar — quem decide é sempre placementStrong (round-trip real ao líder).
        if (placementHint != null) {
            Optional<SeriesPlacement> strong = placementLookup.placementStrong(seriesKey);
            if (strong.isPresent()) {
                negativeLookupCacheExpiryMs.remove(seriesKey);
                return LocalDecision.decided(ownershipFromLeader(seriesKey, strong.get()));
            }
            // Sem placement no líder — WRONG_OWNER sem dono (a série realmente ainda não existe lá).
            return LocalDecision.decided(Ownership.leader(SeriesStatus.WRONG_OWNER, null));
        }
        // Réplica local vazia (ex.: logo após um restart, antes do catálogo persistido convergir via
        // replicação) e o registry local não confirma o dono: consulta o líder (placementStrong) antes
        // de desistir. NUNCA responder WRONG_OWNER(null) só porque a cópia local está vazia — era
        // exatamente isso que fazia o WriteDispatcher do cliente re-enfileirar para sempre num nó que,
        // na verdade, é o dono correto (ver F1.2 do achado do Debugger).
        long now = clock.millis();
        Long negativeCacheExpiry = negativeLookupCacheExpiryMs.get(seriesKey);
        if (negativeCacheExpiry != null) {
            if (now < negativeCacheExpiry) {
                return LocalDecision.decided(Ownership.local(SeriesStatus.WRONG_OWNER, null));
            }
            // item 7 (achado do Refuter): entrada expirada por tempo — remove já aqui em vez de
            // deixá-la parada no mapa até uma eventual nova consulta desta MESMA série.
            negativeLookupCacheExpiryMs.remove(seriesKey, negativeCacheExpiry);
        }
        if (!askLeader) {
            return LocalDecision.UNKNOWN;
        }
        Optional<SeriesPlacement> strong = placementLookup.placementStrong(seriesKey);
        if (strong.isEmpty()) {
            // Cache negativo curto: uma série de fato não colocada não deve martelar o líder a cada
            // requisição enquanto o cliente insiste (backoff dele à parte).
            putNegativeCacheEntry(seriesKey, now);
            return LocalDecision.decided(Ownership.leader(SeriesStatus.WRONG_OWNER, null));
        }
        negativeLookupCacheExpiryMs.remove(seriesKey);
        // Dono confirmado pelo líder, mas ainda sem handle nem definição em cache localmente (registry
        // não tinha a série aberta) — o self-healing do write/read/checkpoint decide NOT_OPEN a partir
        // daqui; open() sempre tem a definição YAML no corpo da requisição.
        return LocalDecision.decided(ownershipFromLeader(seriesKey, strong.get()));
    }

    /**
     * Decisão a partir de uma confirmação do líder ainda válida em {@link #confirmedPlacements}, ou
     * {@code null}. Vale dentro do prazo e enquanto a réplica local não tiver avançado além dela; a decisão
     * sai sem {@code confirmedByLeader}.
     */
    private Ownership cachedConfirmation(String seriesKey, SeriesPlacement replica, long now) {
        ConfirmedPlacement cached = confirmedPlacements.get(seriesKey);
        if (cached == null) {
            return null;
        }
        if (now >= cached.expiresAtMs() || replica.updatedAtEpochMs() > cached.placement().updatedAtEpochMs()) {
            confirmedPlacements.remove(seriesKey, cached);
            return null;
        }
        return ownershipFromLeader(seriesKey, cached.placement(), false);
    }

    /**
     * Confirma {@code toConfirm} no líder numa única consulta com prazo {@link #OWNER_CONFIRMATION_TIMEOUT}
     * e grava as decisões em {@code decisions} (que já traz as respostas locais, mantidas se a consulta
     * falhar).
     */
    private void confirmRedirectsAtLeader(Map<String, SeriesPlacement> toConfirm, Map<String, Ownership> decisions,
            ConfirmationPermit permit) {
        redirectConfirmationsCount.add(toConfirm.size());
        Map<String, Long> generationsBefore = new HashMap<>();
        for (String seriesKey : toConfirm.keySet()) {
            generationsBefore.put(seriesKey, ownershipGenerations.get(generationStripe(seriesKey)));
        }
        Map<String, SeriesPlacement> atLeader;
        boolean succeeded = false;
        try {
            atLeader = placementLookup.placementsAtLeader(toConfirm.keySet(), OWNER_CONFIRMATION_TIMEOUT);
            if (atLeader == null) {
                throw new IllegalStateException("consulta ao líder devolveu null");
            }
            succeeded = true;
        } catch (RuntimeException e) {
            redirectConfirmationFailuresCount.add(toConfirm.size());
            LOGGER.log(Level.FINE, e, () -> "Falha ao confirmar no líder o redirecionamento de " + toConfirm.size()
                    + " série(s); respondendo pela réplica local por " + REDIRECT_CONFIRMATION_COOLDOWN.toMillis()
                    + " ms");
            return;
        } finally {
            // Sempre, inclusive com um Error: uma ficha vazada em confirmationsInFlight pareceria uma
            // consulta presa para sempre e desligaria as confirmações até o restart do nó.
            finishConfirmation(permit, succeeded);
        }
        long now = clock.millis();
        for (String seriesKey : toConfirm.keySet()) {
            SeriesPlacement leaderPlacement = atLeader.get(seriesKey);
            Ownership decided;
            if (leaderPlacement == null) {
                putNegativeCacheEntry(seriesKey, now);
                decided = Ownership.leader(SeriesStatus.WRONG_OWNER, null);
            } else {
                negativeLookupCacheExpiryMs.remove(seriesKey);
                putConfirmedPlacement(seriesKey, leaderPlacement, now, generationsBefore.get(seriesKey));
                decided = ownershipFromLeader(seriesKey, leaderPlacement);
            }
            Ownership local = decisions.put(seriesKey, decided);
            if (local != null && !local.sameAnswerAs(decided)) {
                redirectOverridesCount.increment();
                LOGGER.log(Level.FINE, () -> "NGRRD_OWNER_REDIRECT_OVERRIDE série=" + seriesKey + " local="
                        + local.status() + "(" + local.owner() + ") líder=" + decided.status() + "("
                        + decided.owner() + ")");
            }
        }
    }

    /**
     * Decisão de dono a partir do placement que o líder confirmou — mesmo critério da réplica local em
     * {@link #ownership}: {@code MIGRATING} só é atendido por este nó durante a cópia online da própria
     * origem ({@link SeriesHandleRegistry#isCopying}); fora dela, {@code MIGRATING}, nunca {@code OK} só
     * porque o dono ainda é este nó (achado do Refuter na issue #174).
     */
    private Ownership ownershipFromLeader(String seriesKey, SeriesPlacement current) {
        return ownershipFromLeader(seriesKey, current, true);
    }

    /**
     * @param fresh {@code true} quando {@code current} acabou de vir do líder; {@code false} quando veio do
     *              {@link #confirmedPlacements} — a decisão então NUNCA sai com {@code confirmedByLeader},
     *              para que o {@code OPEN} com criação repita a leitura forte antes de criar (issue #174)
     */
    private Ownership ownershipFromLeader(String seriesKey, SeriesPlacement current, boolean fresh) {
        SeriesStatus status;
        if (current.state() == PlacementState.MIGRATING) {
            status = current.isOwnedBy(self.value()) && registry.isCopying(seriesKey)
                    ? SeriesStatus.OK
                    : SeriesStatus.MIGRATING;
        } else {
            status = current.isOwnedBy(self.value()) ? SeriesStatus.OK : SeriesStatus.WRONG_OWNER;
        }
        return new Ownership(status, current, fresh);
    }

    /**
     * Próximo passo do M3 (mesma família da seção 0): depois de {@code MIGRATE_FINISH} a origem chama
     * {@link SeriesHandleRegistry#forget}, mas a réplica LOCAL do catálogo pode continuar dizendo
     * {@code ACTIVE(self)} por um instante — se {@link #ownership} confiasse nela (ou no {@code
     * placementHint} do cliente) para uma série esquecida, um {@code OPEN} nessa janela recriaria a
     * série VAZIA aqui, exatamente o defeito da seção 0, só que pelo caminho da réplica local em vez do
     * hint. Por isso, enquanto {@link SeriesHandleRegistry#isForgotten} for verdadeiro, nem {@code
     * placementLocal} nem o hint são consultados: só {@code placementStrong} (round-trip real ao líder)
     * decide. Se o líder confirmar {@code ACTIVE(self)}, o {@code OPEN} pode prosseguir — a marca é
     * limpa por {@link SeriesHandleRegistry#open} quando o handler efetivamente reabre a série; qualquer
     * outro resultado responde {@code WRONG_OWNER} com o dono que o líder de fato conhece. Só é chamado
     * enquanto a réplica local está vazia ou ainda diz que o dono é este nó — com outro dono nela, a
     * marca é descartada em {@link #ownership}.
     */
    private Ownership ownershipForgotten(String seriesKey) {
        Optional<SeriesPlacement> strong = placementLookup.placementStrong(seriesKey);
        if (strong.isEmpty()) {
            return Ownership.leader(SeriesStatus.WRONG_OWNER, null);
        }
        negativeLookupCacheExpiryMs.remove(seriesKey);
        return ownershipFromLeader(seriesKey, strong.get());
    }

    /**
     * item 7 (achado do Refuter): registra a entrada negativa e, antes disso, varre o mapa removendo
     * toda entrada já expirada — sem essa varredura, uma série que nunca mais é consultada depois de
     * expirar ficaria parada no mapa para sempre (o {@code get} de {@link #ownership} só limpa a
     * própria chave que está olhando, nunca as outras), crescendo sem limite ao longo do tempo.
     */
    private void putNegativeCacheEntry(String seriesKey, long now) {
        negativeLookupCacheExpiryMs.entrySet().removeIf(entry -> entry.getValue() <= now);
        negativeLookupCacheExpiryMs.put(seriesKey, now + NEGATIVE_LOOKUP_CACHE_TTL.toMillis());
    }

    /**
     * Registra a confirmação do líder no {@link #confirmedPlacements}. Só placements {@code ACTIVE}: um
     * {@code MIGRATING} vai mudar em breve e é justamente o que se quer confirmar a cada requisição. Não
     * grava se a geração de posse da série mudou desde antes da consulta ({@code generationBefore}); a
     * rechecagem depois do {@code put} fecha a corrida com {@link #onOwnershipChanged} (que avança a geração
     * antes de remover). Só ao passar do teto: varre as expiradas e, se ainda acima, esvazia o cache (ele é
     * só um atalho — a próxima requisição de cada série consulta o líder de novo).
     */
    private void putConfirmedPlacement(String seriesKey, SeriesPlacement placement, long now, long generationBefore) {
        if (placement.state() != PlacementState.ACTIVE) {
            return;
        }
        int stripe = generationStripe(seriesKey);
        if (ownershipGenerations.get(stripe) != generationBefore) {
            return;
        }
        if (confirmedPlacements.size() >= CONFIRMED_PLACEMENT_MAX_ENTRIES) {
            confirmedPlacements.values().removeIf(entry -> entry.expiresAtMs() <= now);
            if (confirmedPlacements.size() >= CONFIRMED_PLACEMENT_MAX_ENTRIES) {
                confirmedPlacements.clear();
            }
        }
        ConfirmedPlacement entry = new ConfirmedPlacement(placement, now + CONFIRMED_PLACEMENT_TTL.toMillis());
        confirmedPlacements.put(seriesKey, entry);
        if (ownershipGenerations.get(stripe) != generationBefore) {
            confirmedPlacements.remove(seriesKey, entry);
        }
    }

    /** Conta um {@code NOT_OPEN} no total por status e, por causa, em {@code notOpen.<causa>}. */
    private void recordNotOpen(String seriesKey) {
        registry.recordNotOpen(seriesKey);
        recordError(SeriesStatus.NOT_OPEN);
    }

    private void recordError(SeriesStatus status) {
        if (status == SeriesStatus.OK) {
            return;
        }
        errorsByStatus.computeIfAbsent(status, ignored -> new LongAdder()).increment();
    }

    private static String describe(Throwable e) {
        String message = e.getMessage();
        return e.getClass().getSimpleName() + (message != null ? ": " + message : "");
    }

    /**
     * Resultado da checagem de dono: status a responder e o placement que o decidiu.
     *
     * @param placement         placement usado na decisão; {@code null} se ela não veio de um (série ausente, congelada ou
     *                          aberta com a réplica local vazia)
     * @param confirmedByLeader {@code true} quando a decisão veio agora do líder ({@link PlacementLookup#placementStrong}
     *                          ou {@link PlacementLookup#placementsAtLeader}) — o {@code OPEN} com criação não
     *                          repete a consulta; sempre {@code false} para uma resposta do
     *                          {@link #confirmedPlacements} (issue #174)
     */
    private record Ownership(SeriesStatus status, SeriesPlacement placement, boolean confirmedByLeader) {

        /**
         * A consulta ao líder falhou e nada local decide: responde {@code MIGRATING} (retentável). Comparada por
         * identidade.
         */
        static final Ownership UNKNOWN = new Ownership(SeriesStatus.MIGRATING, null, false);

        /** Dono conhecido, ou {@code null}. */
        String owner() {
            return placement == null ? null : placement.ownerNodeId();
        }

        /** Mesma resposta ao cliente (status e dono), independentemente da origem da decisão. */
        boolean sameAnswerAs(Ownership other) {
            return status == other.status && Objects.equals(owner(), other.owner());
        }

        /** Decisão tomada só com informação local (réplica eventual ou registry). */
        static Ownership local(SeriesStatus status, SeriesPlacement placement) {
            return new Ownership(status, placement, false);
        }

        /** Decisão confirmada pelo líder. */
        static Ownership leader(SeriesStatus status, SeriesPlacement placement) {
            return new Ownership(status, placement, true);
        }
    }

    /**
     * Decisão de {@link #localOwnership}: {@code ownership} é a resposta pela informação local; se
     * {@code redirectPlacement} não for {@code null}, é um redirecionamento derivado da réplica local
     * ({@code redirectPlacement} é a entrada dela) que ainda precisa ser confirmado no líder.
     */
    private record LocalDecision(Ownership ownership, SeriesPlacement redirectPlacement) {

        /** Sem decisão: {@link Ownership#UNKNOWN}. */
        static final LocalDecision UNKNOWN = new LocalDecision(Ownership.UNKNOWN, null);

        static LocalDecision decided(Ownership ownership) {
            return new LocalDecision(ownership, null);
        }

        static LocalDecision redirect(SeriesStatus status, SeriesPlacement replica) {
            return new LocalDecision(Ownership.local(status, replica), replica);
        }
    }

    /**
     * Confirmação do líder guardada em {@link #confirmedPlacements}.
     *
     * @param placement   o placement que o líder devolveu
     * @param expiresAtMs instante (relógio {@link #clock}) a partir do qual a entrada não vale mais
     */
    private record ConfirmedPlacement(SeriesPlacement placement, long expiresAtMs) {
    }

    /**
     * Autorização de uma confirmação no líder ({@link #tryBeginConfirmation}).
     *
     * @param token ficha em {@link #confirmationsInFlight}
     * @param probe se é a sonda única de um líder em falha (libera {@link #confirmationProbeInFlight})
     */
    private record ConfirmationPermit(long token, boolean probe) {
    }
}
