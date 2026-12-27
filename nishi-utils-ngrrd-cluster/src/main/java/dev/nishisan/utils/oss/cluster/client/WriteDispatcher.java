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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.NodeBufferMetrics;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.metrics.NgrrdClusterMetricsListener;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Enfileira escritas por nó de destino e as envia em lotes {@code WRITE_BATCH}
 * — por tamanho ({@code batchMaxSamples}) ou por tempo ({@code batchMaxDelay},
 * via a thread única {@code ngrrd-write-dispatcher}) — com no máximo um flush
 * em voo por nó e retentativa transparente para {@code WRONG_OWNER},
 * {@code NOT_OPEN} e {@code MIGRATING}.
 *
 * <p>Cada nó de destino tem seu próprio buffer limitado, com FIFO por série
 * ({@link BufferLimit}: amostras, bytes estimados ou tempo); ao encher, {@link #enqueue} bloqueia
 * ({@link NgrrdClusterConfig.BufferFullPolicy#BLOCK}), lança
 * {@link ErrorCode#BUFFER_FULL} ({@link NgrrdClusterConfig.BufferFullPolicy#FAIL}) ou transborda para disco
 * ({@link NgrrdClusterConfig.BufferFullPolicy#SPILL}).</p>
 *
 * <p><strong>Spill ({@code SPILL}, spec 8.16.0, §5.3.2).</strong> Cada nó tem um estado {@code MEMORY} ou
 * {@code SPILLING}: com a memória cheia, o nó passa a {@code SPILLING}, e toda admissão nova dele vai para o fim do
 * spill ({@link NodeSpill}), mesmo que a memória libere espaço; volta a {@code MEMORY} com o spill vazio e a memória
 * abaixo de 50%. Cada rota conta as amostras dela no spill ({@code spilledPending}) e o nó do spill
 * ({@code spillNode}): enquanto houver amostra no spill, as admissões novas da série vão para o mesmo spill, e um
 * redirecionamento pausa a série no dono novo por identidade ({@code spillPause}), até o spill dela zerar. Uma rota
 * com amostra no spill não está ociosa. A troca de geração cria uma rota nova, sem herança: as amostras da geração
 * morta são descartadas no reabastecimento, só decrementando o contador da rota antiga (o desfecho delas já foi
 * contado na troca).</p>
 *
 * <p><strong>Invariante de ordem e memória cheia (K1/K3).</strong> Com amostras da série no spill, nenhuma
 * admissão dela vai para a memória, e cada amostra que entra na memória de um nó é mais nova que as que já
 * entraram; a memória guarda, então, só o prefixo mais antigo das pendentes da série (conferido em
 * {@code enteredMemoryLocked}). Por isso, quando o reabastecimento encontra a memória do destino cheia, ele desfaz
 * por identidade as pausas de spill aplicadas ali e deixa esses prefixos saírem, em vez de passar da capacidade; o
 * resto da série continua chegando pelo spill, atrás deles. Cada amostra do spill leva a identidade da rota que a
 * admitiu e a sequência de admissão: uma rota nova da mesma série e geração não herda amostras de uma rota
 * destacada, e uma perda no disco falha só as sequências perdidas, concluídas fora de ordem até as anteriores
 * concluírem.</p>
 *
 * <p><strong>Dicas de dono contraditórias (#177).</strong> Um {@code WRONG_OWNER} com dono informado é
 * seguido enquanto a cadeia de saltos for plausível, com backoff exponencial por série que atravessa os
 * nós. Quando a dica contradiz o episódio de redirecionamento — aponta o próprio nó, um nó que já
 * redirecionou a série, diverge do dono confirmado pelo líder ou excede {@value #MAX_REDIRECT_HOPS}
 * saltos —, só aquela série é pausada e o dono é confirmado no líder por uma consulta em lote
 * ({@link PlacementLookup#resolveExistingAtLeader(java.util.Collection, Duration)}), coalescida entre as
 * séries. O primeiro {@code OK} da série encerra o episódio.</p>
 *
 * <p><strong>Dono inalcançável.</strong> Um nó que não responde também não redireciona. Depois da segunda falha de
 * envio seguida com 1 s de falha contínua (ou da primeira, se for estouro de prazo ou no fechamento), o nó passa a
 * inalcançável, e rodadas pelo relógio ({@link #startOwnerRounds}) perguntam ao líder, por páginas, o dono das séries
 * com escrita pendente ali. Só {@code ACTIVE(outro nó)} vindo do líder move a série; qualquer outra resposta, ausência
 * ou falha a deixa onde está. A consulta não pausa a série: com amostras dela no lote em voo
 * ({@code NodeBuffer.inFlightKeys}), o movimento fica anotado ({@code NodeBuffer.pendingMoves}) e só é aplicado se o
 * lote falhar, depois de as amostras voltarem à frente do buffer; se o nó responder, vale a resposta. Qualquer envio
 * respondido encerra o episódio. Um nó que morre com séries ainda dele não tem saída automática: as amostras ficam
 * retidas até ele voltar ou o cliente fechar.</p>
 *
 * <p><strong>O líder pode voltar atrás.</strong> Uma colocação confirmada pode se perder numa troca de líder:
 * {@code ACTIVE(B)} e depois {@code ACTIVE(A)}. O dono confirmado ({@code confirmedOwner}) só desconfia de dica de nó;
 * nunca barra uma resposta posterior do líder. Cada consulta leva um número de ordem tirado antes de ela sair
 * ({@code leaderAsks}), e a rota guarda o da última resposta aceita ({@code SeriesRoute.leaderAsk}): a resposta de uma
 * consulta anterior é ignorada, e a de uma posterior substitui ou cancela o movimento anotado.</p>
 *
 * <p><strong>Marcas de escrita ({@link NgrrdClusterConfig.WriteFailureReporting#MARKS}).</strong> {@link #mark()}
 * fotografa {@code submitted} das rotas pendentes e registra em cada uma um waiter (marca, fronteira), sem esperar.
 * {@code completeWrites} libera os waiters cuja fronteira foi alcançada e atribui a cada marca as falhas ainda não
 * reportadas até a fronteira — cada falha vai para exatamente uma marca. Uma rota com falha não reportada fica no
 * índice de pendentes até ser colhida; as barreiras, nesse modo, não lançam por falha de escrita. As marcas concluem
 * em ordem, num executor próprio e fora de qualquer lock interno. Ordem de locks: {@code markLock → route.lock →}
 * lock da marca; nunca {@code route.lock → markLock}.</p>
 *
 * <p><strong>Release de séries.</strong> {@link #beginRelease} aposenta a rota e fotografa a fronteira,
 * {@link #drainForRelease} espera cada fronteira sem lançar e colhe as falhas até ela (cada falha vai para uma marca
 * ou para um release, nunca para os dois), e {@link #finishRelease} solta o holder e, com a falha entregue, dispensa
 * {@code isIdle} na remoção da rota.</p>
 */
public final class WriteDispatcher implements WriteBuffer, Closeable {

    private static final Logger LOGGER = Logger.getLogger(WriteDispatcher.class.getName());
    private static final long ENQUEUE_WAIT_POLL_MS = 200L;
    private static final long DRAIN_POLL_MS = 20L;
    /** Espera padrão pelo fim de cada thread de spill no {@code close()}. */
    private static final long SPILL_STOP_TIMEOUT_MS = 2_000L;
    /** Default dos construtores que não recebem {@code ownerChanged} explicitamente (testes antigos). */
    private static final BiConsumer<String, String> NO_OP_OWNER_CHANGED = (seriesKey, newOwner) -> { };
    /**
     * Saltos de {@code WRONG_OWNER} aceitos num mesmo episódio antes de desconfiar da cadeia e confirmar o
     * dono no líder — folga para a cadeia legítima origem → intermediário → destino.
     */
    static final int MAX_REDIRECT_HOPS = 4;
    /** Teto de cada consulta ao líder para desempatar dicas contraditórias (limitado também por {@code retryPolicy.timeout()}). */
    static final Duration OWNER_LOOKUP_MAX_WAIT = Duration.ofSeconds(5);
    /** Consultas prévias simultâneas dos handles sobre um nó inalcançável. */
    static final int MAX_PRIOR_ASKS = 8;
    /** Sem release em curso numa rota ({@code SeriesRoute.releaseBoundary}). */
    private static final long NO_RELEASE = -1L;
    /** Holder das rotas abertas sem holder explícito ({@link #beginGeneration(String, String, String)}): nunca sai. */
    private static final Object PINNED_HOLDER = new Object();

    private final ClusterRpc rpc;
    private final PlacementLookup placementLookup;
    private final RetryPolicy retryPolicy;
    private final int batchMaxSamples;
    private final long batchMaxDelayMillis;
    /** Capacidade fixa (amostras e bytes); {@code 0} com limite por tempo, cuja capacidade vive em {@link NodeBuffer#timeCapacity}. */
    private final long fixedCapacity;
    /** Janela do limite por tempo em segundos; {@code 0} quando o limite não é por tempo. */
    private final double timeWindowSeconds;
    private final NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy;
    private final long closeTimeoutMillis;
    private final Function<String, Boolean> reopener;
    /**
     * M3 (achado do Refuter do M1c): notifica o {@code RemoteSeriesHandle} da série quando um
     * {@code WRONG_OWNER} traz um dono novo conhecido — sem isso, {@code RemoteSeriesHandle.owner}
     * nunca muda por este caminho e cada lote seguinte da MESMA série seria reroteado de novo,
     * reintroduzindo a inversão de ordem que {@link #extractSeriesFrom} existe para evitar. Recebe
     * {@code (seriesKey, newOwnerNodeId)}; nunca chamado com {@code newOwnerNodeId == null}.
     */
    private final BiConsumer<String, String> ownerChanged;
    private final Clock clock;
    /** {@code null} = nenhuma integração de métricas configurada (ver {@link NgrrdClusterConfig#metricsListener()}). */
    private final NgrrdClusterMetricsListener metricsListener;
    /** {@code null} junto com {@link #metricsListener}; monta o {@code ClientMetricsSnapshot} completo sob demanda. */
    private final Supplier<ClientMetricsSnapshot> metricsSupplier;

    /** A cada {@value #METRICS_TICK_INTERVAL} ticks (~{@code batchMaxDelay × 50}, ≈10 s por padrão). */
    private static final int METRICS_TICK_INTERVAL = 50;
    /** Janela do critério de nó parado do spill ({@link NodeBuffer#refreshStalled}). */
    private static final long STALL_WINDOW_MS = 1_000L;

    private final ConcurrentMap<String, NodeBuffer> buffers = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, SeriesRoute> routes = new ConcurrentHashMap<>();
    /**
     * Quantas rotas vivas (no mapa, não destacadas) estão terminais pela cerca ({@code fenceCode != null}). Cada rota
     * entra na conta em {@link #fenceLocked} e sai em {@link #clearFenceLocked} ou ao ser destacada
     * ({@link #detachLocked}), sempre sob o {@code route.lock} em que o campo muda. Com {@code 0}, o {@code sendBatch}
     * pula a checagem de cerca local de cada série do lote.
     */
    private final AtomicInteger fencedRoutes = new AtomicInteger();
    // Only outstanding or permanently failed routes participate in global ACK barriers.
    // A linked set keeps snapshots proportional to pending work, even after a large burst.
    // Mutations hold route.lock first; snapshots release pendingLock BEFORE locking routes.
    private final Object pendingLock = new Object();
    private final Set<SeriesRoute> pendingRoutes = new LinkedHashSet<>();
    private final ExecutorService flushPool;
    // Bound OPEN traffic independently of WRITE_BATCH; mass cold starts must not flood the leader.
    private final ExecutorService recoveryPool;
    /**
     * Consultas ao líder para dicas de dono contraditórias: uma tarefa por vez ({@link #ownerLookupRunning}),
     * que drena {@link #ownerLookupQueue} em lotes. Executor próprio, não o {@link #recoveryPool}: cada
     * reabertura ali pode esperar até {@code retryTimeout} (OPEN com retentativas), e uma migração em massa
     * ocupa as 4 threads com reaberturas — a consulta que desfaz o pingue-pongue ficaria na fila atrás
     * delas. Virtual thread: a tarefa só bloqueia em RPC (mesmo perfil das threads de flush).
     */
    private final ExecutorService ownerLookupPool = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("ngrrd-owner-lookup-", 0).factory());
    private final ConcurrentLinkedQueue<String> ownerLookupQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean ownerLookupRunning = new AtomicBoolean(false);
    /** Último WARNING de falha da consulta ao líder — rate limit global (uma consulta cobre várias séries). */
    private final AtomicLong lastOwnerLookupFailureLogMs = new AtomicLong(Long.MIN_VALUE);
    /**
     * Número de ordem das consultas ao líder (rodadas, #177 e as do handle), tirado antes de cada uma sair. Entre duas
     * respostas para a mesma série vale a da consulta de número maior, seja qual for a ordem de chegada.
     */
    private final AtomicLong leaderAsks = new AtomicLong();
    /**
     * Rodadas de consulta ao líder para os nós inalcançáveis: uma tarefa por vez ({@link #ownerRoundRunning}), uma
     * página por vez. Separada da consulta do #177, que não pode esperar por milhares de páginas. Virtual thread: a
     * tarefa só bloqueia em RPC.
     */
    private final ExecutorService ownerRoundPool = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("ngrrd-owner-round-", 0).factory());
    private final AtomicBoolean ownerRoundRunning = new AtomicBoolean(false);
    /** Conferência da cerca em curso por destino ({@link #followAfterFencingCheck}). */
    private final ConcurrentMap<String, OwnerFencingCheck> ownerFencingChecks = new ConcurrentHashMap<>();
    /** Identidade dos episódios de nó inalcançável, única no dispatcher. */
    private final AtomicLong unreachableEpisodes = new AtomicLong();
    private volatile OwnerRoundTiming ownerRoundTiming = OwnerRoundTiming.DEFAULT;
    private volatile int ownerRoundPageSize = MAX_OWNER_ROUND_PAGE;
    /** Fechamento do cliente em curso (os handles podem ainda estar fechando): as rodadas saem sem atraso. */
    private volatile boolean closing;
    /** Instante-limite do fechamento, no {@link #clock}: nenhuma consulta das rodadas passa dele. */
    private volatile long closeDeadlineMs = Long.MAX_VALUE;
    /** Último WARNING de falha de uma rodada; taxa limitada para todo o dispatcher. */
    private final AtomicLong lastOwnerRoundFailureLogMs = new AtomicLong(Long.MIN_VALUE);
    /** Último WARNING de séries que o líder não conhece numa rodada; taxa limitada para todo o dispatcher. */
    private final AtomicLong lastOwnerRoundAbsentLogMs = new AtomicLong(Long.MIN_VALUE);

    /** Teto de chaves por página das rodadas de nó inalcançável. */
    static final int MAX_OWNER_ROUND_PAGE = 2_000;
    /** Páginas por rodada enquanto nenhuma série mudou de dono. */
    static final int OWNER_ROUND_PAGES = 5;

    /**
     * Tempos das rodadas de nó inalcançável; ajustáveis só nos testes.
     *
     * @param failingForMs     falha contínua mínima, com duas falhas seguidas, para o nó ser dado como inalcançável
     * @param firstDelayMaxMs  teto do atraso aleatório da primeira rodada (espalha clientes que viram o nó cair juntos)
     * @param minGapMs         intervalo entre rodadas e o menor intervalo entre duas perguntas da mesma série
     * @param maxGapMs         teto do intervalo de uma série cujo dono segue o mesmo (dobra a cada resposta, ±20%)
     * @param maintenanceGapMs intervalo entre rodadas, depois da primeira, com o nó em manutenção
     */
    record OwnerRoundTiming(long failingForMs, long firstDelayMaxMs, long minGapMs, long maxGapMs,
            long maintenanceGapMs) {
        static final OwnerRoundTiming DEFAULT = new OwnerRoundTiming(1_000L, 2_000L, 2_000L, 30_000L, 30_000L);
    }

    /** Ajusta os tempos das rodadas de nó inalcançável: só para testes. */
    void ownerRoundTimingForTest(OwnerRoundTiming timing) {
        this.ownerRoundTiming = Objects.requireNonNull(timing, "timing");
    }

    /** Chaves por página das rodadas: o lote de consulta ao catálogo, até {@value #MAX_OWNER_ROUND_PAGE}. */
    void ownerRoundPageSize(int catalogLookupBatchSize) {
        this.ownerRoundPageSize = Math.max(1, Math.min(MAX_OWNER_ROUND_PAGE, catalogLookupBatchSize));
    }

    private final OwnerReachability reachability = new OwnerReachability() {
        @Override
        public boolean unreachable(String nodeId) {
            NodeBuffer buf = buffers.get(nodeId);
            return buf != null && buf.unreachable;
        }

        @Override
        public boolean claimAsk(String nodeId) {
            NodeBuffer buf = buffers.get(nodeId);
            return buf != null && buf.unreachable && buf.priorAsks.tryAcquire();
        }

        @Override
        public void releaseAsk(String nodeId) {
            // Um buffer nunca sai do mapa: é o mesmo que deu a vaga.
            buffers.get(nodeId).priorAsks.release();
        }

        @Override
        public long nextAsk() {
            return leaderAsks.incrementAndGet();
        }

        @Override
        public void leaderConfirmed(String seriesKey, String generation, String ownerNodeId, long ask) {
            followLeaderOwner(seriesKey, generation, ownerNodeId, ask);
        }

        @Override
        public void leaderWithoutOwner(String seriesKey, String generation, long ask) {
            SeriesRoute route = routes.get(seriesKey);
            if (route != null) {
                noteWithoutOwner(route, generation, ask);
            }
        }

        @Override
        public void opened(String seriesKey, String generation, String ownerNodeId, long ask) {
            SeriesRoute route = routes.get(seriesKey);
            if (route != null) {
                // A cerca já foi decidida pelo eco da resposta do OPEN.
                followKnownOwner(route, generation, ownerNodeId, ask, false);
            }
        }
    };

    /** O que o handle troca com o dispatcher sobre donos inalcançáveis. */
    OwnerReachability reachability() {
        return reachability;
    }

    private final Thread tickThread;
    record OwnerHint(String seriesKey, String generation, String owner) { }
    private volatile java.util.function.Consumer<OwnerHint> generationOwnerListener = hint -> { };
    void generationOwnerListener(java.util.function.Consumer<OwnerHint> listener) { generationOwnerListener = listener; }
    private void notifyOwner(String key, String owner, SeriesRoute route) {
        ownerChanged.accept(key, owner);
        generationOwnerListener.accept(new OwnerHint(key, route.generation, owner));
    }

    private volatile boolean closed;

    /**
     * Manutenção dos nós de destino (8.16, T9): com o dono em manutenção, a falha de transporte retém o lote sem
     * WARN ({@code NGRRD_CLIENT_NODE_MAINTENANCE}), e a taxa ofertada e o teto do spill ficam congelados.
     * {@link NodeMaintenanceView#NONE} até {@link #maintenanceView(NodeMaintenanceView)}.
     */
    private volatile NodeMaintenanceView maintenanceView = NodeMaintenanceView.NONE;

    /**
     * Avisado com a chave da série a cada confirmação ({@code OK}) de um lote dela; encerra o episódio de reabertura
     * adiada por manutenção ({@code ClientMaintenance.endDeferredEpisode}). Chamado sob o lock da rota: precisa ser
     * barato e não bloquear.
     */
    private volatile Consumer<String> seriesSucceededListener = key -> { };

    void seriesSucceededListener(Consumer<String> listener) {
        this.seriesSucceededListener = listener != null ? listener : key -> { };
    }

    /**
     * Tarefa da manutenção rodada a cada volta do {@code tickLoop} (varredura dos episódios de reabertura adiada, que
     * emite o estouro do {@code maintenanceTimeout} sem depender de outro adiamento). Precisa ser rápida; uma exceção
     * dela vai para o log e não derruba o tick.
     */
    private volatile Runnable maintenanceSweep = () -> { };

    void maintenanceSweep(Runnable sweep) {
        this.maintenanceSweep = sweep != null ? sweep : () -> { };
    }

    /**
     * Configura a fonte da manutenção dos nós ({@code null} volta a {@link NodeMaintenanceView#NONE}). A view é
     * isolada ({@link FailSafeMaintenanceView}): uma exceção dela vira "sem manutenção" e não derruba o
     * {@code tickLoop} nem escapa do envio.
     */
    void maintenanceView(NodeMaintenanceView view) {
        this.maintenanceView = FailSafeMaintenanceView.of(view);
    }

    /** Configuração do spill; {@code null} fora da política {@code SPILL}. */
    private final SpillSettings spillSettings;
    /** Teto da soma dos spills ({@link SpillSizing#totalCeiling}); recalculado a cada minuto. */
    private volatile long spillTotalMax = Long.MAX_VALUE;
    /** Teto por nó até o primeiro recálculo do nó. */
    private final long initialNodeSpillMax;
    /** {@code true} a partir do fim do dreno do {@code close()}: nenhum spill novo é criado. */
    private volatile boolean spillsStopped;
    /** Espera pelo fim de cada thread de spill no {@code close()}; ajustável só nos testes. */
    private volatile long spillStopTimeoutMs = SPILL_STOP_TIMEOUT_MS;
    /** Só para testes: segura o reabastecimento e as varreduras de todos os spills (as gravações continuam). */
    private volatile boolean spillDrainHeld;
    /** Só para testes: nós cujo spill está seguro, como {@link #spillDrainHeld}. */
    private final Set<String> heldSpillNodes = ConcurrentHashMap.newKeySet();
    /** Violações do invariante de ordem do spill (sempre 0). */
    private final LongAdder spillOrderViolations = new LongAdder();
    /** Vezes em que a memória cheia de um destino liberou os prefixos pausados pelo spill (K1). */
    private final LongAdder spillPausesReleased = new LongAdder();
    /** Identidades das rotas, únicas no processo. */
    private static final AtomicLong ROUTE_IDS = new AtomicLong();
    /** Intervalo mínimo entre dois SEVERE de perda no spill do mesmo nó. */
    private static final long LOST_LOG_INTERVAL_MS = 60_000L;
    /** Base das sequências de admissão usada só para medir os bytes por amostra de um lote. */
    private static final long MEASURE_SEQUENCE_BASE = 100_000L;
    /** Séries citadas no SEVERE de perda no spill. */
    private static final int LOST_LOG_MAX_SERIES = 10;

    /**
     * Configuração da política {@code SPILL}.
     *
     * @param root            diretório raiz dos spills ({@code <dataDir>/spill}), apagado na subida e no fechamento
     * @param maxBytesPerNode teto por nó, ou {@link SpillSizing#AUTO}
     * @param maxBytesTotal   teto da soma dos spills, ou {@link SpillSizing#AUTO}
     * @param coverageTarget  prazo que o spill deve cobrir (o {@code maintenanceTimeout}, D24)
     * @param disk            sonda de disco
     */
    record SpillSettings(Path root, long maxBytesPerNode, long maxBytesTotal, Duration coverageTarget,
            SpillSizing.Disk disk) {
        SpillSettings {
            Objects.requireNonNull(root, "root");
            Objects.requireNonNull(coverageTarget, "coverageTarget");
            Objects.requireNonNull(disk, "disk");
            if (maxBytesPerNode < 0 || maxBytesTotal < 0) {
                throw new IllegalArgumentException("tetos do spill devem ser >= 0 (0 = auto)");
            }
        }

        /**
         * Spill em {@code <dataDir>/spill}, com os tetos da configuração e o {@code maintenanceTimeout} configurado
         * como prazo de cobertura (D24).
         */
        static SpillSettings of(NgrrdClusterConfig cfg) {
            return of(cfg, SpillSizing.REAL_DISK);
        }

        /** Como {@link #of(NgrrdClusterConfig)}, com a sonda de disco informada (testes). */
        static SpillSettings of(NgrrdClusterConfig cfg, SpillSizing.Disk disk) {
            Objects.requireNonNull(cfg.dataDir(), "SPILL exige dataDir");
            return new SpillSettings(cfg.dataDir().resolve("spill"), cfg.spillMaxBytesPerNode(),
                    cfg.spillMaxBytesTotal(), cfg.maintenanceTimeout(), disk);
        }
    }

    /** {@code true} em {@link NgrrdClusterConfig.WriteFailureReporting#MARKS}. */
    private final boolean marksMode;
    /** Serializa {@link #mark()} e protege {@link #openMarks}, {@link #nextMarkId} e {@link #lastMarkAdmitted}. */
    private final ReentrantLock markLock = new ReentrantLock();
    /** Marcas ainda não concluídas, em ordem de criação. */
    private final ArrayDeque<Mark> openMarks = new ArrayDeque<>();
    private long nextMarkId = 1L;
    private long lastMarkAdmitted;
    /** Uma drenagem de marcas prontas por vez — garante a conclusão em ordem. */
    private final AtomicBoolean markCompletionRunning = new AtomicBoolean(false);
    /**
     * Conclui as marcas fora de qualquer lock interno: {@code completeWrites} roda sob {@code route.lock} (que o
     * {@code applyStatus} segura em volta dele) e callbacks não assíncronos do chamador rodam na thread que conclui.
     */
    private final ExecutorService markCompletionPool = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("ngrrd-write-mark-", 0).factory());

    /**
     * Aviso de série terminal, fora de qualquer lock interno. {@code fencedEpoch > 0} quando o terminal é da cerca
     * ({@code FENCED} ou {@code UNSUPPORTED_BY_NODE}): o epoch sob o qual ele foi decidido, que o receptor confere de
     * novo antes de fechar o handle (o aviso pode chegar depois de um {@code open} com epoch maior). {@code 0} nos
     * outros terminais.
     */
    @FunctionalInterface
    interface TerminalListener {
        void terminal(SeriesWrite write, NgrrdClusterException failure, long fencedEpoch);
    }

    private volatile TerminalListener terminalListener = (write, failure, fencedEpoch) -> { };

    public void terminalListener(java.util.function.BiConsumer<SeriesWrite, NgrrdClusterException> listener) {
        terminalListener = (write, failure, fencedEpoch) -> listener.accept(write, failure);
    }

    /** Como {@link #terminalListener(BiConsumer)}, recebendo também o epoch da cerca. */
    void terminalListenerWithEpoch(TerminalListener listener) {
        terminalListener = Objects.requireNonNull(listener, "listener");
    }

    /**
     * Avisa o terminal da cerca decidido sob {@code epoch}, só se a rota ainda estiver cercada nesse epoch (conferido
     * sob {@code route.lock}): um {@code open} com epoch maior que limpou a rota entre a decisão e o aviso cancela o
     * aviso. O receptor confere de novo no handle (a subida pode chegar depois desta conferência). Fora de lock.
     */
    private void notifyFenceTerminal(SeriesRoute route, SeriesWrite write, NgrrdClusterException failure, long epoch) {
        route.lock.lock();
        try {
            if (route.fenceCode == null || route.writerEpoch > epoch) {
                return;
            }
        } finally {
            route.lock.unlock();
        }
        terminalListener.terminal(write, failure, Math.max(1L, epoch));
    }

    /**
     * Confere se um nó honra a cerca por escritor ({@code write.fencing}) antes de uma rota com epoch segui-lo num
     * redirecionamento (D9). Devolve a recusa confirmada ({@link ErrorCode#UNSUPPORTED_BY_NODE}) ou {@code null}
     * (capacidade presente, ou não confirmada por prazo ou transporte: o eco do próximo lote decide). Pode bloquear
     * (leitura forte no líder); nunca é chamada sob lock.
     */
    @FunctionalInterface
    interface FencingSupport {
        /** Nenhuma conferência: todo nó é aceito (testes e uso sem catálogo). */
        FencingSupport ANY = nodeId -> null;

        NgrrdClusterException refusal(String nodeId);

        /**
         * Como {@link #refusal(String)}, esperando no máximo {@code maxWait} por um status que ainda não apareceu e
         * separando a capacidade confirmada da que não se conseguiu confirmar. A implementação padrão só conhece a
         * recusa: sem ela, o nó conta como quem anuncia a capacidade.
         */
        default FencingAnswer check(String nodeId, Duration maxWait) {
            NgrrdClusterException found = refusal(nodeId);
            if (found == null) {
                return FencingAnswer.ADVERTISED;
            }
            return found.code() == ErrorCode.UNSUPPORTED_BY_NODE ? FencingAnswer.refused(found)
                    : FencingAnswer.UNKNOWN;
        }
    }

    /**
     * Resultado de uma conferência de {@code write.fencing}.
     *
     * @param refusal a recusa a dar às rotas com epoch; só com {@link NodeCapabilities.Support#REFUSED}
     */
    record FencingAnswer(NodeCapabilities.Support support, NgrrdClusterException refusal) {
        static final FencingAnswer ADVERTISED = new FencingAnswer(NodeCapabilities.Support.ADVERTISED, null);
        static final FencingAnswer UNKNOWN = new FencingAnswer(NodeCapabilities.Support.UNKNOWN, null);

        static FencingAnswer refused(NgrrdClusterException refusal) {
            return new FencingAnswer(NodeCapabilities.Support.REFUSED, refusal);
        }
    }

    /** Conferência de {@code write.fencing} memorizada: quando terminou ({@code nanoTime}) e se o nó anuncia. */
    private record FencingMemo(long finishedAtNanos, boolean advertised) { }

    /** Intervalo mínimo entre dois {@code NGRRD_WRITER_UNFENCED} do mesmo nó. */
    static final long UNFENCED_WARN_INTERVAL_MS = 60_000L;
    /** {@code client.requireFencing} (D40): falta de eco torna a rota terminal em vez de só avisar. */
    private volatile boolean requireFencing;
    private volatile FencingSupport fencingSupport = FencingSupport.ANY;
    /** Amostras que terminaram com {@code FENCED} (recusadas pelo dono ou falhadas no cliente). */
    private final LongAdder fencedCount = new LongAdder();
    /** Amostras do epoch anterior concluídas pela drenagem de um {@code open} que subiu o epoch. */
    private final LongAdder drainedOnReopenCount = new LongAdder();
    /** Último {@code NGRRD_WRITER_UNFENCED} por nó. */
    private final ConcurrentMap<String, Long> lastUnfencedWarnMs = new ConcurrentHashMap<>();
    /** Avisos {@code NGRRD_WRITER_UNFENCED} suprimidos por nó desde o último emitido. */
    private final ConcurrentMap<String, LongAdder> suppressedUnfencedWarns = new ConcurrentHashMap<>();
    /**
     * Validade da conferência de {@code write.fencing} por nó que não recusou. A capacidade presente vale para todos; o
     * status desconhecido, só para os redirecionamentos, que esperam pela conferência ({@link #fencingRefusal}): um
     * líder lento lhes custa no máximo uma espera por nó nessa janela, e não uma por série redirecionada na mesma
     * drenagem. Uma recusa nunca é memorizada.
     */
    static final long FENCING_CHECK_TTL_MS = 2_000L;
    /** Última conferência de {@code write.fencing} de cada nó que não recusou. */
    private final ConcurrentMap<String, FencingMemo> fencingChecks = new ConcurrentHashMap<>();
    /** Relógio monotônico da validade de {@link #fencingChecks}. */
    private volatile LongSupplier fencingNanos = System::nanoTime;

    /** Troca o relógio da validade das conferências da cerca: só para testes. */
    void fencingNanosForTest(LongSupplier nanos) {
        this.fencingNanos = Objects.requireNonNull(nanos, "nanos");
    }

    /**
     * Política da cerca por escritor no cliente (8.16.0): {@code requireFencing} ({@code client.requireFencing}, D40)
     * e a conferência de {@code write.fencing} no redirecionamento ({@code null} = {@link FencingSupport#ANY}).
     */
    void fencingPolicy(boolean requireFencing, FencingSupport support) {
        this.requireFencing = requireFencing;
        this.fencingSupport = support != null ? support : FencingSupport.ANY;
        fencingChecks.clear();
    }

    /**
     * Recusa confirmada do dono novo {@code newOwner} para a rota com epoch, ou {@code null}. Sem epoch, ou sem troca
     * de dono, não consulta nada.
     */
    private NgrrdClusterException fencingRefusal(SeriesRoute route, String currentOwner, String newOwner,
            Duration maxWait) {
        if (route.writerEpoch <= 0 || newOwner == null || newOwner.equals(currentOwner)) {
            return null;
        }
        if (freshFencingMemo(newOwner) != null) {
            return null;
        }
        FencingAnswer answer = checkFencing(newOwner, maxWait);
        if (answer.support() == NodeCapabilities.Support.UNKNOWN) {
            fencingChecks.put(newOwner, new FencingMemo(fencingNanos.getAsLong(), false));
        }
        return answer.refusal();
    }

    /**
     * Confere {@code write.fencing} de {@code nodeId}, esperando no máximo {@code maxWait} por um status que não
     * aparece. Uma falha inesperada vai para o log e conta como desconhecido. Só a capacidade presente é memorizada
     * aqui: uma recusa é conferida de novo a cada vez, porque um nó que acaba de anunciar {@code write.fencing} (rolling
     * upgrade) não pode tornar uma rota terminal por uma resposta de até 2 s atrás.
     */
    private FencingAnswer checkFencing(String nodeId, Duration maxWait) {
        FencingAnswer answer;
        try {
            answer = fencingSupport.check(nodeId, maxWait);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao conferir write.fencing em " + nodeId);
            answer = FencingAnswer.UNKNOWN;
        }
        switch (answer.support()) {
            case ADVERTISED -> fencingChecks.put(nodeId, new FencingMemo(fencingNanos.getAsLong(), true));
            case REFUSED -> fencingChecks.remove(nodeId);
            case UNKNOWN -> { }
        }
        return answer;
    }

    /** Conferência memorizada de {@code nodeId} ainda na validade, ou {@code null}. */
    private FencingMemo freshFencingMemo(String nodeId) {
        FencingMemo memo = fencingChecks.get(nodeId);
        return memo != null && fencingNanos.getAsLong() - memo.finishedAtNanos()
                < TimeUnit.MILLISECONDS.toNanos(FENCING_CHECK_TTL_MS) ? memo : null;
    }

    /** {@code nodeId} anuncia {@code write.fencing}, por uma conferência ainda na validade. Não bloqueia. */
    private boolean knownToFence(String nodeId) {
        FencingMemo memo = freshFencingMemo(nodeId);
        return memo != null && memo.advertised();
    }

    /**
     * Teto da espera de {@link #fencingRefusal}: {@code limitMs} ({@code Long.MAX_VALUE} = só o da própria conferência)
     * e, com o cliente fechando, também o que resta do fechamento.
     */
    private Duration fencingWait(long limitMs) {
        long remainingMs = closing ? Math.min(limitMs, closeDeadlineMs - clock.millis()) : limitMs;
        return Duration.ofMillis(Math.max(0L, remainingMs));
    }

    /**
     * Torna a rota terminal pela cerca ({@code code}): admissões novas lançam, e as amostras pendentes com epoch
     * {@code <= epoch} falham no cliente. {@code failureCode} passa a ser {@code code}, para as barreiras e o release.
     * Sob {@code route.lock}.
     */
    private void fenceLocked(SeriesRoute route, ErrorCode code, String message, long epoch) {
        route.fenceCode = code;
        if (!route.fenceCounted && !route.detached) {
            // Incrementa antes de soltar o lock: quem lê o contador depois deste retorno vê a rota cercada.
            route.fenceCounted = true;
            fencedRoutes.incrementAndGet();
        }
        route.fenceMessage = message;
        route.fenceEpoch = Math.max(route.fenceEpoch, Math.max(epoch, route.writerEpoch));
        // Série removida ou em quarentena tem precedência (o desfecho do release continua SERIES_DELETED), e uma falha
        // anterior sem relação com a cerca (BARRIER guarda só a primeira) mantém o próprio código.
        boolean unrelatedFirstFailure = !marksMode && route.firstFailedSequence != Long.MAX_VALUE
                && !route.fenceOwnsFirstFailure;
        if (!isLifecycleTerminal(route.failureCode) && !unrelatedFirstFailure) {
            route.failureCode = code;
            if (marksMode) {
                route.failureMessage = message;
            }
        }
        route.progress.signalAll();
    }

    /**
     * Conclui {@code count} amostras da cerca com falha e, em {@code BARRIER}, registra se a primeira falha da rota
     * passou a ser dela: só essa a limpeza zera. Sob {@code route.lock}; devolve o {@code retire} de
     * {@link #completeWrites}.
     */
    private boolean failFenceWrites(SeriesRoute route, int count, String message, SeriesStatus status) {
        boolean noFailureBefore = route.firstFailedSequence == Long.MAX_VALUE;
        boolean retire = completeWrites(route, count, message, status);
        if (noFailureBefore && route.firstFailedSequence != Long.MAX_VALUE) {
            route.fenceOwnsFirstFailure = true;
        }
        return retire;
    }

    /**
     * Limpeza explícita da rota terminal pela cerca, num {@code open} aceito com epoch maior (§3.3.4 item 4): zera o
     * estado da cerca e, se a falha registrada na rota é a dela, também {@code failureCode}, {@code failureMessage} e
     * {@code firstFailedSequence}. As amostras do epoch cercado ainda pendentes seguem com o próprio epoch e falham
     * com {@code FENCED} quando enviadas; nunca são promovidas. Sob {@code route.lock}.
     */
    private void clearFenceLocked(SeriesRoute route) {
        if (route.fenceCode == null) {
            return;
        }
        boolean fenceOwnsFailure = marksMode || route.firstFailedSequence == Long.MAX_VALUE
                || route.fenceOwnsFirstFailure;
        if (fenceOwnsFailure) {
            if (route.failureCode == route.fenceCode) {
                route.failureCode = ErrorCode.REMOTE_ERROR;
                route.failureMessage = null;
            }
            if (!marksMode) {
                route.firstFailedSequence = Long.MAX_VALUE;
            }
        } else if (route.failureCode == route.fenceCode) {
            // A primeira falha (BARRIER) é anterior e sem relação com a cerca: fica, com o código original.
            route.failureCode = ErrorCode.REMOTE_ERROR;
        }
        route.fenceOwnsFirstFailure = false;
        route.fenceCode = null;
        if (route.fenceCounted) {
            route.fenceCounted = false;
            fencedRoutes.decrementAndGet();
        }
        route.fenceMessage = null;
        if (isIdle(route)) {
            synchronized (pendingLock) {
                pendingRoutes.remove(route);
            }
        }
        route.progress.signalAll();
    }

    /**
     * Recusa do redirecionamento para um dono sem {@code write.fencing}: a rota vira terminal. Sob {@code route.lock};
     * o {@code WARNING NGRRD_WRITER_UNFENCED via=REDIRECT} sai depois, fora do lock ({@link #warnUnfenced}).
     */
    private NgrrdClusterException refuseRedirectLocked(SeriesRoute route, String newOwner,
            NgrrdClusterException refusal) {
        String message = "redirecionamento de " + route.key + " para " + newOwner + " recusado: o dono novo não"
                + " honra a cerca por escritor (writerEpoch=" + route.writerEpoch + "): " + refusal.getMessage();
        fenceLocked(route, ErrorCode.UNSUPPORTED_BY_NODE, message, route.writerEpoch);
        return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, message, refusal);
    }

    private static String unfencedMessage(String owner, String seriesKey, long epoch, String via) {
        return owner + " respondeu " + via + " de " + seriesKey + " sem confirmar a cerca por escritor (writerEpoch="
                + epoch + "); client.requireFencing exige a cerca";
    }

    /**
     * {@code WARNING NGRRD_WRITER_UNFENCED}, no máximo um por nó a cada {@value #UNFENCED_WARN_INTERVAL_MS} ms, com a
     * contagem dos suprimidos. Fora de qualquer lock.
     */
    private void warnUnfenced(String owner, String seriesKey, long epoch, String via) {
        long now = clock.millis();
        boolean[] emit = {false};
        lastUnfencedWarnMs.compute(owner, (node, last) -> {
            if (last == null || now - last >= UNFENCED_WARN_INTERVAL_MS) {
                emit[0] = true;
                return now;
            }
            return last;
        });
        LongAdder suppressed = suppressedUnfencedWarns.computeIfAbsent(owner, node -> new LongAdder());
        if (!emit[0]) {
            suppressed.increment();
            return;
        }
        LOGGER.warning("NGRRD_WRITER_UNFENCED nó=" + owner + " série=" + seriesKey + " epoch=" + epoch + " via=" + via
                + " requireFencing=" + requireFencing + " suprimidos=" + suppressed.sumThenReset());
    }

    /**
     * Um {@code OK} de {@code OPEN} (reabertura automática) sem o eco {@code writerEpochAccepted} para a série com epoch
     * (D40): marca a rota da geração como não cercada e avisa ({@code NGRRD_WRITER_UNFENCED}); com
     * {@code requireFencing}, torna a rota terminal com {@link ErrorCode#UNSUPPORTED_BY_NODE}. Devolve
     * {@code requireFencing}: o chamador falha a operação.
     */
    @Override public boolean noteUnfenced(String key, String generation, String owner, long writerEpoch, String via) {
        SeriesRoute route = routes.get(key);
        if (route != null) {
            route.lock.lock();
            try {
                // Uma reabertura velha (epoch menor que o da rota) não decide nada sobre a rota.
                if (isCurrent(route) && Objects.equals(route.generation, generation)
                        && writerEpoch >= route.writerEpoch) {
                    route.unfenced = true;
                    if (requireFencing) {
                        fenceLocked(route, ErrorCode.UNSUPPORTED_BY_NODE, unfencedMessage(owner, key, writerEpoch, via),
                                writerEpoch);
                    }
                }
            } finally {
                route.lock.unlock();
            }
        }
        warnUnfenced(owner, key, writerEpoch, via);
        if (requireFencing && route != null) {
            scheduleFlush(route.owner, buffers.get(route.owner));
        }
        return requireFencing;
    }

    /**
     * A rota da geração {@code generation} de {@code key} vira terminal pela cerca ({@code code}), decidida sob
     * {@code epoch}: usado pelo handle quando a reabertura recebe {@code FENCED} ou o dono novo não anuncia
     * {@code write.fencing}. Ignorado se {@code epoch} for menor que o da rota. As amostras pendentes falham no
     * cliente no próximo lote.
     */
    @Override public void fenceRoute(String key, String generation, ErrorCode code, String message, long epoch) {
        SeriesRoute route = routes.get(key);
        if (route == null) {
            return;
        }
        route.lock.lock();
        try {
            // Como no FENCED do lote: um epoch menor que o da rota (reabertura velha, concorrente a um open com epoch
            // maior) não cerca a rota no epoch novo.
            if (!isCurrent(route) || !Objects.equals(route.generation, generation) || epoch < route.writerEpoch) {
                return;
            }
            fenceLocked(route, code, message, epoch);
        } finally {
            route.lock.unlock();
        }
        scheduleFlush(route.owner, buffers.get(route.owner));
    }

    /**
     * Drenagem antes de subir o epoch (D31): com amostras da geração {@code generation} de {@code key} pendentes sob
     * um epoch menor que {@code newEpoch}, espera que elas tenham desfecho (como um {@code flush} da série) dentro de
     * {@code deadline}, sem lançar por falha nem por prazo: o que não sair a tempo segue com o próprio epoch. Devolve
     * quantas amostras concluíram na espera (métrica {@code fencing.drainedOnReopen}).
     */
    @Override public long drainBeforeEpochRaise(String key, String generation, long newEpoch,
            BarrierDeadline deadline) {
        SeriesRoute route = routes.get(key);
        if (route == null) {
            return 0L;
        }
        long boundary;
        long startCompleted;
        route.lock.lock();
        try {
            if (!isCurrent(route) || !Objects.equals(route.generation, generation) || route.writerEpoch >= newEpoch
                    || route.completed >= route.submitted) {
                return 0L;
            }
            boundary = route.submitted;
            startCompleted = route.completed;
        } finally {
            route.lock.unlock();
        }
        long reached = startCompleted;
        for (;;) {
            String owner;
            route.lock.lock();
            try {
                reached = Math.min(route.completed, boundary);
                if (reached >= boundary || route.detached) {
                    break;
                }
                owner = route.owner;
            } finally {
                route.lock.unlock();
            }
            long remaining = deadline.remainingNanos(owner);
            if (remaining <= 0 || closed) {
                break;
            }
            scheduleFlush(owner, buffers.get(owner));
            route.lock.lock();
            try {
                if (route.completed < boundary) {
                    route.progress.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(DRAIN_POLL_MS)));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.CLOSED, "open interrompido na drenagem do epoch anterior", e);
            } finally {
                route.lock.unlock();
            }
        }
        long drained = Math.max(0L, reached - startCompleted);
        drainedOnReopenCount.add(drained);
        return drained;
    }

    /** Amostras que terminaram com {@code FENCED} desde a criação. */
    public long fenced() {
        return fencedCount.sum();
    }

    /** Amostras concluídas pela drenagem de um {@code open} que subiu o epoch, desde a criação. */
    public long fencingDrainedOnReopen() {
        return drainedOnReopenCount.sum();
    }

    /** Rotas com epoch cujo dono não confirmou a cerca na última reabertura ou no último lote (gauge, D40). */
    public int unfencedSeries() {
        int count = 0;
        for (SeriesRoute route : routes.values()) {
            if (route.unfenced) {
                count++;
            }
        }
        return count;
    }

    /** Rotas vivas terminais pela cerca, como o {@code sendBatch} as vê — visível para testes. */
    int fencedRoutesCount() {
        return fencedRoutes.get();
    }

    /**
     * Confere, sob o lock de cada rota, que nenhuma rota viva cercada convive com o contador em zero e que o contador
     * não é negativo — visível para testes.
     */
    boolean fencedRoutesCounterBroken() {
        if (fencedRoutes.get() < 0) {
            return true;
        }
        for (SeriesRoute route : routes.values()) {
            route.lock.lock();
            try {
                if (route.fenceCode != null && !route.detached && fencedRoutes.get() <= 0) {
                    return true;
                }
            } finally {
                route.lock.unlock();
            }
        }
        return false;
    }

    /** Quantas rotas do mapa estão cercadas, contadas uma a uma sob o lock — visível para testes. */
    int liveFencedRoutes() {
        int count = 0;
        for (SeriesRoute route : routes.values()) {
            route.lock.lock();
            try {
                if (route.fenceCode != null && !route.detached) {
                    count++;
                }
            } finally {
                route.lock.unlock();
            }
        }
        return count;
    }

    /** Torna a rota de {@code key} terminal pela cerca, como uma recusa do dono — visível para testes. */
    boolean fenceRouteForTest(String key, long epoch) {
        SeriesRoute route = routes.get(key);
        if (route == null) {
            return false;
        }
        route.lock.lock();
        try {
            if (route.detached) {
                return false;
            }
            fenceLocked(route, ErrorCode.FENCED, "cercada no teste", epoch);
            return true;
        } finally {
            route.lock.unlock();
        }
    }

    /** Epoch do escritor da rota de {@code key} ({@code -1} sem rota) — visível para testes. */
    long routeWriterEpoch(String key) {
        SeriesRoute route = routes.get(key);
        return route == null ? -1L : route.writerEpoch;
    }

    /**
     * Sem holder explícito: a rota fica presa a um holder permanente ({@link #PINNED_HOLDER}) e nunca sai do
     * mapa, como antes da 8.15.0. Os handles usam {@link #beginGeneration(String, String, String, Object)}.
     */
    @Override public void beginGeneration(String key, String generation, String owner) {
        beginGeneration(key, generation, owner, PINNED_HOLDER);
    }

    /**
     * Abre (ou reaproveita) a rota da geração {@code generation} de {@code key} para {@code holder}.
     *
     * <ul>
     *   <li>Mesma geração: adiciona o holder (por identidade; a reabertura do mesmo handle é idempotente) e zera
     *       {@code retired}. Sem holder ({@code null}, handle somente leitura), mantém a rota como está.</li>
     *   <li>Geração diferente: aposenta a rota anterior, com as escritas em buffer e em voo, e cria a nova com
     *       {@code {holder}}. Sem holder, não cria rota: a geração antiga sai do mapa e nenhuma é publicada.</li>
     *   <li>Sem rota: cria com {@code {holder}}; sem holder, não cria.</li>
     * </ul>
     *
     * <p>Roda dentro de {@code routes.compute} (bin do mapa → {@code route.lock}); nunca remove outra rota daqui.</p>
     */
    @Override public void beginGeneration(String key, String generation, String owner, Object holder) {
        beginGeneration(key, generation, owner, holder, 0L);
    }

    /**
     * Como {@link #beginGeneration(String, String, String, Object)}, depois de um {@code OPEN} aceito com o epoch do
     * escritor {@code writerEpoch} ({@code 0} = sem epoch). Na mesma geração, com holder, um epoch maior que o da rota
     * passa a valer para as admissões seguintes e limpa explicitamente a rota terminal pela cerca
     * ({@code fenceCode}, e {@code failureCode}/{@code failureMessage}/{@code firstFailedSequence} quando a falha
     * registrada é a da cerca); um epoch menor ou ausente nunca abaixa o da rota. Uma rota nova nasce com
     * {@code writerEpoch}. A rota encontrada aqui nunca está destacada (só o {@code compute} que a tira do mapa liga
     * a flag).
     */
    @Override public void beginGeneration(String key, String generation, String owner, Object holder,
            long writerEpoch) {
        boolean[] marksReady = {false};
        boolean[] dropped = {false};
        routes.compute(key, (ignored, previous) -> {
            if (previous == null) {
                return holder == null ? null : new SeriesRoute(key, owner, generation, holder, writerEpoch);
            }
            previous.lock.lock();
            try {
                if (Objects.equals(previous.generation, generation)) {
                    if (holder != null) {
                        previous.holders.add(holder);
                        previous.retired = false;
                        // Religada (por exemplo, open() concorrente a um release): volta a ser uma rota comum, e
                        // uma falha posterior não pode sair do mapa sem ser reportada.
                        previous.failuresDelivered = false;
                        if (writerEpoch > previous.writerEpoch) {
                            previous.writerEpoch = writerEpoch;
                            clearFenceLocked(previous);
                        }
                        if (writerEpoch > 0) {
                            // OPEN aceito com eco: a cerca está confirmada no dono.
                            previous.unfenced = false;
                        }
                    }
                    return previous;
                }
                // Explicit OPEN retires a removed generation, including buffered and in-flight writes.
                // Destacada já aqui, sob previous.lock: o compute só publica a rota nova depois que este lambda
                // solta o lock, e quem pegar o lock nessa janela ainda veria previous no mapa.
                detachLocked(previous);
                // As amostras dela no spill ficam lá e são descartadas no reabastecimento (só decrementam o
                // spilledPending dela); a geração nova não fica pausada por elas.
                forgetSpillRedirect(previous);
                for (NodeBuffer buffer : buffers.values()) extractSeriesFrom(buffer, key);
                // Só as sequências sem desfecho: as já concluídas fora de ordem (perdas do spill) foram contadas
                // em lost() e não entram de novo em samplesFailed nem nas marcas.
                long remaining = previous.pendingWithoutOutcome();
                samplesFailedCount.add(remaining);
                previous.advanceInOrder(remaining, marksMode ? SeriesStatus.SERIES_DELETED : null, marksMode,
                        "generation replaced: " + key);
                previous.completed = previous.submitted;
                previous.doneAhead.clear();
                previous.firstFailedSequence = 0;
                previous.failureCode = ErrorCode.SERIES_DELETED;
                previous.failureMessage = "generation replaced: " + key;
                marksReady[0] = releaseWaiters(previous);
                previous.progress.signalAll();
                // MARKS: the retired route stays indexed until a mark collects its unreported failures.
                if (!marksMode || isIdle(previous)) {
                    synchronized (pendingLock) { pendingRoutes.remove(previous); }
                }
                if (holder == null) {
                    dropped[0] = true;
                    return null;
                }
                return new SeriesRoute(key, owner, generation, holder, writerEpoch);
            } finally { previous.lock.unlock(); }
        });
        if (dropped[0]) {
            // Fora do compute: a geração aposentada saiu do mapa sem rota nova (abertura somente leitura).
            routesRemovedCount.increment();
            lastRetryLogMs.remove(key);
        }
        if (marksReady[0]) scheduleMarkCompletion();
    }

    /**
     * {@code holder} deixou de usar a rota da geração {@code generation} de {@code key}. Sem holder, a rota fica
     * {@code retired}: novas admissões recebem {@link ErrorCode#CLOSED}, e as escritas já admitidas seguem até o
     * desfecho; ociosa, sai do mapa aqui, senão quando a última resposta chegar ({@link #retirable}). Um holder que
     * não está na rota (ou outra geração no mapa) é no-op. Nunca chamar sob {@code route.lock}.
     */
    @Override public void endGeneration(String key, String generation, Object holder) {
        if (holder == null) {
            return;
        }
        SeriesRoute route = routes.get(key);
        if (route == null) {
            return;
        }
        boolean candidate;
        route.lock.lock();
        try {
            if (!Objects.equals(route.generation, generation) || !route.holders.remove(holder)) {
                return;
            }
            if (route.holders.isEmpty()) {
                route.retired = true;
            }
            candidate = retirable(route);
        } finally {
            route.lock.unlock();
        }
        if (candidate) {
            tryRemove(route);
        }
    }

    /**
     * Fase 1 da remoção (marcar): a rota não tem holder, nenhuma escrita sem desfecho (inclusive em disco) e
     * nenhuma falha a reportar — ou a falha já foi entregue ao chamador ({@code failuresDelivered}) —, nem marca
     * esperando, redirecionamento ou consulta de dono pendentes. Só avalia, nunca remove. Chamado sob
     * {@code route.lock}; o chamador roda {@link #tryRemove} depois de soltá-lo.
     */
    private boolean retirable(SeriesRoute route) {
        return route.retired
                && route.holders.isEmpty()
                && (isIdle(route) || (route.failuresDelivered && route.submitted == route.completed))
                && route.waiters.isEmpty()
                && !route.redirectPending
                && !route.ownerLookupPending;
    }

    /**
     * Destaca a rota (ela saiu ou está saindo do mapa) e, se estava terminal pela cerca, tira-a de
     * {@link #fencedRoutes}: só rota viva conta. Sob {@code route.lock}.
     */
    private void detachLocked(SeriesRoute route) {
        route.detached = true;
        if (route.fenceCounted) {
            route.fenceCounted = false;
            fencedRoutes.decrementAndGet();
        }
    }

    /**
     * Fase 2 da remoção: tira {@code route} do mapa se ela ainda for a rota da chave e continuar
     * {@link #retirable}. Ordem de locks bin do mapa → {@code route.lock}, a mesma de {@link #beginGeneration};
     * por isso nunca roda sob um {@code route.lock} nem dentro de outro {@code compute} de {@link #routes}. Depois
     * da remoção, já sem lock de rota, limpa o índice de pendentes, o rate limit de log e as tentativas da série nos
     * buffers. Devolve {@code true} se removeu.
     */
    private boolean tryRemove(SeriesRoute route) {
        boolean[] removed = {false};
        routes.computeIfPresent(route.key, (key, current) -> {
            if (current != route) {
                return current;
            }
            current.lock.lock();
            try {
                if (!retirable(current)) {
                    return current;
                }
                // Mesma janela do beginGeneration: o mapa só remove depois que o lambda solta o lock.
                detachLocked(current);
                removed[0] = true;
                return null;
            } finally {
                current.lock.unlock();
            }
        });
        if (!removed[0]) {
            return false;
        }
        routesRemovedCount.increment();
        synchronized (pendingLock) {
            pendingRoutes.remove(route);
        }
        lastRetryLogMs.remove(route.key);
        for (NodeBuffer buf : buffers.values()) {
            buf.lock.lock();
            try {
                buf.queue.forgetSeries(route.key);
            } finally {
                buf.lock.unlock();
            }
        }
        return true;
    }

    /**
     * Confere a geração de um handle gravável antes da admissão. Sem rota, a geração do handle não tem mais onde
     * escrever (substituída e depois removida): lança {@link RouteClosedException}, em vez de seguir em silêncio.
     */
    @Override public void checkGeneration(String key, String generation) {
        SeriesRoute route = routes.get(key);
        if (route == null) throw closedRoute(key);
        route.lock.lock();
        try {
            if (!Objects.equals(route.generation, generation))
                throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key);
            if (route.failureCode == ErrorCode.SERIES_DELETED || route.failureCode == ErrorCode.QUARANTINED)
                throw new NgrrdClusterException(route.failureCode, route.failureMessage);
            if (route.fenceCode != null)
                throw fencedRoute(route);
        } finally { route.lock.unlock(); }
    }

    /** Barreira da geração de um handle gravável; sem rota, como {@link #checkGeneration}, lança {@link RouteClosedException}. */
    @Override public void flushGenerationSync(String key, String generation, String owner, Duration wait) {
        awaitGeneration(key, generation, budget(wait));
    }

    /**
     * Barreira da geração de um handle gravável dentro do prazo da operação ({@code flush}/{@code checkpoint}): a
     * cada volta da espera o prazo confere se o dono atual da rota está em manutenção e, se estiver, se estende (e
     * continua estendido). Só este caminho estende; o fechamento ({@link #flushSeriesSync}, {@link #flushAllSync})
     * continua limitado pelo próprio orçamento.
     */
    @Override public void flushGenerationSync(String key, String generation, String owner,
            BarrierDeadline deadline) {
        awaitGeneration(key, generation, deadline);
    }

    private void awaitGeneration(String key, String generation, BarrierDeadline deadline) {
        SeriesRoute route = routes.get(key);
        if (route == null) throw closedRoute(key);
        long boundary;
        route.lock.lock();
        try {
            if (!Objects.equals(route.generation, generation))
                throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key);
            boundary = route.submitted;
        } finally { route.lock.unlock(); }
        awaitBarriers(Map.of(route, boundary), true, deadline);
    }

    /**
     * {@code true} a partir do descarte final do {@code close()}: uma consulta ao líder que termine depois
     * disso não move mais nada entre buffers (criaria um buffer fora da contabilidade de
     * {@code samplesFailed}).
     */
    private volatile boolean drained;

    private final LongAdder samplesEnqueuedCount = new LongAdder();
    private final LongAdder samplesSentCount = new LongAdder();
    private final LongAdder samplesFailedCount = new LongAdder();
    private final LongAdder batchesSentCount = new LongAdder();
    private final ConcurrentMap<SeriesStatus, LongAdder> retryCounts = new ConcurrentHashMap<>();
    private final LongAdder ownerLookupsCount = new LongAdder();
    private final LongAdder redirectCyclesCount = new LongAdder();
    private final LongAdder routesRemovedCount = new LongAdder();
    /** Marca de tempo do último log de retry por série, para o rate limit de {@link #logRetryRateLimited}. */
    private final ConcurrentMap<String, Long> lastRetryLogMs = new ConcurrentHashMap<>();
    private static final long RETRY_LOG_INTERVAL_MS = 10_000L;
    /** Intervalo mínimo entre recálculos da taxa ofertada e da capacidade por tempo de um nó. */
    private static final long RATE_REFRESH_INTERVAL_MS = 1_000L;
    /** Constante de tempo da média móvel exponencial da taxa ofertada. */
    private static final double OFFERED_RATE_TIME_CONSTANT_MS = 10_000.0;

    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, Clock clock) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, maxBufferedSamplesPerNode,
                bufferFullPolicy, closeTimeout, reopener, NO_OP_OWNER_CHANGED, clock, null, null);
    }

    /**
     * Variante completa, com integração de métricas: {@code metricsListener}/{@code metricsSupplier}
     * ou ambos {@code null} (nenhuma integração) — nunca só um dos dois.
     * {@link NgrrdClusterMetricsListener#onClientMetrics} é chamado a cada
     * {@value #METRICS_TICK_INTERVAL} execuções do {@code tickLoop} (a mesma thread
     * {@code ngrrd-write-dispatcher} do flush por tempo), ≈ {@code batchMaxDelay × 50} de distância.
     */
    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, Clock clock, NgrrdClusterMetricsListener metricsListener,
            Supplier<ClientMetricsSnapshot> metricsSupplier) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, maxBufferedSamplesPerNode,
                bufferFullPolicy, closeTimeout, reopener, NO_OP_OWNER_CHANGED, clock, metricsListener,
                metricsSupplier);
    }

    /**
     * Variante completa (M3), com o callback {@link #ownerChanged} de reroteamento — usada por
     * {@code DefaultNgrrdClusterClient} para manter {@code RemoteSeriesHandle.owner} em dia após um
     * {@code WRONG_OWNER}. {@code metricsListener}/{@code metricsSupplier} seguem a mesma regra: ambos
     * {@code null}, ou nenhum dos dois.
     */
    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, BiConsumer<String, String> ownerChanged, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, maxBufferedSamplesPerNode,
                bufferFullPolicy, closeTimeout, reopener, ownerChanged, clock, metricsListener, metricsSupplier,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);
    }

    /**
     * Variante completa com o modo de reporte de falhas de escrita ({@code failureReporting}) — usada por
     * {@code DefaultNgrrdClusterClient} a partir de {@link NgrrdClusterConfig#writeFailureReporting()}.
     */
    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, BiConsumer<String, String> ownerChanged, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier,
            NgrrdClusterConfig.WriteFailureReporting failureReporting) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay,
                legacySamples(maxBufferedSamplesPerNode), bufferFullPolicy, closeTimeout, reopener, ownerChanged,
                clock, metricsListener, metricsSupplier, failureReporting,
                NgrrdClusterConfig.DEFAULT_REOPEN_PARALLELISM);
    }

    private static BufferLimit legacySamples(long maxBufferedSamplesPerNode) {
        if (maxBufferedSamplesPerNode <= 0) {
            throw new IllegalArgumentException("maxBufferedSamplesPerNode deve ser > 0: " + maxBufferedSamplesPerNode);
        }
        return new BufferLimit.Samples(maxBufferedSamplesPerNode);
    }

    /**
     * Variante completa da 8.16.0: o limite do buffer por nó é um {@link BufferLimit} (amostras, bytes estimados
     * ou tempo) e o pool de reabertura tem {@code reopenParallelism} threads — usada por
     * {@code DefaultNgrrdClusterClient} a partir de {@link NgrrdClusterConfig}.
     */
    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, BufferLimit bufferLimit,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, BiConsumer<String, String> ownerChanged, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier,
            NgrrdClusterConfig.WriteFailureReporting failureReporting, int reopenParallelism) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, bufferLimit, bufferFullPolicy,
                closeTimeout, reopener, ownerChanged, clock, metricsListener, metricsSupplier, failureReporting,
                reopenParallelism, null);
    }

    /**
     * Variante completa com a configuração do spill ({@code spill}), obrigatória com
     * {@link NgrrdClusterConfig.BufferFullPolicy#SPILL} e ignorada nas outras políticas. Apaga a raiz do spill antes
     * de qualquer admissão (spill efêmero, D13).
     */
    WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, BufferLimit bufferLimit,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout,
            Function<String, Boolean> reopener, BiConsumer<String, String> ownerChanged, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier,
            NgrrdClusterConfig.WriteFailureReporting failureReporting, int reopenParallelism,
            SpillSettings spill) {
        this.marksMode = Objects.requireNonNull(failureReporting, "failureReporting")
                == NgrrdClusterConfig.WriteFailureReporting.MARKS;
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.placementLookup = Objects.requireNonNull(placementLookup, "placementLookup");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
        if (batchMaxSamples <= 0) {
            throw new IllegalArgumentException("batchMaxSamples deve ser > 0: " + batchMaxSamples);
        }
        this.batchMaxSamples = batchMaxSamples;
        Objects.requireNonNull(batchMaxDelay, "batchMaxDelay");
        if (batchMaxDelay.isNegative() || batchMaxDelay.isZero()) {
            throw new IllegalArgumentException("batchMaxDelay deve ser > 0");
        }
        this.batchMaxDelayMillis = batchMaxDelay.toMillis();
        Objects.requireNonNull(bufferLimit, "bufferLimit");
        switch (bufferLimit) {
            case BufferLimit.Samples samples -> {
                this.fixedCapacity = samples.max();
                this.timeWindowSeconds = 0.0;
            }
            case BufferLimit.Bytes bytes -> {
                this.fixedCapacity = Math.max(1L, bytes.max() / BufferLimit.ESTIMATED_BYTES_PER_SAMPLE);
                this.timeWindowSeconds = 0.0;
            }
            case BufferLimit.Duration duration -> {
                this.fixedCapacity = 0L;
                this.timeWindowSeconds = duration.window().toMillis() / 1000.0;
            }
        }
        if (reopenParallelism < 1) {
            throw new IllegalArgumentException("reopenParallelism deve ser >= 1: " + reopenParallelism);
        }
        this.recoveryPool = Executors.newFixedThreadPool(reopenParallelism,
                Thread.ofPlatform().daemon(true).name("ngrrd-write-reopen-", 0).factory());
        this.bufferFullPolicy = Objects.requireNonNull(bufferFullPolicy, "bufferFullPolicy");
        Objects.requireNonNull(closeTimeout, "closeTimeout");
        if (closeTimeout.isNegative() || closeTimeout.isZero()) {
            throw new IllegalArgumentException("closeTimeout deve ser > 0");
        }
        this.closeTimeoutMillis = closeTimeout.toMillis();
        this.reopener = Objects.requireNonNull(reopener, "reopener");
        this.ownerChanged = Objects.requireNonNull(ownerChanged, "ownerChanged");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.metricsListener = metricsListener;
        this.metricsSupplier = metricsSupplier;
        if (bufferFullPolicy == NgrrdClusterConfig.BufferFullPolicy.SPILL) {
            this.spillSettings = Objects.requireNonNull(spill, "bufferFullPolicy=SPILL exige a configuração do spill");
            try {
                NodeSpill.deleteRecursively(spill.root());
            } catch (IOException e) {
                throw new UncheckedIOException("falha ao apagar o spill residual em " + spill.root(), e);
            }
            long diskBytes = usableSpillDisk();
            this.spillTotalMax = SpillSizing.totalCeiling(spill.maxBytesTotal(), diskBytes);
            this.initialNodeSpillMax = SpillSizing.nodeCeiling(spill.maxBytesPerNode(), 0.0, spill.coverageTarget(),
                    SpillSizing.DEFAULT_BYTES_PER_SAMPLE, SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE,
                    diskBytes).bytes();
        } else {
            this.spillSettings = null;
            this.initialNodeSpillMax = 0L;
        }

        this.flushPool = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("ngrrd-write-flush-", 0).factory());
        this.tickThread = new Thread(this::tickLoop, "ngrrd-write-dispatcher");
        this.tickThread.setDaemon(true);
        this.tickThread.start();
    }

    @Override
    public void enqueue(String ownerNodeId, SeriesWrite write) {
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        Objects.requireNonNull(write, "write");
        // Só beginGeneration cria rota: uma escrita que passou do ensureWritable antes de um close/release não
        // recria a rota depois da remoção (seria admitida sem dreno).
        SeriesRoute route = routes.get(write.seriesKey());
        if (route == null) {
            if (closed) {
                throw new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");
            }
            throw closedRoute(write.seriesKey());
        }
        boolean offeredCounted = false;
        // Recusada por falta de espaço, a escrita conta em route.waitingWriters até sair daqui: um escritor bloqueado
        // num nó inalcançável também faz a série entrar na consulta ao líder, mesmo sem amostra dela no buffer.
        boolean waiting = false;
        try {
        for (;;) {
            NodeBuffer buf;
            String owner;
            boolean accepted = false;
            boolean triggerFlush = false;
            boolean spillWait = false;
            route.lock.lock();
            try {
                while (route.redirectPending) {
                    try { route.progress.await(); }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new NgrrdClusterException(ErrorCode.CLOSED, "admission interrupted", e);
                    }
                }
                if (closed) {
                    throw new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");
                }
                // Fora do mapa (ou destacada, ainda a caminho de sair) ou aposentada: por fechamento/release
                // (CLOSED) ou por geração nova (SERIES_DELETED).
                if (route.detached || routes.get(write.seriesKey()) != route || route.retired) {
                    throw route.retired ? closedRoute(write.seriesKey())
                            : new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + write.seriesKey());
                }
                if (!Objects.equals(route.generation, write.generationId()))
                    throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + write.seriesKey());
                if (route.failureCode == ErrorCode.SERIES_DELETED || route.failureCode == ErrorCode.QUARANTINED)
                    throw new NgrrdClusterException(route.failureCode, route.failureMessage);
                if (route.fenceCode != null)
                    throw fencedRoute(route);
                // D31: o epoch vigente na admissão fica com a amostra (memória ou spill) até o desfecho dela.
                long epoch = route.writerEpoch;
                // The caller may have read RemoteSeriesHandle.owner before a concurrent redirect.
                // Every admission uses the same route as the backlog, under the series lock.
                owner = route.owner;
                NodeBuffer ownerBuf = buffers.computeIfAbsent(owner, NodeBuffer::new);
                if (!offeredCounted) {
                    // Tentativa de admissão: conta uma vez por amostra, entre ou não no buffer, para a taxa
                    // ofertada não cair só porque o buffer encheu.
                    offeredCounted = true;
                    ownerBuf.offered.increment();
                }
                // D20: com amostras da série no spill, as admissões novas vão para o mesmo spill, atrás delas,
                // e não para a memória do dono novo.
                boolean toSpill = spillSettings != null && route.spilledPending > 0;
                buf = toSpill ? buffers.computeIfAbsent(route.spillNode, NodeBuffer::new) : ownerBuf;
                buf.lock.lock();
                try {
                    if (!toSpill) {
                        if (spillSettings != null && buf.spilling) {
                            // SPILLING: a ordem FIFO do nó manda tudo para o fim do spill.
                            toSpill = true;
                        } else if (buf.queue.size() < capacityOf(buf)) {
                            buf.queue.addLast(write, epoch);
                            if (isIdle(route)) {
                                synchronized (pendingLock) {
                                    pendingRoutes.add(route);
                                }
                            }
                            route.submitted++;
                            enteredMemoryLocked(route, route.submitted, true);
                            samplesEnqueuedCount.increment();
                            accepted = true;
                            triggerFlush = buf.queue.size() >= batchMaxSamples;
                        } else if (bufferFullPolicy == NgrrdClusterConfig.BufferFullPolicy.FAIL) {
                            throw new NgrrdClusterException(ErrorCode.BUFFER_FULL,
                                    "buffer de escrita cheio para o nó " + owner);
                        } else if (spillSettings != null && (buf.spill == null || !buf.spill.isFailed())) {
                            buf.spilling = true;
                            toSpill = true;
                        }
                        // Spill com falha (pegajosa): a memória cheia bloqueia como BLOCK, sem spill.
                    }
                    if (toSpill) {
                        NodeSpill spill = spillFor(buf);
                        if (spill != null && spill.acceptsLocked()) {
                            boolean wasIdle = isIdle(route);
                            spill.addLocked(new Sample(write, epoch, route.id, route.submitted + 1));
                            if (route.spilledPending++ == 0) {
                                route.spillNode = buf.nodeId;
                                buf.spilledRoutes.put(route.id, route);
                            }
                            if (wasIdle) {
                                synchronized (pendingLock) {
                                    pendingRoutes.add(route);
                                }
                            }
                            route.submitted++;
                            samplesEnqueuedCount.increment();
                            accepted = true;
                        } else {
                            // Spill cheio, com falha ou com os blocos em memória lotados: comporta-se como BLOCK.
                            spillWait = true;
                        }
                    }
                } finally {
                    buf.lock.unlock();
                }
                if (!accepted && !waiting) {
                    waiting = true;
                    route.waitingWriters++;
                }
            } finally {
                route.lock.unlock();
            }
            if (accepted) {
                if (triggerFlush) {
                    scheduleFlush(owner, buf);
                }
                return;
            }
            // Backpressure never holds the series lock: the flush may need it to redirect
            // this very series and free capacity. Re-read the route after every wake-up.
            buf.lock.lock();
            try {
                if (!closed && mustWaitLocked(buf, spillWait)) {
                    long waitStartNanos = System.nanoTime();
                    try {
                        buf.notFull.await(ENQUEUE_WAIT_POLL_MS, TimeUnit.MILLISECONDS);
                    } finally {
                        buf.blockedNanos.add(System.nanoTime() - waitStartNanos);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando espaço no buffer", e);
            } finally {
                buf.lock.unlock();
            }
        }
        } finally {
            if (waiting) {
                route.lock.lock();
                try {
                    route.waitingWriters--;
                } finally {
                    route.lock.unlock();
                }
            }
        }
    }

    /** A admissão recusada ainda não cabe: memória cheia ou, no spill, sem espaço. Sob {@code buf.lock}. */
    private boolean mustWaitLocked(NodeBuffer buf, boolean spillWait) {
        if (spillWait) {
            return buf.spilling && (buf.spill == null || !buf.spill.acceptsLocked()) && !spillsStopped;
        }
        return buf.queue.size() >= capacityOf(buf);
    }

    /**
     * Invariante de ordem do spill (D20, K3): com amostras da série no spill ({@code spilledPending > 0}), nenhuma
     * admissão vai para a memória, e cada amostra que entra na memória de um nó (por admissão ou reabastecimento) é
     * mais nova que todas as que já entraram; assim a memória de qualquer nó guarda só o prefixo mais antigo das
     * pendentes da série, e liberar esse prefixo nunca inverte a ordem. Uma violação é um defeito: conta em
     * {@link #spillOrderViolations()}, que os testes conferem, e sai em {@code SEVERE}. Sob {@code route.lock}.
     */
    private void enteredMemoryLocked(SeriesRoute route, long sequence, boolean admission) {
        if (spillSettings == null) {
            return;
        }
        if (sequence <= route.lastMemorySeq || (admission && route.spilledPending > 0)) {
            spillOrderViolations.increment();
            LOGGER.severe("NGRRD_CLIENT_SPILL_ORDER_VIOLATION série=" + route.key + " sequência=" + sequence
                    + " últimaEmMemória=" + route.lastMemorySeq + " noSpill=" + route.spilledPending);
        }
        route.lastMemorySeq = Math.max(route.lastMemorySeq, sequence);
    }

    /** Violações do invariante de ordem do spill desde a criação (sempre 0) — visível para testes. */
    long spillOrderViolations() {
        return spillOrderViolations.sum();
    }

    /** O spill do nó, criado (e com a thread iniciada) na primeira vez; {@code null} depois do fechamento. Sob {@code buf.lock}. */
    private NodeSpill spillFor(NodeBuffer buf) {
        if (buf.spill == null && !spillsStopped) {
            Path dir = spillSettings.root().resolve(spillDirName(buf.nodeId));
            NodeSpill spill = new NodeSpill(buf.nodeId, dir, buf.lock, buf.notFull, batchMaxSamples,
                    batchMaxDelayMillis, clock, spillSettings.disk(), new SpillSink(buf));
            buf.spill = spill;
            spill.start();
        }
        return buf.spill;
    }

    /** Nome de diretório seguro para o id do nó, sem colisão entre ids que só diferem em caracteres trocados. */
    static String spillDirName(String nodeId) {
        return nodeId.replaceAll("[^A-Za-z0-9._-]", "_") + "-" + Integer.toHexString(nodeId.hashCode());
    }

    @Override
    public void flushNodeSync(String ownerNodeId) {
        flushNodeSync(ownerNodeId, Duration.ofMillis(closeTimeoutMillis));
    }

    @Override
    public void flushNodeSync(String ownerNodeId, Duration maxWait) {
        awaitBarriers(snapshotBarriers(ownerNodeId), maxWait, false);
    }

    @Override
    public void flushSeriesSync(String seriesKey, String ownerNodeId) {
        flushSeriesSync(seriesKey, ownerNodeId, Duration.ofMillis(closeTimeoutMillis));
    }

    @Override
    public void flushSeriesSync(String seriesKey, String ownerNodeId, Duration maxWait) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return;
        }
        long boundary;
        route.lock.lock();
        try {
            boundary = route.submitted;
        } finally {
            route.lock.unlock();
        }
        awaitBarriers(Map.of(route, boundary), maxWait, true);
    }

    /** Waits for all writes admitted before this call, even if they change destination. */
    public void flushAllSync() {
        awaitBarriers(snapshotBarriers(null), Duration.ofMillis(closeTimeoutMillis), false);
    }

    /**
     * Captura a fronteira de tudo o que foi admitido até agora, sem esperar ACK (ver {@link WriteMark}).
     * Custo O(rotas pendentes); serializado com outras chamadas de {@code mark()}.
     *
     * @throws IllegalStateException  fora de {@link NgrrdClusterConfig.WriteFailureReporting#MARKS}
     * @throws NgrrdClusterException {@link ErrorCode#CLOSED} se o dispatcher já foi fechado
     */
    public WriteMark mark() {
        if (!marksMode) {
            throw new IllegalStateException("mark() exige writeFailureReporting=MARKS na configuração do cliente");
        }
        // Rotas sem holder que ficaram ociosas ao colher as falhas: removidas depois de soltar o markLock.
        List<SeriesRoute> retirable = new ArrayList<>();
        Mark mark;
        markLock.lock();
        try {
            if (closed) {
                throw new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");
            }
            long admitted = samplesEnqueuedCount.sum();
            mark = new Mark(nextMarkId++, Math.max(0L, admitted - lastMarkAdmitted));
            lastMarkAdmitted = admitted;
            openMarks.addLast(mark);
            for (SeriesRoute route : snapshotPendingRoutes()) {
                route.lock.lock();
                try {
                    if (route.completed >= route.submitted) {
                        // Nothing in flight: collect what is still unreported right away.
                        route.collectFailures(mark, route.submitted);
                        if (isIdle(route)) {
                            synchronized (pendingLock) {
                                pendingRoutes.remove(route);
                            }
                        }
                        if (retirable(route)) {
                            retirable.add(route);
                        }
                    } else if (route.waiters.isEmpty() || route.waiters.peekLast().boundary() < route.submitted) {
                        mark.acquire();
                        route.waiters.addLast(new MarkWaiter(mark, route.submitted));
                    }
                    // Same boundary as the previous mark's waiter: that mark collects every failure up to
                    // it and completes first (in-order completion), so this one needs no waiter here. A
                    // stuck owner (node down, no write deadline) keeps one waiter per route, not one per mark.
                } finally {
                    route.lock.unlock();
                }
            }
            // Guard released under markLock: mark N is released before mark N+1 exists, so
            // releases (and completions) are monotonic in mark order.
            mark.release();
            scheduleMarkCompletion();
        } finally {
            markLock.unlock();
        }
        for (SeriesRoute route : retirable) {
            tryRemove(route);
        }
        return mark;
    }

    /**
     * Etapa 1 do release de {@code key} (admissão encerrada): sob {@code route.lock}, aposenta a rota ({@code retired})
     * e fotografa a fronteira ({@code submitted}). Daí em diante, uma admissão na rota recebe {@link ErrorCode#CLOSED};
     * um {@link #beginGeneration} posterior com a mesma geração religa a rota (zera {@code retired}), e o dreno continua
     * esperando só a fronteira fotografada.
     *
     * <p>A rota só é aposentada se {@code holder} for o ÚNICO holder dela na geração {@code generation}, ou se ela já
     * não tiver holder; com outro holder (um handle aberto por fora do release), a rota segue viva e é só drenada. O
     * holder continua na rota até {@link #finishRelease}. O chamador segura o lock de abertura da chave no cache de
     * handles, de modo que um {@code open()} concorrente da mesma chave só religa a rota depois desta fotografia.
     * Devolve {@code null} se não houver rota para a chave.</p>
     *
     * <p>Em {@code MARKS}, a fronteira também fica guardada na rota, junto com o id da primeira marca criada depois
     * daqui (sob {@code markLock}, então nenhuma marca fica pela metade): marcas criadas durante o release não colhem as
     * falhas até a fronteira, que são do release. Uma marca aberta antes continua colhendo-as (spec 8.15.0, 3.7). Com
     * releases sobrepostos da mesma rota, vale a união: o menor id de marca (o do primeiro release ativo) e a maior
     * fronteira; a proteção só sai quando o último release ativo termina ({@link #endReleaseProtection}).</p>
     */
    ReleaseTicket beginRelease(String key, String generation, Object holder) {
        SeriesRoute route = routes.get(key);
        if (route == null) {
            return null;
        }
        // Ordem de locks markLock → route.lock, a mesma de mark().
        if (marksMode) {
            markLock.lock();
        }
        try {
            route.lock.lock();
            try {
                boolean owned = holder != null && Objects.equals(route.generation, generation)
                        && route.holders.contains(holder);
                if ((owned && route.holders.size() == 1) || route.holders.isEmpty()) {
                    route.retired = true;
                }
                if (marksMode) {
                    if (route.activeReleases == 0) {
                        route.releaseFirstMarkId = nextMarkId;
                        route.releaseBoundary = route.submitted;
                    } else {
                        route.releaseBoundary = Math.max(route.releaseBoundary, route.submitted);
                    }
                    route.activeReleases++;
                }
                return new ReleaseTicket(key, route, route.submitted, owned ? holder : null, marksMode);
            } finally {
                route.lock.unlock();
            }
        } finally {
            if (marksMode) {
                markLock.unlock();
            }
        }
    }

    /**
     * Etapa 2 do release: espera cada rota alcançar a fronteira de {@link #beginRelease}, com {@code budget} como prazo
     * TOTAL, como {@link #awaitBarriers}, mas sem lançar por falha de escrita: devolve um desfecho por chave, na ordem
     * dos tickets.
     *
     * <p>Ao alcançar a fronteira, sob {@code route.lock}, conclui os waiters de marca já cobertos e colhe as falhas:
     * em {@code MARKS}, as faixas ainda não reportadas até a fronteira, contadas por status — elas deixam de ir para
     * uma marca, então uma marca nunca as vê; com releases sobrepostos da mesma
     * rota, cada um deles reporta as falhas que a sua fronteira cobre, inclusive as que outro já colheu; em
     * {@code BARRIER}, a primeira
     * falha da rota, se estiver até a fronteira. Série removida ou em quarentena ({@code failureCode}) vira
     * {@link ReleaseDrain.Outcome#SERIES_DELETED}. Uma rota que não alcança a fronteira no prazo vira
     * {@link ReleaseDrain.Outcome#TIMED_OUT}, sem colheita: as escritas seguem em segundo plano e as falhas que
     * surgirem vão para a próxima marca ({@code MARKS}) ou ficam na rota ({@code BARRIER}).</p>
     *
     * @throws NgrrdClusterException {@link ErrorCode#CLOSED} se o dispatcher fechar ou a thread for interrompida
     */
    Map<String, ReleaseDrain> drainForRelease(Collection<ReleaseTicket> tickets, Duration budget) {
        long startedAt = System.nanoTime();
        long budgetNanos = Math.max(0L, budget.toNanos());
        Map<String, ReleaseDrain> outcomes = new LinkedHashMap<>();
        boolean marksReady = false;
        try {
            for (ReleaseTicket ticket : tickets) {
                SeriesRoute route = ticket.route;
                for (;;) {
                    route.lock.lock();
                    try {
                        if (closed) {
                            throw new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");
                        }
                        if (route.completed >= ticket.boundary) {
                            marksReady |= releaseWaiters(route);
                            outcomes.put(ticket.key, harvestForRelease(route, ticket));
                            break;
                        }
                        long remaining = budgetNanos - (System.nanoTime() - startedAt);
                        if (remaining <= 0) {
                            outcomes.put(ticket.key, ReleaseDrain.timedOut(budget));
                            break;
                        }
                        scheduleFlush(route.owner, buffers.get(route.owner));
                        // Mesmo esquema do awaitBarriers: o ACK acorda na hora; o poll cobre backoff e reroteamento.
                        route.progress.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(DRAIN_POLL_MS)));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new NgrrdClusterException(ErrorCode.CLOSED, "release interrompido", e);
                    } finally {
                        route.lock.unlock();
                    }
                }
            }
        } finally {
            if (marksReady) {
                scheduleMarkCompletion();
            }
        }
        return outcomes;
    }

    /** Colhe o desfecho de uma rota que alcançou {@code boundary} (ver {@link #drainForRelease}). Chamado sob {@code route.lock}. */
    private ReleaseDrain harvestForRelease(SeriesRoute route, ReleaseTicket ticket) {
        long boundary = ticket.boundary;
        Map<SeriesStatus, Long> failed = new EnumMap<>(SeriesStatus.class);
        boolean writeFailures;
        String message;
        if (marksMode) {
            List<FailedRange> taken = new ArrayList<>();
            route.takeFailures(boundary, taken);
            for (FailedRange range : taken) {
                failed.merge(range.status(), range.to() - range.from() + 1, Long::sum);
            }
            // Falhas que outro release sobreposto da mesma rota já colheu continuam valendo para este, até a fronteira
            // dele: a marca nunca as vê, mas cada release ativo que as cobre as reporta.
            if (route.releaseHarvested != null) {
                for (FailedRange range : route.releaseHarvested) {
                    if (range.from() <= boundary) {
                        failed.merge(range.status(), Math.min(range.to(), boundary) - range.from() + 1, Long::sum);
                    }
                }
            }
            endReleaseProtection(route, ticket);
            if (route.activeReleases > 0 && !taken.isEmpty()) {
                if (route.releaseHarvested == null) {
                    route.releaseHarvested = new ArrayList<>();
                }
                route.releaseHarvested.addAll(taken);
            }
            if (isIdle(route)) {
                synchronized (pendingLock) {
                    pendingRoutes.remove(route);
                }
            }
            writeFailures = !failed.isEmpty();
            message = writeFailures ? "escritas com falha final antes do release de " + route.key + ": " + failed : null;
        } else {
            writeFailures = route.firstFailedSequence <= boundary;
            message = writeFailures ? route.failureMessage : null;
        }
        if (isLifecycleTerminal(route.failureCode)) {
            return new ReleaseDrain(ReleaseDrain.Outcome.SERIES_DELETED, failed, route.failureCode, route.failureMessage);
        }
        if (writeFailures) {
            return new ReleaseDrain(ReleaseDrain.Outcome.WRITE_FAILURES, failed, route.failureCode, message);
        }
        return ReleaseDrain.DRAINED;
    }

    /**
     * Etapa 5 do release (limpeza local): o holder do ticket deixa a rota, como em {@link #endGeneration}; sem holder,
     * a rota fica aposentada. Com {@code delivered} (o desfecho do dreno foi entregue ao chamador) e a rota sem holder,
     * liga {@code failuresDelivered}, que dispensa {@code isIdle} na remoção — exceto se houver, em {@code MARKS}, falha
     * depois da fronteira ainda não reportada (escrita de um {@code open()} que religou a rota e já a soltou). A remoção
     * segue a regra de duas fases: sem escrita em voo, sem waiter, sem redirecionamento nem consulta de dono pendentes.
     * Em {@code BARRIER}, só a falha até a fronteira foi entregue: uma primeira falha depois dela mantém a rota. Uma
     * rota religada por outro holder não é tocada além disso. Desfaz a proteção das falhas até a fronteira contra marcas
     * novas (a partir daqui, elas vão para a próxima marca, como depois de um {@code TIMED_OUT}). Nunca chamar sob
     * {@code route.lock}.
     */
    void finishRelease(ReleaseTicket ticket, boolean delivered) {
        SeriesRoute route = ticket.route;
        boolean candidate;
        route.lock.lock();
        try {
            if (ticket.holder != null && route.holders.remove(ticket.holder) && route.holders.isEmpty()) {
                route.retired = true;
            }
            boolean onlyDeliveredFailures = marksMode ? route.unreportedFailures.isEmpty()
                    : route.firstFailedSequence <= ticket.boundary || route.firstFailedSequence == Long.MAX_VALUE;
            if (delivered && route.holders.isEmpty() && onlyDeliveredFailures) {
                route.failuresDelivered = true;
            }
            endReleaseProtection(route, ticket);
            candidate = retirable(route);
        } finally {
            route.lock.unlock();
        }
        if (candidate) {
            tryRemove(route);
        }
    }

    /**
     * O release do ticket deixa de proteger as falhas da rota contra marcas novas, uma única vez por ticket (na
     * colheita ou no {@link #finishRelease}). A proteção da rota — e a lista das falhas já colhidas por releases
     * sobrepostos — só sai quando o último release ativo termina. Chamado sob {@code route.lock}.
     */
    private static void endReleaseProtection(SeriesRoute route, ReleaseTicket ticket) {
        if (!ticket.protecting) {
            return;
        }
        ticket.protecting = false;
        if (--route.activeReleases == 0) {
            route.releaseBoundary = NO_RELEASE;
            route.releaseHarvested = null;
        }
    }

    private Map<SeriesRoute, Long> snapshotBarriers(String owner) {
        Map<SeriesRoute, Long> barriers = new LinkedHashMap<>();
        for (SeriesRoute route : snapshotPendingRoutes()) {
            route.lock.lock();
            try {
                if (owner == null || route.destinations.contains(owner)) {
                    barriers.put(route, route.submitted);
                }
            } finally {
                route.lock.unlock();
            }
        }
        return barriers;
    }

    private List<SeriesRoute> snapshotPendingRoutes() {
        synchronized (pendingLock) {
            return List.copyOf(pendingRoutes);
        }
    }

    /**
     * Espera cada rota alcançar a fronteira. {@code BARRIER}: lança na primeira falha de escrita coberta.
     * {@code MARKS}: falha de escrita não lança (vai para as marcas); só uma barreira por série
     * ({@code perSeries}) lança se a série estiver terminal ({@code SERIES_DELETED}/{@code QUARANTINED}).
     */
    private void awaitBarriers(Map<SeriesRoute, Long> barriers, Duration maxWait, boolean perSeries) {
        awaitBarriers(barriers, perSeries, budget(maxWait));
    }

    /** {@code timeout} com a causa da última recusa retentável da série na mensagem, se o storage mandou uma. */
    private static NgrrdClusterException withRetryCause(SeriesRoute route, NgrrdClusterException timeout) {
        String cause;
        route.lock.lock();
        try {
            cause = route.retryCause;
        } finally {
            route.lock.unlock();
        }
        if (cause == null) {
            return timeout;
        }
        return new NgrrdClusterException(timeout.code(), timeout.getMessage() + " (última recusa de " + route.key + ": "
                + cause + ")", timeout.getCause());
    }

    /** Orçamento fixo {@code maxWait} contado a partir de agora, no relógio monotônico. */
    private static BarrierDeadline budget(Duration maxWait) {
        long startedAt = System.nanoTime();
        long budgetNanos = Math.max(0L, maxWait.toNanos());
        return new BarrierDeadline() {
            @Override
            public long remainingNanos(String routeOwner) {
                return budgetNanos - (System.nanoTime() - startedAt);
            }

            @Override
            public NgrrdClusterException expired() {
                return new NgrrdClusterException(ErrorCode.TIMEOUT,
                        "escritas anteriores ao flush não confirmadas dentro de " + maxWait);
            }
        };
    }

    /**
     * Espera cada rota alcançar a fronteira dentro de {@code deadline}. O prazo é consultado fora do
     * {@code route.lock} (pode ler a manutenção do dono na réplica do catálogo), e a espera pelo ACK volta a conferir
     * a fronteira sob o lock antes de dormir, para não perder um sinal.
     */
    private void awaitBarriers(Map<SeriesRoute, Long> barriers, boolean perSeries, BarrierDeadline deadline) {
        for (Map.Entry<SeriesRoute, Long> entry : barriers.entrySet()) {
            SeriesRoute route = entry.getKey();
            long boundary = entry.getValue();
            for (;;) {
                String owner;
                route.lock.lock();
                try {
                    if (barrierReached(route, boundary, perSeries)) {
                        break;
                    }
                    if (Thread.currentThread().isInterrupted()) {
                        throw new NgrrdClusterException(ErrorCode.CLOSED, "flush interrompido");
                    }
                    owner = route.owner;
                } finally {
                    route.lock.unlock();
                }
                long remaining = deadline.remainingNanos(owner);
                if (remaining <= 0) {
                    throw withRetryCause(route, deadline.expired());
                }
                scheduleFlush(owner, buffers.get(owner));
                route.lock.lock();
                try {
                    if (!barrierReached(route, boundary, perSeries)) {
                        // ACK/error signals wake waiters immediately. Keep a bounded retry
                        // fallback for transport backoff/rerouting when no final ACK exists yet.
                        // await releases route.lock atomically, so an ACK cannot be missed.
                        route.progress.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(DRAIN_POLL_MS)));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new NgrrdClusterException(ErrorCode.CLOSED, "flush interrompido", e);
                } finally {
                    route.lock.unlock();
                }
            }
        }
    }

    /**
     * A rota alcançou {@code boundary}; lança a falha de escrita coberta ({@code BARRIER}) ou a série terminal
     * ({@code MARKS} com {@code perSeries}). Chamado sob {@code route.lock}.
     */
    private boolean barrierReached(SeriesRoute route, long boundary, boolean perSeries) {
        if (marksMode) {
            if (perSeries && isLifecycleTerminal(route.failureCode)) {
                throw new NgrrdClusterException(route.failureCode, route.failureMessage);
            }
            if (perSeries && route.fenceCode != null) {
                throw fencedRoute(route);
            }
        } else if (route.firstFailedSequence <= boundary) {
            if (route.failureCode == ErrorCode.FENCED || route.failureCode == ErrorCode.UNSUPPORTED_BY_NODE) {
                // Só a cerca grava esses códigos na rota: o epoch dela vai com a falha.
                throw new RouteFencedException(route.failureCode, route.failureMessage, route.fenceEpoch);
            }
            throw new NgrrdClusterException(route.failureCode, route.failureMessage);
        }
        return route.completed >= boundary;
    }

    /**
     * Falha da rota terminal pela cerca, com o epoch em que ela foi cercada: o handle que já subiu o epoch (com a rota
     * ainda não limpa) recebe a falha mas não fecha. Sob {@code route.lock}.
     */
    private static RouteFencedException fencedRoute(SeriesRoute route) {
        return new RouteFencedException(route.fenceCode, route.fenceMessage, route.fenceEpoch);
    }

    @Override
    public void close() {
        close(Duration.ofMillis(closeTimeoutMillis));
    }

    /**
     * Como {@link #close()}, mas com um orçamento TOTAL explícito em vez do {@code closeTimeout} do
     * próprio dispatcher — usado por {@code DefaultNgrrdClusterClient.close()} para que handles e
     * dispatcher compartilhem um único deadline (B1, achado do Refuter), em vez de cada fase do
     * fechamento renovar o {@code closeTimeout} inteiro por conta própria.
     */
    public void close(Duration budget) {
        if (closed) {
            return;
        }
        beginClosing(budget);
        closed = true;
        tickThread.interrupt();
        for (NodeBuffer buf : buffers.values()) {
            buf.lock.lock();
            try {
                buf.notFull.signalAll();
            } finally {
                buf.lock.unlock();
            }
        }

        long budgetMillis = Math.max(0L, budget.toMillis());
        long deadline = clock.millis() + budgetMillis;
        while (clock.millis() < deadline && hasOutstandingWrites()) {
            // O tick já parou: a liberação K1 periódica segue aqui, senão um destino cheio só de prefixos pausados
            // não drena durante o close() (R2). As rodadas de nó inalcançável também: sem elas, o fechamento esperaria
            // até o fim do orçamento por um nó desligado cujas séries já têm outro dono.
            refreshStalledNodes();
            releaseStuckSpillPauses();
            startOwnerRounds();
            for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
                scheduleFlush(entry.getKey(), entry.getValue());
            }
            sleepQuietly(DRAIN_POLL_MS);
        }

        settleMarksOnClose();
        recoveryPool.shutdownNow();
        ownerLookupPool.shutdownNow();
        ownerRoundPool.shutdownNow();
        flushPool.shutdown();
        try {
            if (!flushPool.awaitTermination(2, TimeUnit.SECONDS)) {
                flushPool.shutdownNow();
                // Um envio interrompido devolve o lote: espera pouco por ele, para entrar no descarte abaixo.
                flushPool.awaitTermination(1, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            flushPool.shutdownNow();
        }
        try {
            // shutdownNow já interrompeu as consultas em andamento; espera elas soltarem antes do descarte final, com
            // um prazo só para as duas.
            long lookupsDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            ownerLookupPool.awaitTermination(1, TimeUnit.SECONDS);
            ownerRoundPool.awaitTermination(Math.max(0L, lookupsDeadlineNanos - System.nanoTime()),
                    TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        markCompletionPool.shutdown();
        try {
            tickThread.join(1_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // Os spills param antes do descarte final: nenhuma amostra volta para a memória depois dele.
        stopSpills();
        drained = true;

        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            int remaining;
            buf.lock.lock();
            try {
                remaining = buf.queue.size();
                buf.queue.clear();
            } finally {
                buf.lock.unlock();
            }
            if (remaining > 0) {
                samplesFailedCount.add(remaining);
                LOGGER.log(Level.SEVERE, remaining + " amostra(s) pendente(s) para " + entry.getKey()
                        + " descartada(s) ao fechar o dispatcher (orçamento de " + budgetMillis + " ms esgotado)");
            }
        }
        discardSpills(budgetMillis);
    }

    /** Para as threads de spill; cada uma fecha os pedaços em disco e apaga o próprio diretório. */
    private void stopSpills() {
        if (spillSettings == null) {
            return;
        }
        spillsStopped = true;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill;
            buf.lock.lock();
            try {
                spill = buf.spill;
                buf.notFull.signalAll();
            } finally {
                buf.lock.unlock();
            }
            if (spill != null) {
                spill.stop(spillStopTimeoutMs);
                if (spill.thread().isAlive()) {
                    // Segue sem ela: depois do descarte final, o reabastecimento recusa entregar (drained), e o que
                    // ficou no spill é contado em discardSpills.
                    LOGGER.warning("A thread do spill de " + spill.nodeId() + " não terminou em " + spillStopTimeoutMs
                            + " ms; o fechamento segue sem reabastecer a memória");
                }
            }
        }
    }

    /**
     * Conta em {@code samplesFailed}, com {@code SEVERE}, o que sobrou no spill depois do dreno do {@code close()}
     * (as amostras de gerações substituídas já foram contadas na troca) e apaga a raiz do spill.
     */
    private void discardSpills(long budgetMillis) {
        if (spillSettings == null) {
            return;
        }
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            long remaining = 0L;
            for (SeriesRoute route : entry.getValue().spilledRoutes.values()) {
                route.lock.lock();
                try {
                    if (!route.detached) {
                        remaining += route.spilledPending;
                    }
                    // Contadas aqui de uma vez: uma thread de spill presa além do close() que ainda entregue
                    // (drain) ou perca (lost) amostras desta rota não as conta de novo.
                    route.spilledPending = 0;
                } finally {
                    route.lock.unlock();
                }
            }
            if (remaining > 0) {
                samplesFailedCount.add(remaining);
                LOGGER.log(Level.SEVERE, remaining + " amostra(s) no spill de " + entry.getKey()
                        + " descartada(s) ao fechar o dispatcher (orçamento de " + budgetMillis + " ms esgotado)");
            }
        }
        try {
            NodeSpill.deleteRecursively(spillSettings.root());
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Falha ao apagar o diretório do spill " + spillSettings.root(), e);
        }
    }

    private static NgrrdClusterException closedRoute(String seriesKey) {
        return new RouteClosedException(seriesKey);
    }

    /** Se há rota de escrita para {@code seriesKey} — visível para testes. */
    boolean hasRoute(String seriesKey) {
        return routes.containsKey(seriesKey);
    }

    /** Se sobrou estado de retentativa de {@code seriesKey} (rate limit de log ou tentativas num buffer) — visível para testes. */
    boolean hasRetryState(String seriesKey) {
        if (lastRetryLogMs.containsKey(seriesKey)) {
            return true;
        }
        for (NodeBuffer buf : buffers.values()) {
            buf.lock.lock();
            try {
                if (buf.queue.hasAttempts(seriesKey)) {
                    return true;
                }
            } finally {
                buf.lock.unlock();
            }
        }
        return false;
    }

    /** Tentativas de reenvio de {@code seriesKey} no buffer de {@code ownerNodeId} — visível para testes. */
    int retryAttempts(String ownerNodeId, String seriesKey) {
        NodeBuffer buf = buffers.get(ownerNodeId);
        if (buf == null) {
            return 0;
        }
        buf.lock.lock();
        try {
            return buf.queue.attempts(seriesKey);
        } finally {
            buf.lock.unlock();
        }
    }

    /** Se a rota de {@code seriesKey} tem escrita sem desfecho ({@code submitted > completed}) — visível para testes. */
    boolean hasPendingWrites(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return false;
        }
        route.lock.lock();
        try {
            return route.submitted > route.completed;
        } finally {
            route.lock.unlock();
        }
    }

    /** Holders da rota de {@code seriesKey} ({@code 0} sem rota) — visível para testes. */
    int routeHolders(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return 0;
        }
        route.lock.lock();
        try {
            return route.holders.size();
        } finally {
            route.lock.unlock();
        }
    }

    /** Waiters de marca registrados na rota de {@code seriesKey} — visível para testes. */
    int markWaiters(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return 0;
        }
        route.lock.lock();
        try {
            return route.waiters.size();
        } finally {
            route.lock.unlock();
        }
    }

    /** Total de amostras enfileiradas desde a criação deste dispatcher. */
    public long samplesEnqueued() {
        return samplesEnqueuedCount.sum();
    }

    /** Total de amostras confirmadas ({@code OK}) por um dono. */
    public long samplesSent() {
        return samplesSentCount.sum();
    }

    /** Total de amostras descartadas ({@code ERROR} do dono, ou pendências não drenadas a tempo no {@code close()}). */
    public long samplesFailed() {
        return samplesFailedCount.sum();
    }

    /** Total de lotes {@code WRITE_BATCH} efetivamente enviados (sucesso de transporte). */
    public long batchesSent() {
        return batchesSentCount.sum();
    }

    /** Consultas ao líder feitas para desempatar dicas de dono contraditórias (#177). */
    public long ownerLookups() {
        return ownerLookupsCount.sum();
    }

    /** Dicas de {@code WRONG_OWNER} classificadas como contraditórias (ciclo, auto-redirecionamento, excesso de saltos). */
    public long redirectCycles() {
        return redirectCyclesCount.sum();
    }

    /** Rotas de escrita no mapa agora (uma por série com handle gravável ou escrita sem desfecho). */
    public int routes() {
        return routes.size();
    }

    /** Rotas de escrita removidas do mapa desde a criação deste dispatcher (sem holder e ociosas). */
    public long routesRemoved() {
        return routesRemovedCount.sum();
    }

    /** Retentativas observadas, agrupadas pelo {@link SeriesStatus} que as motivou. */
    public Map<SeriesStatus, Long> retriesByStatus() {
        return retryCounts.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().sum()));
    }

    /** Amostras atualmente no buffer de cada nó de destino conhecido. */
    public Map<String, Long> bufferedSamples() {
        Map<String, Long> result = new LinkedHashMap<>();
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            buf.lock.lock();
            try {
                result.put(entry.getKey(), (long) buf.queue.size());
            } finally {
                buf.lock.unlock();
            }
        }
        return result;
    }

    /**
     * Capacidade atual do buffer do nó, em amostras: fixa para {@link BufferLimit.Samples} e
     * {@link BufferLimit.Bytes}; para {@link BufferLimit.Duration}, o último valor calculado por
     * {@link #refreshOfferedRates()}.
     */
    private long capacityOf(NodeBuffer buf) {
        return fixedCapacity > 0 ? fixedCapacity : buf.timeCapacity;
    }

    /**
     * Recalcula, no máximo uma vez por segundo por nó, a média móvel exponencial (constante de tempo de 10 s) da
     * taxa ofertada e, com limite por tempo, a capacidade {@code ceil(taxa × janela)} com piso de
     * {@link BufferLimit#MIN_TIME_CAPACITY_SAMPLES}. A capacidade fica <strong>congelada</strong> no último valor
     * enquanto o nó está em backoff de transporte ou em manutenção, para a taxa ofertada não ser contaminada pela
     * parada. Chamado pelo {@code tickLoop}; visível ao pacote para os testes, que controlam o relógio.
     */
    void refreshOfferedRates() {
        long now = clock.millis();
        NodeMaintenanceView view = maintenanceView;
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            buf.maintenance = view.maintenance(entry.getKey()).isPresent();
            buf.refreshRate(now, timeWindowSeconds);
        }
    }

    /** Nós com escrita retida por manutenção agora (gauge {@code maintenance.heldNodes}). */
    public int maintenanceHeldNodes() {
        int held = 0;
        for (NodeBuffer buf : buffers.values()) {
            if (buf.maintenanceHeld.get()) {
                held++;
            }
        }
        return held;
    }

    /** Amostras do nó à espera de envio: memória mais spill. */
    private long pendingSamples(NodeBuffer buf) {
        long queued;
        buf.lock.lock();
        try {
            queued = buf.queue.size();
        } finally {
            buf.lock.unlock();
        }
        NodeSpill spill = buf.spill;
        return queued + (spill == null ? 0L : spill.liveSamples());
    }

    /** {@code true} se o nó está em backoff de transporte (houve falha de envio sem sucesso depois). Visível ao pacote para os testes. */
    boolean isInTransportBackoff(String ownerNodeId) {
        NodeBuffer buf = buffers.get(ownerNodeId);
        return buf != null && buf.backoffAttempts.get() > 0;
    }

    /** Métricas do buffer e do spill de cada nó de destino conhecido ({@link NodeBufferMetrics}). */
    public Map<String, NodeBufferMetrics> bufferMetrics() {
        Map<String, NodeBufferMetrics> result = new LinkedHashMap<>();
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            long samples;
            boolean spilling;
            NodeSpill spill;
            long pausedPrefixes;
            buf.lock.lock();
            try {
                samples = buf.queue.size();
                spilling = buf.spilling;
                spill = buf.spill;
                pausedPrefixes = buf.spillPauses.size();
            } finally {
                buf.lock.unlock();
            }
            boolean spillEnabled = spillSettings != null;
            result.put(entry.getKey(), new NodeBufferMetrics(samples,
                    samples * BufferLimit.ESTIMATED_BYTES_PER_SAMPLE, capacityOf(buf), buf.offeredRate,
                    spill == null ? 0L : spill.liveSamples(), spill == null ? 0L : spill.liveBytes(), spilling,
                    spill == null ? 0L : spill.fullEpisodes(), buf.pausedRoutes.size(),
                    spillEnabled ? buf.bytesPerSample : 0.0, spillEnabled ? nodeSpillMax(buf) : 0L,
                    spillEnabled ? buf.spillCoverageSeconds : 0.0, buf.blockedNanos.sum(),
                    buf.rateFrozenWindows.sum(), spill == null ? 0L : spill.sweeps(),
                    spill != null && spill.isFailed(), pausedPrefixes));
        }
        return result;
    }

    /** Segura ({@code true}) ou solta o reabastecimento e as varreduras dos spills — visível para testes. */
    void holdSpillDrain(boolean held) {
        spillDrainHeld = held;
    }

    /** Como {@link #holdSpillDrain(boolean)}, só para o spill de {@code node} — visível para testes. */
    void holdSpillDrain(String node, boolean held) {
        if (held) {
            heldSpillNodes.add(node);
        } else {
            heldSpillNodes.remove(node);
        }
    }

    /**
     * Aplica em {@code node} uma pausa finita de {@code delayMs} na série, como fazem {@code MIGRATING} e o fim de uma
     * reabertura ({@code deferSeries}), por cima de qualquer pausa dela ali — visível para testes.
     */
    void deferSeriesForTest(String node, String seriesKey, long delayMs) {
        deferSeries(buffers.computeIfAbsent(node, NodeBuffer::new), seriesKey, delayMs);
    }

    /** Há um lote em voo para {@code node}, ou a resposta dele ainda está sendo aplicada — visível para testes. */
    boolean batchInFlight(String node) {
        NodeBuffer buf = buffers.get(node);
        if (buf == null) {
            return false;
        }
        buf.lock.lock();
        try {
            return !buf.inFlightKeys.isEmpty();
        } finally {
            buf.lock.unlock();
        }
    }

    /** Destino anotado para a série em voo em {@code node}, ou {@code null} — visível para testes. */
    String notedOwner(String node, String seriesKey) {
        NodeBuffer buf = buffers.get(node);
        SeriesRoute route = routes.get(seriesKey);
        if (buf == null || route == null) {
            return null;
        }
        buf.lock.lock();
        try {
            PendingMove noted = buf.pendingMoves.get(route);
            return noted == null ? null : noted.to();
        } finally {
            buf.lock.unlock();
        }
    }

    /** Há uma rodada de consulta de donos em curso — visível para testes. */
    boolean ownerRoundActive() {
        return ownerRoundRunning.get();
    }

    /** Reaberturas em execução agora — visível para testes. */
    int activeReopens() {
        return ((ThreadPoolExecutor) recoveryPool).getActiveCount();
    }

    /** Maior ocupação da memória do nó desde o último {@link #resetQueueHighWater} — visível para testes. */
    long queueHighWater(String node) {
        NodeBuffer buf = buffers.get(node);
        if (buf == null) {
            return 0L;
        }
        buf.lock.lock();
        try {
            return buf.queue.highWater;
        } finally {
            buf.lock.unlock();
        }
    }

    /** Recomeça a medição de {@link #queueHighWater} a partir da ocupação atual — visível para testes. */
    void resetQueueHighWater(String node) {
        NodeBuffer buf = buffers.get(node);
        if (buf != null) {
            buf.lock.lock();
            try {
                buf.queue.highWater = buf.queue.size();
            } finally {
                buf.lock.unlock();
            }
        }
    }

    /** Vezes em que o uso físico de um spill passou do teto, em todos os spills (sempre 0) — visível para testes. */
    long spillCeilingViolations() {
        long total = 0L;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill = buf.spill;
            if (spill != null) {
                total += spill.ceilingViolations();
            }
        }
        return total;
    }

    /** Ajusta a espera pelo fim das threads de spill no {@code close()} — visível para testes. */
    void spillStopTimeoutForTest(long millis) {
        spillStopTimeoutMs = millis;
    }

    /** Vezes em que a memória cheia de um destino liberou os prefixos pausados pelo spill — visível para testes. */
    long spillPausesReleased() {
        return spillPausesReleased.sum();
    }

    /**
     * Bytes por amostra (dado mais cabeçalho do registro) que a cobertura do nó usa agora, os do último cálculo do teto
     * fora do congelamento; {@code NaN} sem buffer do nó — visível para testes.
     */
    double spillCoverageBytesPerSample(String ownerNodeId) {
        NodeBuffer buf = buffers.get(ownerNodeId);
        return buf == null ? Double.NaN : buf.sizingBytesPerSample + buf.sizingQueueRecordBytesPerSample;
    }

    /** Spill do nó, se já foi criado — visível para testes. */
    NodeSpill nodeSpill(String ownerNodeId) {
        NodeBuffer buf = buffers.get(ownerNodeId);
        if (buf == null) {
            return null;
        }
        buf.lock.lock();
        try {
            return buf.spill;
        } finally {
            buf.lock.unlock();
        }
    }

    /** Amostras da série no spill ({@code 0} sem rota) — visível para testes. */
    long spilledPending(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return 0L;
        }
        route.lock.lock();
        try {
            return route.spilledPending;
        } finally {
            route.lock.unlock();
        }
    }

    /** Teto efetivo do spill do nó: o último recálculo ou, antes dele, o teto inicial. */
    private long nodeSpillMax(NodeBuffer buf) {
        long max = buf.spillEffectiveMax;
        return max > 0 ? max : initialNodeSpillMax;
    }

    /** Disco disponível para os spills: o espaço utilizável mais o que eles já ocupam (ver {@link SpillSizing}). */
    private long usableSpillDisk() throws UncheckedIOException {
        try {
            return Math.addExact(spillSettings.disk().usableBytes(spillSettings.root()), totalSpillPhysical());
        } catch (IOException e) {
            throw new UncheckedIOException("falha ao medir o disco do spill em " + spillSettings.root(), e);
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }

    private long totalSpillPhysical() {
        long total = 0L;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill = buf.spill;
            if (spill != null) {
                total += spill.physicalBytes();
            }
        }
        return total;
    }

    /**
     * A soma dos spills (físico mais vivo, com os cabeçalhos dos registros) comporta mais um registro de
     * {@code incomingBytes} (D29).
     */
    private boolean totalSpillAllows(long incomingBytes) {
        long physical = 0L;
        long live = 0L;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill = buf.spill;
            if (spill != null) {
                physical += spill.physicalBytes();
                live += spill.recordedLiveBytes();
            }
        }
        return SpillSizing.admits(physical, live, incomingBytes, spillTotalMax);
    }

    /** O que a regra de admissão já conta de um spill: físico e vivo com os cabeçalhos dos registros. */
    private static long spillUsedBytes(NodeSpill spill) {
        return spill == null ? 0L : spill.physicalBytes() + spill.recordedLiveBytes();
    }

    /**
     * Recalcula, no máximo a cada minuto por nó, o teto efetivo do spill (D24), a cobertura projetada e o WARN
     * {@code NGRRD_CLIENT_SPILL_UNDERSIZED} (no máximo um a cada 10 min por nó). Enquanto o nó está em backoff ou em
     * manutenção, ficam <strong>congelados</strong> o teto do nó e os bytes por amostra usados na cobertura, como a
     * taxa ofertada; o teto total, o uso dos spills, a cobertura e o WARN continuam recalculados com esses valores. A
     * cobertura vale contra o menor entre o teto do nó e o que o teto total deixa depois do uso dos outros spills
     * ({@link SpillSizing#coverageCeiling}); quando o total corta, o WARN sai com {@code motivo=total}. Esse corte
     * dinâmico (pelo uso dos outros spills) só vale para o WARN de um nó em spill ({@code SPILLING}); o de um nó sem
     * spill usa o corte estático, o menor entre o teto do nó e o total, e só avisa {@code motivo=total} quando o total,
     * sozinho, não cobre o prazo. Os motivos {@code teto} e {@code disco} valem para todos os nós. Chamado pelo
     * {@code tickLoop}; visível ao pacote para os testes, que controlam o relógio.
     */
    void refreshSpillSizing() {
        if (spillSettings == null) {
            return;
        }
        long now = clock.millis();
        List<Map.Entry<String, NodeBuffer>> due = new ArrayList<>();
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            if (buf.lastSizingMs == Long.MIN_VALUE || now - buf.lastSizingMs >= SpillSizing.REFRESH_INTERVAL_MS) {
                due.add(entry);
            }
        }
        if (due.isEmpty()) {
            return;
        }
        long diskBytes;
        try {
            diskBytes = usableSpillDisk();
        } catch (UncheckedIOException e) {
            LOGGER.log(Level.FINE, "Falha ao medir o disco do spill; tetos mantidos", e);
            return;
        }
        spillTotalMax = SpillSizing.totalCeiling(spillSettings.maxBytesTotal(), diskBytes);
        Duration target = spillSettings.coverageTarget();
        // Uso de todos os spills pela regra de admissão (a mesma soma de totalSpillAllows): a cobertura de um nó
        // conta o que o teto total deixa depois dos outros.
        long allUsed = 0L;
        for (NodeBuffer other : buffers.values()) {
            allUsed += spillUsedBytes(other.spill);
        }
        for (Map.Entry<String, NodeBuffer> entry : due) {
            NodeBuffer buf = entry.getValue();
            boolean first = buf.lastSizingMs == Long.MIN_VALUE;
            buf.lastSizingMs = now;
            if (first || !buf.isRateFrozen()) {
                // Fora do congelamento, o teto do nó e o custo por amostra da cobertura são medidos de novo; com o
                // nó em backoff ou em manutenção, ficam nos valores da última medição (a taxa também fica).
                double bytesPerSample = buf.bytesPerSample;
                double queueRecordBytesPerSample = buf.queueRecordBytesPerSample;
                SpillSizing.NodeCeiling ceiling = SpillSizing.nodeCeiling(spillSettings.maxBytesPerNode(),
                        buf.offeredRate, target, bytesPerSample, queueRecordBytesPerSample, diskBytes);
                buf.spillEffectiveMax = ceiling.bytes();
                buf.spillCeilingDiskLimited = ceiling.diskLimited();
                buf.sizingBytesPerSample = bytesPerSample;
                buf.sizingQueueRecordBytesPerSample = queueRecordBytesPerSample;
            }
            // O teto da cobertura, o uso e a cobertura são recalculados sempre, mesmo com o nó congelado: o uso dos
            // spills (o deste nó e o dos outros) muda justamente enquanto os nós estão parados.
            long nodeCeiling = buf.spillEffectiveMax;
            long used = spillUsedBytes(buf.spill);
            long coverageCeiling = SpillSizing.coverageCeiling(nodeCeiling, spillTotalMax, allUsed - used);
            double coverage = SpillSizing.projectedCoverageSeconds(coverageCeiling, used, buf.offeredRate,
                    buf.sizingBytesPerSample, buf.sizingQueueRecordBytesPerSample);
            buf.spillCoverageSeconds = coverage;
            // O WARN de um nó sem spill ativo só conta a configuração (teto do nó, total e disco), sem o uso dos
            // outros spills: o corte dinâmico pelo total vale só para quem está em spill. A métrica acima segue o
            // corte dinâmico para todos.
            long warnCeiling = coverageCeiling;
            double warnCoverage = coverage;
            if (!isSpilling(buf)) {
                warnCeiling = SpillSizing.coverageCeiling(nodeCeiling, spillTotalMax, 0L);
                warnCoverage = SpillSizing.projectedCoverageSeconds(warnCeiling, used, buf.offeredRate,
                        buf.sizingBytesPerSample, buf.sizingQueueRecordBytesPerSample);
            }
            String reason = SpillSizing.undersizedReason(spillSettings.maxBytesPerNode(), buf.spillCeilingDiskLimited,
                    warnCeiling < nodeCeiling, warnCoverage, target.toMillis() / 1000.0);
            if (reason != null && (buf.lastUndersizedWarnMs == Long.MIN_VALUE
                    || now - buf.lastUndersizedWarnMs >= SpillSizing.UNDERSIZED_WARN_INTERVAL_MS)) {
                buf.lastUndersizedWarnMs = now;
                LOGGER.warning(String.format(Locale.ROOT,
                        "NGRRD_CLIENT_SPILL_UNDERSIZED nó=%s coberturaSeg=%.0f maintenanceTimeoutSeg=%d motivo=%s",
                        entry.getKey(), warnCoverage, target.toSeconds(), reason));
            }
        }
    }

    /** Nó em {@code SPILLING} (o {@code spillActive} da métrica). */
    private static boolean isSpilling(NodeBuffer buf) {
        buf.lock.lock();
        try {
            return buf.spilling;
        } finally {
            buf.lock.unlock();
        }
    }

    /**
     * Sem spill ativo no nó, a cada minuto codifica um lote de saída num buffer descartável só para medir os bytes
     * por amostra (§5.3.4); com spill, a medição vem dos blocos gravados.
     */
    private void measureBytesPerSample(NodeBuffer buf, List<Pending> batch) {
        if (batch.isEmpty()) {
            return;
        }
        NodeSpill spill = buf.spill;
        if (spill != null && spill.liveSamples() > 0) {
            return;
        }
        long now = clock.millis();
        if (buf.lastBytesMeasureMs != Long.MIN_VALUE
                && now - buf.lastBytesMeasureMs < SpillSizing.REFRESH_INTERVAL_MS) {
            return;
        }
        buf.lastBytesMeasureMs = now;
        // A rota e a sequência reais não importam para o tamanho: cada série ganha uma identidade própria e
        // sequências consecutivas a partir de uma base de 3 bytes, como numa rota com algumas centenas de milhares
        // de admissões.
        List<Sample> samples = new ArrayList<>(batch.size());
        Map<String, long[]> seriesState = new HashMap<>();
        for (Pending pending : batch) {
            long[] state = seriesState.computeIfAbsent(pending.write().seriesKey(),
                    ignored -> new long[] {seriesState.size() + 1L, MEASURE_SEQUENCE_BASE});
            samples.add(new Sample(pending.write(), pending.epoch(), state[0], state[1]++));
        }
        buf.recordBytesPerSample(SpillBlockCodec.encode(samples).length, samples.size());
    }

    private void tickLoop() {
        long tickCount = 0L;
        while (!closed) {
            try {
                Thread.sleep(batchMaxDelayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            refreshOfferedRates();
            try {
                maintenanceSweep.run();
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha na varredura da manutenção no cliente", e);
            }
            refreshStalledNodes();
            releaseStuckSpillPauses();
            startOwnerRounds();
            try {
                refreshSpillSizing();
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao recalcular o teto do spill", e);
            }
            for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
                NodeBuffer buf = entry.getValue();
                if (hasQueued(buf)) {
                    scheduleFlush(entry.getKey(), buf);
                }
            }
            tickCount++;
            if (metricsListener != null && metricsSupplier != null && tickCount % METRICS_TICK_INTERVAL == 0) {
                publishMetricsQuietly();
            }
        }
    }

    /**
     * Notifica {@link #metricsListener}; uma falha do listener do chamador não derruba o tickLoop.
     *
     * <p>M3 (achado do Refuter): captura {@link Throwable}, não só {@link RuntimeException} — mesmo
     * raciocínio de {@code NodeStatusReporter.tick()}. {@code tickLoop} chama este método direto, sem
     * outro try/catch em volta; um {@link Error} do listener (ex.: um bug num exporter de métricas de
     * terceiros) escaparia daqui, terminaria a thread {@code ngrrd-write-dispatcher} sem aviso, e o
     * dispatcher pararia de drenar batches por tempo (tick) para sempre — silenciosamente, até o
     * próximo {@code close()}.</p>
     */
    private void publishMetricsQuietly() {
        try {
            metricsListener.onClientMetrics(metricsSupplier.get());
        } catch (Throwable e) {
            LOGGER.log(Level.WARNING, "Falha ao publicar métricas do cliente via NgrrdClusterMetricsListener", e);
        }
    }

    private void scheduleFlush(String owner, NodeBuffer buf) {
        // Sem checagem de `closed` aqui de propósito: close() marca `closed=true` antes de drenar
        // as pendências (dentro do próprio prazo de closeTimeout) — um guard aqui impediria
        // exatamente o flush final que close() precisa disparar. O pool só é encerrado depois
        // desse dreno (ver close()), então agendar continua seguro até lá.
        if (buf == null || flushPool.isShutdown() || !buf.inFlight.compareAndSet(false, true)) {
            return;
        }
        try {
            flushPool.execute(() -> {
                try { drainLoop(owner, buf); }
                finally { buf.inFlight.set(false); }
            });
        } catch (RejectedExecutionException closing) {
            buf.inFlight.set(false);
        }
    }

    private void drainLoop(String owner, NodeBuffer buf) {
        for (;;) {
            if (clock.millis() < buf.backoffUntilMs) {
                return;
            }
            List<Pending> batch = takeBatch(buf);
            if (batch.isEmpty()) {
                return;
            }
            sendBatch(owner, buf, batch);
        }
    }

    /**
     * Retira o próximo lote. Com o último envio ao nó falhado, o lote não passa da capacidade do buffer: ele volta à
     * frente se falhar de novo, e as vagas que abriu já foram ocupadas por escritas novas. Sem esse limite, com uma
     * capacidade menor que o lote, cada falha soma mais uma capacidade à memória, até um lote inteiro acima dela.
     */
    private List<Pending> takeBatch(NodeBuffer buf) {
        buf.lock.lock();
        try {
            int n = Math.min(batchMaxSamples, buf.queue.size());
            if (n > 0 && buf.backoffAttempts.get() > 0) {
                n = (int) Math.min(n, Math.max(1L, capacityOf(buf)));
            }
            if (n == 0) {
                return List.of();
            }
            List<Pending> batch = new ArrayList<>(n);
            // D31: epoch, no lote, das séries com mais de um epoch na fila; amostras delas com outro epoch ficam para o
            // próximo lote. Quase sempre fica vazio (a tabela do HashMap só é alocada no primeiro put).
            Map<String, Long> batchEpochs = new HashMap<>();
            for (int i = 0; i < n; i++) {
                Pending pending = buf.queue.pollFirst(clock.millis(), batchEpochs);
                if (pending == null) { break; }
                SeriesWrite write = pending.write();
                SeriesRoute current = routes.get(write.seriesKey());
                if (current != null && Objects.equals(current.generation, write.generationId())) {
                    batch.add(pending);
                    // No mesmo hold da retirada: quem vir a série fora do buffer vê também que ela está em voo.
                    buf.inFlightKeys.add(write.seriesKey());
                }
            }
            buf.notFull.signalAll();
            if (buf.spill != null) {
                // A memória do nó pode ter caído abaixo de 50%: hora de reabastecer.
                buf.spill.signalWorkLocked();
            }
            return batch;
        } finally {
            buf.lock.unlock();
        }
    }

    /**
     * Envia um lote e aplica a resposta. Toda saída tira as séries do lote de {@code buf.inFlightKeys} e recolhe os
     * movimentos anotados enquanto ele estava em voo ({@link NodeBuffer#pendingMoves}): sem resposta (falha, ou lote
     * todo falhado no cliente pela cerca), eles são aplicados depois de as amostras voltarem à frente do buffer; com
     * resposta, são descartados e vale o que o nó respondeu.
     */
    private void sendBatch(String owner, NodeBuffer buf, List<Pending> taken) {
        BatchOutcome outcome = new BatchOutcome();
        boolean landed = false;
        boolean answered = false;
        // Séries do lote ainda sem desfecho local: as que sobram numa saída inesperada voltam à frente do buffer.
        Map<String, List<Pending>> bySeries = new LinkedHashMap<>();
        int started = 0;
        try {
            for (Pending pending : taken) {
                bySeries.computeIfAbsent(pending.write().seriesKey(), ignored -> new ArrayList<>()).add(pending);
            }
            // Rota terminal pela cerca: as amostras do epoch cercado falham aqui, sem envio. Sem nenhuma rota cercada
            // (o caso comum) a checagem por série, com get e lock da rota, é dispensada.
            if (fencedRoutes.get() > 0) {
                bySeries.entrySet().removeIf(entry -> failFencedLocally(entry.getKey(), entry.getValue()));
            }
            if (bySeries.isEmpty()) {
                return;
            }
            int kept = bySeries.values().stream().mapToInt(List::size).sum();
            List<Pending> batch = kept == taken.size() ? taken
                    : bySeries.values().stream().flatMap(List::stream).toList();
            WriteBatchResponse response;
            try {
                response = callWriteBatch(owner, buf, batch, bySeries.size());
            } catch (RuntimeException | Error e) {
                // Qualquer falha devolve o lote: as amostras já saíram do buffer, e perdê-las aqui seria silencioso.
                List<PendingMove> moves = landBatch(buf, batch, outcome, false);
                landed = true;
                buf.backoffUntilMs = clock.millis() + retryPolicy.backoffFor(buf.nextBackoffAttempt()).toMillis();
                if (e instanceof Error error) {
                    applyPendingMoves(owner, moves);
                    throw error;
                }
                onTransportFailure(owner, buf, e);
                noteSendFailure(owner, buf, e);
                applyPendingMoves(owner, moves);
                return;
            }
            answered = true;
            batchesSentCount.increment();
            buf.resetBackoffAttempts();
            Error error = null;
            try {
                if (buf.maintenanceHeld.compareAndSet(true, false)) {
                    LOGGER.info("NGRRD_CLIENT_NODE_MAINTENANCE_END nó=" + owner);
                }
                if (response.statusBySeries().values().stream().anyMatch(status -> status != SeriesStatus.OK)) {
                    // Antes dos logs de retry, fora dos locks: com o dono em manutenção eles vão para FINE.
                    buf.maintenance = maintenanceView.maintenance(owner).isPresent();
                }
            } catch (RuntimeException | Error e) {
                // Só afeta logs: o nó já respondeu, e devolver o lote agora repetiria o que ele gravou.
                LOGGER.log(Level.WARNING, "Falha ao conferir a manutenção de " + owner, e);
                if (e instanceof Error first) {
                    error = first;
                }
            }
            for (Map.Entry<String, List<Pending>> entry : bySeries.entrySet()) {
                started++;
                outcome.settled = false;
                try {
                    applyStatus(owner, buf, entry.getKey(), entry.getValue(), response, outcome);
                } catch (RuntimeException | Error e) {
                    // Uma série não pode levar junto as outras: a resposta do nó vale para cada uma.
                    if (!outcome.settled) {
                        returnUnsettled(entry.getKey(), entry.getValue());
                    }
                    LOGGER.log(Level.WARNING, "Falha ao aplicar a resposta de " + owner + " a " + entry.getKey(), e);
                    if (error == null && e instanceof Error first) {
                        error = first;
                    }
                }
            }
            if (error != null) {
                throw error;
            }
        } finally {
            if (!landed) {
                List<Pending> unstarted = started == bySeries.size() ? List.of()
                        : bySeries.values().stream().skip(started).flatMap(List::stream).toList();
                List<PendingMove> moves = landBatch(buf, unstarted, outcome, answered);
                if (!answered) {
                    applyPendingMoves(owner, moves);
                }
                if (outcome.reachableAgain) {
                    LOGGER.info("NGRRD_CLIENT_OWNER_REACHABLE nó=" + owner);
                }
            }
        }
    }

    /** O que {@link #sendBatch} acompanha enquanto aplica a resposta, série a série. Só a thread do envio usa. */
    private static final class BatchOutcome {
        /** Séries do lote que receberam {@code OK}. */
        private final List<String> succeeded = new ArrayList<>();
        /**
         * As amostras da série em aplicação já têm destino: um desfecho contado na rota, ou a volta a um buffer. Ligado
         * logo antes do passo que o decide; uma falha depois disso não pode devolvê-las de novo.
         */
        private boolean settled;
        /** O nó respondeu depois de ter sido dado como inalcançável. */
        private boolean reachableAgain;
    }

    /**
     * A aplicação da resposta falhou antes de as amostras da série terem destino: voltam à frente do buffer do dono
     * atual, com o backoff por série. Numa rota que já saiu do mapa, o desfecho delas foi contado na saída.
     */
    private void returnUnsettled(String seriesKey, List<Pending> writes) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return;
        }
        route.lock.lock();
        try {
            if (isCurrent(route) && Objects.equals(route.generation, writes.get(0).write().generationId())) {
                requeueFrontAt(route.owner, writes);
                deferSeries(buffers.get(route.owner), seriesKey, -1);
            }
        } finally {
            route.lock.unlock();
        }
    }

    /** Monta e envia o {@code WRITE_BATCH} de {@code batch} ({@code seriesCount} séries); nunca devolve {@code null}. */
    private WriteBatchResponse callWriteBatch(String owner, NodeBuffer buf, List<Pending> batch, int seriesCount) {
        if (spillSettings != null) {
            measureBytesPerSample(buf, batch);
        }
        // D16/D31: um epoch por série no lote (takeBatch não mistura); o mapa vai sempre, mesmo vazio (cliente 8.16).
        List<SeriesWrite> writes = new ArrayList<>(batch.size());
        // Pré-dimensionado pelo número de séries do lote (no máximo uma época por série), sem rehash.
        Map<String, Long> writerEpochs = HashMap.newHashMap(seriesCount);
        for (Pending pending : batch) {
            writes.add(pending.write());
            if (pending.epoch() > 0) {
                writerEpochs.put(pending.write().seriesKey(), pending.epoch());
            }
        }
        WriteBatchResponse response = rpc.call(NodeId.of(owner), Commands.WRITE_BATCH,
                new WriteBatchRequest(writes, writerEpochs), WriteBatchResponse.class);
        if (response == null) {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "WRITE_BATCH sem resposta de " + owner);
        }
        return response;
    }

    /**
     * Fim do lote em voo, num único hold de {@code buf.lock}: devolve {@code unsent} à frente do buffer, zera as
     * tentativas de reenvio das séries {@code outcome.succeeded}, tira as séries do lote de {@code buf.inFlightKeys} e,
     * com {@code answered}, encerra o episódio de nó inalcançável. Devolve os movimentos anotados enquanto ele estava em
     * voo, que saem do buffer aqui. Entre a retirada e este hold, as séries do lote aparecem sempre como em voo; depois
     * dele, as amostras delas já estão de volta.
     *
     * <p><strong>Tentativas.</strong> As tentativas só alimentam o backoff por série neste buffer, e o próximo
     * {@code takeBatch} dele é desta mesma thread, depois daqui: o estado com que o buffer segue é o mesmo de zerar
     * série a série dentro do {@code applyStatus}. Muda só o momento: tentativas que outra thread traga para a série
     * neste buffer entre o {@code OK} e aqui (redirecionamento) são zeradas, como se tivessem chegado antes do OK.
     * <p>
     * A janela tem outra direção: nela, outra thread pode redirecionar a série para fora deste buffer
     * ({@code applyOwnerLookup} → {@code rerouteLocked} → {@code extract} → {@code carryAttempts}, com {@code max})
     * ou chamar {@code nextAttempt} nela; as tentativas então chegam ao destino sem o zeramento, e o primeiro backoff
     * lá sai {@code backoffFor(k+1)} em vez de {@code backoffFor(1)}. O efeito é só de backoff, limitado por
     * {@code backoffMax}: o único consumidor das tentativas é {@code deferSeries}, e nenhum abandono ou limite
     * depende delas. A janela já existia na 8.15 e agora cobre também o {@code applyStatus} das séries seguintes do
     * lote.
     */
    private List<PendingMove> landBatch(NodeBuffer buf, List<Pending> unsent, BatchOutcome outcome, boolean answered) {
        buf.lock.lock();
        try {
            requeueFront(buf, unsent);
            buf.queue.succeeded(outcome.succeeded);
            buf.inFlightKeys.clear();
            if (answered) {
                outcome.reachableAgain = endEpisodeLocked(buf);
            }
            if (buf.pendingMoves.isEmpty()) {
                return List.of();
            }
            List<PendingMove> moves = List.copyOf(buf.pendingMoves.values());
            buf.pendingMoves.clear();
            return moves;
        } finally {
            buf.lock.unlock();
        }
    }

    /**
     * Aplica os movimentos anotados para séries do lote que falhou, com as amostras delas já de volta à frente do
     * buffer de {@code owner}. Só a thread do envio chama, ainda dona do {@code inFlight} do buffer: nenhum lote novo
     * sai para {@code owner} no meio.
     */
    private void applyPendingMoves(String owner, List<PendingMove> moves) {
        Set<String> destinations = new HashSet<>();
        int moved = 0;
        int refused = 0;
        for (PendingMove move : moves) {
            MoveOutcome outcome = moveToOwner(move.route(), move.to(), move.refusal(), move.ask(), move.byLeader());
            if (outcome == MoveOutcome.MOVED) {
                moved++;
                destinations.add(move.to());
            } else if (outcome == MoveOutcome.REFUSED) {
                refused++;
            }
        }
        for (String destination : destinations) {
            scheduleFlush(destination, buffers.get(destination));
        }
        logMoves(owner, moved, refused);
    }

    /** Séries que saíram de fato de {@code node}, e à parte as que a cerca impediu de sair. */
    private static void logMoves(String node, int moved, int refused) {
        if (moved > 0) {
            LOGGER.info("NGRRD_CLIENT_OWNER_MOVED nó=" + node + " séries=" + moved);
        }
        if (refused > 0) {
            LOGGER.info("NGRRD_CLIENT_OWNER_MOVE_REFUSED nó=" + node + " séries=" + refused
                    + ": o dono novo não anuncia write.fencing; as séries com época ficam terminais");
        }
    }

    /**
     * Falha no cliente, sem envio, as amostras de {@code writes} (uma série, um epoch, a cabeça das pendentes dela)
     * se a rota estiver terminal pela cerca e o epoch delas for o cercado ou anterior: {@code FENCED} conta em
     * {@code failuresByStatus[FENCED]}, e a recusa de um dono que não honra a cerca em {@code [ERROR]}. Devolve
     * {@code true} se as falhou.
     */
    private boolean failFencedLocally(String seriesKey, List<Pending> writes) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return false;
        }
        boolean retire;
        route.lock.lock();
        try {
            if (route.fenceCode == null || !isCurrent(route)
                    || !Objects.equals(route.generation, writes.get(0).write().generationId())
                    || writes.get(0).epoch() > route.fenceEpoch) {
                return false;
            }
            int count = writes.size();
            samplesFailedCount.add(count);
            SeriesStatus status = route.fenceCode == ErrorCode.FENCED ? SeriesStatus.FENCED : SeriesStatus.ERROR;
            if (status == SeriesStatus.FENCED) {
                fencedCount.add(count);
            }
            retire = failFenceWrites(route, count, route.fenceMessage, status);
        } finally {
            route.lock.unlock();
        }
        if (retire) {
            tryRemove(route);
        }
        return true;
    }

    /**
     * Falha de transporte de um lote já reenfileirado. Com o dono em manutenção a parada é esperada: o lote fica
     * retido, o log é {@code FINE} e só a entrada no estado é anunciada ({@code INFO NGRRD_CLIENT_NODE_MAINTENANCE}),
     * até o primeiro sucesso ({@code NGRRD_CLIENT_NODE_MAINTENANCE_END}). Fora de manutenção, WARN por tentativa.
     */
    private void onTransportFailure(String owner, NodeBuffer buf, Throwable failure) {
        if (maintenanceView.maintenance(owner).isEmpty()) {
            LOGGER.log(Level.WARNING, "Falha de transporte ao enviar WRITE_BATCH para " + owner, failure);
            return;
        }
        buf.maintenance = true;
        LOGGER.log(Level.FINE, failure,
                () -> "Falha de transporte ao enviar WRITE_BATCH para " + owner + " (nó em manutenção; lote retido)");
        if (buf.maintenanceHeld.compareAndSet(false, true)) {
            LOGGER.info("NGRRD_CLIENT_NODE_MAINTENANCE nó=" + owner + " retidas=" + pendingSamples(buf));
        }
    }

    /**
     * Aplica à rota da série o status dela na resposta do lote. Com {@code OK}, acrescenta a série a
     * {@code outcome.succeeded}: quem chama zera as tentativas de reenvio dela em {@code buf}, uma vez por lote
     * ({@link #landBatch}). Em toda saída por exceção, {@code outcome.settled} diz se as amostras já têm destino; os
     * avisos e logs, que podem lançar, vêm depois dele.
     */
    private void applyStatus(String owner, NodeBuffer buf, String seriesKey, List<Pending> writes,
            WriteBatchResponse response, BatchOutcome outcome) {
        SeriesRoute currentRoute = routes.get(seriesKey);
        if (currentRoute == null) return;
        // Fase 2 da remoção e aviso de série terminal: só depois de soltar o route.lock (ordem bin → route.lock;
        // o aviso pode fechar o handle, que libera a rota).
        boolean retire = false;
        NgrrdClusterException terminal = null;
        boolean unfencedWarning = false;
        String errorLog = null;
        long terminalEpoch = 0L;
        long epoch = writes.get(0).epoch();
        currentRoute.lock.lock();
        try {
        if (currentRoute.detached || routes.get(seriesKey) != currentRoute
                || !Objects.equals(currentRoute.generation, writes.get(0).write().generationId())) return;
        SeriesStatus status = response.statusBySeries().getOrDefault(seriesKey, SeriesStatus.ERROR);
        if (status != SeriesStatus.WRONG_OWNER && status != SeriesStatus.NOT_OPEN && status != SeriesStatus.MIGRATING) {
            buf.settled.add(writes.size());
            currentRoute.retryCause = null;
        } else {
            currentRoute.retryCause = StorageCause.clip(response.errorBySeries().get(seriesKey));
        }
        switch (status) {
            case OK -> {
                outcome.settled = true;
                outcome.succeeded.add(seriesKey);
                samplesSentCount.add(writes.size());
                try {
                    notifySucceeded(seriesKey);
                } finally {
                    retire = completeWrites(currentRoute, writes.size(), null, SeriesStatus.OK);
                }
                if (epoch > 0) {
                    // D40: o OK só confirma a cerca com o eco do lote; sem ele, o dono ignorou o epoch.
                    boolean honored = Boolean.TRUE.equals(response.writerEpochsHonored());
                    currentRoute.unfenced = !honored;
                    if (!honored) {
                        unfencedWarning = true;
                        if (requireFencing) {
                            terminal = new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                                    unfencedMessage(owner, seriesKey, epoch, "WRITE_BATCH"));
                            fenceLocked(currentRoute, terminal.code(), terminal.getMessage(), currentRoute.writerEpoch);
                            terminalEpoch = currentRoute.writerEpoch;
                        }
                    }
                }
            }
            case FENCED -> {
                // D31: terminal para as amostras deste epoch; para a rota, só se ele ainda for o dela (um open com
                // epoch maior já a limpou e as amostras são do epoch anterior).
                String message = response.errorBySeries().getOrDefault(seriesKey,
                        "FENCED série=" + seriesKey + " epoch=" + epoch);
                outcome.settled = true;
                samplesFailedCount.add(writes.size());
                fencedCount.add(writes.size());
                if (epoch >= currentRoute.writerEpoch) {
                    fenceLocked(currentRoute, ErrorCode.FENCED, message, epoch);
                    terminal = new NgrrdClusterException(ErrorCode.FENCED, message);
                    terminalEpoch = epoch;
                }
                retire = failFenceWrites(currentRoute, writes.size(), message, SeriesStatus.FENCED);
            }
            case WRONG_OWNER -> {
                recordRetry(SeriesStatus.WRONG_OWNER);
                String newOwner = response.ownerBySeries().get(seriesKey);
                if (newOwner != null) {
                    currentRoute.lock.unlock();
                    try { followOwnerHint(owner, buf, seriesKey, writes, newOwner, currentRoute, outcome); }
                    finally { currentRoute.lock.lock(); }
                } else {
                    // "Não sei de quem é" (resposta sem ownerBySeries) NÃO é o mesmo que "sei que não é
                    // meu": pode ser exatamente este nó, só que com a réplica local do catálogo ainda
                    // vazia (ex.: logo após um restart). Invalida o placement conhecido e força uma
                    // reabertura pelo MESMO caminho do NOT_OPEN — só recorre a backoff se a reabertura
                    // falhar; se funcionar, reenvia imediato (o dono provável já está pronto).
                    logRetryRateLimited(seriesKey, SeriesStatus.WRONG_OWNER,
                            "dono desconhecido — invalidando placement e reabrindo", false,
                            response.errorBySeries().get(seriesKey));
                    placementLookup.invalidate(seriesKey);
                    outcome.settled = true;
                    reopenAsync(owner, buf, currentRoute, writes);
                }
            }
            case NOT_OPEN -> {
                recordRetry(SeriesStatus.NOT_OPEN);
                logRetryRateLimited(seriesKey, SeriesStatus.NOT_OPEN, "reabrindo via reopener", buf.maintenance,
                        response.errorBySeries().get(seriesKey));
                outcome.settled = true;
                reopenAsync(owner, buf, currentRoute, writes);
            }
            case MIGRATING -> {
                recordRetry(SeriesStatus.MIGRATING);
                // Com causa, a recusa pode não ser de uma migração: quem lê o log decide pelo que o storage disse.
                String cause = response.errorBySeries().get(seriesKey);
                logRetryRateLimited(seriesKey, SeriesStatus.MIGRATING,
                        cause == null ? "aguardando fim da migração" : "recusada por " + owner, buf.maintenance, cause);
                if (owner.equals(currentRoute.confirmedOwner)) {
                    // Deixa de ser o dono na virada: a dica que ele der depois não contradiz o líder.
                    currentRoute.confirmedOwner = null;
                }
                outcome.settled = true;
                requeueFrontAt(owner, writes);
                deferSeries(buf, seriesKey, -1);
            }
            case SERIES_DELETED, QUARANTINED -> {
                ErrorCode code = status == SeriesStatus.SERIES_DELETED ? ErrorCode.SERIES_DELETED : ErrorCode.QUARANTINED;
                String message = response.errorBySeries().getOrDefault(seriesKey, status + ": " + seriesKey);
                outcome.settled = true;
                currentRoute.failureCode = code;
                if (marksMode) currentRoute.failureMessage = message;
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), message, status);
                terminal = new NgrrdClusterException(code, message);
            }
            case ERROR -> {
                recordRetry(SeriesStatus.ERROR);
                outcome.settled = true;
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), "WRITE_BATCH falhou para " + seriesKey + ": "
                        + response.errorBySeries().get(seriesKey), SeriesStatus.ERROR);
                errorLog = "WRITE_BATCH respondeu ERROR para " + seriesKey + ": "
                        + response.errorBySeries().get(seriesKey);
            }
            default -> {
                recordRetry(status);
                outcome.settled = true;
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), "WRITE_BATCH respondeu " + status + " para " + seriesKey,
                        status);
                errorLog = "WRITE_BATCH respondeu status inesperado " + status + " para " + seriesKey;
            }
        }
        } finally { currentRoute.lock.unlock(); }
        try {
            if (errorLog != null) {
                LOGGER.warning(errorLog);
            }
            if (unfencedWarning) {
                warnUnfenced(owner, seriesKey, epoch, "WRITE_BATCH");
            }
            if (terminal != null) {
                if (terminalEpoch > 0 || terminal.code() == ErrorCode.FENCED) {
                    notifyFenceTerminal(currentRoute, writes.get(0).write(), terminal, terminalEpoch);
                } else {
                    terminalListener.terminal(writes.get(0).write(), terminal, 0L);
                }
            }
        } finally {
            if (retire) {
                tryRemove(currentRoute);
            }
        }
    }

    /** Avisa o {@code OK} da série; uma falha de quem escuta não muda o desfecho. */
    private void notifySucceeded(String seriesKey) {
        try {
            seriesSucceededListener.accept(seriesKey);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao avisar a confirmação de " + seriesKey, e);
        }
    }

    /**
     * {@code WRONG_OWNER} com dono informado ({@code newOwner}) para escritas enviadas a {@code owner}.
     *
     * <p>Dica plausível: reroteia a série (com o backlog dela) para {@code newOwner}, com backoff exponencial
     * por série ({@code redirectAttempts}, que atravessa os nós; o 1º salto espera {@code backoffMin}, como
     * antes). Dica contraditória (#177 — ver {@link #isContradictory}): mantém as escritas na frente do
     * buffer atual, pausa só esta série e agenda a confirmação do dono no líder ({@link #scheduleOwnerLookup}).
     * Isso também encerra o laço quente de um nó que aponta a si mesmo.</p>
     */
    private void followOwnerHint(String owner, NodeBuffer buf, String seriesKey, List<Pending> writes,
            String newOwner, SeriesRoute route, BatchOutcome outcome) {
        boolean contradictory;
        boolean lookup = false;
        long delayMs;
        String visited;
        // D9: a capacidade do dono novo é conferida antes do route.lock (pode ler o status no líder).
        NgrrdClusterException refusal = fencingRefusal(route, owner, newOwner,
                fencingWait(Long.MAX_VALUE));
        NgrrdClusterException refused = null;
        long refusedEpoch = 0L;
        boolean retire = false;
        route.lock.lock();
        try {
            if (route.detached || routes.get(seriesKey) != route) return;
            contradictory = isContradictory(route, owner, newOwner);
            route.redirectAttempts++;
            route.redirectedBy.add(owner);
            route.lastHint = newOwner;
            visited = String.valueOf(route.redirectedBy);
            outcome.settled = true;
            if (contradictory) {
                buf.lock.lock();
                try {
                    requeueFront(buf, writes);
                    // Pausada até a resposta do líder, como numa reabertura (reopenAsync).
                    buf.queue.defer(seriesKey, Long.MAX_VALUE);
                } finally { buf.lock.unlock(); }
                if (!route.ownerLookupPending) {
                    route.ownerLookupPending = true;
                    lookup = true;
                }
                delayMs = 0L;
            } else if (refusal != null && route.writerEpoch > 0) {
                // D9: sem write.fencing no dono novo, a rota com epoch vira terminal em vez de seguir sem cerca.
                refused = refuseRedirectLocked(route, newOwner, refusal);
                refusedEpoch = route.writerEpoch;
                samplesFailedCount.add(writes.size());
                retire = failFenceWrites(route, writes.size(), refused.getMessage(), SeriesStatus.ERROR);
                delayMs = 0L;
            } else {
                // Publish the new route only after its older writes are queued. New
                // admissions (including callers with a stale owner) cannot overtake them.
                delayMs = rerouteLocked(route, buf, seriesKey, writes, newOwner,
                        retryPolicy.backoffFor(route.redirectAttempts).toMillis());
                placementLookup.noteOwner(seriesKey, newOwner);
                route.redirectPending = true;

            }
        } finally {
            route.lock.unlock();
        }
        if (contradictory) {
            redirectCyclesCount.increment();
            // Antes do log: a série está pausada até a resposta, e só a consulta a solta.
            if (lookup) {
                scheduleOwnerLookup(seriesKey);
            }
            logRetryRateLimited(seriesKey, SeriesStatus.WRONG_OWNER, "dicas de dono contraditórias ("
                    + visited + " → " + newOwner + "); consultando o líder");
            return;
        }
        if (refused != null) {
            warnUnfenced(newOwner, seriesKey, refusedEpoch, "REDIRECT");
            notifyFenceTerminal(route, writes.get(0).write(), refused, refusedEpoch);
            if (retire) {
                tryRemove(route);
            }
            // O resto do backlog da série falha no cliente no próximo lote (failFencedLocally).
            scheduleFlush(owner, buf);
            return;
        }
        try {
            if (routes.get(seriesKey) == route) notifyOwner(seriesKey, newOwner, route);
        } finally {
            route.lock.lock();
            try { route.redirectPending = false; route.progress.signalAll(); }
            finally { route.lock.unlock(); }
        }
        logRetryRateLimited(seriesKey, SeriesStatus.WRONG_OWNER, "novo dono informado: " + newOwner);
        // O dono novo tem seu próprio NodeBuffer, fora do drainLoop atual (que só itera o buffer de
        // `owner`) — sem acionar o flush dele aqui, as amostras reenfileiradas só seriam enviadas no
        // próximo tick (até batchMaxDelay depois). O atraso nunca é zero: dois nós que discordam sobre o
        // dono reenviariam um para o outro sem pausa; e cresce a cada salto do episódio.
        triggerRetryAfter(newOwner, Duration.ofMillis(delayMs));
    }

    /**
     * Uma dica de dono é contraditória quando aponta o próprio nó que respondeu, um nó que já redirecionou
     * a série neste episódio, diverge do dono que o líder confirmou neste episódio, ou chega depois de
     * {@value #MAX_REDIRECT_HOPS} saltos. Chamado sob {@code route.lock}.
     */
    private static boolean isContradictory(SeriesRoute route, String owner, String newOwner) {
        return newOwner.equals(owner)
                || route.redirectedBy.contains(newOwner)
                || (route.confirmedOwner != null && !newOwner.equals(route.confirmedOwner))
                || route.redirectAttempts >= MAX_REDIRECT_HOPS;
    }

    /**
     * Move a série de {@code fromBuf} para o buffer de {@code newOwner} (que deve ser outro nó): primeiro
     * {@code frontWrites}, depois todo o backlog da série que ainda estava em {@code fromBuf}, na ordem. O
     * buffer de destino herda as tentativas da série (o backoff de {@code MIGRATING}/reabertura não zera a
     * cada salto) e a pausa por {@code delayMs} ({@code < 0}: backoff por série de {@code MIGRATING}).
     * Só então publica a rota nova. Chamado sob {@code route.lock}; devolve o atraso aplicado.
     */
    private long rerouteLocked(SeriesRoute route, NodeBuffer fromBuf, String seriesKey, List<Pending> frontWrites,
            String newOwner, long delayMs) {
        return placeLocked(route, extractSeriesFrom(fromBuf, seriesKey), seriesKey, frontWrites, newOwner, delayMs);
    }

    /**
     * Segunda metade de {@link #rerouteLocked}: põe em {@code newOwner} as escritas já retiradas do dono anterior e
     * publica a rota nova. Nenhum {@code buf.lock} pode estar tomado ao entrar. Chamado sob {@code route.lock}.
     */
    private long placeLocked(SeriesRoute route, Extracted extracted, String seriesKey, List<Pending> frontWrites,
            String newOwner, long delayMs) {
        List<Pending> reordered = new ArrayList<>(frontWrites.size() + extracted.writes().size());
        reordered.addAll(frontWrites);
        reordered.addAll(extracted.writes());
        NodeBuffer target = buffers.computeIfAbsent(newOwner, NodeBuffer::new);
        long applied;
        target.lock.lock();
        try {
            requeueFront(target, reordered);
            target.queue.carryAttempts(seriesKey, extracted.attempts());
            applied = deferSeries(target, seriesKey, delayMs);
        } finally { target.lock.unlock(); }
        route.owner = newOwner;
        route.destinations.add(newOwner);
        applySpillPauseLocked(route, target, newOwner);
        return applied;
    }

    /**
     * Redirecionamento com amostras da série no spill de outro nó (D20): a série fica pausada no dono novo por
     * identidade ({@code route.spillPause}) até o spill dela zerar, e entra nas séries redirecionadas do spill, que a
     * varredura atende com o nó do spill parado. De volta ao nó do spill, a pausa não é necessária (a memória dele
     * vem antes do spill). Chamado sob {@code route.lock}.
     */
    private void applySpillPauseLocked(SeriesRoute route, NodeBuffer target, String newOwner) {
        if (spillSettings == null || route.spilledPending == 0) {
            return;
        }
        NodeBuffer spillBuf = buffers.get(route.spillNode);
        // A pausa anterior saiu do buffer de origem junto com a série (extract); só falta o registro dela.
        forgetSpillPauseLocked(route);
        if (newOwner.equals(route.spillNode)) {
            if (spillBuf != null) {
                spillBuf.pausedRoutes.remove(route);
            }
            return;
        }
        target.lock.lock();
        try {
            route.spillPause = target.queue.pause(route.key, Long.MAX_VALUE);
            route.spillPauseBuf = target;
            target.spillPauses.put(route, route.spillPause);
        } finally {
            target.lock.unlock();
        }
        if (spillBuf != null) {
            spillBuf.pausedRoutes.add(route);
            spillBuf.lock.lock();
            try {
                if (spillBuf.spill != null) {
                    spillBuf.spill.signalWorkLocked();
                }
            } finally {
                spillBuf.lock.unlock();
            }
        }
    }

    /**
     * Desfaz, por identidade, as pausas de spill aplicadas em {@code dest} (K1): o prefixo pausado de cada série é o
     * mais antigo das pendentes dela (invariante de {@link #enteredMemoryLocked}), então sair antes do resto não
     * inverte a ordem. Sob {@code dest.lock}; devolve {@code true} se havia pausa.
     */
    private boolean releaseSpillPausesLocked(NodeBuffer dest) {
        if (dest.spillPauses.isEmpty()) {
            return false;
        }
        for (Map.Entry<SeriesRoute, PendingWrites.Delay> entry : dest.spillPauses.entrySet()) {
            dest.queue.resume(entry.getKey().key, entry.getValue());
        }
        dest.spillPauses.clear();
        spillPausesReleased.increment();
        return true;
    }

    /**
     * Liberação K1 sem depender de entrega (A1): a cada tick, um buffer com pausas de spill e com a memória na metade
     * ou acima, ou em backoff de transporte, solta os prefixos pausados. Sem isso, um destino saudável com a memória
     * tomada só por prefixos pausados (de spills que não reabastecem nem varrem) não drenaria, e o próprio
     * reabastecimento dele (que pede memória abaixo da metade) e a saída do backoff (que pede um envio) também não
     * aconteceriam. Abaixo da metade e drenando, a pausa fica: ali ela não custa nada. Chamado pelo {@code tickLoop};
     * visível ao pacote para os testes.
     */
    void releaseStuckSpillPauses() {
        if (spillSettings == null || spillDrainHeld) {
            return;
        }
        for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
            NodeBuffer buf = entry.getValue();
            boolean released;
            buf.lock.lock();
            try {
                released = !buf.spillPauses.isEmpty()
                        && (buf.queue.size() * 2L >= capacityOf(buf) || buf.isRateFrozen())
                        && releaseSpillPausesLocked(buf);
            } finally {
                buf.lock.unlock();
            }
            if (released) {
                scheduleFlush(entry.getKey(), buf);
            }
        }
    }

    /**
     * Reavalia quais nós estão parados ({@link NodeBuffer#refreshStalled}); chamado a cada tick. Visível ao pacote para
     * os testes.
     */
    void refreshStalledNodes() {
        if (spillSettings == null) {
            return;
        }
        long now = clock.millis();
        for (NodeBuffer buf : buffers.values()) {
            buf.refreshStalled(now, Math.max(1L, Math.min(batchMaxSamples, capacityOf(buf) / 2)));
        }
    }

    /** O nó está parado para o spill ({@link NodeBuffer#refreshStalled}) — visível para testes. */
    boolean nodeStalled(String node) {
        NodeBuffer buf = buffers.get(node);
        return buf != null && buf.stalled;
    }

    /**
     * A rota saiu do mapa (troca de geração): deixa de contar como redirecionada no spill, e o que ela tem lá só espera
     * o descarte. Sob {@code route.lock}.
     */
    private void forgetSpillRedirect(SeriesRoute route) {
        if (route.spillNode != null) {
            NodeBuffer spillBuf = buffers.get(route.spillNode);
            if (spillBuf != null) {
                spillBuf.pausedRoutes.remove(route);
                spillBuf.detachedRoutes.add(route);
            }
        }
        forgetSpillPauseLocked(route);
    }

    /**
     * Desfaz a pausa de spill da rota, se ela ainda for a pausa da chave no buffer (por identidade: a pausa de outra
     * rota ou geração da mesma série fica), e tira o registro dela. Sob {@code route.lock}; toma o lock do buffer.
     */
    private void forgetSpillPauseLocked(SeriesRoute route) {
        NodeBuffer pauseBuf = route.spillPauseBuf;
        if (pauseBuf != null) {
            pauseBuf.lock.lock();
            try {
                pauseBuf.queue.resume(route.key, route.spillPause);
                pauseBuf.spillPauses.remove(route, route.spillPause);
            } finally {
                pauseBuf.lock.unlock();
            }
        }
        route.spillPause = null;
        route.spillPauseBuf = null;
    }

    /**
     * Ponto único de movimento de uma série para um dono descoberto sem resposta do atual: rodada de nó inalcançável,
     * consulta do handle ao líder ou {@code OPEN} aceito em outro nó.
     *
     * <p>Sai do dono da rota no momento, e não daquele sobre o qual se perguntou: a série pode ter mudado de nó com a
     * consulta em curso. Confere e retira num só hold do buffer dele: fora de voo, as amostras saem dali e, com aquele
     * lock já solto, entram na frente do buffer de {@code to}; em voo, nada muda de lugar e o movimento fica anotado em
     * {@link NodeBuffer#pendingMoves}, no lugar de um anterior. Uma pausa da série no buffer de origem (reabertura ou
     * {@code MIGRATING}) some com a retirada.</p>
     *
     * <p>Uma resposta do líder só é aceita se {@code ask} não for anterior à última aceita pela rota
     * ({@code leaderAsk}); isso vale também na hora de aplicar um movimento anotado, então uma resposta mais nova o
     * cancela, inclusive a que confirma o dono atual, que não move nada. Um {@code OPEN} aceito, além disso, não
     * contraria o dono confirmado pelo líder nem uma consulta do #177 em curso. Fora de qualquer lock; o chamador agenda
     * o flush de {@code to}.</p>
     */
    private MoveOutcome moveToOwner(SeriesRoute route, String to, NgrrdClusterException refusal, long ask,
            boolean byLeader) {
        String from;
        NgrrdClusterException refused = null;
        long refusedEpoch = 0L;
        boolean retire = false;
        route.lock.lock();
        try {
            if (!isCurrent(route) || ask < route.leaderAsk) {
                return MoveOutcome.KEPT;
            }
            from = route.owner;
            if (to.equals(from)) {
                if (byLeader) {
                    route.leaderAsk = ask;
                    if (route.confirmedOwner != null) {
                        route.confirmedOwner = to;
                    }
                }
                return MoveOutcome.KEPT;
            }
            if (drained || route.redirectPending || route.fenceCode != null) {
                return MoveOutcome.KEPT;
            }
            if (!byLeader && (route.ownerLookupPending
                    || (route.confirmedOwner != null && !route.confirmedOwner.equals(to)))) {
                return MoveOutcome.KEPT;
            }
            NodeBuffer fromBuf = buffers.computeIfAbsent(from, NodeBuffer::new);
            boolean refusing = refusal != null && route.writerEpoch > 0;
            Extracted extracted = null;
            fromBuf.lock.lock();
            try {
                if (fromBuf.inFlightKeys.contains(route.key)) {
                    PendingMove noted = fromBuf.pendingMoves.get(route);
                    if (!byLeader && noted != null && noted.byLeader()) {
                        return MoveOutcome.KEPT;
                    }
                    fromBuf.pendingMoves.put(route, new PendingMove(route, to, refusal, ask, byLeader));
                    if (byLeader) {
                        route.leaderAsk = ask;
                    }
                    return MoveOutcome.NOTED;
                }
                if (!refusing) {
                    extracted = fromBuf.queue.extract(route.key);
                }
                // Também sem amostra retirada: um escritor desta série pode estar esperando vaga aqui.
                fromBuf.notFull.signalAll();
            } finally {
                fromBuf.lock.unlock();
            }
            if (byLeader) {
                route.leaderAsk = ask;
            }
            if (refusing) {
                // D9: sem write.fencing no dono novo, a rota com epoch vira terminal; o backlog falha no cliente.
                refused = refuseRedirectLocked(route, to, refusal);
                refusedEpoch = route.writerEpoch;
            } else {
                if (byLeader) {
                    route.confirmedOwner = to;
                    route.redirectedBy.clear();
                    // A consulta do #177 em curso esperava justamente por esta resposta.
                    route.ownerLookupPending = false;
                }
                placeLocked(route, extracted, route.key, List.of(), to, 0L);
                notifyOwner(route.key, to, route);
                // A consulta do #177 encerrada acima podia ser o que segurava no mapa uma rota já sem holder nem escrita.
                retire = retirable(route);
            }
        } finally {
            route.lock.unlock();
        }
        if (refused == null) {
            if (retire) {
                tryRemove(route);
            }
            return MoveOutcome.MOVED;
        }
        warnUnfenced(to, route.key, refusedEpoch, "REDIRECT");
        notifyFenceTerminal(route, new SeriesWrite(route.key, null, 0L, 0d, route.generation), refused, refusedEpoch);
        scheduleFlush(from, buffers.get(from));
        return MoveOutcome.REFUSED;
    }

    /** {@link #noteWithoutOwnerLocked} numa rota da geração {@code generation}. */
    private void noteWithoutOwner(SeriesRoute route, String generation, long ask) {
        route.lock.lock();
        try {
            if (isCurrent(route) && Objects.equals(route.generation, generation)) {
                noteWithoutOwnerLocked(route, ask);
            }
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * O líder respondeu, na consulta {@code ask}, sem um dono {@code ACTIVE}: a série está migrando, ou ele não a
     * conhece. Não move nada, mas é a palavra mais nova dele: cancela um movimento anotado por uma consulta anterior, e
     * o dono confirmado antes deixa de valer. Também a origem da migração, que deixa de ser o dono na virada: fixá-la
     * faria a dica do dono novo, dada por ela, parecer contraditória. Sob {@code route.lock}.
     */
    private static void noteWithoutOwnerLocked(SeriesRoute route, long ask) {
        if (ask < route.leaderAsk) {
            return;
        }
        route.leaderAsk = ask;
        route.confirmedOwner = null;
    }

    /**
     * Dono informado pelo líder a um handle. Não bloqueia: se for preciso conferir {@code write.fencing} do dono novo, o
     * que pode esperar por uma leitura no líder, a conferência é feita numa thread à parte, que leva a série quando
     * terminar ({@link #followAfterFencingCheck}).
     */
    private void followLeaderOwner(String seriesKey, String generation, String owner, long ask) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return;
        }
        if (needsFencingCheck(route, owner) && !knownToFence(owner)) {
            followAfterFencingCheck(owner, List.of(new OwnerAnswer(route, generation, ask, null)));
        } else {
            followKnownOwner(route, generation, owner, ask, true);
        }
    }

    /**
     * Leva as séries de {@code answers} para {@code owner} depois de conferir {@code write.fencing} dele numa thread à
     * parte; volta na hora. O número de ordem de cada resposta resolve o que chegar nesse meio tempo.
     *
     * <p>Há no máximo uma conferência em curso por destino, em {@link #ownerFencingChecks}: quem chega durante ela,
     * leitura ou rodada, só acrescenta as suas séries, uma entrada por série. Com o destino sem responder, as threads
     * presas não passam do número de nós, por mais leituras que cheguem, e as séries de outros destinos seguem.</p>
     */
    private void followAfterFencingCheck(String owner, Collection<OwnerAnswer> answers) {
        OwnerFencingCheck check = ownerFencingChecks.compute(owner, (ignored, current) -> {
            OwnerFencingCheck joined = current != null ? current : new OwnerFencingCheck();
            for (OwnerAnswer answer : answers) {
                joined.waiting.merge(answer.route().key, answer,
                        (known, late) -> late.ask() > known.ask() ? late : known);
            }
            return joined;
        });
        if (!check.started.compareAndSet(false, true)) {
            return;
        }
        try {
            ownerRoundPool.execute(() -> runOwnerFencingCheck(owner, check));
        } catch (RejectedExecutionException shutDown) {
            // Dispatcher fechado: não há mais escrita a levar.
            ownerFencingChecks.remove(owner, check);
        }
    }

    /**
     * Confere {@code write.fencing} de {@code owner} uma vez, por no máximo {@link #OWNER_LOOKUP_MAX_WAIT} e o que resta
     * do fechamento, e leva para ele todas as séries que esperavam por isso. Sai do mapa antes de ler {@code waiting}:
     * quem chega a partir daí inicia outra.
     */
    private void runOwnerFencingCheck(String owner, OwnerFencingCheck check) {
        NgrrdClusterException refusal;
        try {
            refusal = checkFencing(owner, fencingWait(OWNER_LOOKUP_MAX_WAIT.toMillis())).refusal();
        } finally {
            ownerFencingChecks.remove(owner, check);
        }
        boolean moved = false;
        // Por nó das rodadas: as séries movidas e as recusadas.
        Map<String, int[]> roundMoves = new HashMap<>();
        for (OwnerAnswer answer : check.waiting.values()) {
            try {
                SeriesRoute route = answer.route();
                if (!isCurrentGeneration(route, answer.generation())) {
                    continue;
                }
                // A recusa só vale para quem ainda tem época e ainda está em outro nó.
                NgrrdClusterException applied = needsFencingCheck(route, owner) ? refusal : null;
                MoveOutcome outcome = moveToOwner(route, owner, applied, answer.ask(), true);
                moved |= outcome == MoveOutcome.MOVED;
                if (answer.roundNode() != null
                        && (outcome == MoveOutcome.MOVED || outcome == MoveOutcome.REFUSED)) {
                    roundMoves.computeIfAbsent(answer.roundNode(), ignored -> new int[2])
                            [outcome == MoveOutcome.MOVED ? 0 : 1]++;
                }
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, e, () -> "Falha ao levar as escritas de " + answer.route().key + " para "
                        + owner);
            }
        }
        if (moved) {
            scheduleFlush(owner, buffers.get(owner));
        }
        roundMoves.forEach((node, counts) -> logMoves(node, counts[0], counts[1]));
    }

    /** Conferência de {@code write.fencing} de um dono informado pelo líder, com as séries que esperam por ela. */
    private static final class OwnerFencingCheck {
        /** Resposta mais nova de cada série. Só muda dentro do {@code compute} do mapa; depois de sair dele, não muda. */
        private final Map<String, OwnerAnswer> waiting = new HashMap<>();
        private final AtomicBoolean started = new AtomicBoolean(false);
    }

    /**
     * O líder informou o dono da série na consulta {@code ask}.
     *
     * @param roundNode nó da rodada que perguntou, para o log; {@code null} se quem perguntou foi um handle
     */
    private record OwnerAnswer(SeriesRoute route, String generation, long ask, String roundNode) { }

    /** A rota tem época e {@code owner} é outro nó: movê-la exige conferir {@code write.fencing} dele. */
    private static boolean needsFencingCheck(SeriesRoute route, String owner) {
        route.lock.lock();
        try {
            return route.writerEpoch > 0 && !owner.equals(route.owner);
        } finally {
            route.lock.unlock();
        }
    }

    private boolean isCurrentGeneration(SeriesRoute route, String generation) {
        route.lock.lock();
        try {
            return isCurrent(route) && Objects.equals(route.generation, generation);
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * Dono descoberto pelo handle ({@link OwnerReachability}), sem conferência da cerca a fazer: leva as escritas
     * pendentes da série para ele, se for outro.
     */
    private void followKnownOwner(SeriesRoute route, String generation, String owner, long ask, boolean byLeader) {
        if (isCurrentGeneration(route, generation)
                && moveToOwner(route, owner, null, ask, byLeader) == MoveOutcome.MOVED) {
            scheduleFlush(owner, buffers.get(owner));
        }
    }

    /**
     * Envio sem resposta: conta a falha e decide se o nó passa a inalcançável. Duas falhas seguidas com
     * {@link OwnerRoundTiming#failingForMs} de falha contínua; estouro de prazo ou cliente fechando, já na primeira.
     */
    private void noteSendFailure(String node, NodeBuffer buf, Throwable failure) {
        long now = clock.millis();
        boolean timeout = failure instanceof NgrrdClusterException e && e.code() == ErrorCode.TIMEOUT;
        boolean started = false;
        buf.lock.lock();
        try {
            if (buf.consecutiveFailures++ == 0) {
                buf.failingSinceMs = now;
            }
            if (!buf.unreachable && (timeout || closing || (buf.consecutiveFailures >= 2
                    && now - buf.failingSinceMs >= ownerRoundTiming.failingForMs()))) {
                startEpisodeLocked(buf, now);
                started = true;
            }
        } finally {
            buf.lock.unlock();
        }
        if (started) {
            LOGGER.info("NGRRD_CLIENT_OWNER_UNREACHABLE nó=" + node + " pendentes=" + pendingSamples(buf)
                    + "; consultando o líder sobre o dono das séries com escrita pendente");
        }
        startOwnerRounds();
    }

    /**
     * Início de um episódio de nó inalcançável. O intervalo mínimo entre rodadas do mesmo nó vale também entre dois
     * episódios: um líder que alternasse o dono a cada resposta não vira um laço rápido de ida e volta. Sob
     * {@code buf.lock}.
     */
    private void startEpisodeLocked(NodeBuffer buf, long now) {
        OwnerRoundTiming timing = ownerRoundTiming;
        buf.unreachableEpisode = unreachableEpisodes.incrementAndGet();
        buf.ownerRounds = 0;
        // No fechamento não há atraso a espalhar: o orçamento é curto.
        long firstRoundAtMs = closing ? now
                : now + ThreadLocalRandom.current().nextLong(timing.firstDelayMaxMs() + 1);
        buf.firstRoundAtMs = Math.max(firstRoundAtMs, buf.lastRoundEndMs + timing.minGapMs());
        buf.unreachable = true;
    }

    /**
     * Zera as falhas seguidas e o episódio; devolve {@code true} se o nó estava inalcançável. Sob {@code buf.lock}.
     */
    private static boolean endEpisodeLocked(NodeBuffer buf) {
        boolean ended = buf.unreachable;
        buf.unreachable = false;
        buf.consecutiveFailures = 0;
        return ended;
    }

    private static boolean endEpisode(NodeBuffer buf) {
        buf.lock.lock();
        try {
            return endEpisodeLocked(buf);
        } finally {
            buf.lock.unlock();
        }
    }

    /**
     * O cliente começou a fechar, com {@code budget} de orçamento total: chamado antes de os handles fecharem, para as
     * séries de um nó desligado seguirem para o dono novo enquanto o {@code flush} de cada handle ainda espera por elas.
     * Um nó com envio falhando já conta como inalcançável, a próxima rodada de cada um sai sem atraso, e nenhuma
     * consulta passa do prazo. Idempotente; uma chamada posterior só encurta o prazo.
     */
    void beginClosing(Duration budget) {
        long now = clock.millis();
        closeDeadlineMs = Math.min(closeDeadlineMs, now + Math.max(0L, budget.toMillis()));
        boolean first = !closing;
        closing = true;
        if (first) {
            for (NodeBuffer buf : buffers.values()) {
                buf.lock.lock();
                try {
                    if (!buf.unreachable) {
                        if (buf.consecutiveFailures == 0) {
                            continue;
                        }
                        startEpisodeLocked(buf, now);
                    }
                    // Uma vez por fechamento, sem esperar nem o intervalo desde a rodada anterior.
                    buf.ownerRounds = 0;
                    buf.firstRoundAtMs = now;
                } finally {
                    buf.lock.unlock();
                }
            }
        }
        startOwnerRounds();
    }

    /** O nó está inalcançável e é hora da próxima rodada dele. */
    private boolean ownerRoundDue(NodeBuffer buf) {
        if (!buf.unreachable) {
            return false;
        }
        long now = clock.millis();
        if (buf.ownerRounds == 0) {
            return now >= buf.firstRoundAtMs;
        }
        OwnerRoundTiming timing = ownerRoundTiming;
        long gap = buf.maintenance && !closing ? timing.maintenanceGapMs() : timing.minGapMs();
        return now - buf.lastRoundEndMs >= gap;
    }

    /**
     * Inicia a tarefa das rodadas se algum nó inalcançável estiver na hora. Chamado pelo tick, pelo laço do
     * {@code close()} e a cada falha de envio: o ritmo é o do relógio, porque com perda de pacotes uma falha só aparece
     * a cada {@code requestTimeout}. Não bloqueia.
     */
    private void startOwnerRounds() {
        boolean due = false;
        for (NodeBuffer buf : buffers.values()) {
            if (ownerRoundDue(buf)) {
                due = true;
                break;
            }
        }
        if (!due || !ownerRoundRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            ownerRoundPool.execute(this::runOwnerRounds);
        } catch (RejectedExecutionException shutDown) {
            ownerRoundRunning.set(false);
        }
    }

    private void runOwnerRounds() {
        try {
            boolean ran;
            do {
                ran = false;
                for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
                    if (ownerRoundPool.isShutdown()) {
                        return;
                    }
                    if (ownerRoundDue(entry.getValue())) {
                        runOwnerRound(entry.getKey(), entry.getValue());
                        ran = true;
                    }
                }
            } while (ran);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha numa rodada de consulta de donos ao líder", e);
        } finally {
            ownerRoundRunning.set(false);
        }
    }

    /**
     * Uma rodada: pergunta ao líder pelas séries com escrita pendente em {@code node}, as que esperam há mais tempo
     * primeiro. Até {@value #OWNER_ROUND_PAGES} páginas enquanto nada mudou de dono; com alguma mudança, segue até
     * acabar. Uma página que falha encerra a rodada, e as anteriores já foram aplicadas. Sem nenhuma pendência para o
     * nó, encerra o episódio.
     */
    private void runOwnerRound(String node, NodeBuffer buf) {
        long episode = buf.unreachableEpisode;
        boolean startedClosing = closing;
        try {
            List<SeriesRoute> due = new ArrayList<>();
            if (!collectOwnerQuestions(node, episode, due)) {
                if (endEpisode(buf)) {
                    LOGGER.info("NGRRD_CLIENT_OWNER_UNREACHABLE_END nó=" + node + " sem escrita pendente");
                }
                if (buf.maintenanceHeld.compareAndSet(true, false)) {
                    // Nada mais está retido por esse nó: as séries dele seguiram para outro dono.
                    LOGGER.info("NGRRD_CLIENT_NODE_MAINTENANCE_END nó=" + node);
                }
                return;
            }
            boolean untilDone = false;
            int pageSize = ownerRoundPageSize;
            for (int start = 0, pages = 0; start < due.size(); start += pageSize, pages++) {
                if ((pages >= OWNER_ROUND_PAGES && !untilDone) || !buf.unreachable
                        || buf.unreachableEpisode != episode || ownerRoundPool.isShutdown()) {
                    break;
                }
                int elsewhere = askOwners(node, buf, episode,
                        due.subList(start, Math.min(start + pageSize, due.size())));
                if (elsewhere < 0) {
                    break;
                }
                untilDone |= elsewhere > 0;
            }
        } finally {
            buf.lock.lock();
            try {
                buf.lastRoundEndMs = clock.millis();
                // Se o fechamento ou outro episódio começou no meio, a primeira rodada dele ainda está por sair.
                if (startedClosing == closing && buf.unreachableEpisode == episode) {
                    buf.ownerRounds++;
                }
            } finally {
                buf.lock.unlock();
            }
        }
    }

    /**
     * Junta em {@code due} as séries de {@code node} já na hora de perguntar, da pergunta mais antiga para a mais
     * recente. Entra toda rota com o dono {@code node} e escrita sem desfecho (na memória dele ou no spill de qualquer
     * nó) ou escritor esperando vaga. Devolve {@code false} se não há nenhuma, na hora ou não.
     */
    private boolean collectOwnerQuestions(String node, long episode, List<SeriesRoute> due) {
        boolean pending = false;
        long now = clock.millis();
        Map<SeriesRoute, Long> askedAt = new IdentityHashMap<>();
        for (SeriesRoute route : routes.values()) {
            route.lock.lock();
            try {
                if (!node.equals(route.owner) || !isCurrent(route) || route.fenceCode != null
                        || (route.submitted <= route.completed && route.waitingWriters == 0)) {
                    continue;
                }
                pending = true;
                boolean asked = route.askedEpisode == episode;
                if (!asked || closing || now - route.lastAskedMs >= route.askGapMs) {
                    askedAt.put(route, asked ? route.lastAskedMs : Long.MIN_VALUE);
                    due.add(route);
                }
            } finally {
                route.lock.unlock();
            }
        }
        due.sort(Comparator.comparingLong(askedAt::get));
        return pending;
    }

    /**
     * Pergunta ao líder o dono das séries de {@code page} e aplica a resposta. Devolve quantas têm outro dono (movidas,
     * com o movimento anotado ou à espera da conferência da cerca), ou {@code -1} se a página falhou, o prazo do
     * fechamento acabou ou o nó voltou a responder no meio: nesses casos nada é aplicado.
     */
    private int askOwners(String node, NodeBuffer buf, long episode, List<SeriesRoute> page) {
        long maxWaitMs = Math.min(OWNER_LOOKUP_MAX_WAIT.toMillis(), retryPolicy.timeout().toMillis());
        if (closing) {
            maxWaitMs = Math.min(maxWaitMs, closeDeadlineMs - clock.millis());
        }
        if (maxWaitMs <= 0) {
            return -1;
        }
        List<String> keys = new ArrayList<>(page.size());
        for (SeriesRoute route : page) {
            keys.add(route.key);
            noteAsked(route, episode);
        }
        long ask = leaderAsks.incrementAndGet();
        Map<String, SeriesPlacement> found;
        try {
            found = placementLookup.resolveExistingAtLeader(keys, Duration.ofMillis(maxWaitMs));
            if (found == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "consulta ao líder sem resposta");
            }
        } catch (RuntimeException e) {
            // Sem autoridade não há movimento: nem a última dica (lastHint) nem a réplica local decidem aqui.
            logOwnerRoundFailure(node, buf, page.size(), e);
            return -1;
        }
        if (!buf.unreachable || buf.unreachableEpisode != episode) {
            return -1;
        }
        return applyOwnerAnswers(node, page, found, ask);
    }

    /**
     * Aplica a resposta {@code found} da consulta {@code ask}; devolve quantas séries têm outro dono. Não espera pelas
     * conferências da cerca, que levam as séries delas depois ({@link #followAfterFencingCheck}): um destino que não
     * responde não segura a rodada, que é uma só para todos os nós.
     */
    private int applyOwnerAnswers(String node, List<SeriesRoute> page, Map<String, SeriesPlacement> found, long ask) {
        int moved = 0;
        int noted = 0;
        int checking = 0;
        int absent = 0;
        String absentExample = null;
        // D9: séries com época à espera da conferência de write.fencing, uma por destino por página.
        Map<String, List<OwnerAnswer>> toCheck = new HashMap<>();
        Set<String> destinations = new HashSet<>();
        for (SeriesRoute route : page) {
            SeriesPlacement placement = found.get(route.key);
            if (placement == null) {
                // Um líder recém-eleito e atrasado pode não conhecer uma série com imagem intacta: reabrir ou
                // descartar aqui perderia as amostras. Quem decide é o nó, quando voltar.
                absent++;
                absentExample = route.key;
                noteWithoutOwner(route, route.generation, ask);
                noteSameOwner(route);
                continue;
            }
            String owner = placement.ownerNodeId();
            if (placement.state() != PlacementState.ACTIVE) {
                noteWithoutOwner(route, route.generation, ask);
                continue;
            }
            // Contra o dono atual da rota, que pode já não ser o nó da página.
            if (needsFencingCheck(route, owner) && !knownToFence(owner)) {
                toCheck.computeIfAbsent(owner, ignored -> new ArrayList<>())
                        .add(new OwnerAnswer(route, route.generation, ask, node));
                if (node.equals(owner)) {
                    noteSameOwner(route);
                } else {
                    checking++;
                }
                continue;
            }
            MoveOutcome outcome = moveToOwner(route, owner, null, ask, true);
            if (outcome == MoveOutcome.MOVED) {
                destinations.add(owner);
            }
            if (node.equals(owner)) {
                // Nada saiu do nó da página; se a série tinha saído dele com a consulta em curso, ela voltou.
                noteSameOwner(route);
                continue;
            }
            switch (outcome) {
                case MOVED -> moved++;
                // Contada só quando sair de fato, no fim do lote em voo (applyPendingMoves).
                case NOTED -> noted++;
                // REFUSED não acontece sem recusa a aplicar: ela sai da conferência à parte.
                case REFUSED, KEPT -> { }
            }
        }
        for (String destination : destinations) {
            scheduleFlush(destination, buffers.get(destination));
        }
        toCheck.forEach(this::followAfterFencingCheck);
        logMoves(node, moved, 0);
        if (absent > 0 && allowLog(lastOwnerRoundAbsentLogMs)) {
            LOGGER.warning("NGRRD_CLIENT_OWNER_ABSENT nó=" + node + " séries=" + absent + " exemplo=" + absentExample
                    + ": o líder não conhece a série; as escritas ficam retidas até o nó voltar ou o cliente fechar");
        }
        return moved + noted + checking;
    }

    private void noteAsked(SeriesRoute route, long episode) {
        route.lock.lock();
        try {
            if (route.askedEpisode != episode) {
                route.askedEpisode = episode;
                route.sameOwnerAnswers = 0;
            }
            route.lastAskedMs = clock.millis();
            route.askGapMs = ownerRoundTiming.minGapMs();
        } finally {
            route.lock.unlock();
        }
    }

    /** O dono da série não mudou: o intervalo até a próxima pergunta dobra, até o teto, com ±20%. */
    private void noteSameOwner(SeriesRoute route) {
        OwnerRoundTiming timing = ownerRoundTiming;
        double jitter = ThreadLocalRandom.current().nextDouble(0.8, 1.2);
        route.lock.lock();
        try {
            long gap = Math.min(timing.maxGapMs(), timing.minGapMs() << Math.min(route.sameOwnerAnswers, 20));
            route.sameOwnerAnswers++;
            route.askGapMs = (long) (gap * jitter);
        } finally {
            route.lock.unlock();
        }
    }

    /** WARNING com taxa limitada; {@code FINE} com o nó em manutenção, em que a parada é esperada. */
    private void logOwnerRoundFailure(String node, NodeBuffer buf, int seriesCount, RuntimeException failure) {
        if (!buf.maintenance && allowLog(lastOwnerRoundFailureLogMs)) {
            LOGGER.warning("Falha ao consultar no líder o dono de " + seriesCount + " série(s) de " + node
                    + ", que não responde; as escritas ficam nele e a consulta se repete: " + failure);
        }
        LOGGER.log(Level.FINE, "Falha na consulta de donos ao líder", failure);
    }

    /** Taxa limitada a um log a cada {@value #RETRY_LOG_INTERVAL_MS} ms por {@code lastLogMs}. */
    private boolean allowLog(AtomicLong lastLogMs) {
        long now = clock.millis();
        long last = lastLogMs.get();
        return (last == Long.MIN_VALUE || now - last >= RETRY_LOG_INTERVAL_MS) && lastLogMs.compareAndSet(last, now);
    }

    /** Enfileira {@code seriesKey} para a consulta coalescida ao líder e garante uma tarefa de consulta ativa. */
    private void scheduleOwnerLookup(String seriesKey) {
        ownerLookupQueue.add(seriesKey);
        startOwnerLookupTask();
    }

    private void startOwnerLookupTask() {
        if (!ownerLookupRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            ownerLookupPool.execute(this::runOwnerLookups);
        } catch (RejectedExecutionException closing) {
            ownerLookupRunning.set(false);
            for (String seriesKey; (seriesKey = ownerLookupQueue.poll()) != null; ) {
                releaseWithoutLookup(seriesKey);
            }
        }
    }

    private void runOwnerLookups() {
        try {
            for (;;) {
                Set<String> keys = new LinkedHashSet<>();
                for (String seriesKey; (seriesKey = ownerLookupQueue.poll()) != null; ) {
                    keys.add(seriesKey);
                }
                if (keys.isEmpty()) {
                    return;
                }
                resolveOwnersAtLeader(keys);
            }
        } finally {
            ownerLookupRunning.set(false);
            // Uma chave enfileirada entre o último poll e o set(false) não pode ficar órfã.
            if (!ownerLookupQueue.isEmpty()) {
                startOwnerLookupTask();
            }
        }
    }

    /**
     * Uma consulta ao líder para o lote; cada série recebe o desfecho, inclusive quando a consulta falha —
     * também por um {@link Error}: as séries drenadas da fila são liberadas antes de o {@code Error} ser
     * relançado, senão ficariam pausadas ({@code Long.MAX_VALUE}) para sempre.
     */
    private void resolveOwnersAtLeader(Set<String> keys) {
        Duration maxWait = OWNER_LOOKUP_MAX_WAIT.compareTo(retryPolicy.timeout()) < 0
                ? OWNER_LOOKUP_MAX_WAIT : retryPolicy.timeout();
        Map<String, SeriesPlacement> found = null;
        Throwable failure = null;
        Map<String, SeriesRoute> expectedRoutes = new HashMap<>();
        for (String key : keys) expectedRoutes.put(key, routes.get(key));
        ownerLookupsCount.increment();
        long ask = leaderAsks.incrementAndGet();
        try {
            found = placementLookup.resolveExistingAtLeader(keys, maxWait);
            if (found == null) {
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "consulta ao líder sem resposta");
            }
        } catch (Throwable e) {
            failure = e;
            logOwnerLookupFailure(keys.size(), e);
        }
        Error error = failure instanceof Error lookupError ? lookupError : null;
        for (String seriesKey : keys) {
            try {
                applyOwnerLookup(seriesKey, found, failure, expectedRoutes.get(seriesKey), ask);
            } catch (Throwable e) {
                LOGGER.log(Level.WARNING, "Falha ao aplicar o dono confirmado pelo líder para " + seriesKey, e);
                if (error == null && e instanceof Error applyError) {
                    error = applyError;
                }
            }
        }
        if (error != null) {
            throw error;
        }
    }

    /**
     * WARNING no máximo uma vez a cada {@value #RETRY_LOG_INTERVAL_MS} ms para todo o dispatcher (um líder
     * sem {@code catalog.lookup} faria cada contradição falhar); a pilha só em FINE.
     */
    private void logOwnerLookupFailure(int seriesCount, Throwable failure) {
        if (allowLog(lastOwnerLookupFailureLogMs)) {
            LOGGER.warning("Falha ao confirmar no líder o dono de " + seriesCount + " série(s) com dicas de"
                    + " WRONG_OWNER contraditórias; seguindo o último dono confirmado ou, sem ele, a última dica, com"
                    + " backoff: " + failure);
        }
        LOGGER.log(Level.FINE, "Falha na consulta de dono ao líder", failure);
    }

    /**
     * Aplica a resposta do líder a uma série pausada por dicas contraditórias: {@code ACTIVE(X)} reroteia
     * para X e fixa X como dono confirmado do episódio; {@code MIGRATING} vai para a origem com o backoff
     * de {@code MIGRATING}; ausente invalida o placement e reabre. Falha da consulta, sempre com o backoff por
     * série ({@link #ownerWithoutLeader}): se o líder já confirmou um dono neste episódio, a série fica nele, porque a
     * dica de um nó com a réplica atrasada não vence a palavra do líder; sem dono confirmado, segue a última dica
     * recebida, porque ficar no nó que deu a dica contraditória prenderia a série ali para sempre se ele não for o dono
     * (ex.: o dono real com réplica atrasada, que depois se atualiza). Cada nova contradição volta a consultar o líder,
     * que desempata assim que responder.
     * Se a rota já aceitou a resposta de uma consulta posterior a {@code ask}, esta não decide nada: a série só volta a
     * ficar pronta no dono atual, com backoff. Depois do descarte final do {@code close()}, não faz nada além de
     * liberar a flag de consulta.
     */
    private void applyOwnerLookup(String seriesKey, Map<String, SeriesPlacement> found, Throwable failure,
            SeriesRoute route, long ask) {
        if (route == null) {
            return;
        }
        String flushOwner;
        NodeBuffer reopenBuf = null;
        long delayMs = 0L;
        String changedOwner = null;
        boolean retire;
        NgrrdClusterException refused = null;
        long refusedEpoch = 0L;
        String refusedOwner = null;
        // D9: a capacidade do dono que o redirecionamento vai seguir é conferida antes do route.lock.
        String candidate;
        String knownOwner;
        route.lock.lock();
        try {
            knownOwner = route.owner;
            SeriesPlacement confirmedPlacement = failure == null && found != null ? found.get(seriesKey) : null;
            candidate = failure != null ? ownerWithoutLeader(route)
                    : confirmedPlacement == null ? null : confirmedPlacement.ownerNodeId();
        } finally {
            route.lock.unlock();
        }
        NgrrdClusterException refusal = candidate == null ? null : fencingRefusal(route, knownOwner, candidate,
                fencingWait(Long.MAX_VALUE));
        route.lock.lock();
        try {
            if (route.detached || routes.get(seriesKey) != route || !route.ownerLookupPending) return;
            if (drained) {
                route.ownerLookupPending = false;
                return;
            }
            try {
                String current = route.owner;
                NodeBuffer currentBuf = buffers.computeIfAbsent(current, NodeBuffer::new);
                long backoffMs = retryPolicy.backoffFor(route.redirectAttempts).toMillis();
                SeriesPlacement placement = failure == null ? found.get(seriesKey) : null;
                flushOwner = current;
                String target = null;
                long targetDelay = 0L;
                if (failure != null) {
                    String fallback = ownerWithoutLeader(route);
                    if (fallback == null || fallback.equals(current)) {
                        delayMs = deferSeries(currentBuf, seriesKey, backoffMs);
                    } else {
                        target = fallback;
                        targetDelay = backoffMs;
                    }
                } else if (ask < route.leaderAsk) {
                    delayMs = deferSeries(currentBuf, seriesKey, backoffMs);
                } else if (placement == null) {
                    noteWithoutOwnerLocked(route, ask);
                    placementLookup.invalidate(seriesKey);
                    reopenBuf = currentBuf;
                } else if (placement.state() == PlacementState.ACTIVE) {
                    String confirmed = placement.ownerNodeId();
                    route.leaderAsk = ask;
                    route.confirmedOwner = confirmed;
                    route.redirectedBy.clear();
                    if (confirmed.equals(current)) {
                        delayMs = deferSeries(currentBuf, seriesKey, backoffMs);
                        flushOwner = confirmed;
                        changedOwner = confirmed;
                    } else {
                        target = confirmed;
                        targetDelay = backoffMs;
                    }
                } else {
                    // MIGRATING: a origem responde MIGRATING até o fim da cópia (backoff de MIGRATING por série).
                    String source = placement.ownerNodeId();
                    noteWithoutOwnerLocked(route, ask);
                    if (source.equals(current)) {
                        delayMs = deferSeries(currentBuf, seriesKey, -1);
                        flushOwner = source;
                        changedOwner = source;
                    } else {
                        target = source;
                        targetDelay = -1;
                    }
                }
                if (target != null) {
                    if (refusal != null && target.equals(candidate) && route.writerEpoch > 0) {
                        // D9: sem write.fencing no dono novo, a rota com epoch vira terminal; a série volta a ficar
                        // pronta no buffer atual para o backlog falhar no cliente.
                        refused = refuseRedirectLocked(route, target, refusal);
                        refusedEpoch = route.writerEpoch;
                        refusedOwner = target;
                        delayMs = deferSeries(currentBuf, seriesKey, 0);
                    } else {
                        delayMs = rerouteLocked(route, currentBuf, seriesKey, List.of(), target, targetDelay);
                        if (failure != null) {
                            placementLookup.noteOwner(seriesKey, target);
                        }
                        flushOwner = target;
                        changedOwner = target;
                    }
                }
            } catch (Throwable e) {
                // Nunca deixa a série pausada para sempre (Long.MAX_VALUE) por uma falha inesperada aqui.
                NodeBuffer buf = buffers.get(route.owner);
                if (buf != null) {
                    deferSeries(buf, seriesKey, -1);
                }
                throw e;
            } finally {
                route.ownerLookupPending = false;
            }
            retire = retirable(route);
            if (changedOwner != null) {
                notifyOwner(seriesKey, changedOwner, route);
            }
        } finally {
            route.lock.unlock();
        }
        if (refused != null) {
            warnUnfenced(refusedOwner, seriesKey, refusedEpoch, "REDIRECT");
            notifyFenceTerminal(route, new SeriesWrite(route.key, null, 0L, 0d, route.generation), refused,
                    refusedEpoch);
        }
        if (retire && tryRemove(route)) {
            // Sem escrita a reenviar: nada a reabrir nem a acordar para uma rota que saiu do mapa.
            return;
        }
        if (reopenBuf != null) {
            logRetryRateLimited(seriesKey, SeriesStatus.WRONG_OWNER, "líder não conhece a série — reabrindo");
            reopenAsync(flushOwner, reopenBuf, route, List.of());
        } else {
            triggerRetryAfter(flushOwner, Duration.ofMillis(delayMs));
        }
    }

    /**
     * Para onde vai a série quando a consulta ao líder falha: o dono que ele já confirmou neste episódio ou, sem
     * nenhum, a última dica de nó ({@code null} = nenhuma). Sob {@code route.lock}.
     */
    private static String ownerWithoutLeader(SeriesRoute route) {
        return route.confirmedOwner != null ? route.confirmedOwner : route.lastHint;
    }

    /** Fechamento em curso: libera a série pausada sem consulta, com o backoff de {@code MIGRATING}. */
    private void releaseWithoutLookup(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return;
        }
        boolean retire;
        route.lock.lock();
        try {
            route.ownerLookupPending = false;
            NodeBuffer buf = buffers.get(route.owner);
            if (buf != null) {
                deferSeries(buf, seriesKey, -1);
            }
            retire = retirable(route);
        } finally {
            route.lock.unlock();
        }
        if (retire) {
            tryRemove(route);
        }
    }

    // FIFO admission/rerouting ensures completions form a prefix of each series. A failed
    // prefix remains observable: a later checkpoint cannot certify those lost samples.
    // BARRIER: until restart (or a release that delivers it). MARKS: until a mark reports it.
    // Returns whether the route became retirable (phase 1); the caller removes it after releasing route.lock.
    private boolean completeWrites(SeriesRoute route, int count, String failure, SeriesStatus status) {
        boolean marksReady;
        boolean retire;
        route.lock.lock();
        try {
            route.advanceInOrder(count, failure == null ? null : status, marksMode, failure);
            if (failure == null) {
                // OK do dono: o episódio de redirecionamento (#177) terminou.
                route.resetRedirectEpisode();
            }
            marksReady = releaseWaiters(route);
            if (isIdle(route)) {
                synchronized (pendingLock) {
                    pendingRoutes.remove(route);
                }
            }
            // Failed routes stay indexed: subsequent successful writes cannot erase
            // an earlier failure and allow a Kafka commit to certify a lost prefix.
            route.progress.signalAll();
            retire = retirable(route);
        } finally {
            route.lock.unlock();
        }
        // Still possibly under the caller's route.lock (applyStatus): completion is asynchronous.
        if (marksReady) {
            scheduleMarkCompletion();
        }
        return retire;
    }

    /**
     * K4: falha final de {@code [from, to]}, sequências que não formam necessariamente o prefixo das pendentes (as
     * amostras do spill perdidas no disco, com as anteriores ainda em memória). A falha vai só para essas
     * sequências ({@code MARKS}: a faixa exata; {@code BARRIER}: a menor sequência com falha), e a conclusão fica
     * guardada fora de ordem até as anteriores concluírem, para nenhuma barreira ou marca anterior a {@code from}
     * se dar por alcançada antes da hora. Sob {@code route.lock}; devolve {@code true} se alguma marca ficou pronta.
     */
    private boolean failOutOfOrderLocked(SeriesRoute route, long from, long to, String failure) {
        if (from <= route.completed) {
            // Já contada (não acontece: só sequências ainda pendentes ficam no spill).
            return false;
        }
        if (marksMode) {
            route.recordFailure(from, to, SeriesStatus.ERROR);
        } else if (from < route.firstFailedSequence) {
            route.firstFailedSequence = from;
            route.failureMessage = failure;
            route.fenceOwnsFirstFailure = false;
        }
        route.doneAhead.put(from, to);
        route.absorbDoneAhead();
        boolean marksReady = releaseWaiters(route);
        if (isIdle(route)) {
            synchronized (pendingLock) {
                pendingRoutes.remove(route);
            }
        }
        route.progress.signalAll();
        return marksReady;
    }

    /**
     * Rota sem escrita em voo, sem amostra no spill (nem de geração substituída) e sem falha a reportar: fora do
     * índice de pendentes e candidata à remoção. {@code BARRIER}: uma falha
     * mantém a rota indexada para sempre; {@code MARKS}: até uma marca colhê-la. Chamado sob {@code route.lock}.
     */
    private boolean isIdle(SeriesRoute route) {
        return route.submitted == route.completed
                && route.spilledPending == 0
                && (marksMode ? route.unreportedFailures.isEmpty() : route.firstFailedSequence == Long.MAX_VALUE);
    }

    private static boolean isLifecycleTerminal(ErrorCode code) {
        return code == ErrorCode.SERIES_DELETED || code == ErrorCode.QUARANTINED;
    }

    /**
     * Libera os waiters cuja fronteira já foi alcançada, colhendo as falhas até cada fronteira. Chamado sob
     * {@code route.lock}; devolve {@code true} se alguma marca ficou pronta.
     */
    private static boolean releaseWaiters(SeriesRoute route) {
        boolean ready = false;
        while (!route.waiters.isEmpty() && route.waiters.peekFirst().boundary() <= route.completed) {
            MarkWaiter waiter = route.waiters.pollFirst();
            route.collectFailures(waiter.mark(), waiter.boundary());
            ready |= waiter.mark().release();
        }
        return ready;
    }

    /** Garante uma drenagem das marcas prontas, sem segurar lock (ver {@link #markCompletionPool}). */
    private void scheduleMarkCompletion() {
        if (!markCompletionRunning.compareAndSet(false, true)) {
            return;
        }
        try {
            markCompletionPool.execute(this::completeReadyMarks);
        } catch (RejectedExecutionException closing) {
            // close() conclui ou falha as marcas restantes em settleMarksOnClose().
            markCompletionRunning.set(false);
        }
    }

    private void completeReadyMarks() {
        try {
            for (Mark mark; (mark = pollReadyMark()) != null; ) {
                mark.complete();
            }
        } finally {
            markCompletionRunning.set(false);
            // A mark released between the last poll and set(false) cannot be left behind.
            if (peekReadyMark()) {
                scheduleMarkCompletion();
            }
        }
    }

    private Mark pollReadyMark() {
        markLock.lock();
        try {
            Mark head = openMarks.peekFirst();
            return head != null && head.released() ? openMarks.pollFirst() : null;
        } finally {
            markLock.unlock();
        }
    }

    private boolean peekReadyMark() {
        markLock.lock();
        try {
            Mark head = openMarks.peekFirst();
            return head != null && head.released();
        } finally {
            markLock.unlock();
        }
    }

    /**
     * Fim do dreno do {@code close()}: conclui, em ordem, as marcas já liberadas e falha, a partir da primeira
     * não liberada, todas as seguintes com {@link ErrorCode#CLOSED} — uma marca posterior pode estar liberada
     * só porque deixou à anterior a espera de uma rota com a mesma fronteira. Fora de qualquer lock interno.
     */
    private void settleMarksOnClose() {
        // Takes the drain flag for good (scheduleMarkCompletion becomes a no-op): an in-flight drain must
        // finish its mark before later marks are settled here, or results would leave out of order.
        long waitUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (!markCompletionRunning.compareAndSet(false, true) && System.nanoTime() < waitUntil
                && !Thread.currentThread().isInterrupted()) {
            sleepQuietly(1L);
        }
        List<Mark> pending;
        markLock.lock();
        try {
            pending = new ArrayList<>(openMarks);
            openMarks.clear();
        } finally {
            markLock.unlock();
        }
        boolean failing = false;
        for (Mark mark : pending) {
            failing |= !mark.released();
            if (!failing) {
                mark.complete();
            } else {
                mark.fail(new NgrrdClusterException(ErrorCode.CLOSED,
                        "cliente fechado antes da conclusão da marca " + mark.id()));
            }
        }
    }

    private boolean hasOutstandingWrites() {
        // Shutdown also synchronizes with an admission that passed the closed check
        // but has not entered the pending index yet. Keep the history scan off the
        // hot path, here only, so close cannot overlook that in-progress admission.
        for (SeriesRoute route : routes.values()) {
            route.lock.lock();
            try {
                if (route.submitted > route.completed) {
                    return true;
                }
            } finally {
                route.lock.unlock();
            }
        }
        return false;
    }

    /** Devolve {@code writes} à frente de {@code buf}, na ordem; depois do descarte final, conta como falha. */
    private void requeueFront(NodeBuffer buf, List<Pending> writes) {
        if (writes.isEmpty()) {
            return;
        }
        buf.lock.lock();
        try {
            if (!drained) {
                for (int i = writes.size() - 1; i >= 0; i--) {
                    buf.queue.addFirst(writes.get(i));
                }
                return;
            }
        } finally {
            buf.lock.unlock();
        }
        // Lote que voltou depois do descarte final do close(): ninguém mais o enviaria nem o contaria. A conferência é
        // sob o lock com que o descarte esvazia o buffer: o que entrou antes dele é contado lá, e o resto, aqui.
        samplesFailedCount.add(writes.size());
        LOGGER.log(Level.SEVERE, writes.size() + " amostra(s) pendente(s) para " + buf.nodeId
                + " descartada(s): o envio só terminou depois do fechamento do dispatcher");
    }

    /**
     * B4 (achado do Refuter): remove de {@code buf}, na ordem em que estão, TODAS as escritas de
     * {@code seriesKey} ainda enfileiradas — usado ao rerotear uma série por {@code WRONG_OWNER} para
     * levar junto qualquer backlog da MESMA série que ainda estivesse atrás na fila do dono antigo, em
     * vez de deixá-lo ser enviado depois ao dono errado.
     */
    private static Extracted extractSeriesFrom(NodeBuffer buf, String seriesKey) {
        buf.lock.lock();
        try {
            Extracted extracted = buf.queue.extract(seriesKey);
            if (!extracted.writes().isEmpty()) {
                buf.notFull.signalAll();
            }
            return extracted;
        } finally {
            buf.lock.unlock();
        }
    }

    private void requeueFrontAt(String ownerNodeId, List<Pending> writes) {
        if (writes.isEmpty()) {
            return;
        }
        NodeBuffer target = buffers.computeIfAbsent(ownerNodeId, NodeBuffer::new);
        requeueFront(target, writes);
    }

    // Only this series waits. Node-wide backoff is reserved for transport failures.
    // Returns the applied delay (delayMillis < 0: per-series exponential backoff).
    private long deferSeries(NodeBuffer buf, String key, long delayMillis) {
        buf.lock.lock();
        try {
            long delay = delayMillis >= 0 ? delayMillis
                    : retryPolicy.backoffFor(buf.queue.nextAttempt(key)).toMillis();
            buf.queue.defer(key, clock.millis() + delay);
            return delay;
        } finally { buf.lock.unlock(); }
    }

    /**
     * Pausa a série de {@code expected} em {@code buf} (com {@code writes} na frente) até a reabertura terminar. A
     * pausa sem prazo só é aplicada a uma rota ainda no mapa, sob o lock dela: uma rota destacada (substituída ou
     * removida) não pausa a chave, que já pode ser de outra geração. Ao terminar, se a rota tiver saído do mapa
     * nesse meio tempo, desfaz só a própria pausa (a da geração nova, se houver, fica). A série pode também mudar de
     * dono com a reabertura em curso ({@link #moveToOwner} leva as amostras e apaga a pausa daqui): por isso o fim da
     * reabertura só age se a pausa ainda for a dela ({@link #endReopenPause}).
     */
    private void reopenAsync(String owner, NodeBuffer buf, SeriesRoute expected, List<Pending> writes) {
        String key = expected.key;
        PendingWrites.Delay pause;
        expected.lock.lock();
        try {
            if (!isCurrent(expected)) {
                // Desfecho já contado na troca/remoção; nada a reenviar nem a pausar.
                return;
            }
            buf.lock.lock();
            try {
                requeueFront(buf, writes);
                pause = buf.queue.pause(key, Long.MAX_VALUE);
            } finally { buf.lock.unlock(); }
        } finally { expected.lock.unlock(); }
        try {
            recoveryPool.execute(() -> {
                boolean opened = false;
                try { if (isCurrentLocked(expected)) opened = Boolean.TRUE.equals(reopener.apply(key)); }
                catch (RuntimeException e) { LOGGER.log(Level.FINE, "Reabertura pendente de " + key, e); }
                finally { finishReopen(owner, buf, expected, pause, opened); }
            });
        } catch (RejectedExecutionException closing) {
            endReopenPause(buf, key, pause, -1);
        }
    }

    /**
     * Troca a pausa da reabertura pelo atraso {@code delayMillis} ({@code < 0}: backoff por série), só se ela ainda for
     * a pausa da série em {@code buf}. Se não for, a série saiu daqui ou outra pausa a substituiu: nem o atraso nem a
     * contagem de tentativas são aplicados.
     */
    private void endReopenPause(NodeBuffer buf, String key, PendingWrites.Delay pause, long delayMillis) {
        buf.lock.lock();
        try {
            if (buf.queue.isPausedBy(key, pause)) {
                deferSeries(buf, key, delayMillis);
            }
        } finally {
            buf.lock.unlock();
        }
    }

    /** Fim da reabertura: libera a série com o atraso devido, ou desfaz a própria pausa de uma rota que saiu do mapa. */
    private void finishReopen(String owner, NodeBuffer buf, SeriesRoute expected, PendingWrites.Delay pause,
            boolean opened) {
        boolean current;
        expected.lock.lock();
        try {
            current = isCurrent(expected);
            if (current) {
                endReopenPause(buf, expected.key, pause, opened ? 0 : -1);
            } else {
                buf.lock.lock();
                try {
                    buf.queue.resume(expected.key, pause);
                } finally { buf.lock.unlock(); }
            }
        } finally { expected.lock.unlock(); }
        scheduleFlush(owner, buf);
    }

    /** {@code route} ainda é a rota da chave no mapa. Chamado sob {@code route.lock}. */
    private boolean isCurrent(SeriesRoute route) {
        return !route.detached && routes.get(route.key) == route;
    }

    private boolean isCurrentLocked(SeriesRoute route) {
        route.lock.lock();
        try {
            return isCurrent(route);
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * Agenda um flush de {@code ownerNodeId} depois de {@code delay}, sem depender do próximo tick
     * (que pode estar a até {@code batchMaxDelay} de distância). Usado para o backoff mínimo de O2 —
     * um {@code delay} pequeno não deve, na prática, virar uma espera de {@code batchMaxDelay}.
     */
    private void triggerRetryAfter(String ownerNodeId, Duration delay) {
        NodeBuffer buf = buffers.get(ownerNodeId);
        if (buf == null) {
            return;
        }
        CompletableFuture.delayedExecutor(Math.max(1L, delay.toMillis()), TimeUnit.MILLISECONDS, flushPool)
                .execute(() -> scheduleFlush(ownerNodeId, buf));
    }

    private void recordRetry(SeriesStatus status) {
        retryCounts.computeIfAbsent(status, ignored -> new LongAdder()).increment();
    }

    /**
     * Loga em WARN que {@code seriesKey} entrou em retry por {@code status}, no máximo uma vez a cada
     * {@value #RETRY_LOG_INTERVAL_MS} ms por série — visibilidade sem inundar o log numa rajada de
     * lotes da mesma série em backoff curto. Nunca mais um retry totalmente silencioso (achado do
     * Debugger: o loop de WRONG_OWNER sem dono não deixava rastro algum).
     */
    private void logRetryRateLimited(String seriesKey, SeriesStatus status, String detail) {
        logRetryRateLimited(seriesKey, status, detail, false, null);
    }

    /**
     * WARN de retry por série, no máximo um a cada {@value #RETRY_LOG_INTERVAL_MS} ms. Com o dono em manutenção
     * ({@code ownerInMaintenance}, a última leitura da view para o nó) vai para {@code FINE}: a parada é esperada, e N
     * séries somariam N linhas a cada intervalo.
     *
     * @param cause mensagem do storage na recusa, ou {@code null}; só é tratada quando o log sai
     */
    private void logRetryRateLimited(String seriesKey, SeriesStatus status, String detail,
            boolean ownerInMaintenance, String cause) {
        long now = clock.millis();
        Long last = lastRetryLogMs.get(seriesKey);
        if (last != null && now - last < RETRY_LOG_INTERVAL_MS) {
            return;
        }
        lastRetryLogMs.put(seriesKey, now);
        LOGGER.log(ownerInMaintenance ? Level.FINE : Level.WARNING,
                "Série " + seriesKey + " em retry (" + status + "): " + detail + StorageCause.suffix(cause));
    }

    private static boolean hasQueued(NodeBuffer buf) {
        buf.lock.lock();
        try {
            return !buf.queue.isEmpty();
        } finally {
            buf.lock.unlock();
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Routing and admission order for one series, independent of the caller's owner hint. */
    private static final class SeriesRoute {
        private final String key;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition progress = lock.newCondition();
        private String owner;
        private final Set<String> destinations = new HashSet<>();
        private long submitted;
        private long completed;
        private long firstFailedSequence = Long.MAX_VALUE;
        private String failureMessage;
        /**
         * Mensagem do storage na última resposta a um lote da série, se ela foi uma recusa retentável e trouxe uma;
         * senão {@code null}. Já cortada por {@link StorageCause#clip}. Só vai para a mensagem de um prazo estourado. Sob {@link #lock}.
         */
        private String retryCause;
        private ErrorCode failureCode = ErrorCode.REMOTE_ERROR;
        private final String generation;
        // Redirect episode (#177), from the first WRONG_OWNER to the next OK of the series.
        /** Nós que responderam WRONG_OWNER no episódio atual, na ordem. */
        private final Set<String> redirectedBy = new LinkedHashSet<>();
        /** Saltos do episódio: expoente do backoff por série, que (ao contrário do buffer) atravessa os nós. */
        private int redirectAttempts;
        /** Dono confirmado pelo líder neste episódio; uma dica divergente dele é contraditória. */
        private String confirmedOwner;
        /** Série pausada aguardando a consulta ao líder ({@code scheduleOwnerLookup}). */
        private boolean ownerLookupPending;
        private boolean redirectPending;
        /** Última dica de dono recebida no episódio; seguida quando a consulta ao líder falha. */
        private String lastHint;
        /**
         * Número da consulta ({@link #leaderAsks}) cuja resposta do líder (dono ativo, migrando ou ausente) foi a
         * última aceita para a série. Só cresce e atravessa os episódios. Sob {@link #lock}.
         */
        private long leaderAsk;
        /** Escritores com a admissão recusada por falta de espaço, esperando vaga. Sob {@link #lock}. */
        private int waitingWriters;
        // Consulta de nó inalcançável, distinta da do #177 (ownerLookupPending): não pausa a série. Sob lock.
        /** Episódio ({@code NodeBuffer.unreachableEpisode}) em que a série foi perguntada pela última vez. */
        private long askedEpisode;
        private long lastAskedMs;
        /** Intervalo até a próxima pergunta, contado de {@link #lastAskedMs}. */
        private long askGapMs;
        /** Respostas seguidas "o dono é o mesmo" neste episódio: expoente do intervalo. */
        private int sameOwnerAnswers;
        /** MARKS: faixas de sequência com falha final ainda não reportadas por uma marca, em ordem. */
        private final ArrayDeque<FailedRange> unreportedFailures = new ArrayDeque<>();
        /** MARKS: marcas esperando esta rota, em ordem de marca (fronteiras não decrescentes). */
        private final ArrayDeque<MarkWaiter> waiters = new ArrayDeque<>();
        /** Handles graváveis que usam a rota, por identidade (normalmente um). Só muda sob {@link #lock}. */
        private final Set<Object> holders = Collections.newSetFromMap(new IdentityHashMap<>());
        /** Sem holder (fechamento ou release): novas admissões recebem {@code CLOSED}. Só muda sob {@link #lock}. */
        private boolean retired;
        /**
         * A rota saiu (ou está saindo) do mapa: substituída por outra geração ou removida. Ligado sob {@link #lock}
         * dentro do {@code compute} que a tira do mapa, antes da publicação; quem pega o lock depois trata a rota
         * como fora do mapa mesmo que {@code routes.get} ainda a devolva. Nunca volta a {@code false}.
         */
        private boolean detached;
        /**
         * A falha da rota já foi entregue ao chamador (por um {@code release}): dispensa {@code isIdle} na remoção,
         * mas não {@code submitted == completed}. Só muda sob {@link #lock}.
         */
        private boolean failuresDelivered;
        /**
         * {@code MARKS}: fronteira de um release em curso ({@link #NO_RELEASE} sem release). Marcas com id
         * {@code >= releaseFirstMarkId} (criadas depois do {@code beginRelease}) não colhem falhas até ela. Só muda sob
         * {@link #lock}.
         */
        private long releaseBoundary = NO_RELEASE;
        /** Id da primeira marca criada depois do {@code beginRelease} em curso. Só muda sob {@link #lock}. */
        private long releaseFirstMarkId;
        /**
         * {@code MARKS}: releases desta rota com proteção ativa (tickets ainda sem colheita nem fim). Só muda sob
         * {@link #lock}.
         */
        private int activeReleases;
        /**
         * {@code MARKS}: faixas colhidas por um release enquanto outro da mesma rota seguia ativo ({@code null} sem
         * nenhuma). Cada release ativo soma as que a fronteira dele cobre; sai quando {@code activeReleases} chega a 0.
         * Só muda sob {@link #lock}.
         */
        private List<FailedRange> releaseHarvested;
        /**
         * Amostras da série no spill de {@link #spillNode} (A4): sobe na admissão ao spill e desce quando a amostra
         * volta para a memória ou é descartada por geração substituída. Positivo, a rota não está ociosa. Só muda
         * sob {@link #lock}.
         */
        private long spilledPending;
        /** Nó em cujo spill estão as amostras da série; {@code null} com {@code spilledPending == 0}. */
        private String spillNode;
        /** Pausa da série no dono novo enquanto {@code spilledPending > 0}; desfeita por identidade ({@code resume}). */
        private PendingWrites.Delay spillPause;
        /** Buffer em que {@link #spillPause} foi aplicada. */
        private NodeBuffer spillPauseBuf;
        /** Identidade da rota no spill (amostras e {@code spilledRoutes}): única por instância. */
        private final long id = ROUTE_IDS.incrementAndGet();
        /** Maior sequência que entrou na memória de um nó (invariante de ordem do spill). */
        private long lastMemorySeq;
        /** Faixas {@code [início → fim]} concluídas fora de ordem, acima de {@link #completed} (perdas do spill). */
        private final TreeMap<Long, Long> doneAhead = new TreeMap<>();
        /**
         * Epoch do escritor da rota (D31): copiado para cada amostra na admissão. Só sobe, num {@code open} aceito com
         * epoch maior; um {@code open} sem epoch nunca o abaixa. Escrito sob {@link #lock}; volátil para a leitura
         * sem lock antes de conferir a capacidade do dono novo num redirecionamento.
         */
        private volatile long writerEpoch;
        /**
         * Rota terminal pela cerca ({@link ErrorCode#FENCED}, ou {@link ErrorCode#UNSUPPORTED_BY_NODE} quando o dono não
         * honra a cerca): novas admissões lançam, e as amostras pendentes com epoch {@code <=} {@link #fenceEpoch}
         * falham no cliente, sem envio. {@code null} fora desse estado. Só um {@code open} aceito com epoch maior a
         * limpa. Sob {@link #lock}.
         */
        private ErrorCode fenceCode;
        /** A rota está contada em {@link #fencedRoutes}. Só muda sob {@link #lock}, junto de {@link #fenceCode}. */
        private boolean fenceCounted;
        private String fenceMessage;
        private long fenceEpoch;
        /** {@code BARRIER}: a primeira falha da rota ({@link #firstFailedSequence}) é da cerca; só então a limpeza a zera. */
        private boolean fenceOwnsFirstFailure;
        /** O dono não confirmou a cerca na última reabertura ou no último lote (D40); lido sem lock pela métrica. */
        private volatile boolean unfenced;

        SeriesRoute(String key, String owner, String generation, Object holder, long writerEpoch) {
            this.key = key;
            this.generation = generation;
            this.owner = owner;
            this.writerEpoch = writerEpoch;
            destinations.add(owner);
            holders.add(holder);
        }

        void resetRedirectEpisode() {
            redirectedBy.clear();
            redirectAttempts = 0;
            confirmedOwner = null;
            lastHint = null;
        }

        /** Registra {@code [from, to]} como falha final; junta com a faixa anterior contígua de mesmo status. */
        void recordFailure(long from, long to, SeriesStatus status) {
            FailedRange last = unreportedFailures.peekLast();
            if (last != null && last.from() > from) {
                // Faixa anterior a uma já registrada (perda do spill concluída fora de ordem): insere na posição.
                ArrayDeque<FailedRange> after = new ArrayDeque<>();
                while (!unreportedFailures.isEmpty() && unreportedFailures.peekLast().from() > from) {
                    after.addFirst(unreportedFailures.pollLast());
                }
                unreportedFailures.addLast(new FailedRange(from, to, status));
                unreportedFailures.addAll(after);
                return;
            }
            if (last != null && last.to() + 1 == from && last.status() == status) {
                unreportedFailures.pollLast();
                unreportedFailures.addLast(new FailedRange(last.from(), to, status));
            } else {
                unreportedFailures.addLast(new FailedRange(from, to, status));
            }
        }

        /**
         * Conclui, em ordem, as próximas {@code count} sequências pendentes da rota. As sequências já concluídas
         * fora de ordem ({@link #doneAhead}, perdas do spill) não fazem parte do lote e são puladas: um lote com
         * s7..s10 e s21..s22, com s11..s20 perdidas, leva {@code completed} de 6 a 22. Com {@code failedStatus}, a
         * falha vai só para as sequências do lote ({@code MARKS}: uma faixa por trecho contíguo; {@code BARRIER}: a
         * menor sequência com falha da rota).
         */
        void advanceInOrder(long count, SeriesStatus failedStatus, boolean marks, String failure) {
            long remaining = count;
            absorbDoneAhead();
            while (remaining > 0) {
                long limit = doneAhead.isEmpty() ? Long.MAX_VALUE : doneAhead.firstKey() - 1;
                long step = Math.min(remaining, limit - completed);
                if (failedStatus != null) {
                    if (marks) {
                        recordFailure(completed + 1, completed + step, failedStatus);
                    } else if (completed + 1 < firstFailedSequence) {
                        // BARRIER guarda a menor sequência com falha: uma perda do spill concluída fora de ordem
                        // pode ter registrado uma sequência maior antes desta.
                        firstFailedSequence = completed + 1;
                        failureMessage = failure;
                    }
                }
                completed += step;
                remaining -= step;
                absorbDoneAhead();
            }
        }

        /** Sequências admitidas ainda sem desfecho: acima de {@link #completed} e fora de {@link #doneAhead}. */
        long pendingWithoutOutcome() {
            long pending = submitted - completed;
            for (Map.Entry<Long, Long> range : doneAhead.entrySet()) {
                pending -= range.getValue() - range.getKey() + 1;
            }
            return Math.max(0L, pending);
        }

        /** Avança {@link #completed} pelas faixas concluídas fora de ordem que ficaram contíguas a ele. */
        void absorbDoneAhead() {
            while (!doneAhead.isEmpty() && doneAhead.firstKey() <= completed + 1) {
                Map.Entry<Long, Long> range = doneAhead.pollFirstEntry();
                completed = Math.max(completed, range.getValue());
            }
        }

        /**
         * Atribui a {@code mark} as falhas com sequência {@code <= boundary}, partindo a faixa que cruza a fronteira. Uma
         * marca criada durante um release desta rota não leva as falhas até a fronteira do release, que ficam para ele.
         */
        void collectFailures(Mark mark, long boundary) {
            long reserved = releaseBoundary != NO_RELEASE && mark.id() >= releaseFirstMarkId ? releaseBoundary : 0L;
            FailureSink sink = (status, count) -> mark.addFailures(key, status, count);
            if (reserved <= 0L) {
                collectFailures(sink, boundary);
                return;
            }
            // Separa o prefixo até a fronteira do release, colhe o resto e devolve o prefixo à frente, na ordem.
            ArrayDeque<FailedRange> kept = new ArrayDeque<>();
            while (!unreportedFailures.isEmpty() && unreportedFailures.peekFirst().from() <= reserved) {
                FailedRange range = unreportedFailures.pollFirst();
                if (range.to() > reserved) {
                    kept.addLast(new FailedRange(range.from(), reserved, range.status()));
                    unreportedFailures.addFirst(new FailedRange(reserved + 1, range.to(), range.status()));
                    break;
                }
                kept.addLast(range);
            }
            collectFailures(sink, boundary);
            for (var it = kept.descendingIterator(); it.hasNext(); ) {
                unreportedFailures.addFirst(it.next());
            }
        }

        /**
         * Tira de {@link #unreportedFailures} as faixas com sequência {@code <= boundary}, partindo a que cruza a
         * fronteira, e as acrescenta a {@code into}, na ordem.
         */
        void takeFailures(long boundary, List<FailedRange> into) {
            while (!unreportedFailures.isEmpty() && unreportedFailures.peekFirst().from() <= boundary) {
                FailedRange range = unreportedFailures.pollFirst();
                if (range.to() > boundary) {
                    unreportedFailures.addFirst(new FailedRange(boundary + 1, range.to(), range.status()));
                    into.add(new FailedRange(range.from(), boundary, range.status()));
                } else {
                    into.add(range);
                }
            }
        }

        /**
         * Entrega a {@code sink} as falhas com sequência {@code <= boundary}, partindo a faixa que cruza a fronteira;
         * o que foi entregue sai de {@link #unreportedFailures} e não vai mais para nenhuma marca.
         */
        void collectFailures(FailureSink sink, long boundary) {
            while (!unreportedFailures.isEmpty() && unreportedFailures.peekFirst().from() <= boundary) {
                FailedRange range = unreportedFailures.pollFirst();
                if (range.to() > boundary) {
                    unreportedFailures.addFirst(new FailedRange(boundary + 1, range.to(), range.status()));
                    sink.accept(range.status(), boundary - range.from() + 1);
                } else {
                    sink.accept(range.status(), range.to() - range.from() + 1);
                }
            }
        }
    }

    /**
     * Rota de uma série em release, com a fronteira fotografada por {@link #beginRelease} e o holder que a aposentou
     * ({@code null} se o release só drena a rota). Opaco fora do dispatcher.
     */
    static final class ReleaseTicket {
        private final String key;
        private final SeriesRoute route;
        private final long boundary;
        private final Object holder;
        /** Este ticket ainda conta em {@code route.activeReleases}. Só muda sob o {@code route.lock} da rota. */
        private boolean protecting;

        private ReleaseTicket(String key, SeriesRoute route, long boundary, Object holder, boolean protecting) {
            this.key = key;
            this.route = route;
            this.boundary = boundary;
            this.holder = holder;
            this.protecting = protecting;
        }

        /** Chave da série. */
        String key() {
            return key;
        }

        /** Fronteira do dreno: escritas admitidas na rota até {@link #beginRelease}. */
        long boundary() {
            return boundary;
        }
    }

    /**
     * Desfecho do dreno de uma série em release ({@link #drainForRelease}).
     *
     * @param outcome               resultado do dreno
     * @param failedSamplesByStatus falhas colhidas até a fronteira, por status ({@code MARKS}); vazio em {@code BARRIER},
     *                              que guarda só a primeira falha da série
     * @param errorCode             código da falha; {@code null} em {@link Outcome#DRAINED}
     * @param message               descrição da falha; {@code null} em {@link Outcome#DRAINED}
     */
    record ReleaseDrain(Outcome outcome, Map<SeriesStatus, Long> failedSamplesByStatus, ErrorCode errorCode,
            String message) {

        /** Dreno sem falha. */
        static final ReleaseDrain DRAINED = new ReleaseDrain(Outcome.DRAINED, Map.of(), null, null);

        ReleaseDrain {
            failedSamplesByStatus = Map.copyOf(failedSamplesByStatus);
        }

        static ReleaseDrain timedOut(Duration budget) {
            return new ReleaseDrain(Outcome.TIMED_OUT, Map.of(), ErrorCode.TIMEOUT,
                    "escritas anteriores ao release não confirmadas dentro de " + budget);
        }

        /** Resultado do dreno de uma série. */
        enum Outcome {
            /** Toda escrita até a fronteira teve OK final. */
            DRAINED,
            /** Drenou, com falha de escrita até a fronteira. */
            WRITE_FAILURES,
            /** A geração foi removida ou posta em quarentena. */
            SERIES_DELETED,
            /** A rota não alcançou a fronteira no prazo. */
            TIMED_OUT
        }
    }

    /** Faixa {@code [from, to]} de sequências de uma série que terminou com {@code status} final. */
    private record FailedRange(long from, long to, SeriesStatus status) { }

    /** Destino das falhas colhidas de uma rota: uma marca ou o resultado de um release. */
    @FunctionalInterface
    private interface FailureSink {
        void accept(SeriesStatus status, long count);
    }

    /** Marca esperando a rota alcançar {@code boundary}. */
    private record MarkWaiter(Mark mark, long boundary) { }

    /**
     * Implementação de {@link WriteMark}. {@link #remaining} começa em 1 (guarda liberada no fim do registro em
     * {@link WriteDispatcher#mark()}) e soma um por waiter registrado.
     */
    private static final class Mark implements WriteMark {
        private final long id;
        private final long samplesAdmitted;
        private final AtomicLong remaining = new AtomicLong(1L);
        private final CompletableFuture<WriteMarkResult> future = new CompletableFuture<>();
        private final Lock stateLock = new ReentrantLock();
        /**
         * Futures entregues por {@link #completion()} antes da conclusão, sob {@link #stateLock}. Só quem conclui a
         * marca as completa, em ordem e na própria thread: um {@code future.copy()} deixaria uma thread que chama
         * {@code completion()} durante a conclusão executar os callbacks já registrados nesta marca (o
         * {@code postComplete} do {@code CompletableFuture} é cooperativo), enquanto a thread de conclusão já
         * conclui a marca seguinte — callbacks de marcas diferentes sairiam fora de ordem.
         */
        private final List<CompletableFuture<WriteMarkResult>> dependents = new ArrayList<>();
        private long samplesFailed;
        private final Map<SeriesStatus, Long> failuresByStatus = new LinkedHashMap<>();
        private final Set<String> failedSeries = new LinkedHashSet<>();
        private boolean failedSeriesTruncated;
        private volatile WriteMarkResult result;

        Mark(long id, long samplesAdmitted) {
            this.id = id;
            this.samplesAdmitted = samplesAdmitted;
        }

        void acquire() {
            remaining.incrementAndGet();
        }

        /** {@code true} se esta liberação deixou a marca pronta. */
        boolean release() {
            return remaining.decrementAndGet() == 0L;
        }

        boolean released() {
            return remaining.get() == 0L;
        }

        void addFailures(String seriesKey, SeriesStatus status, long count) {
            stateLock.lock();
            try {
                samplesFailed += count;
                failuresByStatus.merge(status, count, Long::sum);
                if (!failedSeries.contains(seriesKey)) {
                    if (failedSeries.size() < WriteMarkResult.MAX_FAILED_SERIES_SAMPLE) {
                        failedSeries.add(seriesKey);
                    } else {
                        failedSeriesTruncated = true;
                    }
                }
            } finally {
                stateLock.unlock();
            }
        }

        void complete() {
            WriteMarkResult built;
            List<CompletableFuture<WriteMarkResult>> pending;
            stateLock.lock();
            try {
                built = new WriteMarkResult(id, samplesAdmitted, samplesFailed, failuresByStatus,
                        List.copyOf(failedSeries), failedSeriesTruncated);
                result = built;
                future.complete(built);
                pending = takeDependents();
            } finally {
                stateLock.unlock();
            }
            for (CompletableFuture<WriteMarkResult> dependent : pending) {
                dependent.complete(built);
            }
        }

        void fail(NgrrdClusterException failure) {
            List<CompletableFuture<WriteMarkResult>> pending;
            stateLock.lock();
            try {
                future.completeExceptionally(failure);
                pending = takeDependents();
            } finally {
                stateLock.unlock();
            }
            for (CompletableFuture<WriteMarkResult> dependent : pending) {
                dependent.completeExceptionally(failure);
            }
        }

        /** Chamado sob {@link #stateLock}. */
        private List<CompletableFuture<WriteMarkResult>> takeDependents() {
            List<CompletableFuture<WriteMarkResult>> pending = List.copyOf(dependents);
            dependents.clear();
            return pending;
        }

        @Override public long id() { return id; }
        @Override public boolean isDone() { return future.isDone(); }
        @Override public Optional<WriteMarkResult> result() { return Optional.ofNullable(result); }
        @Override public CompletableFuture<WriteMarkResult> completion() {
            stateLock.lock();
            try {
                if (!future.isDone()) {
                    CompletableFuture<WriteMarkResult> dependent = new CompletableFuture<>();
                    dependents.add(dependent);
                    return dependent;
                }
            } finally {
                stateLock.unlock();
            }
            // Já concluída: a cópia nasce concluída e não toca os dependentes de outras threads.
            return future.copy();
        }
        @Override public String toString() { return "WriteMark[" + id + "]"; }
    }

    /** Escritas de uma série retiradas de um buffer, com as tentativas que ela acumulava ali. */
    private record Extracted(List<Pending> writes, int attempts) { }

    /**
     * Amostra pendente com o epoch do escritor gravado na admissão (D31): ela sai sempre com esse epoch, nunca com
     * o da rota no envio. Transitória (lotes, reenfileiramentos); no buffer, o epoch fica nas corridas de
     * {@link SeriesQueue}, sem um objeto por amostra.
     */
    record Pending(SeriesWrite write, long epoch) { }

    /**
     * Movimento anotado para uma série em voo ({@link #moveToOwner}).
     *
     * @param to       dono novo
     * @param refusal  recusa da cerca conferida para {@code to}, ou {@code null}
     * @param ask      número da consulta que o originou
     * @param byLeader {@code true} se veio de uma resposta do líder; {@code false} de um {@code OPEN} aceito
     */
    private record PendingMove(SeriesRoute route, String to, NgrrdClusterException refusal, long ask,
            boolean byLeader) { }

    /** Desfecho de {@link #moveToOwner}. */
    private enum MoveOutcome {
        /** As amostras foram para o dono novo. */
        MOVED,
        /** Série no lote em voo: o movimento ficou anotado até o lote terminar. */
        NOTED,
        /** O dono novo não honra a cerca: a rota ficou terminal. */
        REFUSED,
        /** Nada mudou. */
        KEPT
    }

    /**
     * Fila de uma série num buffer: as escritas, em ordem, e os epochs delas em corridas {@code [epoch, quantidade]}
     * na mesma ordem. Quase sempre há uma corrida só (o epoch de uma rota só sobe): ela fica nos campos
     * {@link #headEpoch}/{@link #headCount}, e o deque das corridas seguintes só é alocado quando há mais de uma. Sob
     * {@code NodeBuffer.lock}.
     */
    private static final class SeriesQueue {
        private final ArrayDeque<SeriesWrite> writes = new ArrayDeque<>();
        /** Primeira corrida (a da cabeça). */
        private long headEpoch;
        private long headCount;
        /** Corridas depois da primeira, em ordem; {@code null} enquanto houver uma só. */
        private ArrayDeque<long[]> rest;

        void add(SeriesWrite write, long epoch, boolean first) {
            if (writes.isEmpty()) {
                headEpoch = epoch;
                headCount = 1L;
                writes.addLast(write);
                return;
            }
            if (first) {
                writes.addFirst(write);
                if (headEpoch == epoch) {
                    headCount++;
                } else {
                    restRuns().addFirst(new long[] {headEpoch, headCount});
                    headEpoch = epoch;
                    headCount = 1L;
                }
                return;
            }
            writes.addLast(write);
            long[] tail = rest == null ? null : rest.peekLast();
            if (tail == null && headEpoch == epoch) {
                headCount++;
            } else if (tail != null && tail[0] == epoch) {
                tail[1]++;
            } else {
                restRuns().addLast(new long[] {epoch, 1L});
            }
        }

        private ArrayDeque<long[]> restRuns() {
            if (rest == null) {
                rest = new ArrayDeque<>(2);
            }
            return rest;
        }

        long headEpoch() {
            return headEpoch;
        }

        /** Se as escritas têm mais de um epoch (mais de uma corrida). */
        boolean hasManyEpochs() {
            return rest != null;
        }

        Pending pollFirst() {
            long epoch = headEpoch;
            if (--headCount == 0 && rest != null) {
                long[] next = rest.pollFirst();
                headEpoch = next[0];
                headCount = next[1];
                if (rest.isEmpty()) {
                    rest = null;
                }
            }
            return new Pending(writes.removeFirst(), epoch);
        }

        List<Pending> drain() {
            List<Pending> out = new ArrayList<>(writes.size());
            for (long i = 0; i < headCount; i++) {
                out.add(new Pending(writes.removeFirst(), headEpoch));
            }
            if (rest != null) {
                for (long[] run : rest) {
                    for (long i = 0; i < run[1]; i++) {
                        out.add(new Pending(writes.removeFirst(), run[0]));
                    }
                }
            }
            headCount = 0L;
            rest = null;
            return out;
        }

        int size() { return writes.size(); }
        boolean isEmpty() { return writes.isEmpty(); }
    }

    /**
     * All access is under NodeBuffer.lock. FIFO within a series; round-robin between ready series. Visível no pacote
     * para os testes da composição do lote.
     */
    static final class PendingWrites {
        private final Map<String, SeriesQueue> series = new HashMap<>();
        private final LinkedHashSet<String> ready = new LinkedHashSet<>();
        private final Map<String, Delay> paused = new HashMap<>();
        private final PriorityQueue<Delay> wakeups = new PriorityQueue<>(Comparator.comparingLong(Delay::until));
        private final Map<String, Integer> attempts = new HashMap<>();
        private int size;
        /** Maior {@link #size} observado (testes do teto da memória). */
        private long highWater;
        /**
         * Pausa de uma série. Igualdade por identidade, de propósito: toda pausa sem prazo de uma chave vale
         * {@code (key, Long.MAX_VALUE)}, e {@link #resume} só pode desfazer a pausa que o chamador aplicou — nunca a
         * de outra geração da mesma chave aplicada depois ({@code paused.remove(key, delay)} e
         * {@code wakeups.remove(delay)} comparam por {@code equals}).
         */
        private static final class Delay {
            private final String key;
            private final long until;

            private Delay(String key, long until) {
                this.key = key;
                this.until = until;
            }

            String key() { return key; }
            long until() { return until; }
        }

        int size() { return size; }
        boolean isEmpty() { return size == 0; }
        void addLast(SeriesWrite write, long epoch) { add(write, epoch, false); }
        void addFirst(Pending pending) { add(pending.write(), pending.epoch(), true); }
        void addLast(Pending pending) { add(pending.write(), pending.epoch(), false); }
        private void add(SeriesWrite write, long epoch, boolean first) {
            series.computeIfAbsent(write.seriesKey(), ignored -> new SeriesQueue()).add(write, epoch, first);
            size++;
            if (size > highWater) { highWater = size; }
            if (!paused.containsKey(write.seriesKey())) { ready.add(write.seriesKey()); }
        }
        /**
         * Próxima amostra pronta, em rodízio entre as séries. Uma série que já está no lote ({@code batchEpochs}) só
         * entrega amostras do mesmo epoch (D31: o lote nunca mistura epochs de uma série); com a cabeça noutro
         * epoch, ela é pulada e continua pronta para o próximo lote.
         *
         * <p>Só entram em {@code batchEpochs} as séries com mais de um epoch na fila no momento da retirada. Uma
         * série de epoch único não muda de epoch até o fim do lote (quem chama segura o {@code NodeBuffer.lock}
         * durante todo o lote, e só a retirada mexe nas corridas), então registrá-la não mudaria nenhuma decisão.
         * Com o mapa vazio (o caso comum), a próxima série é a cabeça de {@code ready}, sem iterador nem consulta:
         * o lote sai igual ao que sairia registrando todas as séries.</p>
         */
        Pending pollFirst(long now, Map<String, Long> batchEpochs) {
            while (!wakeups.isEmpty() && wakeups.peek().until() <= now) {
                Delay delay = wakeups.remove();
                if (paused.remove(delay.key(), delay) && series.containsKey(delay.key())) {
                    ready.add(delay.key());
                }
            }
            String key = null;
            if (batchEpochs.isEmpty()) {
                if (!ready.isEmpty()) { key = ready.removeFirst(); }
            } else {
                for (Iterator<String> it = ready.iterator(); it.hasNext(); ) {
                    String candidate = it.next();
                    Long batchEpoch = batchEpochs.get(candidate);
                    if (batchEpoch == null || batchEpoch == series.get(candidate).headEpoch()) {
                        it.remove();
                        key = candidate;
                        break;
                    }
                }
            }
            if (key == null) { return null; }
            SeriesQueue queue = series.get(key);
            boolean manyEpochs = queue.hasManyEpochs();
            Pending pending = queue.pollFirst();
            size--;
            if (queue.isEmpty()) { series.remove(key); } else { ready.add(key); }
            if (manyEpochs) { batchEpochs.putIfAbsent(key, pending.epoch()); }
            return pending;
        }
        /** Como {@link #defer}, devolvendo a pausa aplicada, para desfazê-la depois só se ainda for ela. */
        Delay pause(String key, long until) {
            defer(key, until);
            return paused.get(key);
        }
        /** Desfaz {@code delay} se ela ainda for a pausa de {@code key}; a série volta a ficar pronta se tiver escrita. */
        void resume(String key, Delay delay) {
            if (delay != null && paused.remove(key, delay)) {
                wakeups.remove(delay);
                if (series.containsKey(key)) { ready.add(key); }
            }
        }
        /** {@code delay} ainda é a pausa de {@code key} aqui (por identidade). */
        boolean isPausedBy(String key, Delay delay) { return delay != null && paused.get(key) == delay; }
        void defer(String key, long until) {
            Delay old = paused.put(key, new Delay(key, until));
            if (old != null) { wakeups.remove(old); }
            wakeups.add(paused.get(key));
            ready.remove(key);
        }
        /** Nenhuma série pronta e no máximo {@code pauses} pausadas: tudo o que há aqui está pausado. */
        boolean onlyPaused(int pauses) { return ready.isEmpty() && paused.size() <= pauses; }
        int nextAttempt(String key) { return attempts.merge(key, 1, Integer::sum); }
        /** Zera as tentativas de {@code keys}, as séries com {@code OK} num lote. */
        void succeeded(List<String> keys) {
            if (attempts.isEmpty()) { return; }
            for (String key : keys) { attempts.remove(key); }
        }
        boolean hasAttempts(String key) { return attempts.containsKey(key); }
        int attempts(String key) { return attempts.getOrDefault(key, 0); }
        /**
         * A rota da série saiu do mapa: esquece as tentativas dela e, se não houver escrita da série neste buffer,
         * também uma pausa que ficou para trás (uma pausa sem prazo prenderia a próxima rota da mesma chave).
         */
        void forgetSeries(String key) {
            attempts.remove(key);
            if (!series.containsKey(key)) {
                Delay delay = paused.remove(key);
                if (delay != null) { wakeups.remove(delay); }
            }
        }
        /** Keeps the per-series retry count across buffers when a series is rerouted. */
        void carryAttempts(String key, int count) {
            if (count > 0) { attempts.merge(key, count, Math::max); }
        }
        Extracted extract(String key) {
            var queue = series.remove(key);
            ready.remove(key);
            Delay delay = paused.remove(key);
            if (delay != null) { wakeups.remove(delay); }
            Integer carried = attempts.remove(key);
            int count = carried == null ? 0 : carried;
            if (queue == null) { return new Extracted(List.of(), count); }
            size -= queue.size();
            return new Extracted(queue.drain(), count);
        }
        void clear() { series.clear(); ready.clear(); paused.clear(); wakeups.clear(); attempts.clear(); size = 0; }
    }

    /**
     * Lado do dispatcher do spill de um nó: entrega as amostras pela rota atual de cada série, desfaz a pausa do
     * redirecionamento quando o spill da série zera e confere a volta do nó para {@code MEMORY}. Usado só pela
     * thread do spill; {@link #toFlush} é confinado a ela.
     */
    private final class SpillSink implements NodeSpill.Sink {
        private final NodeBuffer buf;
        private final Set<String> toFlush = new HashSet<>();

        SpillSink(NodeBuffer buf) {
            this.buf = buf;
        }

        /** O reabastecimento deste spill está seguro por um teste ({@link #holdSpillDrain}). */
        private boolean held() {
            return spillDrainHeld || heldSpillNodes.contains(buf.nodeId);
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            if (held()) {
                return onlyRedirected ? NodeSpill.Outcome.KEPT : NodeSpill.Outcome.WAIT;
            }
            SeriesRoute route = buf.spilledRoutes.get(sample.routeId());
            if (route == null) {
                return NodeSpill.Outcome.DROPPED;
            }
            route.lock.lock();
            try {
                if (route.spilledPending <= 0) {
                    return NodeSpill.Outcome.DROPPED;
                }
                if (!isCurrent(route)) {
                    // Geração substituída ou rota removida: o desfecho já foi contado; só decrementa o contador.
                    releaseSpilledLocked(route);
                    return NodeSpill.Outcome.DROPPED;
                }
                if (onlyRedirected && route.owner.equals(buf.nodeId)) {
                    return NodeSpill.Outcome.KEPT;
                }
                NodeBuffer dest = buffers.computeIfAbsent(route.owner, NodeBuffer::new);
                dest.lock.lock();
                try {
                    if (drained) {
                        // Depois do descarte final do close(): a amostra fica no spill e é contada lá.
                        return NodeSpill.Outcome.WAIT;
                    }
                    if (dest.queue.size() >= capacityOf(dest)) {
                        releasePausedPrefixesLocked(dest);
                        return NodeSpill.Outcome.WAIT;
                    }
                    // D31: o epoch da admissão volta com a amostra para a memória.
                    dest.queue.addLast(sample.write(), sample.writerEpoch());
                } finally {
                    dest.lock.unlock();
                }
                enteredMemoryLocked(route, sample.sequence(), false);
                toFlush.add(route.owner);
                releaseSpilledLocked(route);
                return NodeSpill.Outcome.DELIVERED;
            } finally {
                route.lock.unlock();
            }
        }

        /**
         * K1: memória do destino cheia. As séries pausadas ali pelo spill (D20) liberam o prefixo delas, que é o
         * mais antigo das pendentes de cada uma (invariante de {@link #enteredMemoryLocked}): sair antes do resto
         * não inverte a ordem, e a memória volta a ter espaço. O reabastecimento nunca põe amostra acima da
         * capacidade; a ocupação do destino só passa dela pelo redirecionamento ({@code rerouteLocked} leva o backlog
         * da série para a frente do buffer do dono novo, sem olhar a capacidade, como na 8.15), não pelo spill. Cada
         * pausa é desfeita por identidade, então uma pausa de reabertura ou de outra geração da mesma série fica. Sob
         * {@code dest.lock}.
         */
        private void releasePausedPrefixesLocked(NodeBuffer dest) {
            if (releaseSpillPausesLocked(dest)) {
                toFlush.add(dest.nodeId);
            }
        }

        /**
         * Uma amostra da rota saiu do spill. No zero, libera a série: limpa {@code spillNode}, desfaz só a própria
         * pausa ({@code resume}, nunca {@code defer}) e, com a rota ainda no mapa, agenda a drenagem dela. Sob
         * {@code route.lock}.
         */
        private void releaseSpilledLocked(SeriesRoute route) {
            if (--route.spilledPending > 0) {
                return;
            }
            buf.spilledRoutes.remove(route.id, route);
            buf.pausedRoutes.remove(route);
            buf.detachedRoutes.remove(route);
            route.spillNode = null;
            if (route.spillPauseBuf != null) {
                forgetSpillPauseLocked(route);
                if (isCurrent(route)) {
                    toFlush.add(route.owner);
                }
            }
            if (isIdle(route)) {
                synchronized (pendingLock) {
                    pendingRoutes.remove(route);
                }
            }
        }

        @Override
        public boolean refillable() {
            if (held()) {
                return false;
            }
            // Só a ocupação decide (§5.3.2): com o nó em backoff ou em manutenção, o reabastecimento enche a memória
            // até a metade, e daí em diante a varredura atende as séries redirecionadas. Condicionar ao backoff
            // prenderia o spill de um nó que voltou sem nada em memória para provar o transporte.
            buf.lock.lock();
            try {
                return buf.queue.size() * 2L < capacityOf(buf);
            } finally {
                buf.lock.unlock();
            }
        }

        @Override
        public String destination(long routeId) {
            SeriesRoute route = buf.spilledRoutes.get(routeId);
            return route == null || !isCurrent(route) ? null : route.owner;
        }

        @Override
        public boolean stalled(String node) {
            return nodeStalled(node);
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            if (held()) {
                return List.of();
            }
            // Sem olhar o espaço do destino: a varredura da principal tira dela até a amostra que ele não absorve, que
            // passa para a faixa dele. Quem está parado, o NodeSpill confere.
            List<Long> ids = new ArrayList<>(buf.pausedRoutes.size() + buf.detachedRoutes.size());
            for (SeriesRoute route : buf.pausedRoutes) {
                ids.add(route.id);
            }
            for (SeriesRoute route : buf.detachedRoutes) {
                ids.add(route.id);
            }
            return ids;
        }

        /**
         * K4: as amostras em disco foram perdidas. Cada rota registra a falha só nas sequências perdidas (as
         * anteriores, em memória, seguem e podem dar OK) e as conclui fora de ordem; uma rota destacada só tem o
         * contador decrementado, porque o desfecho dela já foi contado na troca. Um {@code SEVERE} com a contagem e
         * as séries, com taxa limitada.
         */
        @Override
        public void lost(Map<Long, NodeSpill.SequenceRanges> lostByRoute) {
            long total = 0L;
            long lostSeries = 0L;
            List<String> series = new ArrayList<>();
            List<SeriesRoute> retire = new ArrayList<>();
            boolean marksReady = false;
            for (Map.Entry<Long, NodeSpill.SequenceRanges> entry : lostByRoute.entrySet()) {
                SeriesRoute route = buf.spilledRoutes.get(entry.getKey());
                if (route == null) {
                    continue;
                }
                route.lock.lock();
                try {
                    long lost = Math.min(entry.getValue().count(), route.spilledPending);
                    if (lost <= 0) {
                        continue;
                    }
                    if (isCurrent(route)) {
                        total += lost;
                        lostSeries++;
                        if (series.size() < LOST_LOG_MAX_SERIES) {
                            series.add(route.key);
                        }
                        samplesFailedCount.add(lost);
                        String message = "amostras perdidas por falha de I/O no spill de " + buf.nodeId;
                        for (long[] range : entry.getValue().asList()) {
                            marksReady |= failOutOfOrderLocked(route, range[0], range[1], message);
                        }
                    }
                    route.spilledPending -= lost - 1;
                    releaseSpilledLocked(route);
                    if (isCurrent(route) && retirable(route)) {
                        retire.add(route);
                    }
                } finally {
                    route.lock.unlock();
                }
            }
            if (total > 0) {
                long now = clock.millis();
                if (buf.lastSpillLostLogMs == Long.MIN_VALUE || now - buf.lastSpillLostLogMs >= LOST_LOG_INTERVAL_MS) {
                    buf.lastSpillLostLogMs = now;
                    LOGGER.severe("NGRRD_CLIENT_SPILL_LOST nó=" + buf.nodeId + " amostras=" + total + " séries="
                            + lostSeries + " exemplo=" + series);
                }
            }
            // Depois do SEVERE: quem espera a marca vê o log da perda que ela reporta.
            if (marksReady) {
                scheduleMarkCompletion();
            }
            for (SeriesRoute route : retire) {
                tryRemove(route);
            }
        }

        @Override
        public long ceilingBytes() {
            return nodeSpillMax(buf);
        }

        @Override
        public boolean totalAllows(long incomingBytes) {
            return totalSpillAllows(incomingBytes);
        }

        @Override
        public void blockWritten(long bytes, long samples) {
            buf.recordBytesPerSample(bytes, samples);
        }

        @Override
        public void afterProgress() {
            for (String owner : toFlush) {
                scheduleFlush(owner, buffers.get(owner));
            }
            toFlush.clear();
            buf.lock.lock();
            try {
                NodeSpill spill = buf.spill;
                // Com o spill em falha, não há o que reabastecer: o nó volta a MEMORY assim que o que restou em
                // memória do spill sair, e passa a bloquear como BLOCK.
                if (buf.spilling && spill != null && spill.isEmptyLocked()
                        && (spill.isFailed() || buf.queue.size() * 2L < capacityOf(buf))) {
                    buf.spilling = false;
                    buf.notFull.signalAll();
                }
            } finally {
                buf.lock.unlock();
            }
        }
    }

    /** Buffer FIFO de um nó de destino, com controle de backoff e de flush em voo. */
    private static final class NodeBuffer {
        private final String nodeId;
        private final PendingWrites queue = new PendingWrites();
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notFull = lock.newCondition();
        private final AtomicBoolean inFlight = new AtomicBoolean(false);
        private final AtomicInteger backoffAttempts = new AtomicInteger(0);
        private volatile long backoffUntilMs = 0L;
        /**
         * Séries com amostras no lote em voo: entram no hold da retirada ({@code takeBatch}) e saem no hold que devolve
         * as amostras do lote que falhou ({@code landBatch}). Sob {@link #lock}.
         */
        private final Set<String> inFlightKeys = new HashSet<>();
        /**
         * Movimentos de séries em voo, anotados até o fim do lote; no máximo um por rota, o da consulta mais recente.
         * Entram sob o {@code route.lock} da rota e {@link #lock}.
         */
        private final Map<SeriesRoute, PendingMove> pendingMoves = new HashMap<>();
        // Episódio de nó inalcançável: os campos mudam sob lock; os voláteis também são lidos sem ele.
        /** Envios seguidos sem resposta. */
        private int consecutiveFailures;
        private long failingSinceMs;
        /** O envio falha sem resposta há tempo bastante para perguntar ao líder pelas séries daqui. */
        private volatile boolean unreachable;
        /** Identidade do episódio atual; muda a cada vez que o nó vira inalcançável. */
        private volatile long unreachableEpisode;
        private volatile long firstRoundAtMs;
        /** Rodadas terminadas neste episódio (zera no início do fechamento, para a próxima sair na hora). */
        private volatile int ownerRounds;
        private volatile long lastRoundEndMs;
        /** Vagas das consultas prévias dos handles sobre este nó ({@link OwnerReachability#claimAsk}). */
        private final Semaphore priorAsks = new Semaphore(MAX_PRIOR_ASKS);
        /** Nó em manutenção na última consulta à {@link NodeMaintenanceView}: congela taxa e teto do spill. */
        private volatile boolean maintenance;
        /**
         * Escrita retida por manutenção: de uma falha de transporte com o nó em manutenção até o primeiro envio com
         * sucesso. Delimita o par {@code NGRRD_CLIENT_NODE_MAINTENANCE}/{@code _END} e o gauge
         * {@code maintenance.heldNodes}.
         */
        private final AtomicBoolean maintenanceHeld = new AtomicBoolean(false);
        /** Tentativas de admissão acumuladas (amostras que entraram, bloquearam ou falharam por buffer cheio). */
        private final LongAdder offered = new LongAdder();
        private final LongAdder blockedNanos = new LongAdder();
        /** Amostras com desfecho definitivo respondido por este nó (sem {@code MIGRATING} nem redirecionamentos). */
        private final LongAdder settled = new LongAdder();
        /** Resultado de {@link #refreshStalled}, a única que escreve nele. */
        private volatile boolean stalled;
        private long stallWindowStartMs = Long.MIN_VALUE;
        private long stallWindowSettled;
        /** EWMA da taxa ofertada, em amostras/s; escrita só por {@link #refreshRate}, lida por qualquer thread. */
        private volatile double offeredRate;
        /** Capacidade do limite por tempo; começa no piso e só muda fora do backoff. */
        private volatile long timeCapacity = BufferLimit.MIN_TIME_CAPACITY_SAMPLES;
        private long lastRefreshMs = Long.MIN_VALUE;
        private long lastRefreshOffered;
        private boolean rateSeeded;
        /** O nó estava congelado na última janela: a próxima medição recomeça do instante da retomada. */
        private boolean resumingMeasurement;
        private final LongAdder rateFrozenWindows = new LongAdder();
        /** Estado {@code SPILLING} do nó (política {@code SPILL}). Só muda sob {@link #lock}. */
        private boolean spilling;
        /** Spill do nó, criado na primeira entrada em {@code SPILLING}. Escrito sob {@link #lock}. */
        private volatile NodeSpill spill;
        /**
         * Rotas com amostras no spill deste nó, pela identidade da rota ({@code routeId}, gravada em cada amostra):
         * uma rota nova da mesma série e geração nunca herda as amostras de uma rota destacada. Muda sob o
         * {@code route.lock} da rota.
         */
        private final ConcurrentMap<Long, SeriesRoute> spilledRoutes = new ConcurrentHashMap<>();
        /** Pausas de spill aplicadas neste buffer (destino de séries redirecionadas), por rota. Sob {@link #lock}. */
        private final Map<SeriesRoute, PendingWrites.Delay> spillPauses = new HashMap<>();
        private volatile long lastSpillLostLogMs = Long.MIN_VALUE;
        /** Rotas com amostras no spill deste nó e outro dono (pausadas no dono novo). Muda sob o {@code route.lock}. */
        private final Set<SeriesRoute> pausedRoutes = ConcurrentHashMap.newKeySet();
        /** Rotas que saíram do mapa com amostras no spill deste nó, à espera do descarte. Sob o {@code route.lock}. */
        private final Set<SeriesRoute> detachedRoutes = ConcurrentHashMap.newKeySet();
        /** Teto efetivo do spill; {@code 0} até o primeiro recálculo. */
        private volatile long spillEffectiveMax;
        private volatile double spillCoverageSeconds = Double.POSITIVE_INFINITY;
        /** Média móvel de bytes por amostra do codec do spill. */
        private volatile double bytesPerSample = SpillSizing.DEFAULT_BYTES_PER_SAMPLE;
        /**
         * Média móvel dos bytes de cabeçalho de registro por amostra (o de cada bloco dividido pelas amostras
         * dele); só entra no teto {@code auto} e na cobertura, fora da métrica de bytes por amostra.
         */
        private volatile double queueRecordBytesPerSample = SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE;
        /** Teto do nó cortado pelo disco no último cálculo fora do congelamento. */
        private volatile boolean spillCeilingDiskLimited;
        /** Bytes por amostra do último cálculo do teto fora do congelamento; a cobertura usa estes. */
        private volatile double sizingBytesPerSample = SpillSizing.DEFAULT_BYTES_PER_SAMPLE;
        /** Cabeçalho de registro por amostra do último cálculo do teto fora do congelamento. */
        private volatile double sizingQueueRecordBytesPerSample = SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE;
        private boolean bytesPerSampleSeeded;
        private volatile long lastSizingMs = Long.MIN_VALUE;
        private volatile long lastUndersizedWarnMs = Long.MIN_VALUE;
        private volatile long lastBytesMeasureMs = Long.MIN_VALUE;

        NodeBuffer(String nodeId) {
            this.nodeId = nodeId;
        }

        void recordBytesPerSample(long bytes, long samples) {
            rateLock.lock();
            try {
                bytesPerSample = SpillSizing.updateBytesPerSample(bytesPerSample, bytes, samples, bytesPerSampleSeeded);
                queueRecordBytesPerSample = SpillSizing.updateQueueRecordBytesPerSample(queueRecordBytesPerSample,
                        samples, bytesPerSampleSeeded);
                bytesPerSampleSeeded = samples > 0 || bytesPerSampleSeeded;
            } finally {
                rateLock.unlock();
            }
        }

        /**
         * Reavalia {@link #stalled}, o critério do spill para "nó parado": com ao menos {@code lot} amostras esperando
         * por mais de {@value #STALL_WINDOW_MS} ms, menos de {@code lot} tiveram desfecho definitivo. Sai no primeiro
         * lote com desfecho ou quando a fila cai abaixo de um lote. Com só séries pausadas pelo spill na memória, o nó
         * não está parado: não há o que ele possa receber. Chamado só pelo tick.
         */
        void refreshStalled(long nowMs, long lot) {
            boolean waiting;
            boolean fullLot;
            lock.lock();
            try {
                fullLot = queue.size() >= lot && !queue.onlyPaused(spillPauses.size());
                waiting = fullLot || inFlight.get();
            } finally {
                lock.unlock();
            }
            long total = settled.sum();
            if (stallWindowStartMs == Long.MIN_VALUE || !waiting || total - stallWindowSettled >= lot) {
                stalled = false;
                stallWindowStartMs = nowMs;
                stallWindowSettled = total;
            } else if (nowMs - stallWindowStartMs >= STALL_WINDOW_MS) {
                stalled |= fullLot;
                stallWindowStartMs = nowMs;
                stallWindowSettled = total;
            }
        }

        /**
         * A taxa ofertada, a capacidade por tempo e o teto do spill não são atualizados enquanto o nó está em backoff
         * de transporte ou em manutenção: a taxa cairia pela própria parada (ou pelo back-pressure a montante).
         */
        private boolean isRateFrozen() {
            return backoffAttempts.get() > 0 || maintenance;
        }
        private final ReentrantLock rateLock = new ReentrantLock();

        void refreshRate(long nowMs, double windowSeconds) {
            rateLock.lock();
            try {
                if (lastRefreshMs == Long.MIN_VALUE) {
                    lastRefreshMs = nowMs;
                    lastRefreshOffered = offered.sum();
                    return;
                }
                long elapsedMs = nowMs - lastRefreshMs;
                if (elapsedMs < RATE_REFRESH_INTERVAL_MS) {
                    return;
                }
                long total = offered.sum();
                if (isRateFrozen()) {
                    // Janela descartada: a EWMA e a capacidade ficam no último valor bom.
                    rateFrozenWindows.increment();
                    resumingMeasurement = true;
                    lastRefreshMs = nowMs;
                    lastRefreshOffered = total;
                    return;
                }
                if (resumingMeasurement) {
                    // Primeira janela depois da volta: mede a partir da retomada, sem o que veio durante a queda.
                    resumingMeasurement = false;
                    lastRefreshMs = nowMs;
                    lastRefreshOffered = total;
                    return;
                }
                double instant = (total - lastRefreshOffered) * 1000.0 / elapsedMs;
                lastRefreshMs = nowMs;
                lastRefreshOffered = total;
                if (!rateSeeded) {
                    offeredRate = instant;
                    rateSeeded = true;
                } else {
                    double alpha = 1.0 - Math.exp(-elapsedMs / OFFERED_RATE_TIME_CONSTANT_MS);
                    offeredRate += alpha * (instant - offeredRate);
                }
                if (windowSeconds > 0.0) {
                    double wanted = Math.ceil(offeredRate * windowSeconds);
                    long capacity = wanted >= Long.MAX_VALUE / 2.0 ? Long.MAX_VALUE / 2 : (long) wanted;
                    timeCapacity = Math.max(BufferLimit.MIN_TIME_CAPACITY_SAMPLES, capacity);
                }
            } finally {
                rateLock.unlock();
            }
        }

        int nextBackoffAttempt() {
            return backoffAttempts.incrementAndGet();
        }

        void resetBackoffAttempts() {
            backoffAttempts.set(0);
        }
    }
}
