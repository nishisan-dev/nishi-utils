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
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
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
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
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
 * <p><strong>Marcas de escrita ({@link NgrrdClusterConfig.WriteFailureReporting#MARKS}).</strong> {@link #mark()}
 * fotografa {@code submitted} das rotas pendentes e registra em cada uma um waiter (marca, fronteira), sem esperar.
 * {@code completeWrites} libera os waiters cuja fronteira foi alcançada e atribui a cada marca as falhas ainda não
 * reportadas até a fronteira — cada falha vai para exatamente uma marca. Uma rota com falha não reportada fica no
 * índice de pendentes até ser colhida; as barreiras, nesse modo, não lançam por falha de escrita. As marcas concluem
 * em ordem, num executor próprio e fora de qualquer lock interno. Ordem de locks: {@code markLock → route.lock →}
 * lock da marca; nunca {@code route.lock → markLock}.</p>
 *
 * <p><strong>Rota efêmera (8.17, §4.1).</strong> A rota de uma série existe enquanto há algo em andamento nela: é
 * criada na abertura ({@link #beginGeneration}) ou na admissão ({@link #activate}) e, quiescente ({@link #quiescent}) e
 * ociosa, sai pela varredura ({@link #sweepRoutes}) mesmo com escritores ligados; a escrita seguinte a recria. Como ela
 * só sai quiescente, duas rotas da mesma geração nunca têm amostras admitidas ao mesmo tempo. Uma rota substituída por
 * outra geração pode ainda ter um lote em voo: por isso cada amostra leva a rota que a admitiu, e a resposta só vale
 * para ela. Uma barreira nunca espera numa rota que já saiu ({@link #lockCurrent}). Ordem de locks: bin de
 * {@link #routes} → {@code route.lock} → lock do buffer.</p>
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
    /**
     * Saltos de {@code WRONG_OWNER} aceitos num mesmo episódio antes de desconfiar da cadeia e confirmar o
     * dono no líder — folga para a cadeia legítima origem → intermediário → destino.
     */
    static final int MAX_REDIRECT_HOPS = 4;
    /** Teto de cada consulta ao líder para desempatar dicas contraditórias (limitado também por {@code retryPolicy.timeout()}). */
    static final Duration OWNER_LOOKUP_MAX_WAIT = Duration.ofSeconds(5);
    /** Sem release em curso numa rota ({@code SeriesRoute.releaseBoundary}). */
    private static final long NO_RELEASE = -1L;
    /**
     * Contexto fixo das rotas abertas sem holder explícito ({@link #beginGeneration(String, String, String)}): sem época,
     * nunca se fecha e nunca deixa a rota. Não reabre a série nem recebe avisos.
     */
    static final WriterContext PINNED = new WriterContext() {
        @Override public boolean admissible() { return true; }
        @Override public long writerEpoch() { return 0L; }
        @Override public boolean pinsGeneration() { return true; }
        @Override public boolean openedOn(String owner) { return false; }
        @Override public boolean reopen(String seriesKey) { return false; }
        @Override public void onTerminal(String seriesKey, String generation, NgrrdClusterException failure,
                long fencedEpoch) { }
        @Override public void onOwnerChanged(String seriesKey, String generation, String owner,
                boolean fencingConfirmed, String supersededOwner) { }
    };
    private static final WriterContext[] NO_CONTEXTS = new WriterContext[0];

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
    private final Clock clock;
    /** {@code null} = nenhuma integração de métricas configurada (ver {@link NgrrdClusterConfig#metricsListener()}). */
    private final NgrrdClusterMetricsListener metricsListener;
    /** {@code null} junto com {@link #metricsListener}; monta o {@code ClientMetricsSnapshot} completo sob demanda. */
    private final Supplier<ClientMetricsSnapshot> metricsSupplier;

    /** A cada {@value #METRICS_TICK_INTERVAL} ticks (~{@code batchMaxDelay × 50}, ≈10 s por padrão). */
    private static final int METRICS_TICK_INTERVAL = 50;

    private final ConcurrentMap<String, NodeBuffer> buffers = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, SeriesRoute> routes = new ConcurrentHashMap<>();
    /**
     * Quantas rotas vivas (no mapa, não destacadas) estão terminais pela cerca ({@code fenceCode != null}). Cada rota
     * entra na conta em {@link #fenceLocked} e sai em {@link #clearFenceLocked} ou ao ser destacada
     * ({@link #detachLocked}), sempre sob o {@code route.lock} em que o campo muda. Com {@code 0}, o {@code sendBatch}
     * pula a checagem de cerca local de cada série do lote.
     */
    private final AtomicInteger fencedRoutes = new AtomicInteger();
    /** Quantas rotas vivas têm {@code unfenced} ligado ({@link #setUnfencedLocked}); sai com a rota. */
    private final AtomicInteger unfencedRoutes = new AtomicInteger();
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
    private final ConcurrentLinkedQueue<SeriesRoute> ownerLookupQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean ownerLookupRunning = new AtomicBoolean(false);
    /** Último WARNING de falha da consulta ao líder — rate limit global (uma consulta cobre várias séries). */
    private final AtomicLong lastOwnerLookupFailureLogMs = new AtomicLong(Long.MIN_VALUE);
    private final Thread tickThread;
    /** Varredura das rotas ({@link #sweepRoutes}), fora da thread do tick para não atrasar o flush por tempo. */
    private final Thread sweepThread;

    /**
     * Uma troca de dono da rota precisa ser avisada aos contextos: liga {@code route.redirectPending}, que segura as
     * admissões e a saída da rota até o aviso terminar. Devolve {@code true} se quem chama avisa
     * ({@link #notifyOwner}, obrigatório depois de soltar o lock). {@code false}: outra thread já está avisando e relê o
     * dono antes de encerrar, então esta troca é dela; nunca há dois avisos da mesma rota ao mesmo tempo, e um dono
     * antigo não chega depois de um mais novo. Sob {@code route.lock}.
     */
    private static boolean claimOwnerNotice(SeriesRoute route) {
        if (route.redirectPending) {
            return false;
        }
        route.redirectPending = true;
        return true;
    }

    /** Fim do aviso de {@link #claimOwnerNotice}: libera as admissões. Sob {@code route.lock}. */
    private static void endOwnerNotice(SeriesRoute route) {
        route.redirectPending = false;
        route.progress.signalAll();
    }

    /**
     * Avisa os contextos da rota do dono atual dela, e de novo enquanto ele mudar durante o aviso: sem isso, o escritor
     * seguiria com o dono antigo. Só para quem recebeu {@code true} de {@link #claimOwnerNotice}; fora de qualquer lock.
     *
     * <p>O aviso leva se a cerca do dono está confirmada ({@code route.ownerConfirmed}). Um eco aplicado antes do aviso
     * da troca é descartado pelo contexto que ainda não sabe dela; relida a rota, a confirmação é repetida. O aviso
     * repetido só substitui o anterior ({@code supersededOwner}): um contexto que nesse meio tempo reabriu a série em
     * outro dono fica nele. Uma rota que saiu do mapa não avisa mais: a chave já é de outra geração.</p>
     *
     * @return {@code true} se a rota, sem escritor, só esperava o aviso e saiu do mapa aqui
     */
    private boolean notifyOwner(SeriesRoute route) {
        String told = null;
        boolean toldConfirmed = false;
        boolean retire = false;
        boolean ended = false;
        try {
            while (!ended) {
                String owner;
                boolean confirmed;
                WriterContext[] contexts;
                route.lock.lock();
                try {
                    owner = route.owner;
                    confirmed = route.ownerConfirmed;
                    contexts = route.holders;
                    if (!isCurrent(route) || (owner.equals(told) && (toldConfirmed || !confirmed))) {
                        endOwnerNotice(route);
                        ended = true;
                        retire = retirable(route);
                    }
                } finally {
                    route.lock.unlock();
                }
                if (ended) {
                    break;
                }
                if (owner.equals(told)) {
                    notifyConfirmed(route, owner, contexts);
                } else {
                    tellOwner(route, owner, confirmed, told, contexts);
                }
                told = owner;
                toldConfirmed = confirmed;
            }
        } finally {
            if (!ended) {
                route.lock.lock();
                try { endOwnerNotice(route); }
                finally { route.lock.unlock(); }
            }
        }
        return retire && tryRemove(route);
    }

    private void tellOwner(SeriesRoute route, String owner, boolean confirmed, String supersededOwner,
            WriterContext[] contexts) {
        routeProbe.beforeOwnerChanged(route.key, owner);
        for (WriterContext context : contexts) {
            try {
                context.onOwnerChanged(route.key, route.generation, owner, confirmed, supersededOwner);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao avisar um escritor de " + route.key + " do dono novo " + owner, e);
            }
        }
    }

    /** {@code owner} confirmou a cerca: fica na rota se ele ainda for o dono dela. Fora de lock. */
    private static void markOwnerConfirmed(SeriesRoute route, String owner) {
        route.lock.lock();
        try {
            if (owner.equals(route.owner)) {
                route.ownerConfirmed = true;
            }
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * {@code owner} confirmou a cerca, pela conferência da capacidade ou pelo eco de um lote: cada contexto que ainda não
     * o tinha como confirmado é avisado ({@link WriterContext#onOwnerConfirmed}). Fora de qualquer lock: o aviso pode
     * chegar depois de uma troca de dono, e é o contexto que o descarta.
     */
    private void notifyConfirmed(SeriesRoute route, String owner, WriterContext... contexts) {
        routeProbe.beforeOwnerConfirmed(route.key, owner);
        for (WriterContext context : contexts) {
            try {
                if (!context.openedOn(owner)) {
                    context.onOwnerConfirmed(route.key, route.generation, owner);
                }
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao avisar um escritor de " + route.key + " da cerca de " + owner, e);
            }
        }
    }

    /** Foto dos contextos ligados à rota; o array nunca é alterado depois de publicado. Toma o {@code route.lock}. */
    private static WriterContext[] contextsOf(SeriesRoute route) {
        route.lock.lock();
        try {
            return route.holders;
        } finally {
            route.lock.unlock();
        }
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
     * Avisado com a chave da série quando a rota dela sai do mapa: encerra o episódio de reabertura adiada
     * ({@code ClientMaintenance.endDeferredEpisode}), que não pode sobreviver à rota. Chamado dentro do {@code compute}
     * da chave e sob o lock da rota: precisa ser barato, não bloquear e não voltar ao dispatcher.
     */
    private volatile Consumer<String> routeRemovedListener = key -> { };

    void routeRemovedListener(Consumer<String> listener) {
        this.routeRemovedListener = listener != null ? listener : key -> { };
    }

    /**
     * Limites das rotas de escrita (§4.1).
     *
     * @param activeIdleTtl ociosidade que despeja uma rota quiescente ({@code client.routes.activeIdleTtl})
     * @param maxActive     teto de rotas acima do qual as quiescentes mais antigas saem ({@code client.routes.maxActive})
     * @param sweepInterval intervalo da varredura automática; zero a desliga (testes, que chamam {@link #sweepRoutes})
     */
    record RouteLimits(Duration activeIdleTtl, int maxActive, Duration sweepInterval) {

        static final Duration DEFAULT_SWEEP_INTERVAL = Duration.ofSeconds(5);
        static final RouteLimits DEFAULT = new RouteLimits(Duration.ofSeconds(30), 1_048_576, DEFAULT_SWEEP_INTERVAL);

        RouteLimits {
            Objects.requireNonNull(activeIdleTtl, "activeIdleTtl");
            Objects.requireNonNull(sweepInterval, "sweepInterval");
            if (activeIdleTtl.isNegative() || sweepInterval.isNegative()) {
                throw new IllegalArgumentException("activeIdleTtl e sweepInterval devem ser >= 0");
            }
            if (maxActive < 1) {
                throw new IllegalArgumentException("maxActive deve ser >= 1: " + maxActive);
            }
        }
    }

    private volatile RouteLimits routeLimits = RouteLimits.DEFAULT;

    /** Troca os limites das rotas; vale a partir da próxima varredura. */
    void routeLimits(RouteLimits limits) {
        this.routeLimits = Objects.requireNonNull(limits, "limits");
    }

    /**
     * Cache de rotas do cliente: guarda o dono, a geração e a recusa terminal de cada rota que sai. {@code null} = sem
     * cache; as recusas se perdem com a rota, e o nó recusa de novo.
     */
    private volatile RouteCache routeCache;

    void routeCache(RouteCache cache) {
        this.routeCache = cache;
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
    /** {@code false} só nos testes do invariante da reserva: os segmentos do spill não compactam. */
    private volatile boolean spillCompaction = true;
    /** Espera pelo fim de cada thread de spill no {@code close()}; ajustável só nos testes. */
    private volatile long spillStopTimeoutMs = SPILL_STOP_TIMEOUT_MS;
    /** Só para testes: segura o reabastecimento e a rotação de todos os spills (as gravações continuam). */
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
     * Ganchos dos testes nas janelas de corrida do ciclo de vida da rota, chamados fora do lock de qualquer rota e de
     * qualquer {@code compute} (o de {@link #beforeBarrierLock} pode estar sob {@code markLock}). Em produção é sempre
     * {@link #NONE}.
     */
    interface RouteProbe {
        /** Nenhum gancho. */
        RouteProbe NONE = new RouteProbe() { };

        /** Antes de avisar os contextos da rota de um terminal. */
        default void beforeTerminal(String seriesKey, NgrrdClusterException failure) { }

        /** Admissão sem rota (ou com a rota saindo do mapa), antes do {@code compute} que a cria. */
        default void beforeActivation(String seriesKey) { }

        /** Admissão com a rota em mãos, antes de tomar o lock dela. */
        default void beforeAdmission(String seriesKey) { }

        /** Barreira que já achou a rota da chave, antes de tomar o lock dela. */
        default void beforeBarrierLock(String seriesKey) { }

        /** Varredura que já escolheu a rota para despejo, antes de removê-la. */
        default void beforeRemoval(String seriesKey) { }

        /** Antes de avisar os contextos da rota de que o dono passou a ser {@code owner}. */
        default void beforeOwnerChanged(String seriesKey, String owner) { }

        /** Antes de avisar os contextos da rota de que {@code owner} confirmou a cerca. */
        default void beforeOwnerConfirmed(String seriesKey, String owner) { }
    }

    private volatile RouteProbe routeProbe = RouteProbe.NONE;

    /** Instala os ganchos de teste ({@code null} volta a {@link RouteProbe#NONE}). */
    void routeProbe(RouteProbe probe) {
        this.routeProbe = probe != null ? probe : RouteProbe.NONE;
    }

    /**
     * Avisa os contextos da rota de uma falha terminal da geração dela. {@code fencedEpoch > 0} quando o terminal é da
     * cerca ({@code FENCED} ou {@code UNSUPPORTED_BY_NODE}): a época sob a qual ele foi decidido, que cada contexto
     * confere de novo (o aviso pode chegar depois de um {@code open} com época maior). {@code 0} nos outros terminais.
     * Fora de qualquer lock: um contexto pode se fechar aqui, e o fechamento solta a rota.
     */
    private void notifyTerminal(SeriesRoute route, NgrrdClusterException failure, long fencedEpoch) {
        routeProbe.beforeTerminal(route.key, failure);
        if (failure.code() == ErrorCode.SERIES_DELETED) {
            placementLookup.noteDeleted(route.key, route.generation);
        }
        notifyTerminal(route, contextsOf(route), failure, fencedEpoch);
    }

    private static void notifyTerminal(SeriesRoute route, WriterContext[] contexts, NgrrdClusterException failure,
            long fencedEpoch) {
        for (WriterContext context : contexts) {
            try {
                context.onTerminal(route.key, route.generation, failure, fencedEpoch);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao avisar um escritor do terminal de " + route.key, e);
            }
        }
    }

    /**
     * Avisa o terminal da cerca decidido sob {@code epoch}, só se a rota ainda recusar essa época (conferido sob
     * {@code route.lock}): um {@code open} com época maior que limpou a rota entre a decisão e o aviso cancela o aviso.
     * Cada contexto confere de novo a própria época (a subida pode chegar depois desta conferência). Fora de lock.
     */
    private void notifyFenceTerminal(SeriesRoute route, NgrrdClusterException failure, long epoch) {
        route.lock.lock();
        try {
            if (!refusesEpoch(route, epoch)) {
                return;
            }
        } finally {
            route.lock.unlock();
        }
        notifyTerminal(route, failure, Math.max(1L, epoch));
    }

    /**
     * A cerca da rota recusa um escritor de época {@code epoch}: ela vale até {@link SeriesRoute#fenceEpoch}, e um
     * contexto de época maior segue escrevendo. Sob {@code route.lock}.
     */
    private static boolean refusesEpoch(SeriesRoute route, long epoch) {
        return route.fenceCode != null && epoch <= route.fenceEpoch;
    }

    /**
     * A cerca recusa a rota inteira (a maior época que ela já viu), e não só um contexto de época menor. É o que as
     * barreiras, que não têm época, consultam. Sob {@code route.lock}.
     */
    private static boolean fencedOut(SeriesRoute route) {
        return refusesEpoch(route, route.writerEpoch);
    }

    /**
     * Confere se um nó honra a cerca por escritor ({@code write.fencing}) antes de uma rota com epoch segui-lo num
     * redirecionamento (D9). Só {@link NodeCapabilities.Support#REFUSED} recusa; com a capacidade não confirmada por
     * prazo ou transporte ({@link NodeCapabilities.Support#UNKNOWN}), o eco do próximo lote decide. Pode bloquear
     * (leitura forte no líder); nunca é chamada sob lock.
     */
    @FunctionalInterface
    interface FencingSupport {
        /** Nenhuma conferência: todo nó é aceito, sem confirmação (testes e uso sem catálogo). */
        FencingSupport ANY = nodeId -> NodeCapabilities.Support.UNKNOWN;

        NodeCapabilities.Support support(String nodeId);
    }

    /**
     * Resultado da conferência da cerca de um dono novo.
     *
     * @param refusal   recusa confirmada, ou {@code null}
     * @param confirmed {@code true} só com a capacidade confirmada; sem consulta ou com status desconhecido,
     *                  {@code false}
     */
    private record OwnerCheck(NgrrdClusterException refusal, boolean confirmed) {
        static final OwnerCheck UNCHECKED = new OwnerCheck(null, false);
        static final OwnerCheck CONFIRMED = new OwnerCheck(null, true);
    }

    /** Conferência memorizada de um nó: quando terminou ({@code nanoTime}) e o resultado. */
    private record MemorizedCheck(long atNanos, OwnerCheck result) { }

    /** Intervalo mínimo entre dois {@code NGRRD_WRITER_UNFENCED} do mesmo nó. */
    static final long UNFENCED_WARN_INTERVAL_MS = 60_000L;
    /** {@code client.requireFencing} (D40): falta de eco torna a rota terminal em vez de só avisar. */
    private volatile boolean requireFencing;
    private volatile FencingSupport fencingSupport = FencingSupport.ANY;
    private volatile ToLongFunction<String> fencingAdvertisedAt = nodeId -> -1L;
    /** Amostras que terminaram com {@code FENCED} (recusadas pelo dono ou falhadas no cliente). */
    private final LongAdder fencedCount = new LongAdder();
    /** Amostras do epoch anterior concluídas pela drenagem de um {@code open} que subiu o epoch. */
    private final LongAdder drainedOnReopenCount = new LongAdder();
    /** Último {@code NGRRD_WRITER_UNFENCED} por nó. */
    private final ConcurrentMap<String, Long> lastUnfencedWarnMs = new ConcurrentHashMap<>();
    /** Avisos {@code NGRRD_WRITER_UNFENCED} suprimidos por nó desde o último emitido. */
    private final ConcurrentMap<String, LongAdder> suppressedUnfencedWarns = new ConcurrentHashMap<>();
    /**
     * Validade da conferência de {@code write.fencing} por nó: um líder lento custa no máximo uma espera por nó nessa
     * janela (e não uma por série redirecionada na mesma drenagem). Uma recusa memorizada só vale para a escrita direta
     * ({@link #checkCapability}), que não fica terminal com ela.
     */
    static final long FENCING_CHECK_TTL_MS = 2_000L;
    /** Última conferência de {@code write.fencing} de cada nó. */
    private final ConcurrentMap<String, MemorizedCheck> fencingChecks = new ConcurrentHashMap<>();

    /**
     * Política da cerca por escritor no cliente (8.16.0): {@code requireFencing} ({@code client.requireFencing}, D40)
     * e a conferência de {@code write.fencing} no redirecionamento ({@code null} = {@link FencingSupport#ANY}).
     */
    void fencingPolicy(boolean requireFencing, FencingSupport support) {
        fencingPolicy(requireFencing, support, nodeId -> -1L);
    }

    /**
     * Como {@link #fencingPolicy(boolean, FencingSupport)}, com a consulta local do {@code reportedAtEpochMs} do status de
     * um nó que anuncia {@code write.fencing} ({@code -1} quando não anuncia): um status mais novo encerra a recusa por nó
     * de {@code requireFencing} (§3.7) antes dos {@value #UNFENCED_NODE_PROBE_MS} ms. Precisa responder rápido, sem RPC.
     */
    void fencingPolicy(boolean requireFencing, FencingSupport support, ToLongFunction<String> advertisedAt) {
        this.requireFencing = requireFencing;
        this.fencingSupport = support != null ? support : FencingSupport.ANY;
        this.fencingAdvertisedAt = Objects.requireNonNull(advertisedAt, "advertisedAt");
        fencingChecks.clear();
        unfencedNodes.clear();
    }

    /**
     * Consulta local de {@code write.fencing.batchEpoch} (8.17, §8.3 e D26), feita no envio de cada lote: nunca lê o
     * líder nem espera. Precisa responder rápido.
     */
    @FunctionalInterface
    interface BatchEpochSupport {
        /** Nenhum nó anuncia a forma compacta: todo lote vai na forma da 8.16 (testes e uso sem catálogo). */
        BatchEpochSupport NONE = nodeId -> -1L;

        /**
         * {@code reportedAtEpochMs} do status local de {@code nodeId} quando ele anuncia
         * {@code write.fencing.batchEpoch}; negativo quando não anuncia ou não há status (suporte desconhecido conta
         * como ausente, §9.1).
         */
        long advertisedAt(String nodeId);
    }

    /** Intervalo mínimo entre dois {@code NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED} do mesmo nó. */
    static final long BATCH_EPOCH_UNCONFIRMED_WARN_INTERVAL_MS = 60_000L;
    private volatile BatchEpochSupport batchEpochSupport = BatchEpochSupport.NONE;
    /**
     * Nós marcados como "forma antiga" (§8.3): um lote compacto voltou sem {@code batchWriterEpochHonored}. O valor é o
     * {@code reportedAtEpochMs} do status com que o lote foi montado; o nó só volta à forma compacta quando o status
     * local anunciar a capacidade com um {@code reportedAtEpochMs} maior. Comparar com o relógio do próprio nó evita
     * depender do relógio do cliente.
     */
    private final ConcurrentMap<String, Long> legacyBatchFormSince = new ConcurrentHashMap<>();
    /** Último {@code NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED} por nó. */
    private final ConcurrentMap<String, Long> lastBatchEpochUnconfirmedWarnMs = new ConcurrentHashMap<>();
    /** Lotes compactos sem eco de leitura cujas séries da época padrão voltaram para a fila (métrica). */
    private final LongAdder batchEpochFallbacksCount = new LongAdder();

    /** Consulta local de {@code write.fencing.batchEpoch} ({@code null} = {@link BatchEpochSupport#NONE}). */
    void batchEpochSupport(BatchEpochSupport support) {
        this.batchEpochSupport = support != null ? support : BatchEpochSupport.NONE;
    }

    /** {@code writerEpoch.batchEpochFallbacks}: lotes compactos reenviados na forma da 8.16 por falta do eco. */
    long batchEpochFallbacks() {
        return batchEpochFallbacksCount.sum();
    }

    /**
     * {@code reportedAtEpochMs} do status com que {@code owner} recebe a forma compacta, ou {@code -1} para a forma da
     * 8.16: sem a capacidade no status local, suporte desconhecido, ou nó marcado como "forma antiga" sem status mais
     * novo que a marcação. Uma falha da consulta local vai para o log e conta como ausência.
     */
    private long compactBatchAdvertisedAt(String owner) {
        long advertisedAt;
        try {
            advertisedAt = batchEpochSupport.advertisedAt(owner);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao consultar write.fencing.batchEpoch de " + owner);
            return -1L;
        }
        if (advertisedAt < 0) {
            return -1L;
        }
        Long markedAt = legacyBatchFormSince.get(owner);
        if (markedAt != null) {
            if (advertisedAt <= markedAt) {
                return -1L;
            }
            legacyBatchFormSince.remove(owner, markedAt);
        }
        return advertisedAt;
    }

    /**
     * Época padrão do lote (D12): a mais frequente entre as séries (cada série leva uma época só no lote, D31). Empate
     * vai para a maior. Sem nenhuma segunda época no lote (o caso comum), nenhum mapa é alocado.
     */
    static long mostFrequentEpoch(Collection<List<Pending>> seriesWrites) {
        return EpochTally.of(seriesWrites).mostFrequent();
    }

    /** Contagem das épocas das séries de um lote ({@link #mostFrequentEpoch}), feita enquanto o lote é montado. */
    private static final class EpochTally {
        private long first;
        private int firstCount;
        /** Só a partir da segunda época distinta. */
        private Map<Long, int[]> counts;

        static EpochTally of(Collection<List<Pending>> seriesWrites) {
            EpochTally tally = new EpochTally();
            for (List<Pending> writes : seriesWrites) {
                tally.add(writes.get(0).epoch());
            }
            return tally;
        }

        /** Mais uma série, com a época {@code epoch}. */
        void add(long epoch) {
            if (counts == null) {
                if (firstCount == 0 || epoch == first) {
                    first = epoch;
                    firstCount++;
                    return;
                }
                counts = new HashMap<>();
                counts.put(first, new int[]{firstCount});
            }
            counts.computeIfAbsent(epoch, ignored -> new int[1])[0]++;
        }

        long mostFrequent() {
            if (counts == null) {
                return first;
            }
            long best = 0L;
            int bestCount = -1;
            for (Map.Entry<Long, int[]> entry : counts.entrySet()) {
                int count = entry.getValue()[0];
                if (count > bestCount || (count == bestCount && entry.getKey() > best)) {
                    best = entry.getKey();
                    bestCount = count;
                }
            }
            return best;
        }
    }

    /**
     * Lote compacto sem {@code batchWriterEpochHonored} (§8.3, D11): o dono não leu a época padrão. As séries que
     * dependiam dela e voltaram {@code OK} ou {@code FENCED} (os dois status que dependem da época) saem de
     * {@code bySeries} e voltam para a frente da fila, para o reenvio na forma da 8.16; o nó fica marcado como "forma
     * antiga". As séries com época explícita no mapa de exceções seguem para o {@code applyStatus}: o dono leu a época
     * delas. Os demais status (dono errado, migração, série apagada...) não dependem da época e também seguem.
     */
    private void fallBackFromCompactBatch(String owner, NodeBuffer buf, Map<String, List<Pending>> bySeries,
            long defaultEpoch, long advertisedAt, WriteBatchResponse response, int batchSamples) {
        legacyBatchFormSince.merge(owner, advertisedAt, Math::max);
        List<Pending> requeue = new ArrayList<>();
        int requeuedSeries = 0;
        Iterator<Map.Entry<String, List<Pending>>> it = bySeries.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<String, List<Pending>> entry = it.next();
            if (entry.getValue().get(0).epoch() != defaultEpoch) {
                continue;
            }
            SeriesStatus status = response.statusBySeries().get(entry.getKey());
            if (status != SeriesStatus.OK && status != SeriesStatus.FENCED) {
                continue;
            }
            requeue.addAll(entry.getValue());
            requeuedSeries++;
            it.remove();
        }
        batchEpochFallbacksCount.increment();
        requeueFront(buf, requeue);
        long now = clock.millis();
        boolean[] emit = {false};
        lastBatchEpochUnconfirmedWarnMs.compute(owner, (node, last) -> {
            if (last == null || now - last >= BATCH_EPOCH_UNCONFIRMED_WARN_INTERVAL_MS) {
                emit[0] = true;
                return now;
            }
            return last;
        });
        if (emit[0]) {
            LOGGER.warning("NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED nó=" + owner + " lote=" + batchSamples
                    + " reenviadas=" + requeue.size() + " séries=" + requeuedSeries);
        }
    }

    /**
     * Conferência da cerca do dono novo {@code newOwner} para a rota com epoch. Sem epoch, ou sem troca de dono, não
     * consulta nada. Uma falha inesperada da conferência vai para o log e não recusa.
     */
    private OwnerCheck checkNewOwner(SeriesRoute route, String currentOwner, String newOwner, ProbeTurn turn) {
        if (route.writerEpoch <= 0 || newOwner == null || newOwner.equals(currentOwner)) {
            return OwnerCheck.UNCHECKED;
        }
        NgrrdClusterException refusal = registeredRefusal(newOwner, turn);
        // A recusa torna a rota terminal: nunca por uma resposta memorizada.
        return refusal != null ? new OwnerCheck(refusal, false) : checkCapability(route.key, newOwner, turn, false);
    }

    /** Recusa por nó de {@code requireFencing} ({@link #refusedAsUnfenced}), ou {@code null}. Só local; fora de lock. */
    private NgrrdClusterException registeredRefusal(String owner, ProbeTurn turn) {
        return refusedAsUnfenced(owner, turn)
                ? new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, owner + " respondeu sem confirmar a cerca;"
                        + " client.requireFencing exige a cerca")
                : null;
    }

    /**
     * Conferência de {@code write.fencing} de {@code newOwner}, que pode ler o líder. Uma recusa do líder já responde a
     * sondagem de {@code turn}: a vez é gasta sem lote, senão cada escrita recusada leria o líder de novo. Fora de
     * lock.
     *
     * @param recentRefusal {@code true} aceita uma recusa memorizada há até {@value #FENCING_CHECK_TTL_MS} ms, para quem
     *                      só perde esta escrita; {@code false} a confere de novo, para quem fica terminal com ela: um
     *                      nó que acaba de anunciar {@code write.fencing} (rolling upgrade) não pode fechar um handle
     *                      por uma resposta velha. A recusa memorizada não gasta a vez de {@code turn}
     */
    private OwnerCheck checkCapability(String seriesKey, String newOwner, ProbeTurn turn, boolean recentRefusal) {
        MemorizedCheck memorized = fencingChecks.get(newOwner);
        if (memorized != null && (recentRefusal || memorized.result().refusal() == null)
                && System.nanoTime() - memorized.atNanos() < TimeUnit.MILLISECONDS.toNanos(FENCING_CHECK_TTL_MS)) {
            return memorized.result();
        }
        NodeCapabilities.Support support;
        try {
            support = fencingSupport.support(newOwner);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao conferir write.fencing em " + newOwner + " para " + seriesKey);
            support = NodeCapabilities.Support.UNKNOWN;
        }
        OwnerCheck result = switch (support) {
            case ADVERTISED -> OwnerCheck.CONFIRMED;
            case UNKNOWN -> OwnerCheck.UNCHECKED;
            case REFUSED -> new OwnerCheck(new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                    newOwner + " não anuncia " + StorageCapabilities.WRITE_FENCING), false);
        };
        if (result.refusal() != null && turn != null) {
            turn.spend(newOwner);
        }
        fencingChecks.put(newOwner, new MemorizedCheck(System.nanoTime(), result));
        return result;
    }

    /**
     * Torna a rota terminal pela cerca ({@code code}) para os escritores de época {@code <= epoch}: as admissões deles
     * lançam, e as amostras pendentes dessas épocas falham no cliente. Uma época menor que a de uma cerca já registrada
     * não muda nada. {@code failureCode} passa a ser {@code code}, para as barreiras e o release. Sob
     * {@code route.lock}.
     */
    private void fenceLocked(SeriesRoute route, ErrorCode code, String message, long epoch) {
        if (route.fenceCode != null && epoch < route.fenceEpoch) {
            return;
        }
        route.fenceCode = code;
        if (!route.fenceCounted && !route.detached) {
            // Incrementa antes de soltar o lock: quem lê o contador depois deste retorno vê a rota cercada.
            route.fenceCounted = true;
            fencedRoutes.incrementAndGet();
        }
        route.fenceMessage = message;
        route.fenceEpoch = epoch;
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
        SeriesRoute route = lockCurrent(key);
        String routeOwner = null;
        if (route != null) {
            try {
                routeOwner = route.owner;
                // Uma reabertura velha (epoch menor que o da rota) não decide nada sobre a rota.
                if (Objects.equals(route.generation, generation) && writerEpoch >= route.writerEpoch) {
                    setUnfencedLocked(route, true);
                    if (requireFencing) {
                        fenceLocked(route, ErrorCode.UNSUPPORTED_BY_NODE, unfencedMessage(owner, key, writerEpoch, via),
                                writerEpoch);
                    }
                }
            } finally {
                route.lock.unlock();
            }
        }
        noteUnfencedNode(owner);
        warnUnfenced(owner, key, writerEpoch, via);
        if (requireFencing && routeOwner != null) {
            scheduleFlush(routeOwner, buffers.get(routeOwner));
        }
        return requireFencing;
    }

    /**
     * Recusa de {@code client.requireFencing} por nó (§3.7): o nó respondeu {@code OK} sem o eco da cerca. Com a rota
     * efêmera, guardar isso só na rota faria cada rota recriada gravar mais um lote sem cerca.
     *
     * @param sinceMs    instante do registro ou da última sondagem liberada
     * @param reportedAt {@code reportedAtEpochMs} do status local do nó, no registro, se ele anunciava
     *                   {@code write.fencing}; {@code -1} se não anunciava
     */
    private record UnfencedNode(long sinceMs, long reportedAt) { }

    /** Depois deste tempo sem status novo do nó, uma rota volta a sondar a cerca dele. */
    static final long UNFENCED_NODE_PROBE_MS = 60_000L;
    /** Nós sem cerca confirmada ({@link UnfencedNode}); só com {@code requireFencing}. Limitado pelo número de nós. */
    private final ConcurrentMap<String, UnfencedNode> unfencedNodes = new ConcurrentHashMap<>();

    /** Registra que {@code owner} não confirmou a cerca; sem {@code requireFencing}, nada. Fora de lock. */
    private void noteUnfencedNode(String owner) {
        if (requireFencing) {
            unfencedNodes.put(owner, new UnfencedNode(clock.millis(), fencingAdvertised(owner)));
        }
    }

    /** {@code owner} confirmou a cerca num {@code OPEN}: a recusa por nó sai. */
    private void clearUnfencedNode(String owner) {
        if (!unfencedNodes.isEmpty()) {
            unfencedNodes.remove(owner);
        }
    }

    /**
     * Registro de {@code owner} sem cerca confirmada neste momento, ou {@code null}. Lido antes de enviar um lote: o eco
     * dele só desmente este registro ({@link #clearUnfencedNode(String, UnfencedNode)}).
     */
    private UnfencedNode unfencedNode(String owner) {
        return unfencedNodes.isEmpty() ? null : unfencedNodes.get(owner);
    }

    /**
     * {@code owner} ecoou a cerca de um lote enviado com o registro {@code seen} em vigor: a recusa por nó sai. Um
     * registro feito depois do envio fica, porque o eco pode ser anterior a ele e ter sido aplicado com atraso.
     */
    private void clearUnfencedNode(String owner, UnfencedNode seen) {
        if (seen != null) {
            unfencedNodes.remove(owner, seen);
        }
    }

    /** {@code reportedAtEpochMs} do status local de {@code owner} se ele anuncia {@code write.fencing}; senão {@code -1}. */
    private long fencingAdvertised(String owner) {
        try {
            return fencingAdvertisedAt.applyAsLong(owner);
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao consultar o status local de write.fencing de " + owner);
            return -1L;
        }
    }

    /**
     * {@code owner} está registrado sem cerca confirmada e não deve receber amostras com época. O registro sai aqui com
     * um status local mais novo que anuncia {@code write.fencing}. Passados {@link #UNFENCED_NODE_PROBE_MS}, uma única
     * chamada devolve {@code false} (a rota que sonda) e as demais seguem recusadas até a resposta dela, ou por mais um
     * intervalo. A vez de sondar fica em {@code turn}, que passa de novo pelo mesmo nó sem gastar outra. Só consulta
     * local, sem espera; fora de lock.
     *
     * @param turn vez de sondar de quem chama; só é {@code null} sem {@code requireFencing}
     */
    private boolean refusedAsUnfenced(String owner, ProbeTurn turn) {
        UnfencedNode mark = requireFencing ? unfencedNodes.get(owner) : null;
        if (mark == null || turn.holds(owner, mark)) {
            return false;
        }
        if (fencingAdvertised(owner) > mark.reportedAt()) {
            unfencedNodes.remove(owner, mark);
            return false;
        }
        long now = clock.millis();
        if (now - mark.sinceMs() < UNFENCED_NODE_PROBE_MS) {
            return true;
        }
        UnfencedNode probing = new UnfencedNode(now, mark.reportedAt());
        if (!unfencedNodes.replace(owner, mark, probing)) {
            return true;
        }
        turn.take(owner, mark, probing);
        return false;
    }

    /**
     * Vez de sondar um nó sem cerca confirmada ({@link #refusedAsUnfenced}), durante uma admissão ou um redirecionamento.
     * Gasta ({@link #spend}) quando uma amostra segue para o nó, cujo eco decide o registro; senão volta
     * ({@link #release}), e a próxima escrita pode sondar. De uma thread só.
     */
    private final class ProbeTurn {
        private String node;
        private UnfencedNode previous;
        private UnfencedNode probing;

        boolean holds(String owner, UnfencedNode mark) {
            return owner.equals(node) && mark.equals(probing);
        }

        void take(String owner, UnfencedNode mark, UnfencedNode replacement) {
            release();
            node = owner;
            previous = mark;
            probing = replacement;
        }

        /** Uma amostra seguiu para {@code owner}; de outro nó, a vez continua por gastar. */
        void spend(String owner) {
            if (owner.equals(node)) {
                node = null;
            }
        }

        /** Devolve a vez não gasta; um registro mais novo do nó prevalece. */
        void release() {
            if (node != null) {
                unfencedNodes.replace(node, probing, previous);
                node = null;
            }
        }
    }

    /**
     * Um escritor de época {@code epoch} vai passar a valer numa rota que ainda não a tem (rota recriada, ou de um
     * escritor de época menor): confere antes, como no redirecionamento, se o dono honra a cerca. Lança sem admitir nada
     * se o dono está registrado sem cerca confirmada ({@link #refusedAsUnfenced}) ou se o status dele no líder não
     * anuncia {@code write.fencing}. A segunda consulta pode ler o líder: fora de lock, na thread de quem escreve.
     *
     * <p>Um contexto que recria a rota no dono do último {@code OPEN} aceito dele, ou no que confirmou a cerca depois
     * ({@link WriterContext#openedOn}), não faz a segunda consulta: a saída da rota ociosa é invisível para quem escreve,
     * e o eco de cada lote continua sendo a prova da cerca, como na rota que não saiu. A consulta que confirma o dono
     * avisa o contexto ({@link WriterContext#onOwnerConfirmed}). Um contexto que não prende a geração (a escrita direta)
     * aceita uma recusa de até {@value #FENCING_CHECK_TTL_MS} ms, senão cada escrita recusada leria o líder.</p>
     */
    private void refuseUnfencedOwner(SeriesRoute route, WriterContext context, long epoch, ProbeTurn turn) {
        String owner;
        route.lock.lock();
        try {
            owner = route.owner;
        } finally {
            route.lock.unlock();
        }
        NgrrdClusterException refusal = registeredRefusal(owner, turn);
        if (refusal == null && !context.openedOn(owner)) {
            OwnerCheck check = checkCapability(route.key, owner, turn, !context.pinsGeneration());
            refusal = check.refusal();
            if (check.confirmed()) {
                markOwnerConfirmed(route, owner);
                notifyConfirmed(route, owner, context);
            }
        }
        if (refusal != null) {
            throw new RouteFencedException(refusal.code(), "escrita de " + route.key + " recusada: " + owner
                    + " não honra a cerca por escritor (writerEpoch=" + epoch + "): " + refusal.getMessage(), epoch);
        }
    }

    /**
     * A rota da geração {@code generation} de {@code key} vira terminal pela cerca ({@code code}), decidida sob
     * {@code epoch}: usado pelo handle quando a reabertura recebe {@code FENCED} ou o dono novo não anuncia
     * {@code write.fencing}. Ignorado se {@code epoch} for menor que o da rota. As amostras pendentes falham no
     * cliente no próximo lote.
     */
    @Override public void fenceRoute(String key, String generation, ErrorCode code, String message, long epoch) {
        SeriesRoute route = lockCurrent(key);
        if (route == null) {
            return;
        }
        String owner;
        try {
            // Como no FENCED do lote: um epoch menor que o da rota (reabertura velha, concorrente a um open com epoch
            // maior) não cerca a rota no epoch novo.
            if (!Objects.equals(route.generation, generation) || epoch < route.writerEpoch) {
                return;
            }
            fenceLocked(route, code, message, epoch);
            owner = route.owner;
        } finally {
            route.lock.unlock();
        }
        scheduleFlush(owner, buffers.get(owner));
    }

    /**
     * Drenagem antes de subir o epoch (D31): com amostras da geração {@code generation} de {@code key} pendentes sob
     * um epoch menor que {@code newEpoch}, espera que elas tenham desfecho (como um {@code flush} da série) dentro de
     * {@code deadline}, sem lançar por falha nem por prazo: o que não sair a tempo segue com o próprio epoch. Devolve
     * quantas amostras concluíram na espera (métrica {@code fencing.drainedOnReopen}).
     */
    @Override public long drainBeforeEpochRaise(String key, String generation, long newEpoch,
            BarrierDeadline deadline) {
        SeriesRoute route = lockCurrent(key);
        if (route == null) {
            return 0L;
        }
        long boundary;
        long startCompleted;
        try {
            if (!Objects.equals(route.generation, generation) || route.writerEpoch >= newEpoch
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

    /**
     * Rotas <strong>ativas</strong> com epoch cujo dono não confirmou a cerca na última reabertura ou no último lote
     * (gauge, D40). Conta rotas no mapa, não séries: cai quando uma rota ociosa sai pela varredura, sem que nada tenha
     * mudado no nó, e volta a subir quando a série escreve de novo sem a confirmação.
     */
    public int unfencedSeries() {
        return Math.max(0, unfencedRoutes.get());
    }

    /**
     * Liga ou desliga {@code route.unfenced} e acompanha o contador das rotas vivas. Uma rota destacada nunca conta. Sob
     * {@code route.lock}.
     */
    private void setUnfencedLocked(SeriesRoute route, boolean unfenced) {
        if (route.detached || route.unfenced == unfenced) {
            return;
        }
        route.unfenced = unfenced;
        unfencedRoutes.addAndGet(unfenced ? 1 : -1);
    }

    /** Rotas do mapa não cercadas, contadas uma a uma sob o lock — visível para testes. */
    int liveUnfencedRoutes() {
        int count = 0;
        for (SeriesRoute route : routes.values()) {
            route.lock.lock();
            try {
                if (route.unfenced && !route.detached) {
                    count++;
                }
            } finally {
                route.lock.unlock();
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
     * Sem holder explícito: a rota fica presa ao contexto fixo ({@link #PINNED}) e nunca sai do mapa, como antes da
     * 8.15.0. Os handles usam {@link #beginGeneration(String, String, String, WriterContext)}.
     */
    @Override public void beginGeneration(String key, String generation, String owner) {
        beginGeneration(key, generation, owner, PINNED);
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
     * <p>Os contextos da rota aposentada por outra geração são avisados depois da troca, fora de qualquer lock:
     * {@code SERIES_DELETED} se há rota nova, {@link RouteClosedException} se a chave ficou sem rota.</p>
     *
     * <p>Roda dentro de {@code routes.compute} (bin do mapa → {@code route.lock}); nunca remove outra rota daqui.</p>
     */
    @Override public void beginGeneration(String key, String generation, String owner, WriterContext holder) {
        beginGeneration(key, generation, owner, holder, 0L);
    }

    /**
     * Como {@link #beginGeneration(String, String, String, WriterContext)}, depois de um {@code OPEN} aceito com o epoch do
     * escritor {@code writerEpoch} ({@code 0} = sem epoch). Na mesma geração, com holder, um epoch maior que o da rota
     * passa a valer para as admissões seguintes e limpa explicitamente a rota terminal pela cerca
     * ({@code fenceCode}, e {@code failureCode}/{@code failureMessage}/{@code firstFailedSequence} quando a falha
     * registrada é a da cerca); um epoch menor ou ausente nunca abaixa o da rota. Uma rota nova nasce com
     * {@code writerEpoch}. A rota encontrada aqui nunca está destacada (só o {@code compute} que a tira do mapa liga
     * a flag).
     */
    @Override public void beginGeneration(String key, String generation, String owner, WriterContext holder,
            long writerEpoch) {
        ReplacedRoute[] replaced = {null};
        routes.compute(key, (ignored, previous) -> {
            if (previous == null) {
                return holder == null ? null
                        : new SeriesRoute(key, owner, generation, holder, writerEpoch, clock.millis());
            }
            previous.lock.lock();
            try {
                if (Objects.equals(previous.generation, generation)) {
                    if (holder != null) {
                        previous.attach(holder);
                        if (writerEpoch > previous.writerEpoch) {
                            previous.writerEpoch = writerEpoch;
                            clearFenceLocked(previous);
                        }
                        if (writerEpoch > 0) {
                            // OPEN aceito com eco: a cerca está confirmada no dono.
                            setUnfencedLocked(previous, false);
                        }
                    }
                    return previous;
                }
                replaced[0] = replaceLocked(previous);
                return holder == null ? null
                        : new SeriesRoute(key, owner, generation, holder, writerEpoch, clock.millis());
            } finally { previous.lock.unlock(); }
        });
        if (holder != null && writerEpoch > 0) {
            clearUnfencedNode(owner);
        }
        if (replaced[0] != null) {
            if (holder == null) {
                // A geração aposentada saiu do mapa sem rota nova (abertura somente leitura).
                routesRemovedCount.increment();
            }
            settleReplaced(replaced[0], holder, holder == null ? closedRoute(key)
                    : new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key));
        }
    }

    /**
     * Rotas tiradas do mapa por outra geração cujos contextos ainda estão sendo avisados: até lá, a barreira de um deles
     * que não acha rota falha ({@link #awaitGeneration}) em vez de tomar a rota por ociosa. Entra dentro do
     * {@code compute} que troca a rota ({@link #replaceLocked}) e sai no fim de {@link #settleReplaced}; quase sempre
     * vazio.
     */
    private final Set<SeriesRoute> settlingRoutes = ConcurrentHashMap.newKeySet();

    /** Rota tirada do mapa por outra geração; {@code marksReady} se alguma marca ficou pronta com isso. */
    private record ReplacedRoute(SeriesRoute route, boolean marksReady) { }

    /**
     * Aposenta a rota de uma geração substituída, com as escritas em buffer e em voo: as sem desfecho falham como
     * {@code SERIES_DELETED}. Destacada já aqui, sob o lock dela: o {@code compute} só publica a rota nova depois que o
     * lambda solta o lock, e quem pegar o lock nessa janela ainda a veria no mapa. Dentro do {@code compute} da chave,
     * sob {@code previous.lock}; quem chama roda {@link #settleReplaced} depois dele.
     */
    private ReplacedRoute replaceLocked(SeriesRoute previous) {
        String key = previous.key;
        detachLocked(previous);
        // As amostras dela no spill ficam lá e são descartadas no reabastecimento (só decrementam o spilledPending
        // dela); a geração nova não fica pausada por elas.
        forgetSpillRedirect(previous);
        for (NodeBuffer buffer : buffers.values()) extractSeriesFrom(buffer, key);
        routeRemovedListener.accept(key);
        // Só as sequências sem desfecho: as já concluídas fora de ordem (perdas do spill) foram contadas em lost() e
        // não entram de novo em samplesFailed nem nas marcas.
        long remaining = previous.pendingWithoutOutcome();
        samplesFailedCount.add(remaining);
        previous.advanceInOrder(remaining, marksMode ? SeriesStatus.SERIES_DELETED : null, marksMode,
                "generation replaced: " + key);
        previous.completed = previous.submitted;
        previous.doneAhead.clear();
        previous.firstFailedSequence = 0;
        previous.failureCode = ErrorCode.SERIES_DELETED;
        previous.failureMessage = "generation replaced: " + key;
        boolean marksReady = releaseWaiters(previous);
        previous.progress.signalAll();
        // MARKS: the retired route stays indexed until a mark collects its unreported failures.
        if (!marksMode || isIdle(previous)) {
            synchronized (pendingLock) { pendingRoutes.remove(previous); }
        }
        settlingRoutes.add(previous);
        return new ReplacedRoute(previous, marksReady);
    }

    /**
     * Fim da troca de geração, fora do {@code compute} e de qualquer lock: conclui as marcas que ficaram prontas e avisa
     * {@code failure} aos contextos presos à geração aposentada, que se fecham e soltam a rota antiga. {@code successor},
     * que abriu a geração nova, não está preso à antiga e não é avisado.
     */
    private void settleReplaced(ReplacedRoute replaced, WriterContext successor, NgrrdClusterException failure) {
        try {
            if (replaced.marksReady()) {
                scheduleMarkCompletion();
            }
            WriterContext[] orphans = Arrays.stream(contextsOf(replaced.route()))
                    .filter(context -> context != successor && context.pinsGeneration()).toArray(WriterContext[]::new);
            notifyTerminal(replaced.route(), orphans, failure, 0L);
        } finally {
            settlingRoutes.remove(replaced.route());
        }
    }

    /**
     * {@code holder} deixou de usar a rota da geração {@code generation} de {@code key}. Sem holder, a rota fica
     * {@code retired}: as escritas já admitidas seguem até o desfecho; ociosa, sai do mapa aqui, senão quando a última
     * resposta chegar ({@link #retirable}). Só a admissão de um contexto que ainda admite a religa. Um holder que não
     * está na rota (ou outra geração no mapa) é no-op. Nunca chamar sob {@code route.lock}.
     */
    @Override public void endGeneration(String key, String generation, WriterContext holder) {
        if (holder == null) {
            return;
        }
        SeriesRoute route = lockCurrent(key);
        if (route == null) {
            return;
        }
        boolean candidate;
        try {
            if (!Objects.equals(route.generation, generation) || !route.release(holder)) {
                return;
            }
            candidate = retirable(route);
        } finally {
            route.lock.unlock();
        }
        if (candidate) {
            tryRemove(route);
        }
    }

    /** Geração da rota viva de {@code key}, ou {@code null} se a série não tem rota. Não trava a rota. */
    String routeGeneration(String key) {
        SeriesRoute route = routes.get(key);
        return route == null ? null : route.generation;
    }

    /**
     * O cliente soube que a geração {@code generation} de {@code key} foi apagada. A rota viva dela, se houver, guarda
     * isso e não devolve a geração ao cache quando sair: um lote em voo pode segurá-la até depois de a resposta do líder
     * tirar a lápide. Não muda as amostras pendentes nem os contextos ligados. Nunca chamar sob {@code route.lock}.
     */
    void noteGenerationDeleted(String key, String generation) {
        SeriesRoute route = lockCurrent(key);
        if (route == null) {
            return;
        }
        try {
            if (Objects.equals(route.generation, generation)) {
                route.generationDeleted = true;
            }
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * Rota quiescente (§4.1): nada da série está em andamento, então ela pode sair do mapa sem perder nada, com ou sem
     * contexto ligado (a próxima escrita a recria). Vale quando:
     *
     * <ul>
     *   <li>nenhuma amostra está sem desfecho em memória, em voo ou no spill;</li>
     *   <li>nenhuma falha está por reportar, ou ela já foi entregue ({@code failuresDelivered}). Em {@code BARRIER}, uma
     *       falha registrada fixa a rota;</li>
     *   <li>nenhuma marca espera, nenhum redirecionamento nem consulta de dono está pendente e nenhum release protege as
     *       falhas dela;</li>
     *   <li>o contexto fixo ({@link #PINNED}) não está ligado.</li>
     * </ul>
     *
     * Sob {@code route.lock}.
     */
    private boolean quiescent(SeriesRoute route) {
        return (isIdle(route) || (route.failuresDelivered && route.submitted == route.completed
                        && route.spilledPending == 0))
                && route.waiters.isEmpty()
                && !route.redirectPending
                && !route.ownerLookupPending
                && route.activeReleases == 0
                && !route.holds(PINNED);
    }

    /**
     * Fase 1 da remoção (marcar) de uma rota que ficou sem escritor: sem holder e {@link #quiescent}. Só avalia, nunca
     * remove. Chamado sob {@code route.lock}; o chamador roda {@link #tryRemove} depois de soltá-lo.
     */
    private boolean retirable(SeriesRoute route) {
        return route.retired && route.holders.length == 0 && quiescent(route);
    }

    /**
     * Destaca a rota (ela saiu ou está saindo do mapa) e a tira dos contadores de rotas vivas ({@link #fencedRoutes} e
     * {@link #unfencedRoutes}). Sob {@code route.lock}.
     */
    private void detachLocked(SeriesRoute route) {
        setUnfencedLocked(route, false);
        route.detached = true;
        if (route.fenceCounted) {
            route.fenceCounted = false;
            fencedRoutes.decrementAndGet();
        }
    }

    /** Fase 2 da remoção de uma rota sem escritor ({@link #remove} se ela continuar {@link #retirable}). */
    private boolean tryRemove(SeriesRoute route) {
        return remove(route, this::retirable);
    }

    /**
     * Fase 2 da remoção: tira {@code route} do mapa se ela ainda for a rota da chave e {@code condition}, avaliada de
     * novo sob o lock dela, continuar valendo. Ordem de locks bin do mapa → {@code route.lock} → locks dos buffers, a
     * mesma de {@link #beginGeneration}; por isso nunca roda sob um {@code route.lock} nem dentro de outro
     * {@code compute} de {@link #routes}.
     *
     * <p>Tudo o que existe por chave fora da rota sai dentro do mesmo {@code computeIfPresent}: o índice de pendentes, as
     * tentativas e a pausa da série nos buffers, o episódio de manutenção ({@link #routeRemovedListener}); e a recusa
     * vai para o cache de rotas. Uma rota nova da chave só pode ser criada depois, então a limpeza nunca pega o estado
     * dela. Devolve {@code true} se removeu.</p>
     */
    private boolean remove(SeriesRoute route, Predicate<SeriesRoute> condition) {
        boolean[] removed = {false};
        routes.computeIfPresent(route.key, (key, current) -> {
            if (current != route) {
                return current;
            }
            current.lock.lock();
            try {
                if (!condition.test(current)) {
                    return current;
                }
                recordRetired(current);
                // Mesma janela do beginGeneration: o mapa só remove depois que o lambda solta o lock.
                detachLocked(current);
                synchronized (pendingLock) {
                    pendingRoutes.remove(current);
                }
                for (NodeBuffer buf : buffers.values()) {
                    buf.lock.lock();
                    try {
                        buf.queue.forgetSeries(key);
                    } finally {
                        buf.lock.unlock();
                    }
                }
                routeRemovedListener.accept(key);
                removed[0] = true;
                return null;
            } finally {
                current.lock.unlock();
            }
        });
        if (removed[0]) {
            routesRemovedCount.increment();
        }
        return removed[0];
    }

    /**
     * Grava no cache de rotas o dono, a geração e a recusa terminal da rota que vai sair (§4.2), ainda dentro do
     * {@code compute} que a tira do mapa: a próxima ativação já vê a recusa. Uma geração apagada não vai para o cache
     * (a lápide é do {@link PlacementLookup#noteDeleted}), nem quando a lápide já saiu dele: a própria rota sabe, pela
     * recusa do nó ou por {@link #noteGenerationDeleted}. {@code UNSUPPORTED_BY_NODE} é guardado por nó
     * ({@link #unfencedNodes}). Uma falha do cache só vai para o log: perder a recusa leva a um reenvio que o nó recusa
     * de novo. Sob {@code route.lock}.
     */
    private void recordRetired(SeriesRoute route) {
        RouteCache cache = routeCache;
        if (cache == null || route.generation == null || route.generationDeleted
                || route.failureCode == ErrorCode.SERIES_DELETED) {
            return;
        }
        ErrorCode refusal = route.failureCode == ErrorCode.QUARANTINED ? ErrorCode.QUARANTINED
                : route.fenceCode == ErrorCode.FENCED ? ErrorCode.FENCED : null;
        try {
            cache.routeRetired(route.key, route.owner, route.generation, refusal,
                    refusal == ErrorCode.FENCED ? route.fenceEpoch : 0L);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao gravar no cache a saída da rota de " + route.key, e);
        }
    }

    /**
     * Trava a rota atual de {@code key} e a devolve com o lock tomado, ou {@code null} se a chave não tem rota. Entre o
     * {@code routes.get} e o lock, a rota pode ter saído do mapa e outra ter sido criada com amostras novas: uma barreira
     * na rota antiga não esperaria por elas (I3). Por isso a busca se repete até a rota travada ser a do mapa. Uma rota
     * destacada continua visível só até o fim do {@code compute} que a tira: a espera é curta. Nunca chamar sob
     * {@code route.lock} nem dentro de um {@code compute} de {@link #routes}.
     */
    private SeriesRoute lockCurrent(String key) {
        for (;;) {
            SeriesRoute route = routes.get(key);
            if (route == null) {
                return null;
            }
            routeProbe.beforeBarrierLock(key);
            route.lock.lock();
            if (isCurrent(route)) {
                return route;
            }
            route.lock.unlock();
            Thread.onSpinWait();
        }
    }

    /**
     * Ativa a rota de {@code key} para uma admissão de {@code context} (§3.4 e §4.1): devolve a rota do mapa ou cria uma
     * na geração {@code generation}, com o dono {@code owner} e sem época (ela sobe na admissão). O contexto entra em
     * {@code holders} aqui, na rota nova, ou na admissão, na que já existia.
     *
     * <p>A criação roda dentro de {@code routes.compute} e só com o contexto admissível (I3): ou o fechamento do contexto
     * vê a rota no mapa e a drena, ou a admissão vê o contexto fechado. Uma rota terminal por série apagada, sem nada em
     * andamento, cede lugar a outra geração ({@link #supersededBy}). Nunca chamar sob {@code route.lock}.</p>
     *
     * <p>A cerca que o cache guarda da mesma geração volta para a rota nova ({@link #restoreFence}) só se o contexto tem
     * época. Escrita sem época quem decide é o nó, conforme {@code ngrrd.fencing.unfencedWrites}: a cerca do cache não
     * vence e recusaria aqui, sem prazo, o que ele pode aceitar. A entrada do cache continua com a cerca, para a próxima
     * ativação com época.</p>
     *
     * <p>A quarentena é da cópia de um nó: a do cache só vale se a ativação é nesse mesmo dono. Ela vence, e quem conta o
     * prazo é o cache: ela recusa a ativação aqui, sem criar rota. Assim cada escrita a confere de novo, nenhuma rota a
     * mantém viva depois do prazo, e nenhuma a devolve a {@link RouteCache#routeRetired} como se fosse nova: só chega lá
     * a que a rota recebeu do nó. Um contexto que prende a geração (um handle) não é recusado: ele se fecha no próprio
     * terminal, então, se ainda admite, a série foi aberta depois da quarentena e a recusa guardada está velha.</p>
     *
     * <p>A lápide da geração segue a mesma regra: só recusa o contexto que não prende a geração. O cache não a troca por
     * uma entrada da mesma geração, então ela pode ficar para trás de um {@code OPEN} que o dono aceitou. Se a geração
     * foi mesmo apagada, o nó recusa o lote e o handle termina por ele.</p>
     *
     * @throws RouteClosedException  se o contexto não admite mais
     * @throws NgrrdClusterException {@link ErrorCode#CLOSED} com o dispatcher fechado; para um contexto que não prende a
     *                               geração, {@link ErrorCode#SERIES_DELETED} se o cache tem a lápide dela e
     *                               {@link ErrorCode#QUARANTINED} se ele tem a quarentena dela
     */
    SeriesRoute activate(String key, String owner, String generation, WriterContext context) {
        routeProbe.beforeActivation(key);
        NgrrdClusterException[] refused = {null};
        ReplacedRoute[] replaced = {null};
        SeriesRoute active = routes.compute(key, (ignored, previous) -> {
            if (previous != null) {
                previous.lock.lock();
                try {
                    if (Objects.equals(previous.generation, generation) || !supersededBy(previous, generation)) {
                        return previous;
                    }
                } finally {
                    previous.lock.unlock();
                }
            }
            if (closed || !context.admissible()) {
                return previous;
            }
            RouteCache cache = routeCache;
            RouteEntry entry = cache == null ? null : cache.get(key);
            if (entry != null && !Objects.equals(entry.generationId(), generation)) {
                entry = null;
            }
            if (entry != null && entry.state() == RouteEntry.State.DELETED && !context.pinsGeneration()) {
                refused[0] = new NgrrdClusterException(ErrorCode.SERIES_DELETED, "série apagada: " + key);
                return previous;
            }
            if (entry != null && entry.refusalCode() == ErrorCode.QUARANTINED && !context.pinsGeneration()
                    && Objects.equals(entry.ownerNodeId(), owner)) {
                refused[0] = new NgrrdClusterException(ErrorCode.QUARANTINED, "série em quarentena: " + key);
                return previous;
            }
            if (previous != null) {
                previous.lock.lock();
                try {
                    replaced[0] = replaceLocked(previous);
                } finally {
                    previous.lock.unlock();
                }
            }
            SeriesRoute created = new SeriesRoute(key, owner, generation, context, 0L, clock.millis());
            if (entry != null && entry.refusalCode() == ErrorCode.FENCED && context.writerEpoch() > 0) {
                restoreFence(created, entry.refusalEpoch());
            }
            return created;
        });
        if (replaced[0] != null) {
            settleReplaced(replaced[0], context,
                    new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key));
        }
        if (refused[0] != null) {
            throw refused[0];
        }
        if (closed) {
            throw new NgrrdClusterException(ErrorCode.CLOSED, "dispatcher fechado");
        }
        // Com a rota de outra geração ainda no mapa, só um contexto que admite pode tomar o lugar dela.
        if (active == null || (!Objects.equals(active.generation, generation) && !context.admissible())) {
            throw closedRoute(key);
        }
        return active;
    }

    /**
     * A rota está terminal porque a geração dela foi apagada, sem nada em andamento, e {@code generation} é outra: a
     * admissão de outra geração pode tomar o lugar dela. Sob {@code route.lock}.
     */
    private static boolean supersededBy(SeriesRoute route, String generation) {
        return route.failureCode == ErrorCode.SERIES_DELETED && route.submitted == route.completed
                && !Objects.equals(route.generation, generation);
    }

    /**
     * Devolve à rota recém-criada a cerca que o cache guarda da mesma geração (§3.6), para as épocas até {@code epoch}.
     * Ela não vence, então a rota pode gravá-la de novo ao sair. A rota ainda não foi publicada; o lock é só o que os
     * métodos chamados exigem.
     */
    private void restoreFence(SeriesRoute route, long epoch) {
        route.lock.lock();
        try {
            fenceLocked(route, ErrorCode.FENCED, "série " + route.key + " cercada para writerEpoch <= " + epoch, epoch);
        } finally {
            route.lock.unlock();
        }
    }

    /**
     * Confere, sem admitir nada, se a rota aceita escrita da geração {@code generation}: as recusas são as de
     * {@link #enqueue}, para um escritor da maior época que a rota já viu. Sem rota, nada recusa. Visível para testes.
     */
    void checkGeneration(String key, String generation) {
        SeriesRoute route = lockCurrent(key);
        if (route == null) return;
        try {
            if (!Objects.equals(route.generation, generation))
                throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key);
            if (route.failureCode == ErrorCode.SERIES_DELETED || route.failureCode == ErrorCode.QUARANTINED)
                throw new NgrrdClusterException(route.failureCode, route.failureMessage);
            if (fencedOut(route))
                throw fencedRoute(route);
        } finally { route.lock.unlock(); }
    }

    /** Barreira da geração de um handle gravável; com a rota fora do mapa por ociosidade, não há o que esperar. */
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
        SeriesRoute route = lockCurrent(key);
        if (route == null) {
            // Saiu ociosa: nada do que foi admitido está pendente. Saiu por troca de geração: as amostras pendentes foram
            // descartadas, e quem ainda não foi avisado não pode receber sucesso (o avisado já se fechou).
            for (SeriesRoute replaced : settlingRoutes) {
                if (replaced.key.equals(key) && Objects.equals(replaced.generation, generation)) {
                    throw closedRoute(key);
                }
            }
            return;
        }
        long boundary;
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
    private final LongAdder routesEvictedCount = new LongAdder();
    private static final long RETRY_LOG_INTERVAL_MS = 10_000L;
    /** Intervalo mínimo entre recálculos da taxa ofertada e da capacidade por tempo de um nó. */
    private static final long RATE_REFRESH_INTERVAL_MS = 1_000L;
    /** Constante de tempo da média móvel exponencial da taxa ofertada. */
    private static final double OFFERED_RATE_TIME_CONSTANT_MS = 10_000.0;

    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout, Clock clock) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, maxBufferedSamplesPerNode,
                bufferFullPolicy, closeTimeout, clock, null, null);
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
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, maxBufferedSamplesPerNode,
                bufferFullPolicy, closeTimeout, clock, metricsListener, metricsSupplier,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);
    }

    /**
     * Variante completa com o modo de reporte de falhas de escrita ({@code failureReporting}) — usada por
     * {@code DefaultNgrrdClusterClient} a partir de {@link NgrrdClusterConfig#writeFailureReporting()}.
     */
    public WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, long maxBufferedSamplesPerNode,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier,
            NgrrdClusterConfig.WriteFailureReporting failureReporting) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay,
                legacySamples(maxBufferedSamplesPerNode), bufferFullPolicy, closeTimeout, clock, metricsListener,
                metricsSupplier, failureReporting, NgrrdClusterConfig.DEFAULT_REOPEN_PARALLELISM);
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
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout, Clock clock,
            NgrrdClusterMetricsListener metricsListener, Supplier<ClientMetricsSnapshot> metricsSupplier,
            NgrrdClusterConfig.WriteFailureReporting failureReporting, int reopenParallelism) {
        this(rpc, placementLookup, retryPolicy, batchMaxSamples, batchMaxDelay, bufferLimit, bufferFullPolicy,
                closeTimeout, clock, metricsListener, metricsSupplier, failureReporting, reopenParallelism, null);
    }

    /**
     * Variante completa com a configuração do spill ({@code spill}), obrigatória com
     * {@link NgrrdClusterConfig.BufferFullPolicy#SPILL} e ignorada nas outras políticas. Apaga a raiz do spill antes
     * de qualquer admissão (spill efêmero, D13).
     */
    WriteDispatcher(ClusterRpc rpc, PlacementLookup placementLookup, RetryPolicy retryPolicy,
            int batchMaxSamples, Duration batchMaxDelay, BufferLimit bufferLimit,
            NgrrdClusterConfig.BufferFullPolicy bufferFullPolicy, Duration closeTimeout, Clock clock,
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
        this.sweepThread = new Thread(this::sweepLoop, "ngrrd-route-sweep");
        this.sweepThread.setDaemon(true);
        this.tickThread.start();
        this.sweepThread.start();
    }

    /**
     * {@inheritDoc}
     *
     * <p>Tudo é decidido sob o {@code route.lock}: a rota ainda é a da chave, a geração é a da amostra, a cerca não
     * recusa a época do contexto e o contexto ainda admite. O fechamento deixa o contexto inadmissível antes de
     * fotografar a fronteira sob o mesmo lock, então toda amostra admitida é drenada por ele. Um contexto de época maior
     * que a da rota segue a regra do {@code OPEN} com época maior: espera as amostras da época anterior, passa a valer
     * na rota e limpa a cerca dela.</p>
     *
     * <p><strong>Rota efêmera (8.17, §4.1).</strong> Sem rota no mapa, ou com ela saindo do mapa no meio do caminho, a
     * admissão a recria ({@link #activate}) e recomeça: a rota só sai quiescente, então nenhuma amostra da anterior está
     * pendente e a ordem da série se mantém. A amostra de um contexto que não prende a geração leva a geração da rota,
     * lida sob o lock.</p>
     */
    @Override
    public void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context) {
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        Objects.requireNonNull(write, "write");
        Objects.requireNonNull(context, "context");
        if (!requireFencing) {
            admit(ownerNodeId, write, context, null);
            return;
        }
        ProbeTurn turn = new ProbeTurn();
        try {
            admit(ownerNodeId, write, context, turn);
        } finally {
            turn.release();
        }
    }

    /** Laço de {@link #enqueue}; {@code turn} é a vez de sondar desta admissão, {@code null} sem {@code requireFencing}. */
    private void admit(String ownerNodeId, SeriesWrite write, WriterContext context, ProbeTurn turn) {
        String key = write.seriesKey();
        SeriesRoute current = routes.get(key);
        boolean offeredCounted = false;
        // Época para a qual esta admissão já conferiu o dono e esperou as amostras da época anterior da rota.
        long raisedFor = 0L;
        for (;;) {
            if (current == null) {
                current = activate(key, ownerNodeId, write.generationId(), context);
                raisedFor = 0L;
            }
            SeriesRoute route = current;
            NodeBuffer buf;
            String owner;
            boolean accepted = false;
            boolean triggerFlush = false;
            boolean spillWait = false;
            long epoch = context.writerEpoch();
            if (epoch > route.writerEpoch && epoch > raisedFor) {
                // Fora do route.lock: a conferência do dono pode ler o líder, e a espera precisa que os lotes da época
                // anterior concluam.
                raisedFor = epoch;
                refuseUnfencedOwner(route, context, epoch, turn);
                drainBeforeEpochRaise(key, route.generation, epoch, budget(retryPolicy.timeout()));
            }
            routeProbe.beforeAdmission(key);
            boolean abandoned = false;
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
                // Fora do mapa (ou destacada, ainda a caminho de sair): recomeça com a rota atual da chave ou com uma nova.
                if (!isCurrent(route)) {
                    current = null;
                    continue;
                }
                if (!Objects.equals(route.generation, write.generationId())) {
                    if (context.pinsGeneration()) {
                        if (supersededBy(route, write.generationId())) {
                            current = null;
                            continue;
                        }
                        throw new NgrrdClusterException(ErrorCode.SERIES_DELETED, "generation replaced: " + key);
                    }
                    write = new SeriesWrite(key, write.dsName(), write.tsEpochMs(), write.value(), route.generation);
                }
                if (route.failureCode == ErrorCode.SERIES_DELETED || route.failureCode == ErrorCode.QUARANTINED)
                    throw new NgrrdClusterException(route.failureCode, route.failureMessage);
                // D31: a época do contexto na admissão fica com a amostra (memória ou spill) até o desfecho dela. Relida
                // sob o lock: ela pode ter subido desde a espera acima.
                epoch = context.writerEpoch();
                if (refusesEpoch(route, epoch))
                    throw fencedRoute(route);
                if (!context.admissible()) {
                    // Fechado entre a ativação e aqui: sem nada em andamento, o contexto não fica preso à rota que ele
                    // mesmo pode ter criado.
                    abandoned = route.submitted == route.completed && route.release(context) && retirable(route);
                    throw closedRoute(key);
                }
                if (epoch > route.writerEpoch) {
                    route.writerEpoch = epoch;
                    clearFenceLocked(route);
                }
                route.attach(context);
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
                            buf.queue.addLast(write, epoch, route);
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
            } finally {
                route.lock.unlock();
                if (abandoned) {
                    tryRemove(route);
                }
            }
            if (accepted) {
                if (turn != null) {
                    turn.spend(owner);
                }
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
                    batchMaxDelayMillis, clock, spillSettings.disk(), new SpillSink(buf), spillCompaction);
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
        SeriesRoute route = lockCurrent(seriesKey);
        if (route == null) {
            return;
        }
        long boundary;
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
     * e fotografa a fronteira ({@code submitted}). O chamador já fechou o handle liberado: daí em diante, uma admissão
     * dele recebe {@link ErrorCode#CLOSED}. Um {@link #beginGeneration} posterior com a mesma geração, ou a admissão de
     * outro contexto, religa a rota (zera {@code retired}), e o dreno continua esperando só a fronteira fotografada.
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
    ReleaseTicket beginRelease(String key, String generation, WriterContext holder) {
        // Ordem de locks markLock → route.lock, a mesma de mark().
        if (marksMode) {
            markLock.lock();
        }
        try {
            SeriesRoute route = lockCurrent(key);
            if (route == null) {
                return null;
            }
            try {
                boolean owned = holder != null && Objects.equals(route.generation, generation)
                        && route.holds(holder);
                if ((owned && route.holders.length == 1) || route.holders.length == 0) {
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
            if (ticket.holder != null) {
                route.release(ticket.holder);
            }
            boolean onlyDeliveredFailures = marksMode ? route.unreportedFailures.isEmpty()
                    : route.firstFailedSequence <= ticket.boundary || route.firstFailedSequence == Long.MAX_VALUE;
            if (delivered && route.holders.length == 0 && onlyDeliveredFailures) {
                route.failuresDelivered = true;
            }
            endReleaseProtection(route, ticket);
            candidate = delivered && !route.hasPinningHolder() ? quiescent(route) : retirable(route);
        } finally {
            route.lock.unlock();
        }
        if (!candidate) {
            return;
        }
        if (delivered) {
            // §3.8: só com escrita direta ligada, a rota sai agora (a próxima escrita a recria), sem esperar a varredura.
            remove(route, current -> !current.hasPinningHolder() && quiescent(current));
        } else {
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
     * {@code route.lock} (pode ler a manutenção do dono na réplica local de {@code ngrrd.nodes}), e a espera pelo ACK
     * volta a conferir a fronteira sob o lock antes de dormir, para não perder um sinal.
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
                    throw deadline.expired();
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
            if (perSeries && fencedOut(route)) {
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
        closed = true;
        tickThread.interrupt();
        sweepThread.interrupt();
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
            // não drena durante o close() (R2).
            releaseStuckSpillPauses();
            for (Map.Entry<String, NodeBuffer> entry : buffers.entrySet()) {
                scheduleFlush(entry.getKey(), entry.getValue());
            }
            sleepQuietly(DRAIN_POLL_MS);
        }

        settleMarksOnClose();
        recoveryPool.shutdownNow();
        ownerLookupPool.shutdownNow();
        flushPool.shutdown();
        try {
            if (!flushPool.awaitTermination(2, TimeUnit.SECONDS)) {
                flushPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            flushPool.shutdownNow();
        }
        try {
            // shutdownNow já interrompeu a consulta em andamento; espera ela soltar antes do descarte final.
            ownerLookupPool.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        markCompletionPool.shutdown();
        try {
            tickThread.join(1_000L);
            sweepThread.join(1_000L);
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

    /** Para as threads de spill; cada uma fecha os segmentos (sem compactação final) e apaga o próprio diretório. */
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
        SeriesRoute route = routes.get(seriesKey);
        if (route != null && route.lastRetryLogMs != Long.MIN_VALUE) {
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

    /**
     * Como {@link #hasPendingWrites}, sem esperar o lock da rota: rota travada por outra thread está em uso e conta como
     * pendente. Só leitura, para o teto do cache de handles ({@link IdleHandleTracker}).
     */
    boolean mayHavePendingWrites(String seriesKey) {
        SeriesRoute route = routes.get(seriesKey);
        if (route == null) {
            return false;
        }
        if (!route.lock.tryLock()) {
            return true;
        }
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
            return route.holders.length;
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

    /**
     * Rotas de escrita no mapa agora: séries com escrita em andamento ou recente. Uma rota ociosa sai pela varredura
     * mesmo com o handle aberto.
     */
    public int routes() {
        return routes.size();
    }

    /**
     * Rotas de escrita removidas do mapa desde a criação deste dispatcher: por falta de escritor e pela varredura
     * ({@link #routesEvicted()}).
     */
    public long routesRemoved() {
        return routesRemovedCount.sum();
    }

    /** Rotas despejadas pela varredura (ociosidade ou teto) desde a criação deste dispatcher. */
    long routesEvicted() {
        return routesEvictedCount.sum();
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
                    buf.rateFrozenWindows.sum(), spill == null ? 0L : spill.rotations(),
                    spill != null && spill.isFailed(), spill == null ? 0L : spill.rotationDeferred(),
                    pausedPrefixes));
        }
        return result;
    }

    /** Segura ({@code true}) ou solta o reabastecimento e a rotação dos spills — visível para testes. */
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

    /** Desliga a compactação dos segmentos de spill criados daqui em diante — visível para testes. */
    void spillCompactionForTest(boolean enabled) {
        spillCompaction = enabled;
    }

    /** Violações do invariante da reserva da rotação em todos os spills (sempre 0) — visível para testes. */
    long spillReserveViolations() {
        long total = 0L;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill = buf.spill;
            if (spill != null) {
                total += spill.reserveViolations();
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
     * A soma dos spills (físico mais vivo, mais a reserva das rotações em curso) comporta mais um bloco de
     * {@code incomingBytes} (D29): a reserva de uma rotação não pode ser consumida pelo spill de outro nó.
     */
    private boolean totalSpillAllows(long incomingBytes) {
        long physical = 0L;
        long live = 0L;
        for (NodeBuffer buf : buffers.values()) {
            NodeSpill spill = buf.spill;
            if (spill != null) {
                physical += spill.physicalBytes();
                // O vivo com o registro do NQueue de cada bloco: é o tamanho da cópia da compactação.
                live += spill.recordedLiveBytes() + spill.rotationReserve();
            }
        }
        return SpillSizing.admits(physical, live, incomingBytes, spillTotalMax);
    }

    /** O que a regra de admissão já conta de um spill: físico, vivo com os registros e a reserva da rotação. */
    private static long spillUsedBytes(NodeSpill spill) {
        return spill == null ? 0L : spill.physicalBytes() + spill.recordedLiveBytes() + spill.rotationReserve();
    }

    /**
     * Recalcula, no máximo a cada minuto por nó, o teto efetivo do spill (D24), a cobertura projetada e o WARN
     * {@code NGRRD_CLIENT_SPILL_UNDERSIZED} (no máximo um a cada 10 min por nó). O teto e a cobertura ficam
     * <strong>congelados</strong> enquanto o nó está em backoff ou em manutenção, como a taxa ofertada. A cobertura
     * vale contra o menor entre o teto do nó e o que o teto total deixa depois do uso dos outros spills
     * ({@link SpillSizing#coverageCeiling}); quando o total corta, o WARN sai com {@code motivo=total}. Chamado pelo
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
            if (!first && buf.isRateFrozen()) {
                continue;
            }
            SpillSizing.NodeCeiling ceiling = SpillSizing.nodeCeiling(spillSettings.maxBytesPerNode(),
                    buf.offeredRate, target, buf.bytesPerSample, buf.queueRecordBytesPerSample, diskBytes);
            buf.spillEffectiveMax = ceiling.bytes();
            long used = spillUsedBytes(buf.spill);
            long coverageCeiling = SpillSizing.coverageCeiling(ceiling.bytes(), spillTotalMax, allUsed - used);
            double coverage = SpillSizing.projectedCoverageSeconds(coverageCeiling, used, buf.offeredRate,
                    buf.bytesPerSample, buf.queueRecordBytesPerSample);
            buf.spillCoverageSeconds = coverage;
            String reason = SpillSizing.undersizedReason(spillSettings.maxBytesPerNode(), ceiling.diskLimited(),
                    coverageCeiling < ceiling.bytes(), coverage, target.toMillis() / 1000.0);
            if (reason != null && (buf.lastUndersizedWarnMs == Long.MIN_VALUE
                    || now - buf.lastUndersizedWarnMs >= SpillSizing.UNDERSIZED_WARN_INTERVAL_MS)) {
                buf.lastUndersizedWarnMs = now;
                LOGGER.warning(String.format(Locale.ROOT,
                        "NGRRD_CLIENT_SPILL_UNDERSIZED nó=%s coberturaSeg=%.0f maintenanceTimeoutSeg=%d motivo=%s",
                        entry.getKey(), coverage, target.toSeconds(), reason));
            }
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

    /** Laço da thread {@code ngrrd-route-sweep}: uma varredura das rotas a cada {@link RouteLimits#sweepInterval()}. */
    private void sweepLoop() {
        while (!closed) {
            RouteLimits limits = routeLimits;
            boolean automatic = !limits.sweepInterval().isZero();
            try {
                Thread.sleep(automatic ? limits.sweepInterval() : RouteLimits.DEFAULT.sweepInterval());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            // Os limites podem ter sido trocados durante a espera (configuração do cliente logo depois da criação).
            if (automatic && !routeLimits.sweepInterval().isZero()) {
                try {
                    sweepRoutes();
                } catch (RuntimeException e) {
                    LOGGER.log(Level.WARNING, "Falha na varredura das rotas de escrita", e);
                }
            }
        }
    }

    /**
     * Uma varredura das rotas (§4.1): despeja as quiescentes ({@link #quiescent}) sem atividade há
     * {@link RouteLimits#activeIdleTtl()} ou mais e, se ainda houver mais de {@link RouteLimits#maxActive()} rotas, as
     * quiescentes de atividade mais antiga, até voltar ao teto. A atividade é medida entre varreduras: o tempo ocioso de
     * uma rota conta a partir da primeira varredura que não viu atividade nova depois dela. Uma rota com qualquer coisa
     * em andamento fica, mesmo acima do teto. Devolve quantas rotas saíram.
     */
    int sweepRoutes() {
        RouteLimits limits = routeLimits;
        long now = clock.millis();
        long ttlMs = limits.activeIdleTtl().toMillis();
        boolean overCeiling = routes.size() > limits.maxActive();
        List<IdleRoute> idle = overCeiling ? new ArrayList<>() : null;
        int evicted = 0;
        for (SeriesRoute route : routes.values()) {
            IdleRoute candidate;
            route.lock.lock();
            try {
                if (route.activity != route.sweptActivity) {
                    route.sweptActivity = route.activity;
                    route.idleSinceMs = now;
                }
                if (!quiescent(route)) {
                    continue;
                }
                candidate = new IdleRoute(route, route.activity, route.idleSinceMs);
            } finally {
                route.lock.unlock();
            }
            if (now - candidate.idleSinceMs() >= ttlMs) {
                evicted += evict(candidate) ? 1 : 0;
            } else if (overCeiling) {
                idle.add(candidate);
            }
        }
        if (overCeiling && routes.size() > limits.maxActive()) {
            idle.sort(Comparator.comparingLong(IdleRoute::idleSinceMs)
                    .thenComparingLong(candidate -> candidate.route().id));
            for (IdleRoute candidate : idle) {
                if (routes.size() <= limits.maxActive()) {
                    break;
                }
                evicted += evict(candidate) ? 1 : 0;
            }
        }
        return evicted;
    }

    /** Rota quiescente vista pela varredura, com a atividade que ela tinha ali. */
    private record IdleRoute(SeriesRoute route, long activity, long idleSinceMs) { }

    /** Despeja a rota se ela continuar quiescente e sem atividade desde que a varredura a viu. */
    private boolean evict(IdleRoute candidate) {
        routeProbe.beforeRemoval(candidate.route().key);
        boolean removed = remove(candidate.route(),
                route -> route.activity == candidate.activity() && quiescent(route));
        if (removed) {
            routesEvictedCount.increment();
        }
        return removed;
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
            releaseStuckSpillPauses();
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

    private List<Pending> takeBatch(NodeBuffer buf) {
        buf.lock.lock();
        try {
            int n = Math.min(batchMaxSamples, buf.queue.size());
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
                // Amostra de uma rota que saiu do mapa (lote dela devolvido à fila depois da troca): o desfecho já foi
                // contado, e uma rota nova da mesma chave, ainda que da mesma geração, não pode responder por ela.
                if (routes.get(pending.write().seriesKey()) == pending.route()) batch.add(pending);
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

    private void sendBatch(String owner, NodeBuffer buf, List<Pending> taken) {
        Map<String, List<Pending>> bySeries = new LinkedHashMap<>();
        // Época de cada série, contada na mesma passada que monta o lote (uma por série, D31).
        EpochTally epochs = new EpochTally();
        for (Pending pending : taken) {
            List<Pending> writes = bySeries.get(pending.write().seriesKey());
            if (writes == null) {
                writes = new ArrayList<>();
                bySeries.put(pending.write().seriesKey(), writes);
                epochs.add(pending.epoch());
            }
            writes.add(pending);
        }
        // Rota terminal pela cerca: as amostras do epoch cercado falham aqui, sem envio. Sem nenhuma rota cercada
        // (o caso comum) a checagem por série, com o lock da rota, é dispensada.
        if (fencedRoutes.get() > 0 && bySeries.values().removeIf(this::failFencedLocally)) {
            epochs = EpochTally.of(bySeries.values());
        }
        if (bySeries.isEmpty()) {
            return;
        }
        int kept = bySeries.values().stream().mapToInt(List::size).sum();
        List<Pending> batch = kept == taken.size() ? taken
                : bySeries.values().stream().flatMap(List::stream).toList();
        if (spillSettings != null) {
            measureBytesPerSample(buf, batch);
        }
        // D16/D31: um epoch por série no lote (takeBatch não mistura); o mapa vai sempre, mesmo vazio (cliente 8.16).
        List<SeriesWrite> writes = new ArrayList<>(batch.size());
        for (Pending pending : batch) {
            writes.add(pending.write());
        }
        // 8.17 (§8.3): com o dono anunciando write.fencing.batchEpoch no status local, a época mais frequente vai como
        // padrão do lote e o mapa leva só as exceções (0 = série sem época). Sem época positiva mais frequente, a
        // forma da 8.16 (mapa esparso das séries com época) já é a menor e vai sem época padrão.
        // Sem época positiva mais frequente, o suporte do dono nem é consultado.
        long frequentEpoch = epochs.mostFrequent();
        long advertisedAt = frequentEpoch > 0 ? compactBatchAdvertisedAt(owner) : -1L;
        long defaultEpoch = advertisedAt >= 0 ? frequentEpoch : 0L;
        Map<String, Long> writerEpochs;
        if (defaultEpoch > 0) {
            Map<String, Long> exceptions = null;
            for (Map.Entry<String, List<Pending>> entry : bySeries.entrySet()) {
                long epoch = entry.getValue().get(0).epoch();
                if (epoch != defaultEpoch) {
                    if (exceptions == null) exceptions = new HashMap<>();
                    exceptions.put(entry.getKey(), Math.max(0L, epoch));
                }
            }
            writerEpochs = exceptions == null ? Map.of() : exceptions;
        } else {
            // Pré-dimensionado pelo número de séries do lote (no máximo uma época por série), sem rehash.
            writerEpochs = HashMap.newHashMap(bySeries.size());
            for (Map.Entry<String, List<Pending>> entry : bySeries.entrySet()) {
                long epoch = entry.getValue().get(0).epoch();
                if (epoch > 0) {
                    writerEpochs.put(entry.getKey(), epoch);
                }
            }
        }
        UnfencedNode unfencedBefore = unfencedNode(owner);
        WriteBatchResponse response;
        try {
            response = rpc.call(NodeId.of(owner), Commands.WRITE_BATCH,
                    new WriteBatchRequest(writes, writerEpochs, defaultEpoch > 0 ? defaultEpoch : null),
                    WriteBatchResponse.class);
        } catch (NgrrdClusterException e) {
            requeueFront(buf, batch);
            buf.backoffUntilMs = clock.millis() + retryPolicy.backoffFor(buf.nextBackoffAttempt()).toMillis();
            onTransportFailure(owner, buf, e);
            return;
        }
        batchesSentCount.increment();
        buf.resetBackoffAttempts();
        if (buf.maintenanceHeld.compareAndSet(true, false)) {
            LOGGER.info("NGRRD_CLIENT_NODE_MAINTENANCE_END nó=" + owner);
        }
        if (response.statusBySeries().values().stream().anyMatch(status -> status != SeriesStatus.OK)) {
            // Antes dos logs de retry, fora dos locks: com o dono em manutenção eles vão para FINE.
            buf.maintenance = maintenanceView.maintenance(owner).isPresent();
        }

        if (defaultEpoch > 0 && !Boolean.TRUE.equals(response.batchWriterEpochHonored())) {
            fallBackFromCompactBatch(owner, buf, bySeries, defaultEpoch, advertisedAt, response, batch.size());
        }
        List<String> succeeded = new ArrayList<>(bySeries.size());
        try {
            for (Map.Entry<String, List<Pending>> entry : bySeries.entrySet()) {
                applyStatus(owner, buf, entry.getKey(), entry.getValue(), response, succeeded, unfencedBefore);
            }
        } finally {
            clearAttempts(buf, succeeded);
        }
    }

    /**
     * Zera, numa aquisição só do {@code buf.lock} por lote, as tentativas de reenvio das séries que tiveram o
     * {@code OK} aplicado. As tentativas só alimentam o backoff por série neste buffer, e o próximo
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
    private static void clearAttempts(NodeBuffer buf, List<String> seriesKeys) {
        if (seriesKeys.isEmpty()) {
            return;
        }
        buf.lock.lock();
        try {
            buf.queue.succeeded(seriesKeys);
        } finally {
            buf.lock.unlock();
        }
    }

    /**
     * Falha no cliente, sem envio, as amostras de {@code writes} (uma série, um epoch, a cabeça das pendentes dela)
     * se a rota estiver terminal pela cerca e o epoch delas for o cercado ou anterior: {@code FENCED} conta em
     * {@code failuresByStatus[FENCED]}, e a recusa de um dono que não honra a cerca em {@code [ERROR]}. Devolve
     * {@code true} se as falhou.
     */
    private boolean failFencedLocally(List<Pending> writes) {
        SeriesRoute route = writes.get(0).route();
        boolean retire;
        route.lock.lock();
        try {
            if (route.fenceCode == null || !isCurrent(route) || writes.get(0).epoch() > route.fenceEpoch) {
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
    private void onTransportFailure(String owner, NodeBuffer buf, NgrrdClusterException failure) {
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
     * {@code succeeded}: quem chama zera as tentativas de reenvio dela em {@code buf}, uma vez por lote
     * ({@link #clearAttempts}).
     *
     * <p>A resposta vale só para a rota que admitiu as amostras ({@link Pending#route}). Se ela saiu do mapa enquanto o
     * lote estava em voo, o desfecho das amostras já foi contado na saída, e uma rota nova da mesma chave (inclusive da
     * mesma geração) não é tocada.</p>
     *
     * @param unfencedBefore registro do nó sem cerca em vigor antes do envio do lote ({@link #unfencedNode})
     */
    private void applyStatus(String owner, NodeBuffer buf, String seriesKey, List<Pending> writes,
            WriteBatchResponse response, List<String> succeeded, UnfencedNode unfencedBefore) {
        SeriesRoute currentRoute = writes.get(0).route();
        // Fase 2 da remoção e aviso de série terminal: só depois de soltar o route.lock (ordem bin → route.lock;
        // o aviso pode fechar o handle, que libera a rota).
        boolean retire = false;
        NgrrdClusterException terminal = null;
        boolean unfencedWarning = false;
        boolean fencingEchoed = false;
        // Contextos a avisar de que o dono confirmou a cerca, também fora do route.lock.
        WriterContext[] confirmed = NO_CONTEXTS;
        long terminalEpoch = 0L;
        long epoch = writes.get(0).epoch();
        currentRoute.lock.lock();
        try {
        if (!isCurrent(currentRoute)) return;
        SeriesStatus status = response.statusBySeries().getOrDefault(seriesKey, SeriesStatus.ERROR);
        switch (status) {
            case OK -> {
                succeeded.add(seriesKey);
                samplesSentCount.add(writes.size());
                seriesSucceededListener.accept(seriesKey);
                retire = completeWrites(currentRoute, writes.size(), null, SeriesStatus.OK);
                if (epoch > 0) {
                    // D40: o OK só confirma a cerca com o eco do lote; sem ele, o dono ignorou o epoch.
                    boolean honored = Boolean.TRUE.equals(response.writerEpochsHonored());
                    setUnfencedLocked(currentRoute, !honored);
                    if (honored) {
                        fencingEchoed = true;
                        // Uma resposta tardia de um dono anterior não diz nada do atual.
                        if (owner.equals(currentRoute.owner)) {
                            currentRoute.ownerConfirmed = true;
                            confirmed = currentRoute.holders;
                        }
                    } else {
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
                // D31: terminal para as amostras desta época e para os escritores dela ou de épocas menores. Sem nenhum
                // deles na rota (um open com época maior já a limpou), nada mais a cercar.
                String message = response.errorBySeries().getOrDefault(seriesKey,
                        "FENCED série=" + seriesKey + " epoch=" + epoch);
                samplesFailedCount.add(writes.size());
                fencedCount.add(writes.size());
                if (epoch >= currentRoute.writerEpoch || currentRoute.hasWriterUpTo(epoch)) {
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
                    try { followOwnerHint(owner, buf, seriesKey, writes, newOwner, currentRoute); }
                    finally { currentRoute.lock.lock(); }
                } else {
                    // "Não sei de quem é" (resposta sem ownerBySeries) NÃO é o mesmo que "sei que não é
                    // meu": pode ser exatamente este nó, só que com a réplica local do catálogo ainda
                    // vazia (ex.: logo após um restart). Invalida o placement conhecido e força uma
                    // reabertura pelo MESMO caminho do NOT_OPEN — só recorre a backoff se a reabertura
                    // falhar; se funcionar, reenvia imediato (o dono provável já está pronto).
                    logRetryRateLimited(currentRoute, SeriesStatus.WRONG_OWNER,
                            "dono desconhecido — invalidando placement e reabrindo");
                    placementLookup.invalidate(seriesKey);
                    reopenAsync(owner, buf, currentRoute, writes);
                }
            }
            case NOT_OPEN -> {
                recordRetry(SeriesStatus.NOT_OPEN);
                logRetryRateLimited(currentRoute, SeriesStatus.NOT_OPEN, "reabrindo pelo escritor", buf.maintenance);
                reopenAsync(owner, buf, currentRoute, writes);
            }
            case MIGRATING -> {
                recordRetry(SeriesStatus.MIGRATING);
                logRetryRateLimited(currentRoute, SeriesStatus.MIGRATING, "aguardando fim da migração",
                        buf.maintenance);
                requeueFrontAt(owner, writes);
                deferSeries(buf, seriesKey, -1);
            }
            case SERIES_DELETED, QUARANTINED -> {
                ErrorCode code = status == SeriesStatus.SERIES_DELETED ? ErrorCode.SERIES_DELETED : ErrorCode.QUARANTINED;
                String message = response.errorBySeries().getOrDefault(seriesKey, status + ": " + seriesKey);
                currentRoute.failureCode = code;
                if (marksMode) currentRoute.failureMessage = message;
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), message, status);
                terminal = new NgrrdClusterException(code, message);
            }
            case ERROR -> {
                recordRetry(SeriesStatus.ERROR);
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), "WRITE_BATCH falhou para " + seriesKey + ": "
                        + response.errorBySeries().get(seriesKey), SeriesStatus.ERROR);
                LOGGER.warning("WRITE_BATCH respondeu ERROR para " + seriesKey + ": "
                        + response.errorBySeries().get(seriesKey));
            }
            default -> {
                recordRetry(status);
                samplesFailedCount.add(writes.size());
                retire = completeWrites(currentRoute, writes.size(), "WRITE_BATCH respondeu " + status + " para " + seriesKey,
                        status);
                LOGGER.warning("WRITE_BATCH respondeu status inesperado " + status + " para " + seriesKey);
            }
        }
        } finally { currentRoute.lock.unlock(); }
        if (unfencedWarning) {
            noteUnfencedNode(owner);
            warnUnfenced(owner, seriesKey, epoch, "WRITE_BATCH");
        } else if (fencingEchoed) {
            clearUnfencedNode(owner, unfencedBefore);
            notifyConfirmed(currentRoute, owner, confirmed);
        }
        if (terminal != null) {
            if (terminalEpoch > 0 || terminal.code() == ErrorCode.FENCED) {
                notifyFenceTerminal(currentRoute, terminal, terminalEpoch);
            } else {
                notifyTerminal(currentRoute, terminal, 0L);
            }
        }
        if (retire) {
            tryRemove(currentRoute);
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
            String newOwner, SeriesRoute route) {
        boolean contradictory;
        boolean lookup = false;
        long delayMs;
        String visited;
        // D9: a capacidade do dono novo é conferida antes do route.lock (pode ler o status no líder).
        ProbeTurn turn = new ProbeTurn();
        OwnerCheck check = checkNewOwner(route, owner, newOwner, turn);
        NgrrdClusterException refusal = check.refusal();
        NgrrdClusterException refused = null;
        long refusedEpoch = 0L;
        boolean retire = false;
        boolean notifier = false;
        route.lock.lock();
        try {
            if (!isCurrent(route)) return;
            contradictory = isContradictory(route, owner, newOwner);
            route.redirectAttempts++;
            route.redirectedBy.add(owner);
            route.lastHint = newOwner;
            visited = String.valueOf(route.redirectedBy);
            if (contradictory) {
                buf.lock.lock();
                try {
                    for (int i = writes.size() - 1; i >= 0; i--) { buf.queue.addFirst(writes.get(i)); }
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
                route.ownerConfirmed = check.confirmed();
                turn.spend(newOwner);
                placementLookup.noteOwner(seriesKey, newOwner);
                notifier = claimOwnerNotice(route);
            }
        } finally {
            route.lock.unlock();
            turn.release();
        }
        if (contradictory) {
            redirectCyclesCount.increment();
            logRetryRateLimited(route, SeriesStatus.WRONG_OWNER, "dicas de dono contraditórias ("
                    + visited + " → " + newOwner + "); consultando o líder");
            if (lookup) {
                scheduleOwnerLookup(route);
            }
            return;
        }
        if (refused != null) {
            warnUnfenced(newOwner, seriesKey, refusedEpoch, "REDIRECT");
            notifyFenceTerminal(route, refused, refusedEpoch);
            if (retire) {
                tryRemove(route);
            }
            // O resto do backlog da série falha no cliente no próximo lote (failFencedLocally).
            scheduleFlush(owner, buf);
            return;
        }
        if (notifier && notifyOwner(route)) {
            return;
        }
        logRetryRateLimited(route, SeriesStatus.WRONG_OWNER, "novo dono informado: " + newOwner);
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
        Extracted extracted = extractSeriesFrom(fromBuf, seriesKey);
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
        route.ownerConfirmed = false;
        route.destinations.add(newOwner);
        applySpillPauseLocked(route, target, newOwner);
        return applied;
    }

    /**
     * Redirecionamento com amostras da série no spill de outro nó (D20): a série fica pausada no dono novo por
     * identidade ({@code route.spillPause}) até o spill dela zerar, e entra nas séries redirecionadas do spill, que a
     * rotação atende com o nó do spill parado. De volta ao nó do spill, a pausa não é necessária (a memória dele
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
     * tomada só por prefixos pausados (de spills que não reabastecem nem rotacionam) não drenaria, e o próprio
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

    private boolean hasRoom(NodeBuffer buf) {
        buf.lock.lock();
        try {
            return buf.queue.size() < capacityOf(buf);
        } finally {
            buf.lock.unlock();
        }
    }

    /** A rota saiu do mapa (troca de geração): deixa de contar como redirecionada no spill. Sob {@code route.lock}. */
    private void forgetSpillRedirect(SeriesRoute route) {
        if (route.spillNode != null) {
            NodeBuffer spillBuf = buffers.get(route.spillNode);
            if (spillBuf != null) {
                spillBuf.pausedRoutes.remove(route);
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

    /** Enfileira {@code route} para a consulta coalescida ao líder e garante uma tarefa de consulta ativa. */
    private void scheduleOwnerLookup(SeriesRoute route) {
        ownerLookupQueue.add(route);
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
            for (SeriesRoute route; (route = ownerLookupQueue.poll()) != null; ) {
                releaseWithoutLookup(route);
            }
        }
    }

    private void runOwnerLookups() {
        try {
            for (;;) {
                Set<SeriesRoute> waiting = new LinkedHashSet<>();
                for (SeriesRoute route; (route = ownerLookupQueue.poll()) != null; ) {
                    waiting.add(route);
                }
                if (waiting.isEmpty()) {
                    return;
                }
                resolveOwnersAtLeader(waiting);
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
     * relançado, senão ficariam pausadas ({@code Long.MAX_VALUE}) para sempre. A resposta vale só para a rota que pediu a
     * consulta: uma rota da mesma chave criada depois não está esperando por ela.
     */
    private void resolveOwnersAtLeader(Set<SeriesRoute> waiting) {
        Set<String> keys = new LinkedHashSet<>();
        for (SeriesRoute route : waiting) keys.add(route.key);
        Duration maxWait = OWNER_LOOKUP_MAX_WAIT.compareTo(retryPolicy.timeout()) < 0
                ? OWNER_LOOKUP_MAX_WAIT : retryPolicy.timeout();
        Map<String, SeriesPlacement> found = null;
        Throwable failure = null;
        ownerLookupsCount.increment();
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
        for (SeriesRoute route : waiting) {
            try {
                applyOwnerLookup(route, found, failure);
            } catch (Throwable e) {
                LOGGER.log(Level.WARNING, "Falha ao aplicar o dono confirmado pelo líder para " + route.key, e);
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
        long now = clock.millis();
        long last = lastOwnerLookupFailureLogMs.get();
        if ((last == Long.MIN_VALUE || now - last >= RETRY_LOG_INTERVAL_MS)
                && lastOwnerLookupFailureLogMs.compareAndSet(last, now)) {
            LOGGER.warning("Falha ao confirmar no líder o dono de " + seriesCount + " série(s) com dicas de"
                    + " WRONG_OWNER contraditórias; seguindo a última dica com backoff: " + failure);
        }
        LOGGER.log(Level.FINE, "Falha na consulta de dono ao líder", failure);
    }

    /**
     * Aplica a resposta do líder a uma série pausada por dicas contraditórias: {@code ACTIVE(X)} reroteia
     * para X e fixa X como dono confirmado do episódio; {@code MIGRATING} vai para a origem com o backoff
     * de {@code MIGRATING}; ausente invalida o placement e reabre. Falha da consulta segue a última dica
     * recebida, com o backoff por série: sem autoridade, ficar no nó que deu a dica contraditória prenderia a
     * série ali para sempre se ele não for o dono (ex.: o dono real com réplica atrasada, que depois se
     * atualiza). Cada nova contradição volta a consultar o líder, que desempata assim que responder.
     * Depois do descarte final do {@code close()}, não faz nada além de liberar a flag de consulta.
     */
    private void applyOwnerLookup(SeriesRoute route, Map<String, SeriesPlacement> found, Throwable failure) {
        String seriesKey = route.key;
        String flushOwner;
        NodeBuffer reopenBuf = null;
        long delayMs = 0L;
        String changedOwner = null;
        boolean notifier = false;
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
            candidate = failure != null ? route.lastHint
                    : confirmedPlacement == null ? null : confirmedPlacement.ownerNodeId();
        } finally {
            route.lock.unlock();
        }
        ProbeTurn turn = new ProbeTurn();
        OwnerCheck check = checkNewOwner(route, knownOwner, candidate, turn);
        NgrrdClusterException refusal = check.refusal();
        route.lock.lock();
        try {
            if (!isCurrent(route) || !route.ownerLookupPending) return;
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
                    String hint = route.lastHint;
                    if (hint == null || hint.equals(current)) {
                        delayMs = deferSeries(currentBuf, seriesKey, backoffMs);
                    } else {
                        target = hint;
                        targetDelay = backoffMs;
                    }
                } else if (placement == null) {
                    placementLookup.invalidate(seriesKey);
                    reopenBuf = currentBuf;
                } else if (placement.state() == PlacementState.ACTIVE) {
                    String confirmed = placement.ownerNodeId();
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
                        turn.spend(target);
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
            if (changedOwner != null) {
                if (check.confirmed() && changedOwner.equals(candidate)) {
                    route.ownerConfirmed = true;
                }
                notifier = claimOwnerNotice(route);
            }
            // Com o aviso da troca pendente, a rota só pode sair no fim dele.
            retire = retirable(route);
        } finally {
            route.lock.unlock();
            turn.release();
        }
        if (notifier && notifyOwner(route)) {
            return;
        }
        if (refused != null) {
            warnUnfenced(refusedOwner, seriesKey, refusedEpoch, "REDIRECT");
            notifyFenceTerminal(route, refused, refusedEpoch);
        }
        if (retire && tryRemove(route)) {
            // Sem escrita a reenviar: nada a reabrir nem a acordar para uma rota que saiu do mapa.
            return;
        }
        if (reopenBuf != null) {
            logRetryRateLimited(route, SeriesStatus.WRONG_OWNER, "líder não conhece a série — reabrindo");
            reopenAsync(flushOwner, reopenBuf, route, List.of());
        } else {
            triggerRetryAfter(flushOwner, Duration.ofMillis(delayMs));
        }
    }

    /** Fechamento em curso: libera a série pausada sem consulta, com o backoff de {@code MIGRATING}. */
    private void releaseWithoutLookup(SeriesRoute route) {
        boolean retire;
        route.lock.lock();
        try {
            if (!isCurrent(route)) {
                // Substituída enquanto esperava a consulta: a chave já pode ser de outra rota, que não está pausada.
                return;
            }
            route.ownerLookupPending = false;
            NodeBuffer buf = buffers.get(route.owner);
            if (buf != null) {
                deferSeries(buf, route.key, -1);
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
            route.activity++;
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

    private void requeueFront(NodeBuffer buf, List<Pending> writes) {
        if (writes.isEmpty()) {
            return;
        }
        buf.lock.lock();
        try {
            for (int i = writes.size() - 1; i >= 0; i--) {
                buf.queue.addFirst(writes.get(i));
            }
        } finally {
            buf.lock.unlock();
        }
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
     * nesse meio tempo, desfaz só a própria pausa (a da geração nova, se houver, fica).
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
                for (int i = writes.size() - 1; i >= 0; i--) { buf.queue.addFirst(writes.get(i)); }
                pause = buf.queue.pause(key, Long.MAX_VALUE);
            } finally { buf.lock.unlock(); }
        } finally { expected.lock.unlock(); }
        try {
            recoveryPool.execute(() -> {
                boolean opened = false;
                try { if (isCurrentLocked(expected)) opened = reopenByContexts(expected); }
                catch (RuntimeException e) { LOGGER.log(Level.FINE, "Reabertura pendente de " + key, e); }
                finally { finishReopen(owner, buf, expected, pause, opened); }
            });
        } catch (RejectedExecutionException closing) {
            deferSeries(buf, key, -1);
        }
    }

    /**
     * Reabre a série no dono por um dos contextos da rota, do de maior época para o de menor (o de menor pode já estar
     * cercado), até um conseguir. {@code false} sem contexto ou se nenhum conseguiu: a série segue com o backoff. Faz
     * RPC: fora de qualquer lock.
     */
    private boolean reopenByContexts(SeriesRoute route) {
        WriterContext[] contexts = contextsOf(route);
        if (contexts.length > 1) {
            contexts = contexts.clone();
            Arrays.sort(contexts, Comparator.comparingLong(WriterContext::writerEpoch).reversed());
        }
        for (WriterContext context : contexts) {
            try {
                if (context.reopen(route.key)) {
                    return true;
                }
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "Reabertura pendente de " + route.key, e);
            }
        }
        return false;
    }

    /** Fim da reabertura: libera a série com o atraso devido, ou desfaz a própria pausa de uma rota que saiu do mapa. */
    private void finishReopen(String owner, NodeBuffer buf, SeriesRoute expected, PendingWrites.Delay pause,
            boolean opened) {
        boolean current;
        expected.lock.lock();
        try {
            current = isCurrent(expected);
            if (current) {
                deferSeries(buf, expected.key, opened ? 0 : -1);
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
    private void logRetryRateLimited(SeriesRoute route, SeriesStatus status, String detail) {
        logRetryRateLimited(route, status, detail, false);
    }

    /**
     * WARN de retry por série, no máximo um a cada {@value #RETRY_LOG_INTERVAL_MS} ms. Com o dono em manutenção
     * ({@code ownerInMaintenance}, a última leitura da view para o nó) vai para {@code FINE}: a parada é esperada, e N
     * séries somariam N linhas a cada intervalo. O instante do último log fica na rota e sai com ela.
     */
    private void logRetryRateLimited(SeriesRoute route, SeriesStatus status, String detail,
            boolean ownerInMaintenance) {
        long now = clock.millis();
        long last = route.lastRetryLogMs;
        if (last != Long.MIN_VALUE && now - last < RETRY_LOG_INTERVAL_MS) {
            return;
        }
        route.lastRetryLogMs = now;
        LOGGER.log(ownerInMaintenance ? Level.FINE : Level.WARNING,
                "Série " + route.key + " em retry (" + status + "): " + detail);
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
        /**
         * A cerca de {@link #owner} foi confirmada desde que ele passou a ser o dono desta rota, pela conferência da
         * capacidade ou pelo eco de um lote. Só muda sob {@link #lock}.
         */
        private boolean ownerConfirmed;
        private final Set<String> destinations = new HashSet<>();
        private long submitted;
        private long completed;
        private long firstFailedSequence = Long.MAX_VALUE;
        private String failureMessage;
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
        /**
         * Uma thread está avisando os contextos de uma troca de dono ({@link WriteDispatcher#notifyOwner}): as admissões
         * esperam e a rota não sai. Só muda sob {@link #lock}.
         */
        private boolean redirectPending;
        /** Última dica de dono recebida no episódio; seguida quando a consulta ao líder falha. */
        private String lastHint;
        /** MARKS: faixas de sequência com falha final ainda não reportadas por uma marca, em ordem. */
        private final ArrayDeque<FailedRange> unreportedFailures = new ArrayDeque<>();
        /** MARKS: marcas esperando esta rota, em ordem de marca (fronteiras não decrescentes). */
        private final ArrayDeque<MarkWaiter> waiters = new ArrayDeque<>();
        /**
         * Contextos de escrita que admitiram na rota ou a abriram, por identidade (normalmente um), sem repetição. O
         * array é trocado a cada mudança, nunca alterado: quem o lê sob o lock pode percorrê-lo depois de soltá-lo. Só
         * muda sob {@link #lock}.
         */
        private WriterContext[] holders;
        /** Sem holder (fechamento ou release). Só muda sob {@link #lock}. */
        private boolean retired;
        /**
         * A rota saiu (ou está saindo) do mapa: substituída por outra geração ou removida. Ligado sob {@link #lock}
         * dentro do {@code compute} que a tira do mapa, antes da publicação; quem pega o lock depois trata a rota
         * como fora do mapa mesmo que {@code routes.get} ainda a devolva. Nunca volta a {@code false}.
         */
        private boolean detached;
        /**
         * O cliente soube que a geração da rota foi apagada ({@link WriteDispatcher#noteGenerationDeleted}). Só muda sob
         * {@link #lock}, e nunca volta a {@code false}: uma geração não é recriada.
         */
        private boolean generationDeleted;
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
        /**
         * O dono não confirmou a cerca na última reabertura ou no último lote (D40). Só muda sob {@link #lock}, por
         * {@link WriteDispatcher#setUnfencedLocked}, que mantém o contador {@link #unfencedRoutes}.
         */
        private boolean unfenced;
        /**
         * Conta as admissões, as conclusões e as ligações de contexto da rota: a varredura compara com o valor que viu
         * da última vez ({@link #sweptActivity}) para saber se houve atividade, sem ler o relógio no caminho de escrita.
         * Só muda sob {@link #lock}.
         */
        private long activity;
        /** {@link #activity} na última varredura. Sob {@link #lock}. */
        private long sweptActivity;
        /** Instante da varredura que viu a última atividade (na criação, o da criação). Sob {@link #lock}. */
        private long idleSinceMs;
        /** Instante do último log de retry da série ({@link #logRetryRateLimited}); sai com a rota. */
        private volatile long lastRetryLogMs = Long.MIN_VALUE;

        SeriesRoute(String key, String owner, String generation, WriterContext holder, long writerEpoch,
                long nowMs) {
            this.key = key;
            this.generation = generation;
            this.owner = owner;
            this.writerEpoch = writerEpoch;
            this.idleSinceMs = nowMs;
            destinations.add(owner);
            holders = new WriterContext[] {holder};
        }

        /** Algum contexto ligado prende a geração (um handle), ao contrário da escrita direta. Sob {@link #lock}. */
        boolean hasPinningHolder() {
            for (WriterContext holder : holders) {
                if (holder.pinsGeneration()) {
                    return true;
                }
            }
            return false;
        }

        /** {@code context} está ligado à rota. Sob {@link #lock}. */
        boolean holds(WriterContext context) {
            for (WriterContext holder : holders) {
                if (holder == context) {
                    return true;
                }
            }
            return false;
        }

        /** Algum contexto com época ({@code > 0}) ligado à rota está em {@code epoch} ou abaixo. Sob {@link #lock}. */
        boolean hasWriterUpTo(long epoch) {
            for (WriterContext holder : holders) {
                long current = holder.writerEpoch();
                if (current > 0 && current <= epoch) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Liga {@code context} à rota (idempotente). Uma rota que estava aposentada (por exemplo, por um release
         * concorrente) volta a ser comum, e uma falha posterior não pode sair do mapa sem ser reportada. Sob
         * {@link #lock}.
         */
        void attach(WriterContext context) {
            retired = false;
            failuresDelivered = false;
            activity++;
            if (!holds(context)) {
                WriterContext[] grown = Arrays.copyOf(holders, holders.length + 1);
                grown[holders.length] = context;
                holders = grown;
            }
        }

        /**
         * Desliga {@code context}; sem nenhum outro, a rota fica aposentada. Devolve {@code false} se ele não estava
         * ligado. Sob {@link #lock}.
         */
        boolean release(WriterContext context) {
            if (!holds(context)) {
                return false;
            }
            holders = holders.length == 1 ? NO_CONTEXTS
                    : Arrays.stream(holders).filter(holder -> holder != context).toArray(WriterContext[]::new);
            if (holders.length == 0) {
                retired = true;
            }
            return true;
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
        private final WriterContext holder;
        /** Este ticket ainda conta em {@code route.activeReleases}. Só muda sob o {@code route.lock} da rota. */
        private boolean protecting;

        private ReleaseTicket(String key, SeriesRoute route, long boundary, WriterContext holder,
                boolean protecting) {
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
     *
     * <p>{@code route} é a rota que admitiu a amostra: uma resposta, ou um lote devolvido à fila por falha de
     * transporte, só vale para ela, nunca para outra rota da mesma chave e geração criada depois ({@code null} só nos
     * testes da composição do lote).</p>
     */
    record Pending(SeriesWrite write, long epoch, SeriesRoute route) {
        Pending(SeriesWrite write, long epoch) {
            this(write, epoch, null);
        }
    }

    /** Amostras seguidas de uma série com o mesmo epoch e admitidas pela mesma rota. Sob {@code NodeBuffer.lock}. */
    private static final class EpochRun {
        private final long epoch;
        private final SeriesRoute route;
        private long count;

        EpochRun(long epoch, SeriesRoute route, long count) {
            this.epoch = epoch;
            this.route = route;
            this.count = count;
        }

        boolean matches(long otherEpoch, SeriesRoute otherRoute) {
            return epoch == otherEpoch && route == otherRoute;
        }
    }

    /**
     * Fila de uma série num buffer: as escritas, em ordem, e o epoch e a rota delas em corridas ({@link EpochRun}) na
     * mesma ordem. Quase sempre há uma corrida só (o epoch de uma rota só sobe, e duas rotas da mesma chave só se
     * encontram aqui quando um lote de uma rota substituída volta à fila): ela fica nos campos {@link #headEpoch},
     * {@link #headRoute} e {@link #headCount}, e o deque das corridas seguintes só é alocado quando há mais de uma. Sob
     * {@code NodeBuffer.lock}.
     */
    private static final class SeriesQueue {
        private final ArrayDeque<SeriesWrite> writes = new ArrayDeque<>();
        /** Primeira corrida (a da cabeça). */
        private long headEpoch;
        private SeriesRoute headRoute;
        private long headCount;
        /** Corridas depois da primeira, em ordem; {@code null} enquanto houver uma só. */
        private ArrayDeque<EpochRun> rest;

        void add(SeriesWrite write, long epoch, SeriesRoute route, boolean first) {
            if (writes.isEmpty()) {
                headEpoch = epoch;
                headRoute = route;
                headCount = 1L;
                writes.addLast(write);
                return;
            }
            boolean sameAsHead = headEpoch == epoch && headRoute == route;
            if (first) {
                writes.addFirst(write);
                if (sameAsHead) {
                    headCount++;
                } else {
                    restRuns().addFirst(new EpochRun(headEpoch, headRoute, headCount));
                    headEpoch = epoch;
                    headRoute = route;
                    headCount = 1L;
                }
                return;
            }
            writes.addLast(write);
            EpochRun tail = rest == null ? null : rest.peekLast();
            if (tail == null && sameAsHead) {
                headCount++;
            } else if (tail != null && tail.matches(epoch, route)) {
                tail.count++;
            } else {
                restRuns().addLast(new EpochRun(epoch, route, 1L));
            }
        }

        private ArrayDeque<EpochRun> restRuns() {
            if (rest == null) {
                rest = new ArrayDeque<>(2);
            }
            return rest;
        }

        long headEpoch() {
            return headEpoch;
        }

        /** Se as escritas têm mais de uma corrida (epochs ou rotas diferentes). */
        boolean hasManyEpochs() {
            return rest != null;
        }

        Pending pollFirst() {
            long epoch = headEpoch;
            SeriesRoute route = headRoute;
            if (--headCount == 0 && rest != null) {
                EpochRun next = rest.pollFirst();
                headEpoch = next.epoch;
                headRoute = next.route;
                headCount = next.count;
                if (rest.isEmpty()) {
                    rest = null;
                }
            }
            return new Pending(writes.removeFirst(), epoch, route);
        }

        List<Pending> drain() {
            List<Pending> out = new ArrayList<>(writes.size());
            for (long i = 0; i < headCount; i++) {
                out.add(new Pending(writes.removeFirst(), headEpoch, headRoute));
            }
            if (rest != null) {
                for (EpochRun run : rest) {
                    for (long i = 0; i < run.count; i++) {
                        out.add(new Pending(writes.removeFirst(), run.epoch, run.route));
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
        /** Só nos testes da composição do lote: amostra sem rota. */
        void addLast(SeriesWrite write, long epoch) { add(write, epoch, null, false); }
        void addLast(SeriesWrite write, long epoch, SeriesRoute route) { add(write, epoch, route, false); }
        void addFirst(Pending pending) { add(pending.write(), pending.epoch(), pending.route(), true); }
        void addLast(Pending pending) { add(pending.write(), pending.epoch(), pending.route(), false); }
        private void add(SeriesWrite write, long epoch, SeriesRoute route, boolean first) {
            series.computeIfAbsent(write.seriesKey(), ignored -> new SeriesQueue()).add(write, epoch, route, first);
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
        void defer(String key, long until) {
            Delay old = paused.put(key, new Delay(key, until));
            if (old != null) { wakeups.remove(old); }
            wakeups.add(paused.get(key));
            ready.remove(key);
        }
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
                    dest.queue.addLast(sample.write(), sample.writerEpoch(), route);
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
            // até a metade, e daí em diante a rotação atende as séries redirecionadas. Condicionar ao backoff
            // prenderia o spill de um nó que voltou sem nada em memória para provar o transporte.
            buf.lock.lock();
            try {
                return buf.queue.size() * 2L < capacityOf(buf);
            } finally {
                buf.lock.unlock();
            }
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            if (held()) {
                return List.of();
            }
            // Só as séries cujo destino tem espaço e está drenando: com o destino cheio ou parado (em backoff de
            // transporte), a rotação as regravaria de novo a cada vez (WAIT vira KEPT), e elas esperam o destino
            // liberar. A leitura de owner sem o lock da rota é só uma dica; a entrega confere tudo sob os locks.
            // Um lock por destino, não por rota (A5).
            List<Long> ids = new ArrayList<>(buf.pausedRoutes.size());
            Map<String, Boolean> draining = new HashMap<>();
            for (SeriesRoute route : buf.pausedRoutes) {
                boolean eligible = draining.computeIfAbsent(route.owner, owner -> {
                    NodeBuffer dest = buffers.get(owner);
                    return dest == null || (hasRoom(dest) && !dest.isRateFrozen());
                });
                if (eligible) {
                    ids.add(route.id);
                }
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
        /** Teto efetivo do spill; {@code 0} até o primeiro recálculo. */
        private volatile long spillEffectiveMax;
        private volatile double spillCoverageSeconds = Double.POSITIVE_INFINITY;
        /** Média móvel de bytes por amostra do codec do spill. */
        private volatile double bytesPerSample = SpillSizing.DEFAULT_BYTES_PER_SAMPLE;
        /**
         * Média móvel dos bytes de registro do NQueue por amostra (o registro de cada bloco dividido pelas amostras
         * dele); só entra no teto {@code auto} e na cobertura, fora da métrica de bytes por amostra.
         */
        private volatile double queueRecordBytesPerSample = SpillSizing.DEFAULT_QUEUE_RECORD_BYTES_PER_SAMPLE;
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
