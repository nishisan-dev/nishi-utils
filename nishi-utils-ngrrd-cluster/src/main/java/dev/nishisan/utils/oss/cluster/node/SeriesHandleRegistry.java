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

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.NgrrdHandle.CheckpointTiming;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.NgrrdUri;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.definition.NgrrdDefinition;
import dev.nishisan.utils.oss.format.DefinitionHash;
import dev.nishisan.utils.oss.format.SeriesGeometry;
import dev.nishisan.utils.oss.migration.NgrrdGeometryChangeException;
import dev.nishisan.utils.oss.writer.WriterAbandonedException;

import java.io.Closeable;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Cache thread-safe de {@link NgrrdHandle} abertos localmente, por
 * {@code seriesKey}, sobre um único {@link BlobVolume}. Fecha handles ociosos
 * ({@link #closeIdle()}) e limita quantos ficam abertos ao mesmo tempo
 * ({@link #evictIfOverLimit()}, LRU), evitando que um storage node com milhares
 * de séries mantenha todas em memória o tempo todo.
 *
 * <h2>Desenho de concorrência (revisão pós-Refuter)</h2>
 *
 * <p>Cada série tem uma {@link HandleEntry} própria, com seu {@link ReentrantLock}
 * — o lock <strong>vive e morre com a entrada</strong>: quando ela é removida do
 * mapa, o lock não é mais referenciado por ninguém (resolve o crescimento sem
 * limite de um mapa de locks separado). Nenhum código deste registro segura
 * dois locks de entrada ao mesmo tempo — as operações de eviction usam
 * {@link ReentrantLock#tryLock()} (nunca bloqueiam) e processam uma entrada por
 * vez, o que elimina por construção o deadlock AB-BA entre {@link #open} (que
 * evict{@code a} depois de abrir) e {@link #closeIdle()}/{@link #evictIfOverLimit()}
 * (que fecham outras entradas).</p>
 *
 * <p>{@link #withHandle} é o único caminho para <strong>usar</strong> um handle
 * (escrever, ler, checkpoint): trava a entrada, confere que ela ainda é a
 * corrente no mapa, executa a operação e destrava — enquanto essa trava está
 * com alguém, nenhum {@code closeIdle}/{@code evict}/{@code close}/
 * {@code markMigrating} consegue fechar a mesma entrada (todos tentam o mesmo
 * lock antes de fechar). Isso elimina o bug em que {@code checkpoint()} podia
 * responder OK sem fazer nada porque o {@code NgrrdWriter} subjacente já tinha
 * sido fechado por outra thread ({@code NgrrdWriter.sync()} é um no-op
 * silencioso quando fechado — só {@code write()} lança "Writer já fechado").
 * {@link StorageRequestHandler} não recebe mais {@link NgrrdHandle} cru: toda
 * operação passa por {@link #withHandle}.</p>
 *
 * <h2>Séries sujas (8.14.0)</h2>
 *
 * <p>Cada entrada guarda {@code writeSeq} (escritas admitidas, incrementado sob o lock da série por
 * {@link SeriesAccess#recordWrite()}) e {@code checkpointedSeq} (a maior {@code writeSeq} já coberta
 * por um checkpoint concluído com sucesso). A série está suja enquanto {@code writeSeq >
 * checkpointedSeq}. Todo checkpoint feito por este registro (remoto via {@link
 * SeriesAccess#checkpointAsync()}, local via {@link #tryCheckpointAsync}, de fechamento e de migração)
 * captura a {@code writeSeq} sob o lock, no enfileiramento, e só a grava como {@code checkpointedSeq}
 * quando conclui com sucesso. Uma entrada nova nasce limpa: o fechamento faz checkpoint+close antes de
 * remover a entrada.</p>
 *
 * <h2>Índice incremental de séries sujas (8.15.0)</h2>
 *
 * <p>Com o checkpoint local ligado ({@link #trackDirtyIndex}, na montagem do nó), o registro mantém
 * {@code dirtyIndex}, um <strong>superconjunto</strong> das séries sujas, e {@link #dirtySeries()}/{@link
 * #dirtyCount()} deixam de varrer {@code entries}. Cada entrada tem a marca {@code indexed}, escrita só sob o
 * lock dela: {@link SeriesAccess#recordWrite()} liga a marca e insere a chave na primeira escrita depois da
 * última poda. A chave só sai do índice pelo helper único {@link #pruneIndex}, chamado sem nenhum lock de
 * entrada tomado: ele remove a chave e, sob o lock da entrada corrente, a devolve se ela estiver suja (ou
 * desliga a marca se estiver limpa). A poda roda quando o ciclo encontra a série limpa, ausente ou fechada
 * ({@link #tryCheckpointAsync}) e nos seis caminhos que tiram uma entrada do mapa ({@link #close()}, {@link
 * #discard}, {@link #closeIdle()}, {@link #evictIfOverLimit()}, {@link #closeForDeletion} e {@link
 * #markMigrating}). Nunca em {@code markCheckpointed}, que roda fora do lock e perderia uma escrita
 * concorrente. Por isso uma série checkpointada no ciclo N só sai do índice quando o ciclo N+1 a encontra
 * limpa ou quando ela fecha: {@link #dirtyCount()} é um limite superior atrasado em um ciclo.</p>
 *
 * <p>Com o checkpoint local desligado (o padrão), nenhum índice é mantido e as duas consultas varrem
 * {@code entries}, como antes.</p>
 */
public final class SeriesHandleRegistry implements Closeable {

    private SeriesLifecycleService lifecycle;
    public void lifecycle(SeriesLifecycleService value) { this.lifecycle = value; }
    public SeriesLifecycleService lifecycle() { return lifecycle; }
    public void invalidateOwnership(String key) { fireOwnershipChange(key); }
    /** Deterministic unique stripe ordering avoids cross-series deadlocks for grouped receipts. */
    public java.util.List<Object> operationLocks(java.util.Collection<String> keys) {
        return keys.stream().map(key -> Math.floorMod(key.hashCode(), operationLocks.length)).distinct().sorted()
                .map(index -> operationLocks[index]).toList();
    }

    private static final Logger LOGGER = Logger.getLogger(SeriesHandleRegistry.class.getName());

    /** Janela dos WARNINGs agrupados de falha de fechamento: no máximo um por janela, por registro. */
    private static final long CLOSE_FAILURE_LOG_INTERVAL_MS = 10_000L;

    /**
     * Espaçamento mínimo entre tentativas de fechar a mesma série nas varreduras ({@link #closeIdle()} e {@link
     * #evictIfOverLimit()}) depois de um close que falhou. Sem ele, k séries presas custariam k vezes o teto do
     * fechamento a cada varredura (e a cada abertura de outra série). Os caminhos explícitos ({@link #discard},
     * {@link #markMigrating}, {@link #close()}) não respeitam o backoff.
     */
    static final long CLOSE_RETRY_BACKOFF_MS = 60_000L;

    /**
     * Teto da espera, com a série travada, pelo checkpoint que o registro faz antes de fechar o handle ({@link
     * #closeQuietly}), no corte da migração ({@link #markMigrating}) e no snapshot da cópia online ({@link
     * #migrationSnapshot}). Igual ao teto do writer para os forces em voo no Shutdown ({@code
     * NgrrdWriter.SHUTDOWN_FORCE_WAIT_SECONDS}, 20 s): um force lento, mas que anda, termina dentro dele; um force
     * preso não segura o lock da série para sempre. Estourado, o fechamento segue para o {@code close()} do handle,
     * que aplica o teto do writer e lança {@link WriterAbandonedException} se o force continuar preso. No pior caso,
     * fechar uma série presa custa este teto mais o do writer.
     */
    static final Duration CLOSE_CHECKPOINT_WAIT = Duration.ofSeconds(20);

    /** Teto de chaves de cada LRU usado para classificar {@code NOT_OPEN} por causa. */
    static final int NOT_OPEN_CAUSE_LRU_LIMIT = 65_536;

    /** Teto de chaves do LRU de séries com writer abandonado à espera do primeiro checkpoint remoto. */
    static final int ABANDONED_WRITER_LRU_LIMIT = 65_536;

    /**
     * Causa de uma resposta {@code NOT_OPEN}. A classificação é aproximada: os conjuntos que a sustentam são LRUs
     * limitados e, estourado o teto, uma chave antiga cai em {@link #RESTART}.
     */
    public enum NotOpenCause {
        /** Definição desconhecida neste processo: reinício do nó ou série nunca aberta aqui. */
        RESTART("notOpen.restart"),
        /** A série foi fechada explicitamente por um cliente ({@code CLOSE}). */
        CLIENT_CLOSED("notOpen.clientClosed"),
        /** A série foi esquecida (origem) ou recebida por migração (destino) e ainda não foi reaberta. */
        MIGRATED("notOpen.migrated"),
        /** A definição é conhecida, mas a reabertura automática falhou. */
        REOPEN_FAILED("notOpen.reopenFailed"),
        /** A série está congelada por uma migração em curso. */
        FROZEN("notOpen.frozen");

        private final String metricKey;

        NotOpenCause(String metricKey) {
            this.metricKey = metricKey;
        }

        /** Chave em {@code lifecycleMetrics}. */
        public String metricKey() {
            return metricKey;
        }
    }

    private static Map<BindFailure, AtomicLong> newBindFailedCounters() {
        Map<BindFailure, AtomicLong> counters = new EnumMap<>(BindFailure.class);
        for (BindFailure failure : BindFailure.values()) {
            counters.put(failure, new AtomicLong());
        }
        return counters;
    }

    private static Map<NotOpenCause, AtomicLong> newNotOpenCounters() {
        Map<NotOpenCause, AtomicLong> counters = new EnumMap<>(NotOpenCause.class);
        for (NotOpenCause cause : NotOpenCause.values()) {
            counters.put(cause, new AtomicLong());
        }
        return counters;
    }

    /** Conjunto de chaves com teto fixo e despejo LRU (ordem de acesso), sob lock próprio. */
    static final class BoundedKeySet {
        private final Object lock = new Object();
        private final LinkedHashMap<String, Boolean> keys;

        BoundedKeySet(int limit) {
            this.keys = new LinkedHashMap<>(16, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                    return size() > limit;
                }
            };
        }

        void add(String key) {
            synchronized (lock) {
                keys.put(key, Boolean.TRUE);
            }
        }

        /** Remove a chave; devolve {@code true} se ela estava no conjunto. */
        boolean remove(String key) {
            synchronized (lock) {
                return keys.remove(key) != null;
            }
        }

        boolean contains(String key) {
            synchronized (lock) {
                return keys.get(key) != null;
            }
        }

        int size() {
            synchronized (lock) {
                return keys.size();
            }
        }
    }

    private final BlobVolume volume;
    private final String volumeName;
    private final Duration idleTtl;
    /** Fator {@code k} do TTL por série ({@link IdleTtlPolicy}); 0 = só {@link #idleTtl}. */
    private final int idleTtlStepFactor;
    /**
     * Entradas abertas cujo TTL efetivo é maior que o global ({@code handles.idleTtlExtended}). Sobe na abertura e
     * desce em {@link #removeEntry}, ambos sob o lock da entrada: sem varredura.
     */
    private final AtomicLong idleTtlExtended = new AtomicLong();
    /** Handles fechados por ociosidade ({@code handles.idleClosed}). */
    private final AtomicLong idleClosed = new AtomicLong();
    /** Handles despejados por {@code maxOpenHandles} ({@code handles.evicted}). */
    private final AtomicLong evicted = new AtomicLong();
    /** Reaberturas automáticas que de fato abriram o handle ({@code handles.selfHealed}). */
    private final AtomicLong selfHealed = new AtomicLong();
    /** Entradas removidas por writer abandonado no fechamento ({@code handles.writerAbandoned}). */
    private final AtomicLong writerAbandoned = new AtomicLong();
    /**
     * Checkpoints/flushes remotos recusados por serem os primeiros depois do abandono do writer da série
     * ({@code handles.abandonedCheckpointRejected}).
     */
    private final AtomicLong abandonedCheckpointRejected = new AtomicLong();
    /**
     * Séries cujo writer foi abandonado no fechamento e que ainda não tiveram um checkpoint remoto recusado ({@link
     * #consumeAbandonedCheckpoint}). LRU limitado: estourado o teto, a chave mais antiga sai e o checkpoint seguinte
     * dela responde normalmente.
     */
    private final BoundedKeySet abandonedSinceCheckpoint = new BoundedKeySet(ABANDONED_WRITER_LRU_LIMIT);
    /** Espera efetiva pelo checkpoint de fechamento, em ns ({@link #CLOSE_CHECKPOINT_WAIT}); só testes a reduzem. */
    private volatile long closeCheckpointWaitNanos = CLOSE_CHECKPOINT_WAIT.toNanos();
    /**
     * Instante (ms do relógio) do último WARNING agrupado de falha de fechamento; {@code -1} = nunca. Sob {@link
     * #closeFailureLogLock}.
     */
    private long lastCloseFailureLogMs = -1;
    /** Falhas de fechamento logadas em FINE desde o último WARNING agrupado. Sob {@link #closeFailureLogLock}. */
    private long suppressedCloseFailures;
    /** Guarda {@link #lastCloseFailureLogMs} e {@link #suppressedCloseFailures}. */
    private final Object closeFailureLogLock = new Object();
    /** Respostas {@code NOT_OPEN} por causa ({@code notOpen.*}); a soma é o total de {@code NOT_OPEN}. */
    private final Map<NotOpenCause, AtomicLong> notOpenByCause = newNotOpenCounters();
    /** Séries fechadas explicitamente por um cliente ({@link #close}); LRU limitado, classificação aproximada. */
    private final BoundedKeySet recentlyClosedByClient = new BoundedKeySet(NOT_OPEN_CAUSE_LRU_LIMIT);
    /** Séries cuja imagem acabou de ser recebida por migração neste nó; LRU limitado, classificação aproximada. */
    private final BoundedKeySet recentlyMigratedIn = new BoundedKeySet(NOT_OPEN_CAUSE_LRU_LIMIT);
    /** Parses de {@code baseStepSec} feitos por este registro; um por hash de definição. */
    private final AtomicLong baseStepParses = new AtomicLong();
    private final int maxOpenHandles;
    /**
     * Stripes de operação. Criados por {@link dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks#newStripe()}:
     * o {@code CoordinationLocks.acquire} trava direto o lock embutido em cada um, sem passar pelo mapa
     * fraco global. Nenhum código faz {@code synchronized} sobre eles; todo acesso é por
     * {@code CoordinationLocks.acquire}.
     */
    private final Object[] operationLocks = java.util.stream.IntStream.range(0, 256)
            .mapToObj(i -> dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks.newStripe()).toArray();
    /** Lock identity shared by OPEN, metadata inspection and migration; use {@code CoordinationLocks.acquire}. */
    public Object operationLock(String key) { return operationLocks[Math.floorMod(key.hashCode(), operationLocks.length)]; }

    /**
     * {@code writeCount} da custódia (8.16.0, D2/I7): contador em memória, por faixa de chaves, incrementado sob o stripe
     * por todo caminho desta versão que grava, substitui ou apaga o objeto de uma série fora do writer (commit-in,
     * restauração, FINISH, coleta de órfã, exclusão). Uma colisão de faixa só faz a E3 do resolvedor desistir e tentar
     * de novo.
     */
    private final java.util.concurrent.atomic.AtomicLongArray objectWrites =
            new java.util.concurrent.atomic.AtomicLongArray(4096);

    /** Valor corrente do {@code writeCount} da chave (leia sob o stripe para comparar entre E1 e E3). */
    public long objectWriteCount(String key) {
        return objectWrites.get(Math.floorMod(key.hashCode(), objectWrites.length()));
    }

    /** Registra que o objeto da chave foi gravado, substituído ou apagado fora do writer. Chame sob o stripe. */
    public void recordObjectWrite(String key) {
        objectWrites.incrementAndGet(Math.floorMod(key.hashCode(), objectWrites.length()));
    }
    private final Clock clock;

    private final ConcurrentMap<String, HandleEntry> entries = new ConcurrentHashMap<>();
    /**
     * Índice incremental de séries sujas: superconjunto das sujas, mantido só com {@link #dirtyIndexTracked}.
     * Entra por {@link SeriesAccess#recordWrite()}, sai só por {@link #pruneIndex}. Ver o Javadoc da classe.
     */
    private final Set<String> dirtyIndex = ConcurrentHashMap.newKeySet();
    /** Liga o {@link #dirtyIndex}; definido na montagem do nó, antes da primeira abertura de série. */
    private volatile boolean dirtyIndexTracked;
    /**
     * Definição (hash do YAML) de cada série aberta neste processo e ainda não fechada pelo cliente nem
     * esquecida — é o que permite a {@link #reopenIfKnown} reabrir sem o cliente reenviar o YAML.
     * {@link #close(String)} e {@link #forget(String)} removem a chave, e só um novo {@link #open} (ou uma
     * reabertura pelo journal já confirmada no líder) a devolve. Desde a 8.16, com a definição persistida
     * ligada, a ausência da chave não basta para bloquear a reabertura: o vínculo do journal vale depois da
     * barreira de dono (D4, {@link #needsOwnerBarrier}); {@link #forget} continua bloqueando pela marca
     * {@code forgotten}. Escrita só por {@code bindMemory}/{@code unbindMemory}, que mantêm a contagem reversa.
     */
    private final ConcurrentMap<String, String> hashBySeriesKey = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, DefinitionRecord> definitionByHash = new ConcurrentHashMap<>();
    /**
     * Contagem reversa de {@link #hashBySeriesKey}: hash → número de séries que o referenciam em memória. Serve à
     * coleta de lixo do {@link DefinitionStore} sem varrer o mapa. Sobe antes do {@code put} e desce depois do
     * {@code remove}: pode contar a mais por um instante, nunca a menos.
     */
    private final ConcurrentMap<String, Integer> memoryRefsByHash = new ConcurrentHashMap<>();
    /**
     * Séries cuja posse já foi confirmada no líder neste processo, depois de um restart, pela barreira de dono
     * da reabertura vinda do journal (§2.3.3, D18). Limpo por {@link #fireOwnershipChange}.
     */
    private final Set<String> confirmedAfterRestart = ConcurrentHashMap.newKeySet();
    /** Repositório local de definições; {@code null} com {@code ngrrd.definitions.persist=false}. */
    private volatile DefinitionStore definitionStore;
    /** Commit em grupo dos vínculos; {@code null} com {@code ngrrd.definitions.persist=false}. */
    private volatile BindingCommitter bindingCommitter;
    /** Durabilidade do nó, usada quando o vínculo persistido não traz uma. */
    private volatile Durability defaultDurability;
    /**
     * Gancho <strong>só para teste</strong>: roda em {@link #bindDefinition} (na thread do OPEN), em
     * {@link #migrationDefinition} e na leitura do vínculo corrente da reabertura e de {@link #definitionRef}, depois da
     * leitura do vínculo pendente no {@link BindingCommitter} e antes da leitura da entrada do journal (simula um commit
     * em grupo que termina nesse instante). Nulo em produção.
     */
    Runnable afterBindingPendingRead;
    /** Reaberturas automáticas a partir do vínculo do journal ({@code reopen.fromJournal}). */
    private final AtomicLong reopenFromJournal = new AtomicLong();
    /** Reaberturas recusadas porque o YAML do hash não foi achado ({@code reopen.missingDefinition}). */
    private final AtomicLong reopenMissingDefinition = new AtomicLong();
    /** Reaberturas recusadas por geometria divergente ({@code reopen.geometryMismatch}). */
    private final AtomicLong reopenGeometryMismatch = new AtomicLong();
    /** Séries confirmadas pela barreira de dono ({@code reopen.ownerConfirmations}). */
    private final AtomicLong reopenOwnerConfirmations = new AtomicLong();
    /** Séries recusadas pela barreira de dono, por resposta divergente ou líder indisponível ({@code reopen.ownerRefused}). */
    private final AtomicLong reopenOwnerRefused = new AtomicLong();
    /** OPENs por referência de definição (sem YAML) cujo hash foi achado ({@code open.byRef}, 8.17). */
    private final AtomicLong openByRef = new AtomicLong();
    /** OPENs por referência de definição respondidos com {@code DEFINITION_UNKNOWN} ({@code open.definitionUnknown}). */
    private final AtomicLong openDefinitionUnknown = new AtomicLong();
    /** Vínculos que não puderam ser gravados, por causa ({@code definitions.bindFailed.*}). */
    private final Map<BindFailure, AtomicLong> bindFailedByCause = newBindFailedCounters();
    /** Falhas de vínculo desde o último WARN agrupado. */
    private final AtomicLong bindFailedSinceLog = new AtomicLong();
    /** Instante (relógio do registro) do último WARN agrupado de vínculo não gravado; {@code -1} = nunca. */
    private final AtomicLong lastBindFailedLogMs = new AtomicLong(-1);
    private final Set<String> migrating = ConcurrentHashMap.newKeySet();
    private final Set<String> copying = ConcurrentHashMap.newKeySet();
    /**
     * Séries esquecidas por {@link #forget(String)} — a origem de uma migração concluída
     * ({@code MIGRATE_FINISH}) marca aqui a chave para fechar em definitivo a corrida "réplica local
     * atrasada": enquanto marcada, quem decide se um {@code OPEN} pode (re)criar a série neste nó não é
     * mais a réplica LOCAL do catálogo (que ainda pode dizer {@code ACTIVE(self)} por um instante depois
     * do FINISH) nem o {@code placementHint} do cliente, e sim uma confirmação forte do líder — ver
     * {@code StorageRequestHandler#ownership}. {@link #open} limpa a marca (a mesma reabertura
     * legítima que volta a cachear a definição), nunca {@link #reopenIfKnown} sozinho; e ela perde a
     * validade quando a réplica local converge para outro dono ({@link #pruneForgotten}).
     */
    private final Set<String> forgotten = ConcurrentHashMap.newKeySet();
    /** Ver {@link #addOwnershipChangeListener}. */
    private final List<Consumer<String>> ownershipChangeListeners = new CopyOnWriteArrayList<>();

    /** Registro sem extensão do TTL por série ({@code idleTtlStepFactor = 0}): só {@code idleTtl} vale. */
    public SeriesHandleRegistry(BlobVolume volume, String volumeName, Duration idleTtl, int maxOpenHandles,
            Clock clock) {
        this(volume, volumeName, idleTtl, 0, maxOpenHandles, clock);
    }

    /**
     * @param idleTtlStepFactor fator {@code k} de {@link IdleTtlPolicy#effectiveIdleTtlMs}: o TTL de cada série é
     *                          {@code max(idleTtl, k × baseStepSec)}; {@code 0} usa só {@code idleTtl}
     */
    public SeriesHandleRegistry(BlobVolume volume, String volumeName, Duration idleTtl, int idleTtlStepFactor,
            int maxOpenHandles, Clock clock) {
        if (idleTtlStepFactor < 0) {
            throw new IllegalArgumentException("idleTtlStepFactor deve ser >= 0: " + idleTtlStepFactor);
        }
        this.idleTtlStepFactor = idleTtlStepFactor;
        this.volume = Objects.requireNonNull(volume, "volume");
        this.volumeName = Objects.requireNonNull(volumeName, "volumeName");
        this.idleTtl = Objects.requireNonNull(idleTtl, "idleTtl");
        if (maxOpenHandles <= 0) {
            throw new IllegalArgumentException("maxOpenHandles deve ser > 0: " + maxOpenHandles);
        }
        this.maxOpenHandles = maxOpenHandles;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Liga ou desliga o índice incremental de séries sujas. O nó liga quando o checkpoint local está ligado
     * ({@code ngrrd.checkpoint.enabled}), porque é o ciclo dele que poda o índice. Desligado (o padrão),
     * {@link SeriesAccess#recordWrite()} não toca índice nenhum e {@link #dirtySeries()}/{@link #dirtyCount()}
     * varrem as entradas.
     *
     * @throws IllegalStateException se já houver entrada aberta: as escritas anteriores não estariam no índice
     */
    void trackDirtyIndex(boolean enabled) {
        if (!entries.isEmpty()) {
            throw new IllegalStateException("trackDirtyIndex só pode ser definido antes da primeira abertura de série");
        }
        dirtyIndexTracked = enabled;
        dirtyIndex.clear();
    }

    /** Indica se o índice incremental de séries sujas está ligado (ver {@link #trackDirtyIndex}). */
    boolean dirtyIndexTracked() {
        return dirtyIndexTracked;
    }

    /**
     * Registra quem precisa saber que a posse local de uma série pode ter mudado — hoje, o cache de
     * confirmações do líder do {@code StorageRequestHandler} (issue #177), que descarta a entrada da
     * série. Disparado por {@link #beginMigrationCopy}, {@link #markMigrating}, {@link #clearMigrating},
     * {@link #forget} e {@link #discard} (e, por consequência, {@link #close(String)}), sempre, mesmo
     * quando a série não tinha handle aberto.
     *
     * <p><strong>Contrato:</strong> todo caminho futuro deste registro que mova a posse de uma série (início
     * ou fim de migração, esquecimento, substituição da imagem) precisa disparar este aviso — senão uma
     * confirmação em cache pode sobreviver à mudança por até o prazo do cache.</p>
     *
     * @param listener recebe o {@code seriesKey}; uma exceção dele é logada e não interrompe a operação
     */
    public void addOwnershipChangeListener(Consumer<String> listener) {
        ownershipChangeListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    private void fireOwnershipChange(String seriesKey) {
        confirmedAfterRestart.remove(seriesKey);
        for (Consumer<String> listener : ownershipChangeListeners) {
            try {
                listener.accept(seriesKey);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha num listener de mudança de posse da série " + seriesKey, e);
            }
        }
    }

    /**
     * Abre (ou confirma já aberta, atualizando {@code lastAccess}) a série e
     * cacheia sua definição — um novo {@code open} é o único jeito de reabrir
     * uma série {@link #close fechada pelo cliente} ou {@link #forget esquecida}.
     *
     * <p>A recusa por migração nunca fecha nem descarta um handle já aberto: se a marca chega entre a
     * checagem inicial e o lock da entrada, a entrada viva fica no mapa para {@link #markMigrating} ou para a
     * cópia online ({@link #beginMigrationCopy}) tratarem.</p>
     *
     * @throws IllegalStateException se a série está marcada como
     *                                 {@link #markMigrating migrating}
     */
    public NgrrdHandle open(String seriesKey, String yaml, Ngrrd.OpenOptions options) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(yaml, "yaml");
        Objects.requireNonNull(options, "options");
        if (migrating.contains(seriesKey)) {
            throw new IllegalStateException("MIGRATING");
        }
        NgrrdHandle handle;
        for (;;) {
            HandleEntry entry = entries.computeIfAbsent(seriesKey, key -> new HandleEntry());
            entry.lock.lock();
            try {
                // A2 (TOCTOU): entre o computeIfAbsent acima e a aquisição do lock, outra thread pode
                // ter fechado e removido esta MESMA entrada (ex.: close(key)) e uma terceira pode já
                // ter inserido uma entrada NOVA para a chave. Sem esta reconferência, seguiríamos
                // travando/operando numa entrada "fantasma" — já fora do mapa — e devolveríamos
                // `entry.handle` já fechado por quem a removeu, como se fosse um handle válido.
                if (entries.get(seriesKey) != entry) {
                    continue;
                }
                if (migrating.contains(seriesKey)) {
                    // A migração começou entre a checagem fora do lock e aqui. Só sai do mapa a entrada vazia
                    // (criada por este open() ou por outro caminho que ainda não abriu o handle). Com handle
                    // aberto, a entrada fica para quem marcou a migração: markMigrating faz checkpoint, close e
                    // poda no caminho dele, e na cópia online (beginMigrationCopy) o handle segue gravável até
                    // o corte. Removê-la aqui vazaria o writer, esconderia a entrada do markMigrating (a escrita
                    // confirmada poderia não chegar à imagem) e deixaria reopenIfKnown abrir um segundo handle.
                    if (entry.handle == null) {
                        removeEntry(seriesKey, entry);
                    }
                    throw new IllegalStateException("MIGRATING");
                }
                if (entry.handle == null) {
                    try {
                        entry.handle = Ngrrd.open(volume, NgrrdUri.of(volumeName, seriesKey), yaml, options);
                    } catch (RuntimeException e) {
                        removeEntry(seriesKey, entry);
                        throw e;
                    }
                    applyIdleTtl(entry, cacheDefinition(seriesKey, yaml, options));
                }
                // Reabertura legítima: quem chama open() já passou pela checagem forte de dono em
                // StorageRequestHandler#ownership (isForgotten força placementStrong antes de chegar
                // aqui) — é o único lugar que limpa a marca de esquecida.
                forgotten.remove(seriesKey);
                recentlyClosedByClient.remove(seriesKey);
                recentlyMigratedIn.remove(seriesKey);
                entry.touch(clock.millis());
                handle = entry.handle;
                break;
            } finally {
                entry.lock.unlock();
            }
        }
        evictIfOverLimit();
        return handle;
    }

    /**
     * Executa {@code fn} sobre o handle aberto de {@code seriesKey}, com a
     * garantia de que nenhum {@code close}/{@code closeIdle}/{@code evict}
     * concorrente fecha o handle por baixo enquanto {@code fn} roda — ambos
     * disputam o mesmo {@link ReentrantLock} da entrada. Único caminho seguro
     * para write/read/checkpoint/flush; use no lugar de expor o
     * {@link NgrrdHandle} bruto ao chamador.
     *
     * <p>{@code fn} roda inteiro dentro do lock da entrada — não pode ser
     * {@code null} (contrato, não conveniência: um {@code fn} nulo indicaria um
     * chamador quebrado, não "nada a fazer"), nem deve bloquear por conta
     * própria (ex.: esperar outra thread) sob pena de segurar o lock da série
     * além do necessário.</p>
     *
     * @throws NullPointerException se {@code seriesKey} ou {@code fn} forem {@code null}
     * @return o resultado de {@code fn}, ou {@link Optional#empty()} se a série
     *         não está aberta (nunca foi, foi fechada, ou está migrando)
     */
    public <R> Optional<R> withHandle(String seriesKey, Function<NgrrdHandle, R> fn) {
        Objects.requireNonNull(fn, "fn");
        return withSeries(seriesKey, access -> fn.apply(access.handle()));
    }

    /**
     * Como {@link #withHandle}, mas entrega um {@link SeriesAccess}: além do handle, registra escritas
     * admitidas ({@link SeriesAccess#recordWrite()}) e enfileira checkpoints que marcam a série como
     * limpa ao concluir ({@link SeriesAccess#checkpointAsync()}). Mesmas garantias de lock, mesma
     * renovação de {@code lastAccess}.
     *
     * @throws NullPointerException se {@code seriesKey} ou {@code fn} forem {@code null}
     * @return o resultado de {@code fn}, ou {@link Optional#empty()} se a série não está aberta
     */
    public <R> Optional<R> withSeries(String seriesKey, Function<SeriesAccess, R> fn) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(fn, "fn");
        if (isMigrationFrozen(seriesKey)) {
            return Optional.empty();
        }
        HandleEntry entry = entries.get(seriesKey);
        if (entry == null) {
            return Optional.empty();
        }
        entry.lock.lock();
        try {
            // Reconfere sob o lock: a entrada pode ter sido removida (fechada) ou substituída
            // (fechada e reaberta por outra thread) entre o `entries.get` acima e agora.
            if (entries.get(seriesKey) != entry || entry.handle == null) {
                return Optional.empty();
            }
            entry.touch(clock.millis());
            return Optional.ofNullable(fn.apply(
                    new SeriesAccess(seriesKey, entry, dirtyIndexTracked ? dirtyIndex : null)));
        } finally {
            entry.lock.unlock();
        }
    }

    /**
     * Tenta enfileirar um checkpoint local da série, sem nunca esperar o lock dela: usa
     * {@link ReentrantLock#tryLock()} e <strong>não</strong> renova {@code lastAccess} (um checkpoint de
     * fundo não pode adiar o fechamento por ociosidade). Sob o lock, reconfere que a entrada ainda é a
     * corrente, que não está congelada por migração e que está suja; só então captura a
     * {@code writeSeq} e chama {@link NgrrdHandle#checkpointAsyncTimed()} (a medida de fila e de force vai
     * na future). O lock é solto antes de devolver: quem chama espera a future fora dele. Callbacks
     * encadeados na future podem rodar na thread do pool de force: nunca devem bloquear.
     *
     * <p>Com o índice de sujas ligado, {@link CheckpointAttempt.Outcome#CLEAN} e entrada ausente ou fechada
     * podam a chave ({@link #pruneIndex}) depois de soltar o lock. {@link CheckpointAttempt.Outcome#BUSY} não
     * poda, e {@link CheckpointAttempt.Outcome#UNAVAILABLE} por congelamento de migração também não: a
     * migração pode abortar e a série voltar a aceitar escrita, ainda suja.</p>
     *
     * @return o desfecho; a future só existe em {@link CheckpointAttempt.Outcome#STARTED}
     * @throws RuntimeException se o próprio enfileiramento falhar (raro: pool de writers recusando tarefa)
     */
    public CheckpointAttempt tryCheckpointAsync(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        HandleEntry entry = entries.get(seriesKey);
        if (entry == null) {
            pruneIndex(seriesKey);
            return CheckpointAttempt.UNAVAILABLE;
        }
        if (!entry.lock.tryLock()) {
            return CheckpointAttempt.BUSY;
        }
        CheckpointAttempt attempt;
        boolean prune = false;
        try {
            if (entries.get(seriesKey) != entry || entry.handle == null) {
                prune = true;
                attempt = CheckpointAttempt.UNAVAILABLE;
            } else if (isMigrationFrozen(seriesKey)) {
                // Congelada por migração conferida só aqui, sob o lock: é a checagem que vale contra um
                // markMigrating concorrente (que também trava a entrada antes de fechá-la).
                attempt = CheckpointAttempt.UNAVAILABLE;
            } else if (!entry.dirty()) {
                prune = true;
                attempt = CheckpointAttempt.CLEAN;
            } else {
                attempt = new CheckpointAttempt(CheckpointAttempt.Outcome.STARTED, checkpointAsyncTimedLocked(entry));
            }
        } finally {
            entry.lock.unlock();
        }
        if (prune) {
            pruneIndex(seriesKey);
        }
        return attempt;
    }

    /** Indica se a série está aberta e com escritas admitidas ainda não cobertas por checkpoint. */
    public boolean isDirty(String seriesKey) {
        HandleEntry entry = entries.get(seriesKey);
        return entry != null && entry.handle != null && entry.dirty();
    }

    /**
     * Instantâneo das séries candidatas a checkpoint. Com o índice de sujas ligado ({@link #trackDirtyIndex}),
     * é uma cópia do índice, sem varrer as entradas: um <strong>superconjunto</strong> das sujas, que pode
     * trazer séries já limpas (checkpointadas desde a última poda) ou já fechadas. Desligado, varre as
     * entradas e devolve exatamente as abertas e sujas agora (ver {@link #isDirty}).
     */
    public Set<String> dirtySeries() {
        if (dirtyIndexTracked) {
            return Set.copyOf(dirtyIndex);
        }
        return entries.entrySet().stream()
                .filter(entry -> entry.getValue().handle != null && entry.getValue().dirty())
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Quantidade de séries sujas (instantâneo, sem lock). Com o índice de sujas ligado, é o tamanho do índice:
     * um limite superior atrasado em um ciclo (uma série checkpointada só sai quando o ciclo seguinte a
     * encontra limpa, ou quando fecha). Desligado, varre as entradas e conta as abertas e sujas agora.
     */
    public int dirtyCount() {
        if (dirtyIndexTracked) {
            return dirtyIndex.size();
        }
        return (int) entries.values().stream().filter(entry -> entry.handle != null && entry.dirty()).count();
    }

    /**
     * Helper único de poda do índice de sujas. Chamado <strong>sem</strong> nenhum lock de entrada tomado (o
     * registro nunca segura dois locks de entrada): remove a chave e, sob o lock da entrada corrente, a devolve
     * se a entrada estiver indexada e suja, ou desliga a marca {@code indexed} se estiver limpa. Uma escrita
     * que se indexou antes da remoção é vista na reconferência, sob o mesmo lock que ela usou; uma escrita
     * posterior encontra {@code indexed == false} e se insere sozinha. Nada se perde.
     *
     * <p>Usa {@code tryLock}: se a entrada corrente estiver ocupada, devolve a chave ao índice sem esperar (o
     * índice continua superconjunto, e o próximo ciclo poda de novo). Assim a poda nunca bloqueia a thread do
     * ciclo, a de status ({@link #closeIdle()}) nem quem fecha a série. No-op com o índice desligado. Visível
     * para testes.</p>
     */
    void pruneIndex(String seriesKey) {
        if (!dirtyIndexTracked) {
            return;
        }
        dirtyIndex.remove(seriesKey);
        HandleEntry current = entries.get(seriesKey);
        if (current == null) {
            return;
        }
        if (!current.lock.tryLock()) {
            dirtyIndex.add(seriesKey);
            return;
        }
        try {
            if (current.indexed) {
                if (current.dirty()) {
                    dirtyIndex.add(seriesKey);
                } else {
                    current.indexed = false;
                }
            }
        } finally {
            current.lock.unlock();
        }
    }

    /**
     * Enfileira o checkpoint com a entrada travada pelo chamador: captura a {@code writeSeq} agora e a
     * grava como {@code checkpointedSeq} só no sucesso. A future devolvida conclui depois dessa marcação.
     */
    private static CompletableFuture<Void> checkpointAsyncLocked(HandleEntry entry) {
        long seq = entry.writeSeq;
        return entry.handle.checkpointAsync().whenComplete((ignored, failure) -> {
            if (failure == null) {
                entry.markCheckpointed(seq);
            }
        });
    }

    /** Como {@link #checkpointAsyncLocked}, mas pelo {@link NgrrdHandle#checkpointAsyncTimed()}: a future traz a medida. */
    private static CompletableFuture<CheckpointTiming> checkpointAsyncTimedLocked(HandleEntry entry) {
        long seq = entry.writeSeq;
        return entry.handle.checkpointAsyncTimed().whenComplete((timing, failure) -> {
            if (failure == null) {
                entry.markCheckpointed(seq);
            }
        });
    }

    /**
     * Checkpoint com a entrada travada e espera limitada por {@link #CLOSE_CHECKPOINT_WAIT}: enfileira pelo {@link
     * #checkpointAsyncLocked} (que marca a série como limpa até a seq capturada, só no sucesso) e espera a future.
     * Nunca usa o {@code checkpoint()} síncrono do handle, que espera sem prazo e, com um force destacado preso,
     * não volta mais (o Sync encadeia no force em voo).
     *
     * @throws CheckpointWaitTimeoutException se o checkpoint não concluiu no teto; a future segue pendente e a série
     *                                        continua suja
     * @throws RuntimeException               a mesma falha que o checkpoint lançaria
     */
    private void awaitCheckpointLocked(String seriesKey, HandleEntry entry) {
        CompletableFuture<Void> checkpoint = checkpointAsyncLocked(entry);
        long waitNanos = closeCheckpointWaitNanos;
        try {
            checkpoint.get(waitNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new CheckpointWaitTimeoutException("checkpoint da série " + seriesKey + " não concluiu em "
                    + TimeUnit.NANOSECONDS.toMillis(waitNanos) + " ms (force preso?)");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("checkpoint da série " + seriesKey + " falhou", cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("espera do checkpoint da série " + seriesKey + " interrompida", e);
        }
    }

    /** Reduz o teto da espera pelo checkpoint de fechamento ({@link #CLOSE_CHECKPOINT_WAIT}). Só para testes. */
    void closeCheckpointWaitForTests(Duration wait) {
        this.closeCheckpointWaitNanos = wait.toNanos();
    }

    /**
     * Handle já aberto para {@code seriesKey}, para inspeção/testes — atualiza
     * {@code lastAccess}. <strong>Não use o resultado para operar sobre o
     * handle</strong> (a referência pode ser fechada por outra thread logo em
     * seguida); operações passam por {@link #withHandle}.
     */
    public Optional<NgrrdHandle> existing(String seriesKey) {
        return withHandle(seriesKey, handle -> handle);
    }

    /** Indica se a série está aberta agora, sem expor o handle (usado pelas checagens de dono). */
    public boolean isOpen(String seriesKey) {
        return withHandle(seriesKey, handle -> Boolean.TRUE).isPresent();
    }

    /**
     * Reabre a série a partir da definição conhecida, sem o cliente reenviar o YAML. A definição é resolvida nesta
     * ordem (§2.3.3):
     * <ol>
     *   <li>o vínculo em memória ({@code hashBySeriesKey}), que veio de um OPEN (ou de uma reabertura já confirmada)
     *       deste processo;</li>
     *   <li>com a definição persistida ligada, o vínculo da entrada {@code ACTIVE} do journal, <strong>só</strong> se a
     *       posse já foi confirmada no líder neste processo ({@link #markOwnerConfirmed}); quem chama faz a barreira
     *       de dono antes (ver {@link #needsOwnerBarrier}). Com uma troca de hash ainda em commit, não reabre
     *       ({@link #reopenBinding}).</li>
     * </ol>
     * O YAML vem de {@code definitionByHash} e, se faltar, do {@link DefinitionStore} ({@link #loadDefinition}, com
     * uma nova tentativa se o hash mudar no meio).
     *
     * <p><strong>A reabertura automática nunca cria, nunca migra e nunca recria</strong> (D17): sempre
     * {@code createIfMissing=false} e {@link OnGeometryChange#FAIL}, venha o vínculo da memória ou do journal. Objeto
     * ausente ({@link SeriesNotFoundException}), geometria divergente ({@link NgrrdGeometryChangeException}, contada
     * em {@code reopen.geometryMismatch}) ou YAML não encontrado ({@code reopen.missingDefinition}) devolvem
     * {@link Optional#empty()}, e o chamador responde {@code NOT_OPEN}: só um OPEN explícito do cliente, que escolhe
     * a política, muda a imagem. Uma série {@link #forget esquecida} nunca reabre por aqui.</p>
     *
     * <p>Uma reabertura vinda do journal popula o vínculo em memória e calcula o TTL por série a partir do YAML
     * resolvido, como o OPEN.</p>
     */
    public Optional<NgrrdHandle> reopenIfKnown(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (isMigrationFrozen(seriesKey) || forgotten.contains(seriesKey)) {
            return Optional.empty();
        }
        if (!hashBySeriesKey.containsKey(seriesKey) && !entries.containsKey(seriesKey)
                && !(confirmedAfterRestart.contains(seriesKey) && persistedBinding(seriesKey) != null)) {
            return Optional.empty();
        }

        NgrrdHandle handle = null;
        for (;;) {
            HandleEntry entry = entries.computeIfAbsent(seriesKey, key -> new HandleEntry());
            entry.lock.lock();
            try {
                // A2 (TOCTOU): mesma reconferência de open() — a entrada pode ter sido trocada entre
                // o computeIfAbsent e o lock.
                if (entries.get(seriesKey) != entry) {
                    continue;
                }
                if (isMigrationFrozen(seriesKey)) {
                    if (entry.handle == null) {
                        removeEntry(seriesKey, entry);
                    }
                    return Optional.empty();
                }
                if (entry.handle == null) {
                    // A definição é lida sob o lock: um close()/forget() concorrente a remove ANTES de procurar a
                    // entrada, então ou ele já a removeu (e aqui não se reabre) ou ainda vai achar e fechar a entrada
                    // que este método abrir.
                    Resolved resolved = forgotten.contains(seriesKey) ? null : resolveForReopen(seriesKey);
                    if (resolved == null) {
                        // Só remove se ainda vazia E ainda a corrente — nunca apaga um handle que outra thread já
                        // tenha aberto de verdade nesta mesma entrada nesse meio-tempo.
                        removeEntry(seriesKey, entry);
                        return Optional.empty();
                    }
                    Ngrrd.OpenOptions options = Ngrrd.OpenOptions.of(resolved.durability(), OnGeometryChange.FAIL)
                            .withCreateIfMissing(false);
                    try {
                        entry.handle = Ngrrd.open(volume, NgrrdUri.of(volumeName, seriesKey), resolved.record().yaml(),
                                options);
                    } catch (SeriesNotFoundException e) {
                        // Reabertura automática nunca cria: o objeto sumiu — o chamador decide NOT_OPEN.
                        removeEntry(seriesKey, entry);
                        return Optional.empty();
                    } catch (RuntimeException e) {
                        removeEntry(seriesKey, entry);
                        if (isGeometryChange(e)) {
                            // D17: a imagem tem outra geometria (ex.: vínculo v1 com imagem v2); a imagem fica intacta.
                            reopenGeometryMismatch.incrementAndGet();
                            LOGGER.log(Level.FINE, "Reabertura automática de " + seriesKey
                                    + " recusada: geometria divergente da definição " + resolved.hash(), e);
                            return Optional.empty();
                        }
                        throw e;
                    }
                    applyIdleTtl(entry, resolved.record());
                    if (resolved.fromJournal()) {
                        bindMemory(seriesKey, resolved.hash());
                        recentlyClosedByClient.remove(seriesKey);
                        reopenFromJournal.incrementAndGet();
                    }
                    selfHealed.incrementAndGet();
                }
                entry.touch(clock.millis());
                handle = entry.handle;
                break;
            } finally {
                entry.lock.unlock();
            }
        }
        evictIfOverLimit();
        return Optional.of(handle);
    }

    /** Definição resolvida para uma reabertura automática. */
    private record Resolved(String hash, DefinitionRecord record, Durability durability, boolean fromJournal) {
    }

    /**
     * Resolve a definição de uma reabertura (memória, depois o vínculo do journal confirmado, ver
     * {@link #reopenBinding}), ou {@code null}. Roda sob o lock da entrada; o {@code load} em disco é o mesmo de
     * {@link #loadDefinition}.
     */
    private Resolved resolveForReopen(String seriesKey) {
        // §5.3: uma série com marca "cedida" nunca reabre sozinha.
        if (custodyBlocks(seriesKey)) {
            return null;
        }
        String hash = hashBySeriesKey.get(seriesKey);
        boolean fromJournal = false;
        DefinitionBinding persisted = null;
        if (hash == null) {
            if (!confirmedAfterRestart.contains(seriesKey)) {
                return null;
            }
            // Só um vínculo durável, ou um pendente que muda só a durabilidade dele (ver reopenBinding).
            persisted = reopenBinding(seriesKey);
            if (persisted == null) {
                return null;
            }
            hash = persisted.definitionHash();
            fromJournal = true;
        }
        DefinitionRecord record = definitionByHash.get(hash);
        if (record == null) {
            Optional<String> yaml = loadDefinition(seriesKey, hash);
            if (yaml.isEmpty()) {
                reopenMissingDefinition.incrementAndGet();
                return null;
            }
            String loaded = yaml.get();
            // O hash pode ter mudado na nova tentativa de loadDefinition: o registro é sempre o do YAML carregado.
            hash = DefinitionHash.hex(loaded);
            Ngrrd.OpenOptions options = Ngrrd.OpenOptions.of(persisted != null ? persisted.durability() : null,
                    OnGeometryChange.FAIL).withCreateIfMissing(false);
            record = definitionByHash.computeIfAbsent(hash, h -> newRecord(loaded, options));
        }
        Durability durability;
        if (fromJournal) {
            durability = persisted.durability() != null ? persisted.durability() : defaultDurability;
        } else {
            durability = record.options().durability() != null ? record.options().durability() : defaultDurability;
        }
        return new Resolved(hash, record, durability, fromJournal);
    }

    private static boolean isGeometryChange(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof NgrrdGeometryChangeException) {
                return true;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return false;
    }

    // ---------------------------------------------------------------- definição persistida (8.16)

    /**
     * Liga a definição persistida ({@code ngrrd.definitions.persist}): o repositório local de YAMLs, o commit em grupo
     * dos vínculos e a durabilidade padrão do nó (usada quando o vínculo não traz uma). Chamado na montagem do nó,
     * antes da primeira abertura; sem esta chamada (ou com {@code null}), o registro se comporta como na 8.15.
     */
    public void definitions(DefinitionStore store, BindingCommitter committer, Durability nodeDefaultDurability) {
        this.definitionStore = store;
        this.bindingCommitter = committer;
        this.defaultDurability = nodeDefaultDurability;
    }

    /** Indica se a definição persistida está ligada (repositório, committer e journal presentes). */
    public boolean definitionsEnabled() {
        return definitionStore != null && bindingCommitter != null && lifecycle != null;
    }

    /** YAML de {@code definitionByHash} para o hash, ou {@code null}: a consulta à memória do {@link DefinitionStore}. */
    public String cachedYamlByHash(String hash) {
        DefinitionRecord record = hash == null ? null : definitionByHash.get(hash);
        return record == null ? null : record.yaml();
    }

    /**
     * Predicado da coleta de lixo do {@link DefinitionStore}: o hash é referenciado por alguma entrada do journal (em
     * qualquer fase), por alguma série em memória ({@code hashBySeriesKey}, pela contagem reversa) ou por um commit
     * pendente. Sem varredura e sem o lock do store.
     */
    public boolean isDefinitionReferenced(String hash) {
        if (memoryRefsByHash.containsKey(hash)) {
            return true;
        }
        BindingCommitter committer = bindingCommitter;
        if (committer != null && committer.isPending(hash)) {
            return true;
        }
        SeriesLifecycleService service = lifecycle;
        return service != null && service.journal().definitionReferences(hash) > 0;
    }

    /** Chamado pela coleta sob o lock de escrita do store: o hash sai de {@code definitionByHash}. */
    public void onDefinitionCollected(String hash) {
        // Um OPEN concorrente pode ter acabado de cachear o hash; nesse caso o registro fica (o ensure regrava o YAML).
        if (!memoryRefsByHash.containsKey(hash)) {
            definitionByHash.remove(hash);
        }
    }

    private void bindMemory(String seriesKey, String hash) {
        memoryRefsByHash.merge(hash, 1, Integer::sum);
        String previous = hashBySeriesKey.put(seriesKey, hash);
        if (previous != null) {
            decrementMemoryRef(previous);
        }
    }

    private void unbindMemory(String seriesKey) {
        String previous = hashBySeriesKey.remove(seriesKey);
        if (previous != null) {
            decrementMemoryRef(previous);
        }
    }

    private void decrementMemoryRef(String hash) {
        memoryRefsByHash.computeIfPresent(hash, (h, count) -> count <= 1 ? null : count - 1);
    }

    /**
     * Vínculo persistido da entrada {@code ACTIVE} do journal, ou {@code null} (outra fase, sem vínculo, desligado). Só
     * para decidir <strong>se</strong> há vínculo durável; para saber <strong>qual</strong> definição servir, use
     * {@link #currentBinding}.
     */
    private DefinitionBinding persistedBinding(String seriesKey) {
        if (!definitionsEnabled()) {
            return null;
        }
        SeriesLifecycleJournal.Entry entry = lifecycle.journal().get(seriesKey);
        return entry != null && entry.phase() == SeriesLifecycleJournal.Phase.ACTIVE ? entry.definition() : null;
    }

    /**
     * Vínculo corrente de uma série sem vínculo em memória: o pendente no {@link BindingCommitter} na geração da entrada
     * {@code ACTIVE}, que é mais novo, senão o durável dessa entrada. Devolve {@code null} sempre que
     * {@link #persistedBinding} também devolveria (sem vínculo durável, outra fase, desligado): um vínculo só pendente,
     * de uma série que nunca teve vínculo durável, continua sem reabertura automática (D4). O pendente é lido antes da
     * entrada (ver {@link #pendingBinding}).
     */
    private DefinitionBinding currentBinding(String seriesKey) {
        if (!definitionsEnabled()) {
            return null;
        }
        BindingCommitter.Pending pending = bindingCommitter.pendingRequest(seriesKey);
        SeriesLifecycleJournal.Entry entry = entryAfterPendingRead(seriesKey);
        if (entry == null || entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE || entry.definition() == null) {
            return null;
        }
        DefinitionBinding pendingBinding = pendingBinding(pending, entry);
        return pendingBinding != null ? pendingBinding : entry.definition();
    }

    /**
     * Vínculo de uma reabertura automática sem vínculo em memória: o durável da entrada {@code ACTIVE}, ou o pendente
     * na geração dela quando ele tem o mesmo hash do durável (muda só a durabilidade). Com uma troca de hash ainda
     * pendente, devolve {@code null} e quem chama responde {@code NOT_OPEN}: a reabertura não admite escrita nem
     * leitura com uma definição que o journal ainda não tem. Se o commit da troca falhasse, a série ficaria servida
     * com ela e o journal com a anterior. O cliente refaz o OPEN com a definição dele, e esse OPEN espera o
     * {@code fsync} do vínculo (D27). Depois do commit, a reabertura usa o novo durável. Se o commit falhar, usa o
     * anterior. Como {@link #currentBinding}, devolve {@code null} sempre que {@link #persistedBinding} devolveria
     * (D4), e o pendente é lido antes da entrada (ver {@link #pendingBinding}).
     */
    private DefinitionBinding reopenBinding(String seriesKey) {
        if (!definitionsEnabled()) {
            return null;
        }
        BindingCommitter.Pending pending = bindingCommitter.pendingRequest(seriesKey);
        SeriesLifecycleJournal.Entry entry = entryAfterPendingRead(seriesKey);
        if (entry == null || entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE || entry.definition() == null) {
            return null;
        }
        DefinitionBinding durable = entry.definition();
        DefinitionBinding pendingBinding = pendingBinding(pending, entry);
        if (pendingBinding == null) {
            return durable;
        }
        return pendingBinding.definitionHash().equals(durable.definitionHash()) ? pendingBinding : null;
    }

    /**
     * Grava o vínculo da série com a definição com que ela está aberta agora (§2.3.2). Chamado pelo OPEN, sob o stripe,
     * logo depois de {@link #open}: o YAML fica durável no {@link DefinitionStore} antes da referência, e o vínculo vai
     * ao {@link BindingCommitter}. Vínculo novo (sem vínculo efetivo) ou com o mesmo hash do efetivo e do durável é
     * assíncrono. É síncrono o vínculo cujo hash difere do efetivo ou do durável na mesma geração, e também qualquer
     * vínculo pedido enquanto uma troca síncrona da série está pendente (por exemplo, o mesmo hash com outra
     * durabilidade). O future devolvido conclui depois do {@code fsync}, e quem chama o espera <strong>fora</strong>
     * do stripe. A guarda do store cobre só o {@code ensure} e o enfileiramento.
     *
     * <p>Não vincula (e o OPEN não falha) com a persistência desligada ou sem entrada {@code ACTIVE} no journal. Com o
     * repositório no teto, YAML acima de {@code maxYamlBytes} ou falha de I/O no repositório, o vínculo não é gravado
     * ({@code definitions.bindFailed.ceiling|size|io}, WARN {@code NGRRD_DEFINITION_BIND_FAILED} agrupado por
     * {@value #BIND_FAILED_LOG_INTERVAL_MS} ms). Se além disso o hash diverge do vinculado na mesma geração (B1), o
     * vínculo anterior é <strong>revogado</strong>: revogação síncrona no committer, que é a última escrita da série,
     * e o vínculo em memória sai. O future devolvido conclui depois do {@code fsync} da revogação; se ela falhar, o
     * OPEN responde {@code ERROR}.</p>
     *
     * @param requestedDurability durabilidade pedida no OPEN; nulo = padrão do nó
     * @return o future do commit síncrono (vínculo ou revogação), se houver; com o mesmo vínculo de uma troca síncrona
     *         ainda pendente, o future dessa troca (D27)
     */
    public Optional<CompletableFuture<Void>> bindDefinition(String seriesKey, Durability requestedDurability) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (!definitionsEnabled()) {
            return Optional.empty();
        }
        String hash = hashBySeriesKey.get(seriesKey);
        DefinitionRecord record = hash == null ? null : definitionByHash.get(hash);
        if (record == null) {
            return Optional.empty();
        }
        BindingCommitter committer = bindingCommitter;
        // Pendente antes da entrada (ver pendingBinding): um commit em grupo que termina entre as duas leituras não
        // faz o vínculo efetivo voltar ao durável anterior.
        BindingCommitter.Pending pending = committer.pendingRequest(seriesKey);
        SeriesLifecycleJournal.Entry entry = entryAfterPendingRead(seriesKey);
        if (entry == null || entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE) {
            return Optional.empty();
        }
        DefinitionBinding binding = new DefinitionBinding(hash, requestedDurability);
        DefinitionBinding pendingBinding = pendingBinding(pending, entry);
        DefinitionBinding effective = pendingBinding != null ? pendingBinding : entry.definition();
        if (binding.equals(effective)) {
            // D27: o mesmo vínculo de uma troca síncrona ainda em voo (por exemplo, o retry do cliente) espera o mesmo
            // fsync antes do OK, e falha se ele falhar. O future é esperado por quem chama fora do stripe, e o commit
            // não toma o stripe. Vínculo durável ou pendente assíncrono: nada a esperar, como antes.
            CompletableFuture<Void> inFlight = pendingBinding != null ? pending.definitionSync() : null;
            return inFlight == null ? Optional.empty() : Optional.of(inFlight);
        }
        // B1 decide pelo vínculo efetivo: é ele que o commit gravaria por cima da definição aberta agora.
        boolean diverges = effective != null && !effective.definitionHash().equals(hash);
        // D27 decide pelo durável: o OK espera o fsync quando o hash difere do vínculo durável, ou quando uma troca
        // síncrona da série ainda está pendente. Nesse caso, o pedido pode ter o mesmo hash dela com outra
        // durabilidade. Ele leva o próprio future, e a fusão o preserva.
        DefinitionBinding durable = entry.definition();
        boolean sync = diverges || durable != null && !durable.definitionHash().equals(hash)
                || pendingBinding != null && pending.definitionSync() != null;
        BindFailure failure;
        try (var guard = definitionStore.referenceGuard()) {
            if (definitionStore.ensure(hash, record.yaml(), record.name(), record.geometryId())) {
                CompletableFuture<Void> commit = committer.submit(seriesKey,
                        new SeriesLifecycleJournal.BindingUpdate(entry.generationId(), binding, 0L), sync);
                return sync ? Optional.of(commit) : Optional.empty();
            }
            failure = record.yaml().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                    > definitionStore.maxYamlBytes() ? BindFailure.SIZE : BindFailure.CEILING;
        } catch (java.io.UncheckedIOException | IllegalArgumentException e) {
            failure = BindFailure.IO;
            LOGGER.log(Level.FINE, "Falha de I/O ao guardar a definição " + hash + " da série " + seriesKey, e);
        }
        recordBindFailed(seriesKey, hash, failure, diverges);
        if (!diverges) {
            // Sem vínculo efetivo para revogar: a série só fica sem vínculo persistido (comportamento da 8.15). Se o
            // efetivo é uma troca síncrona pendente com o mesmo hash, o OK ainda espera o fsync dela (D27).
            return pendingBinding != null && pending.definitionSync() != null
                    ? Optional.of(pending.definitionSync()) : Optional.empty();
        }
        // B1: a série foi reaberta com outra definição (a imagem pode ter mudado) e o journal ainda aponta a anterior.
        // A revogação vai direto ao journal pela primitiva do committer, que descarta o vínculo pendente da série
        // (os OPENs que esperavam por ele não recebem OK) e garante que ela é a última escrita aplicada; o vínculo em
        // memória também sai. Roda sob o stripe: é um caminho raro, e assim nenhum OPEN da série se intercala.
        unbindMemory(seriesKey);
        SeriesLifecycleJournal journal = lifecycle.journal();
        try {
            committer.supersedeDefinition(seriesKey, () -> journal.bindDefinitions(
                    Map.of(seriesKey, SeriesLifecycleJournal.BindingUpdate.revoke(entry.generationId()))));
            return Optional.of(CompletableFuture.completedFuture(null));
        } catch (RuntimeException e) {
            return Optional.of(CompletableFuture.failedFuture(e));
        }
    }

    /**
     * Desfecho de {@link #bindColdDefinition}.
     *
     * @param outcome um de {@link DefinitionBindResponse.Outcome}
     * @param commit  future do commit em grupo do vínculo (só com {@code BOUND} gravado); quem chama o espera
     *                <strong>fora</strong> do stripe
     */
    public record ColdBind(String outcome, CompletableFuture<Void> commit) {
        /** Sinal interno para o trabalho, fora dos desfechos do relatório ({@link #cancelled()}). */
        private static final ColdBind CANCELLED = new ColdBind("CANCELLED", null);

        public ColdBind {
            Objects.requireNonNull(outcome, "outcome");
        }

        /** Indica que o cancelamento chegou antes da gravação: nada foi gravado e a série não tem desfecho. */
        public boolean cancelled() {
            return this == CANCELLED;
        }
    }

    /**
     * Grava o vínculo de uma série sem vínculo, sem abrir a série (8.17, §7.5 passo 5; D15: a época da cerca não
     * muda). Sob o stripe da série, reconfere, lendo o pendente do {@link BindingCommitter} <strong>antes</strong> da
     * entrada do journal (ver {@link #pendingBinding}), que a entrada continua {@code ACTIVE} na geração esperada, sem
     * vínculo durável nem pendente, fora de migração (nem cópia nem congelamento) e sem marca de custódia. Com a série
     * aberta, a geometria do handle tem de ser a do candidato. O vínculo só em memória ({@code hashBySeriesKey}) não
     * conta: ele não indica vínculo gravado.
     *
     * <p>Com {@code confirm}, grava pelo mesmo caminho de {@link #bindDefinition}: {@link DefinitionStore#ensure} sob
     * o {@link DefinitionStore#referenceGuard()} e o vínculo assíncrono no {@link BindingCommitter}, com época
     * {@code 0} ("sem mudança") e durabilidade nula (padrão do nó). Sem {@code confirm}, só simula e responde o
     * desfecho que gravaria.</p>
     *
     * <p>A existência do objeto é reconferida no volume sob o stripe; com o objeto presente e a chave no conjunto de
     * entradas sem objeto do journal, a chave sai do conjunto ({@link SeriesLifecycleJournal#markPresent}).</p>
     *
     * @param objectKey    chave do objeto da série no volume
     * @param generationId geração da entrada lida na enumeração e confirmada no líder
     * @param hash         SHA-256 do YAML candidato
     * @param geometryId   id da geometria do candidato
     * @param cancelled    cancelamento de quem chama, reconferido sob o stripe logo antes de gravar: uma chamada presa
     *                     no stripe e solta depois do fechamento do nó não grava o YAML. Não é consultado sem
     *                     {@code confirm}
     * @return {@code BOUND} (com o future do commit, se gravou), {@code ALREADY_BOUND}, {@code BUSY},
     *         {@code NOT_OWNER} (inclui a série esquecida por uma migração de saída), {@code OBJECT_MISSING} (objeto
     *         ausente do volume), {@code GEOMETRY_MISMATCH} ou {@code ERROR} (persistência desligada, repositório no
     *         teto, YAML grande demais ou falha de I/O); ou o sinal {@link ColdBind#cancelled()}, sem desfecho
     */
    public ColdBind bindColdDefinition(String seriesKey, String objectKey, String generationId, String hash,
            String yaml, String name, String geometryId, boolean confirm, BooleanSupplier cancelled) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(objectKey, "objectKey");
        Objects.requireNonNull(generationId, "generationId");
        Objects.requireNonNull(hash, "hash");
        Objects.requireNonNull(yaml, "yaml");
        Objects.requireNonNull(cancelled, "cancelled");
        if (!definitionsEnabled()) {
            return new ColdBind(DefinitionBindResponse.Outcome.ERROR, null);
        }
        try (var stripe = dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks.acquire(operationLock(seriesKey))) {
            return bindColdLocked(seriesKey, objectKey, generationId, hash, yaml, name, geometryId, confirm,
                    cancelled);
        }
    }

    /** Corpo de {@link #bindColdDefinition}, sob o stripe da série. */
    private ColdBind bindColdLocked(String seriesKey, String objectKey, String generationId, String hash, String yaml,
            String name, String geometryId, boolean confirm, BooleanSupplier cancelled) {
        BindingCommitter committer = bindingCommitter;
        // Pendente antes da entrada: um commit em grupo que termina entre as duas leituras aparece na entrada.
        BindingCommitter.Pending pending = committer.pendingRequest(seriesKey);
        SeriesLifecycleJournal.Entry entry = entryAfterPendingRead(seriesKey);
        if (entry == null || entry.phase() != SeriesLifecycleJournal.Phase.ACTIVE) {
            return new ColdBind(DefinitionBindResponse.Outcome.NOT_OWNER, null);
        }
        if (!entry.generationId().equals(generationId)) {
            // Série apagada e recriada (ou reinstalada) depois da enumeração: rodar de novo depois.
            return new ColdBind(DefinitionBindResponse.Outcome.BUSY, null);
        }
        if (entry.definition() != null || pendingBinding(pending, entry) != null) {
            return new ColdBind(DefinitionBindResponse.Outcome.ALREADY_BOUND, null);
        }
        if (migrating.contains(seriesKey) || copying.contains(seriesKey) || entry.marked()) {
            return new ColdBind(DefinitionBindResponse.Outcome.BUSY, null);
        }
        if (forgotten.contains(seriesKey)) {
            // Migração de saída concluída depois da consulta ao líder: a entrada ACTIVE ficou, a série não.
            return new ColdBind(DefinitionBindResponse.Outcome.NOT_OWNER, null);
        }
        // O volume decide, não o conjunto de entradas sem objeto do journal, que pode estar atrasado um ciclo do
        // reconciliador nos dois sentidos. A coleta de órfã apaga sob este stripe, e o FINISH apaga com a série em
        // migração (recusada acima): a resposta vale até o fim do stripe.
        if (!volume.storage().exists(objectKey)) {
            return new ColdBind(DefinitionBindResponse.Outcome.OBJECT_MISSING, null);
        }
        // Objeto presente com a chave marcada sem objeto (OPEN que criou a série durante um ciclo do reconciliador):
        // a série volta à métrica. Vale também na simulação: markPresent só corrige a métrica em memória, sempre para o
        // valor real, conferido no volume acima; nada é gravado no journal, no repositório nem no committer.
        if (lifecycle.journal().isAbsent(seriesKey)) lifecycle.journal().markPresent(seriesKey);
        if (isOpen(seriesKey)) {
            String openHash = hashBySeriesKey.get(seriesKey);
            DefinitionRecord openRecord = openHash == null ? null : definitionByHash.get(openHash);
            if (openRecord == null || !Objects.equals(openRecord.geometryId(), geometryId)) {
                return new ColdBind(DefinitionBindResponse.Outcome.GEOMETRY_MISMATCH, null);
            }
        }
        if (!confirm) {
            return new ColdBind(DefinitionBindResponse.Outcome.BOUND, null);
        }
        // O repositório aceita gravação mesmo fechado: quem esperou o stripe além do fechamento do nó para aqui.
        if (cancelled.getAsBoolean()) return ColdBind.CANCELLED;
        BindFailure failure;
        try (var guard = definitionStore.referenceGuard()) {
            if (definitionStore.ensure(hash, yaml, name, geometryId)) {
                CompletableFuture<Void> commit = committer.submit(seriesKey, new SeriesLifecycleJournal.BindingUpdate(
                        entry.generationId(), new DefinitionBinding(hash, null), 0L), false);
                return new ColdBind(DefinitionBindResponse.Outcome.BOUND, commit);
            }
            failure = yaml.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > definitionStore.maxYamlBytes()
                    ? BindFailure.SIZE : BindFailure.CEILING;
        } catch (java.io.UncheckedIOException | IllegalArgumentException e) {
            failure = BindFailure.IO;
            LOGGER.log(Level.FINE, "Falha de I/O ao guardar a definição " + hash + " da série " + seriesKey, e);
        }
        recordBindFailed(seriesKey, hash, failure, false);
        return new ColdBind(DefinitionBindResponse.Outcome.ERROR, null);
    }

    /**
     * Entrada do journal da série, lida <strong>depois</strong> do pedido pendente no {@link BindingCommitter}; roda
     * antes o gancho de teste {@link #afterBindingPendingRead}.
     */
    private SeriesLifecycleJournal.Entry entryAfterPendingRead(String seriesKey) {
        Runnable hook = afterBindingPendingRead;
        if (hook != null) hook.run();
        return lifecycle.journal().get(seriesKey);
    }

    /**
     * Vínculo do pedido pendente na geração da entrada, ou {@code null} (sem pedido, pedido só de epoch ou de outra
     * geração). O pendente tem de ter sido lido <strong>antes</strong> da entrada: o commit em grupo publica o vínculo
     * no journal e só depois tira o pedido de {@code pending}, e sob o stripe da série nenhum vínculo pendente novo
     * aparece. Lido primeiro, ou ele ainda vale, ou a entrada lida depois já traz o vínculo dele. Na ordem inversa, um
     * commit que terminasse entre as duas leituras devolveria o vínculo durável anterior: o OPEN que volta a ele não
     * submeteria nada, e journal e memória divergiriam.
     */
    private static DefinitionBinding pendingBinding(BindingCommitter.Pending pending,
            SeriesLifecycleJournal.Entry entry) {
        return pending != null && entry != null && pending.update().generationId().equals(entry.generationId())
                ? pending.update().definition() : null;
    }

    /** Causa de um vínculo que não pôde ser gravado ({@code definitions.bindFailed.<causa>}). */
    enum BindFailure {
        /** O repositório chegou a {@code maxEntries}. */
        CEILING("definitions.bindFailed.ceiling"),
        /** O YAML passa de {@code maxYamlBytes}. */
        SIZE("definitions.bindFailed.size"),
        /** Falha de I/O ao guardar o YAML. */
        IO("definitions.bindFailed.io"),
        /** YAML ilegível recebido num {@code MIGRATE_COMMIT}. */
        MIGRATE_YAML("definitions.bindFailed.migrateYaml");

        private final String metricKey;

        BindFailure(String metricKey) {
            this.metricKey = metricKey;
        }
    }

    /** Janela do WARN agrupado de vínculo não gravado: no máximo um a cada 10 minutos. */
    static final long BIND_FAILED_LOG_INTERVAL_MS = 600_000L;

    private void recordBindFailed(String seriesKey, String hash, BindFailure failure, boolean revoked) {
        bindFailedByCause.get(failure).incrementAndGet();
        bindFailedSinceLog.incrementAndGet();
        long now = clock.millis();
        long last = lastBindFailedLogMs.get();
        if ((last < 0 || now - last >= BIND_FAILED_LOG_INTERVAL_MS) && lastBindFailedLogMs.compareAndSet(last, now)) {
            long count = bindFailedSinceLog.getAndSet(0);
            LOGGER.warning("NGRRD_DEFINITION_BIND_FAILED série=" + seriesKey + " hash=" + hash + " causa="
                    + failure.name().toLowerCase(java.util.Locale.ROOT) + " revogado=" + revoked + " falhas="
                    + count + " ação='série segue aberta, sem vínculo persistido'");
        }
    }

    /**
     * Indica se uma reabertura automática da série dependeria do vínculo do journal sem confirmação de dono neste
     * processo: sem vínculo em memória, com vínculo persistido em entrada {@code ACTIVE}, e ainda fora de
     * {@code confirmedAfterRestart}. Quem chama faz a barreira de dono no líder antes de reabrir (D18).
     */
    public boolean needsOwnerBarrier(String seriesKey) {
        // Conjunção de predicados sem efeito colateral: os baratos (memória) vêm antes dos que leem o journal, e o
        // caso comum (série aberta neste processo) decide sem tocá-lo. §5.2: com marca "cedida", a barreira não
        // confirma posse; a custódia recusa (MIGRATING) antes dela.
        return !hashBySeriesKey.containsKey(seriesKey) && !confirmedAfterRestart.contains(seriesKey)
                && !forgotten.contains(seriesKey) && !isMigrationFrozen(seriesKey)
                && !custodyBlocks(seriesKey)
                && persistedBinding(seriesKey) != null;
    }

    /** Indica se a custódia da série recusa serviço neste nó (marca "cedida", 8.16.0). */
    private boolean custodyBlocks(String seriesKey) {
        SeriesLifecycleService service = lifecycle;
        return service != null && SeriesLifecycleService.custodyBlocks(service.journal().get(seriesKey));
    }

    /** Geração da entrada do journal da série, ou {@code null}. */
    public String journalGeneration(String seriesKey) {
        SeriesLifecycleService service = lifecycle;
        SeriesLifecycleJournal.Entry entry = service == null ? null : service.journal().get(seriesKey);
        return entry == null ? null : entry.generationId();
    }

    /** Registra a posse confirmada no líder pela barreira de dono (uma vez por série por processo). */
    public void markOwnerConfirmed(String seriesKey) {
        confirmedAfterRestart.add(seriesKey);
        reopenOwnerConfirmations.incrementAndGet();
    }

    /** Conta séries recusadas pela barreira de dono (resposta divergente ou líder indisponível). */
    public void recordOwnerRefused(int series) {
        reopenOwnerRefused.addAndGet(series);
    }

    /**
     * Fase 1 da resolução em duas fases (D34): o hash da definição da série, só em memória — {@code hashBySeriesKey} e,
     * se não houver, o vínculo corrente da entrada {@code ACTIVE} do journal (o pendente da mesma geração, se houver,
     * ver {@link #currentBinding}). Sem I/O, sem o lock da série e sem o lock do store; nome e geometria vêm do índice
     * em memória do {@link DefinitionStore} (ou do registro em memória).
     */
    public Optional<DefinitionRef> definitionRef(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        String hash = hashBySeriesKey.get(seriesKey);
        if (hash == null) {
            DefinitionBinding persisted = currentBinding(seriesKey);
            hash = persisted == null ? null : persisted.definitionHash();
        }
        return hash == null ? Optional.empty() : Optional.of(refOf(hash));
    }

    /**
     * Como {@link #definitionRef}, com um fallback <strong>só para leitura</strong> (D22): sem vínculo, usa o par
     * {@code definitionName} + {@code geometryId} (vindo do placement que o chamador já leu), se exatamente um hash do
     * {@link DefinitionStore} tiver o mesmo par. Com vínculo, o par é ignorado. Nunca use para reabrir uma série para
     * escrita.
     */
    public Optional<DefinitionRef> definitionRefForRead(String seriesKey, String definitionName, String geometryId) {
        Optional<DefinitionRef> bound = definitionRef(seriesKey);
        if (bound.isPresent()) {
            return bound;
        }
        DefinitionStore store = definitionStore;
        if (store == null) {
            return Optional.empty();
        }
        Set<String> candidates = store.hashesFor(definitionName, geometryId);
        return candidates.size() == 1 ? Optional.of(refOf(candidates.iterator().next())) : Optional.empty();
    }

    private DefinitionRef refOf(String hash) {
        DefinitionStore store = definitionStore;
        Optional<DefinitionStore.DefinitionMeta> meta = store == null ? Optional.empty() : store.meta(hash);
        if (meta.isPresent() && meta.get().name() != null) {
            return new DefinitionRef(hash, meta.get().name(), meta.get().geometryId());
        }
        DefinitionRecord record = definitionByHash.get(hash);
        return record == null ? new DefinitionRef(hash, null, null)
                : new DefinitionRef(hash, record.name(), record.geometryId());
    }

    /**
     * Fase 2 da resolução (D34): o YAML do hash, pela memória e depois pelo {@link DefinitionStore} (I/O, conferência
     * de SHA-256, sem o lock do store). Se vier vazio — o hash pode ter sido coletado depois de a série trocar de
     * definição —, refaz {@link #definitionRef} uma vez e, se o hash mudou, carrega o novo.
     *
     * @param hash o hash obtido na fase 1
     */
    public Optional<String> loadDefinition(String seriesKey, String hash) {
        Optional<String> yaml = loadByHash(hash);
        if (yaml.isPresent()) {
            return yaml;
        }
        Optional<DefinitionRef> again = definitionRef(seriesKey);
        if (again.isEmpty() || again.get().hash().equals(hash)) {
            return Optional.empty();
        }
        return loadByHash(again.get().hash());
    }

    /**
     * YAML de um hash qualquer, para o OPEN por referência de definição (8.17, §6.3): a memória do registry e depois o
     * {@link DefinitionStore} (I/O com conferência do SHA-256, sem o lock do store). Com a persistência desligada, só a
     * memória. Não olha série nenhuma; quem chama não pode estar sob o stripe (D9).
     *
     * @return vazio se o hash é desconhecido, foi coletado ou o arquivo está corrompido
     */
    public Optional<String> loadDefinitionByHash(String hash) {
        Objects.requireNonNull(hash, "hash");
        return loadByHash(hash);
    }

    /**
     * Conta um OPEN por referência de definição: {@code open.byRef} quando o hash foi achado,
     * {@code open.definitionUnknown} quando não foi.
     */
    public void noteOpenByRef(boolean known) {
        (known ? openByRef : openDefinitionUnknown).incrementAndGet();
    }

    private Optional<String> loadByHash(String hash) {
        DefinitionStore store = definitionStore;
        if (store != null) {
            return store.load(hash);
        }
        return Optional.ofNullable(cachedYamlByHash(hash));
    }

    // ---------------------------------------------------------------- migração (8.16, §2.3.6)

    /**
     * Origem da migração: o vínculo corrente da série, para o {@code MIGRATE_COMMIT}. A ordem é a de §2.3.6:
     * <ol>
     *   <li>o vínculo em memória ({@code hashBySeriesKey}), o OPEN mais recente deste processo, mesmo que o commit em
     *       grupo ainda não o tenha gravado;</li>
     *   <li>o vínculo pendente no {@link BindingCommitter} (por exemplo, de um OPEN cujo commit estourou o prazo e
     *       cujo vínculo em memória já saiu por um CLOSE): ele é mais novo que o do journal;</li>
     *   <li>o vínculo da entrada {@code ACTIVE} do journal;</li>
     *   <li>sem vínculo, vazio (os campos do pedido vão nulos).</li>
     * </ol>
     * O YAML vem de {@code definitionByHash} e, se faltar, do {@link DefinitionStore}. Se o YAML do vínculo em memória
     * ou do pendente não puder ser lido, o resultado é vazio (modo seguro: o destino grava sem vínculo e o cliente
     * reabre pelo OPEN), nunca um vínculo mais velho do journal. A durabilidade é a do vínculo
     * (pendente no {@link BindingCommitter} ou durável no journal) com o mesmo hash; sem ela, nula (padrão do nó).
     *
     * <p>Com a definição persistida desligada ({@code ngrrd.definitions.persist=false}), devolve vazio: o nó volta ao
     * comportamento da 8.14 também como origem. Pode fazer I/O no repositório: não chame sob o stripe da série.</p>
     */
    public Optional<MigrationDefinition> migrationDefinition(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (!definitionsEnabled()) {
            return Optional.empty();
        }
        // Da fonte mais nova para a mais velha: memória, pendente e só então a entrada do journal. Cada fonte é
        // preenchida antes de a anterior sair (o OPEN vincula a memória antes de submeter; o commit publica no journal
        // antes de tirar o pendente), então nenhum vínculo some entre duas leituras (ver pendingBinding).
        String memoryHash = hashBySeriesKey.get(seriesKey);
        BindingCommitter.Pending pendingRequest = bindingCommitter.pendingRequest(seriesKey);
        SeriesLifecycleJournal.Entry entry = entryAfterPendingRead(seriesKey);
        DefinitionBinding persisted = entry != null && entry.phase() == SeriesLifecycleJournal.Phase.ACTIVE
                ? entry.definition() : null;
        DefinitionBinding pending = pendingBinding(pendingRequest, entry);
        if (memoryHash != null) {
            // O vínculo em memória é o mais novo: sem o YAML dele, levar o pendente ou o do journal seria levar um velho.
            return loadByHash(memoryHash)
                    .map(yaml -> new MigrationDefinition(yaml, bindingDurability(pending, entry, memoryHash)));
        }
        if (pending != null) {
            // O pendente é o vínculo mais novo: sem o YAML dele, levar o do journal seria levar um vínculo velho.
            return loadByHash(pending.definitionHash())
                    .map(yaml -> new MigrationDefinition(yaml, pending.durability()));
        }
        if (persisted != null) {
            Optional<String> yaml = loadByHash(persisted.definitionHash());
            if (yaml.isPresent()) {
                return Optional.of(new MigrationDefinition(yaml.get(), persisted.durability()));
            }
        }
        return Optional.empty();
    }

    /**
     * Durabilidade do vínculo da série com o hash dado: o pendente no committer, senão o do journal, senão nula.
     *
     * @param pending vínculo pendente na geração da entrada ({@link #pendingBinding}), lido antes da entrada
     */
    private static Durability bindingDurability(DefinitionBinding pending, SeriesLifecycleJournal.Entry entry,
            String hash) {
        if (entry == null) {
            return null;
        }
        if (pending != null && pending.definitionHash().equals(hash)) {
            return pending.durability();
        }
        DefinitionBinding persisted = entry.definition();
        return persisted != null && persisted.definitionHash().equals(hash) ? persisted.durability() : null;
    }

    /**
     * Destino da migração ({@code MIGRATE_COMMIT}): grava a entrada do journal com o vínculo do pedido, que é a fonte de
     * verdade (D28). Com {@code definitionYaml} nulo (origem 8.15 ou sem vínculo), o vínculo fica nulo de forma
     * explícita, sem a herança D3 de uma entrada antiga deste nó (ida e volta {@code A → B → A}). O epoch de
     * {@code entry} é gravado como o máximo com o local, na mesma geração, e fica durável antes do retorno.
     *
     * <p><strong>Escrita direta no journal pelo committer</strong> ({@link BindingCommitter#supersedeDefinition}):
     * sob o {@code commitLock}, o vínculo pendente da série (de um OPEN local ainda não gravado) é descartado — os OPENs
     * que esperavam por ele respondem {@code MIGRATING}, nunca OK — e a escrita da migração vira a última escrita de
     * vínculo aplicada. Um epoch pendente fica para o próximo commit. Ordem de locks: store (leitura) →
     * {@code commitLock} → journal.</p>
     *
     * <p>Com YAML, o {@link DefinitionStore#ensure ensure} e a escrita rodam sob o lock de leitura do store
     * ({@link DefinitionStore#referenceGuard()}), para que a coleta de lixo não remova um YAML antigo entre os dois
     * passos (§2.3.8). YAML ilegível, repositório no teto, YAML acima de {@code maxYamlBytes} ou falha de I/O no
     * repositório gravam {@code definition = null} explícito ({@code definitions.bindFailed.migrateYaml|ceiling|size|io},
     * WARN {@code NGRRD_DEFINITION_BIND_FAILED} agrupado), e o cliente reabre a série pelo OPEN, como na 8.15.</p>
     *
     * <p>O vínculo em memória da série neste nó sai: a reabertura no destino vem do journal e passa pela barreira de
     * dono (§2.3.3), que só confirma o destino depois do {@code MIGRATE_FINISH}.</p>
     *
     * @param entry          entrada {@code ACTIVE} do destino, com o epoch recebido; o vínculo dela é ignorado
     * @param definitionYaml YAML do pedido; nulo = sem vínculo
     * @param durability     durabilidade do vínculo do pedido; nulo = padrão do nó
     * @return o vínculo gravado, ou {@code null}
     * @throws IllegalStateException sem journal de lifecycle
     */
    public DefinitionBinding commitMigratedEntry(String seriesKey, SeriesLifecycleJournal.Entry entry,
            String definitionYaml, Durability durability) {
        return commitMigratedEntry(seriesKey, entry, definitionYaml, durability, null);
    }

    /**
     * Como {@link #commitMigratedEntry(String, SeriesLifecycleJournal.Entry, String, Durability)}, gravando no mesmo
     * registro a custódia do commit-in (8.16.0): com {@code custodyIn}, a reivindicação {@code inTag}; sem, a custódia
     * vazia. Nos dois casos {@code custodySeq} sobe ({@link SeriesLifecycleJournal#commitIn}).
     */
    public DefinitionBinding commitMigratedEntry(String seriesKey, SeriesLifecycleJournal.Entry entry,
            String definitionYaml, Durability durability, SeriesLifecycleJournal.CustodyIn custodyIn) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(entry, "entry");
        SeriesLifecycleService service = lifecycle;
        if (service == null) {
            throw new IllegalStateException("lifecycle journal not configured");
        }
        SeriesLifecycleJournal journal = service.journal();
        unbindMemory(seriesKey);
        if (definitionYaml == null || !definitionsEnabled()) {
            writeMigratedEntry(seriesKey, () -> journal.commitIn(seriesKey, entry.withDefinition(null), custodyIn));
            return null;
        }
        String hash = DefinitionHash.hex(definitionYaml);
        DefinitionRecord record = definitionByHash.get(hash);
        if (record == null) {
            try {
                record = parseRecord(definitionYaml,
                        Ngrrd.OpenOptions.of(durability, OnGeometryChange.FAIL).withCreateIfMissing(false));
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "YAML ilegível no MIGRATE_COMMIT da série " + seriesKey + " (hash " + hash + ")", e);
                writeMigratedEntry(seriesKey, () -> journal.commitIn(seriesKey, entry.withDefinition(null), custodyIn));
                recordBindFailed(seriesKey, hash, BindFailure.MIGRATE_YAML, false);
                return null;
            }
        }
        DefinitionStore store = definitionStore;
        DefinitionBinding binding = null;
        BindFailure failure = null;
        try (var guard = store.referenceGuard()) {
            try {
                if (store.ensure(hash, definitionYaml, record.name(), record.geometryId())) {
                    binding = new DefinitionBinding(hash, durability);
                } else {
                    failure = definitionYaml.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                            > store.maxYamlBytes() ? BindFailure.SIZE : BindFailure.CEILING;
                }
            } catch (java.io.UncheckedIOException | IllegalArgumentException e) {
                failure = BindFailure.IO;
                LOGGER.log(Level.FINE, "Falha de I/O ao guardar a definição " + hash + " da série migrada " + seriesKey,
                        e);
            }
            DefinitionBinding written = binding;
            writeMigratedEntry(seriesKey, () -> journal.commitIn(seriesKey, entry.withDefinition(written), custodyIn));
            if (binding != null) {
                definitionByHash.putIfAbsent(hash, record);
            }
        }
        if (failure != null) {
            recordBindFailed(seriesKey, hash, failure, false);
        }
        return binding;
    }

    /** Escrita do destino da migração como última escrita de vínculo da série (ver {@link #commitMigratedEntry}). */
    private void writeMigratedEntry(String seriesKey, Runnable journalWrite) {
        BindingCommitter committer = bindingCommitter;
        if (committer != null) {
            committer.supersedeDefinition(seriesKey, journalWrite);
        } else {
            journalWrite.run();
        }
    }

    /**
     * Métricas da definição persistida ({@code definitions.*}) e da reabertura ({@code reopen.*}), em
     * {@link #handleMetrics()}. {@code definitions.commitMs} é o p99 da duração dos commits em grupo, em ms.
     */
    private Map<String, Long> definitionMetrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        DefinitionStore store = definitionStore;
        BindingCommitter committer = bindingCommitter;
        SeriesLifecycleService service = lifecycle;
        metrics.put("definitions.stored", store == null ? 0L : store.stored());
        metrics.put("definitions.referenced", service == null ? 0L : service.journal().referencedDefinitions());
        metrics.put("definitions.full", store == null ? 0L : store.full());
        metrics.put("definitions.bindingsPending", committer == null ? 0L : committer.pendingCount());
        metrics.put("definitions.bindingsCommitted", committer == null ? 0L : committer.committedCount());
        metrics.put("definitions.bindingsStale", service == null ? 0L : service.journal().staleBindings());
        metrics.put("definitions.commitMs", committer == null ? 0L : committer.commitLatency().p99Micros() / 1_000L);
        metrics.put("definitions.gcRemoved", store == null ? 0L : store.gcRemoved());
        metrics.put("definitions.unboundSeries", service == null ? 0L : service.journal().unboundActiveSeries());
        metrics.put("definitions.staleActiveEntries", service == null ? 0L : service.journal().staleActiveEntries());
        for (BindFailure failure : BindFailure.values()) {
            metrics.put(failure.metricKey, bindFailedByCause.get(failure).get());
        }
        metrics.put("reopen.fromJournal", reopenFromJournal.get());
        metrics.put("reopen.ownerConfirmations", reopenOwnerConfirmations.get());
        metrics.put("reopen.ownerRefused", reopenOwnerRefused.get());
        metrics.put("reopen.missingDefinition", reopenMissingDefinition.get());
        metrics.put("reopen.geometryMismatch", reopenGeometryMismatch.get());
        metrics.put("open.byRef", openByRef.get());
        metrics.put("open.definitionUnknown", openDefinitionUnknown.get());
        return metrics;
    }

    /**
     * Libera a referência local da série (CLOSE do cliente): descarta a definição em memória e faz checkpoint+close
     * do handle, se aberto. Idempotente.
     *
     * <p><strong>D4 (8.16).</strong> O vínculo persistido no journal é mantido: com a definição persistida ligada, a
     * série volta a ser reaberta automaticamente pelo journal, depois da barreira de dono no líder. Sem vínculo
     * persistido (persistência desligada, ou vínculo ainda não gravado), {@link #reopenIfKnown} não a reabre, como na
     * 8.15.</p>
     */
    public void close(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        // Primeiro a definição, depois a entrada: ver a reconferência sob o lock em reopenIfKnown.
        unbindMemory(seriesKey);
        recentlyClosedByClient.add(seriesKey);
        discard(seriesKey);
    }

    /**
     * Registra que a imagem da série acabou de ser recebida por migração neste nó (destino, no
     * {@code MIGRATE_COMMIT}): enquanto ninguém a reabrir, um {@code NOT_OPEN} é classificado como
     * {@link NotOpenCause#MIGRATED}. LRU limitado; {@link #open} remove a chave.
     */
    public void noteMigratedIn(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        recentlyMigratedIn.add(seriesKey);
    }

    /**
     * Classifica por que a série responde {@code NOT_OPEN} agora. Ordem: congelada, esquecida/migrada, fechada por
     * cliente, definição conhecida (reabertura falhou), senão {@link NotOpenCause#RESTART}. Aproximada: os LRUs
     * têm teto de {@value #NOT_OPEN_CAUSE_LRU_LIMIT} chaves e, estourado, a causa cai em {@code RESTART}.
     */
    public NotOpenCause notOpenCause(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (isMigrationFrozen(seriesKey)) {
            return NotOpenCause.FROZEN;
        }
        if (forgotten.contains(seriesKey) || recentlyMigratedIn.contains(seriesKey)) {
            return NotOpenCause.MIGRATED;
        }
        // D4: um CLOSE com vínculo persistido não impede a reabertura; o NOT_OPEN dele é falha de reabertura.
        boolean persisted = persistedBinding(seriesKey) != null;
        if (recentlyClosedByClient.contains(seriesKey) && !persisted) {
            return NotOpenCause.CLIENT_CLOSED;
        }
        if (hashBySeriesKey.containsKey(seriesKey) || persisted) {
            return NotOpenCause.REOPEN_FAILED;
        }
        return NotOpenCause.RESTART;
    }

    /** Classifica a causa do {@code NOT_OPEN} e a conta em {@code notOpen.<causa>}. */
    public NotOpenCause recordNotOpen(String seriesKey) {
        NotOpenCause cause = notOpenCause(seriesKey);
        notOpenByCause.get(cause).incrementAndGet();
        return cause;
    }

    /**
     * Consome a marca de writer abandonado da série, para o primeiro {@code CHECKPOINT}/{@code FLUSH} remoto
     * depois do abandono: devolve {@code true} (e conta em {@code handles.abandonedCheckpointRejected}) se a série
     * estava marcada, e a marca sai, de modo que o checkpoint seguinte responde normalmente. Quem recebe
     * {@code true} tem de responder falha: amostras confirmadas desde o último checkpoint concluído podem ter sido
     * perdidas no abandono, e reabrir a série do disco e responder OK seria um falso positivo de durabilidade.
     *
     * <p>Chame com o lock da série tomado (dentro de {@link #withSeries}): a marca é gravada sob o lock da entrada
     * abandonada, antes de ela sair do mapa, e assim um checkpoint concorrente ao fechamento sempre a enxerga.</p>
     */
    public boolean consumeAbandonedCheckpoint(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        if (!abandonedSinceCheckpoint.remove(seriesKey)) {
            return false;
        }
        abandonedCheckpointRejected.incrementAndGet();
        return true;
    }

    /**
     * Libera a referência local da série SEM descartar a definição em cache: checkpoint+close do
     * handle, se aberto, e remove a entrada — {@link #reopenIfKnown} continua livre para reabri-la
     * depois. Usado pela migração (M3): o destino chama antes de gravar a imagem recebida (garante
     * que nenhum handle antigo desta série sobrevive à substituição do arquivo por baixo); a origem
     * chama após {@code MIGRATE_FINISH} apagar a cópia local. Idempotente.
     *
     * <p>Diferente de {@link #close(String)} (fechamento explícito do cliente, que bloqueia
     * reaberturas automáticas): aqui a série pode voltar a ser aberta livremente — o que a impede,
     * durante a migração, é {@link #markMigrating}, não esta chamada.</p>
     */
    public void discard(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        fireOwnershipChange(seriesKey);
        HandleEntry entry = entries.get(seriesKey);
        if (entry == null) {
            return;
        }
        boolean removed = false;
        WriterAbandonedException abandoned = null;
        entry.lock.lock();
        try {
            if (entries.get(seriesKey) == entry) {
                abandoned = closeQuietly(seriesKey, entry, true, CloseLog.DIRECT);
                removed = removeEntry(seriesKey, entry);
            }
        } finally {
            entry.lock.unlock();
        }
        if (removed) {
            pruneIndex(seriesKey);
        }
        rethrowAbandoned(abandoned);
    }

    /**
     * Como {@link #discard(String)} e, além disso, <strong>esquece a definição</strong> da série:
     * depois desta chamada {@link #reopenIfKnown} não consegue mais reabri-la sozinho — só um
     * {@link #open} explícito (com a definição vinda do cliente, e portanto com o dono confirmado por
     * {@code placementStrong}) traz a série de volta a este nó. Idempotente.
     *
     * <p>Defeito que isto corrige (M3, mesma família da seção 0 da spec — recriação de série vazia no
     * nó errado): a origem chamava {@link #discard} depois de {@code MIGRATE_FINISH} apagar a imagem
     * local, mas {@code discard} só solta o handle e mantém o YAML/opções em cache. Uma escrita
     * atrasada do cliente que chegasse à origem logo depois (com a réplica local do catálogo ainda
     * dizendo {@code ACTIVE} aqui, e sem a marca de {@code migrating}, já limpa pelo FINISH) passava
     * pelo teste de dono e caía na auto-cura de {@code StorageRequestHandler}, que chamava
     * {@code reopenIfKnown} — e este RECRIAVA o arquivo da série, vazio, no dono antigo. O resultado é
     * uma órfã permanente: reproduzido por {@code RebalanceClusterTest} ("imagem ... não deveria mais
     * existir no dono antigo"). Marcar a série como esquecida fecha o caminho na raiz.</p>
     */
    /** Remove the handle only after deletion shutdown is confirmed; never checkpoint it. */
    public void closeForDeletion(String seriesKey) {
        HandleEntry entry = entries.get(seriesKey);
        if (entry != null) {
            boolean removed = false;
            entry.lock.lock();
            try {
                if (entries.get(seriesKey) == entry) {
                    if (entry.handle != null) entry.handle.closeForDeletion();
                    removed = removeEntry(seriesKey, entry);
                }
            } finally { entry.lock.unlock(); }
            if (removed) {
                pruneIndex(seriesKey);
            }
        }
        unbindMemory(seriesKey);
        // A série apagada não tem mais amostras a proteger: uma recriação com a mesma chave não herda a recusa.
        abandonedSinceCheckpoint.remove(seriesKey);
        forgotten.add(seriesKey);
        fireOwnershipChange(seriesKey);
    }

    public void forget(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        // isForgotten é consultada por StorageRequestHandler#ownership para nunca confiar na réplica
        // local (nem no hint) de dono enquanto esta série não for reaberta com confirmação forte do
        // líder ou a réplica local não convergir para outro dono (ver pruneForgotten).
        forgotten.add(seriesKey);
        fireOwnershipChange(seriesKey);
        // Mesmo bloqueio de reabertura automática de close(): a definição sai antes da entrada e é
        // reconferida DENTRO do lock por reopenIfKnown, então nenhuma reabertura concorrente escapa.
        // Só o vínculo série→hash sai — definitionByHash é compartilhado por todas as séries do mesmo
        // YAML e nunca pode ser removido por uma delas.
        unbindMemory(seriesKey);
        discard(seriesKey);
    }

    /**
     * Indica se {@code seriesKey} está {@link #forget esquecida} neste nó. A marca sai com {@link #open}
     * (uma reabertura legítima, já validada por confirmação forte do dono) ou quando a réplica local do
     * catálogo converge para outro dono ({@link #dropForgotten}/{@link #pruneForgotten}).
     */
    public boolean isForgotten(String seriesKey) {
        return forgotten.contains(seriesKey);
    }

    /**
     * Descarta a marca de {@link #forget esquecida} de {@code seriesKey}, sem devolver a definição nem
     * reabrir nada. Para quem já viu a réplica local do catálogo apontar outro dono: a marca só existe
     * para não confiar numa réplica que ainda diga {@code ACTIVE(self)} logo após o {@code FINISH}.
     * Idempotente.
     */
    public void dropForgotten(String seriesKey) {
        forgotten.remove(seriesKey);
    }

    /**
     * Descarta as marcas de {@link #forget esquecida} para as quais {@code ownedElsewhere} responde
     * {@code true} (tipicamente: a réplica local do catálogo já mostra outro dono). Sem esta varredura,
     * uma série migrada para fora e nunca mais pedida a este nó deixaria a marca em memória para sempre
     * (issue #174).
     *
     * @return quantas marcas foram descartadas
     */
    public int pruneForgotten(Predicate<String> ownedElsewhere) {
        Objects.requireNonNull(ownedElsewhere, "ownedElsewhere");
        int pruned = 0;
        for (String seriesKey : forgotten) {
            if (ownedElsewhere.test(seriesKey) && forgotten.remove(seriesKey)) {
                pruned++;
            }
        }
        return pruned;
    }

    /** Quantidade de séries marcadas como {@link #forget esquecidas} agora. */
    public int forgottenCount() {
        return forgotten.size();
    }

    /**
     * Fecha handles ociosos há mais do TTL efetivo da própria série
     * ({@code max(idleTtl, k × baseStepSec)}, ver {@link IdleTtlPolicy}); uma entrada sem TTL próprio cai no
     * {@code idleTtl} global. O despejo por {@code maxOpenHandles} não muda. Candidatos são
     * escolhidos por um snapshot ordenado por {@code lastAccess}, sem lock;
     * cada um só é fechado se {@link ReentrantLock#tryLock()} conseguir a
     * entrada na hora — se estiver ocupada (ex.: um {@code checkpoint} em
     * andamento via {@link #withHandle}), pula para a próxima em vez de
     * bloquear. Retorna quantos foram fechados de fato.
     */
    public int closeIdle() {
        long now = clock.millis();
        long globalTtlMillis = idleTtl.toMillis();
        int closedCount = 0;
        for (AccessSnapshot candidate : snapshotByLastAccess()) {
            String seriesKey = candidate.seriesKey();
            HandleEntry entry = candidate.entry();
            if (now - entry.lastAccessMs < entry.effectiveIdleTtlMs(globalTtlMillis)) {
                continue;
            }
            if (!entry.lock.tryLock()) {
                continue;
            }
            try {
                if (entries.get(seriesKey) != entry || entry.handle == null) {
                    continue;
                }
                if (now - entry.lastAccessMs < entry.effectiveIdleTtlMs(globalTtlMillis)) {
                    continue;
                }
                if (now < entry.closeRetryNotBeforeMs) {
                    // O close desta série falhou há pouco: espera o backoff em vez de pagar o teto de novo.
                    continue;
                }
                try {
                    if (closeQuietly(seriesKey, entry, true, CloseLog.GROUPED) == null) {
                        idleClosed.incrementAndGet();
                        closedCount++;
                    }
                } catch (RuntimeException e) {
                    // Falha de UMA série não aborta a varredura: a entrada fica e só volta a ser tentada depois do
                    // backoff.
                    entry.closeRetryNotBeforeMs = clock.millis() + CLOSE_RETRY_BACKOFF_MS;
                    continue;
                }
                removeEntry(seriesKey, entry);
            } finally {
                entry.lock.unlock();
            }
            // Só chega aqui quem fechou e removeu a entrada (os demais saem por continue).
            pruneIndex(seriesKey);
        }
        flushSuppressedCloseFailures();
        return closedCount;
    }

    /**
     * Fecha o(s) handle(s) menos recentemente acessado(s) até respeitar
     * {@code maxOpenHandles}. Mesmo protocolo não bloqueante de
     * {@link #closeIdle()}: um candidato ocupado é pulado, nunca esperado.
     */
    public void evictIfOverLimit() {
        // Entradas cujo close falhou nesta chamada: continuam no mapa, mas não contam para o limite nem são
        // tentadas de novo. Sem isso, uma série presa faria o despejo cair na série recém-aberta (a mais nova).
        Set<HandleEntry> failed = new HashSet<>();
        while (entries.size() - failed.size() > maxOpenHandles) {
            boolean evictedOne = false;
            for (AccessSnapshot candidate : snapshotByLastAccess()) {
                if (entries.size() - failed.size() <= maxOpenHandles) {
                    return;
                }
                String seriesKey = candidate.seriesKey();
                HandleEntry entry = candidate.entry();
                if (failed.contains(entry) || !entry.lock.tryLock()) {
                    continue;
                }
                try {
                    if (entries.get(seriesKey) != entry || entry.handle == null) {
                        continue;
                    }
                    long now = clock.millis();
                    if (now < entry.closeRetryNotBeforeMs) {
                        // Em backoff depois de um close que falhou: conta como falha desta chamada, sem nova tentativa.
                        failed.add(entry);
                        continue;
                    }
                    try {
                        if (closeQuietly(seriesKey, entry, true, CloseLog.GROUPED) == null) {
                            evicted.incrementAndGet();
                        }
                    } catch (RuntimeException e) {
                        // Esta roda dentro do open de OUTRA série: a falha desta não pode se propagar a ele.
                        entry.closeRetryNotBeforeMs = clock.millis() + CLOSE_RETRY_BACKOFF_MS;
                        failed.add(entry);
                        continue;
                    }
                    removeEntry(seriesKey, entry);
                    evictedOne = true;
                } finally {
                    entry.lock.unlock();
                }
                // Só chega aqui quem fechou e removeu a entrada (os demais saem por continue).
                pruneIndex(seriesKey);
            }
            if (!evictedOne) {
                // Todas as candidatas estavam ocupadas agora — desiste até a próxima chamada
                // (após cada open/reopenIfKnown) em vez de girar (busy-loop) esperando.
                return;
            }
        }
    }

    /** Quantidade de séries com handle aberto agora. */
    public int openCount() {
        return (int) entries.values().stream().filter(entry -> entry.handle != null).count();
    }

    /** Chaves das séries com handle aberto agora. */
    public Set<String> openSeries() {
        return entries.entrySet().stream()
                .filter(entry -> entry.getValue().handle != null)
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    /**
     * Marca a série como em migração: faz checkpoint+close do handle aberto (se
     * houver) e impede reaberturas — {@link #open} passa a lançar
     * {@link IllegalStateException}; {@link #withHandle}/{@link #reopenIfKnown}
     * passam a devolver {@link Optional#empty()}. Na cópia online, este bloqueio
     * só começa na troca final de dono; uma falha no checkpoint impede o commit.
     *
     * <p>A espera pelo checkpoint do corte tem o teto {@link #CLOSE_CHECKPOINT_WAIT}. Uma falha do checkpoint
     * mantém a entrada (o handle segue disponível para o aborto). Estourado o teto (force preso), a migração também
     * aborta, mas o handle é fechado antes: com o force ainda preso, o {@code close()} lança {@link
     * WriterAbandonedException}, a entrada sai como abandonada e é essa exceção que volta; se o {@code close()}
     * concluir, a entrada sai normalmente e volta a {@link CheckpointWaitTimeoutException}.</p>
     */
    public void markMigrating(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        migrating.add(seriesKey);
        copying.remove(seriesKey);
        fireOwnershipChange(seriesKey);
        HandleEntry entry = entries.get(seriesKey);
        if (entry == null) {
            return;
        }
        boolean removed = false;
        WriterAbandonedException abandoned = null;
        CheckpointWaitTimeoutException timedOut = null;
        entry.lock.lock();
        try {
            // Uma escrita confirmada precisa chegar à imagem antes de a migração fechar o writer.
            // Um checkpoint que falha deixa o handle disponível para abortar ou tentar de novo com segurança.
            if (entries.get(seriesKey) == entry && entry.handle != null) {
                try {
                    awaitCheckpointLocked(seriesKey, entry);
                } catch (CheckpointWaitTimeoutException e) {
                    // Force preso: segue para o close(), que aplica o teto do writer; a migração aborta de todo jeito.
                    timedOut = e;
                }
            }
            if (entries.get(seriesKey) == entry) {
                // O checkpoint do corte já foi feito (ou estourou o teto): o close() vai direto, sem nova espera.
                abandoned = closeQuietly(seriesKey, entry, false, CloseLog.DIRECT);
                removed = removeEntry(seriesKey, entry);
            }
        } finally {
            entry.lock.unlock();
        }
        if (removed) {
            pruneIndex(seriesKey);
        }
        if (abandoned != null && timedOut != null) {
            // Estourou o teto do checkpoint e o close abandonou o writer: o abandono volta, sem perder o estouro.
            abandoned.addSuppressed(timedOut);
        }
        rethrowAbandoned(abandoned);
        if (timedOut != null) {
            throw timedOut;
        }
    }

    /** Remove a marca de migração, permitindo {@link #open} novamente. */
    public void clearMigrating(String seriesKey) {
        migrating.remove(seriesKey);
        copying.remove(seriesKey);
        fireOwnershipChange(seriesKey);
    }

    /** Marca uma cópia online; handles existentes de mesma geometria continuam graváveis até o {@link #markMigrating}. */
    public void beginMigrationCopy(String seriesKey) {
        migrating.add(seriesKey);
        copying.add(seriesKey);
        fireOwnershipChange(seriesKey);
    }

    /** Verdadeiro só durante a troca curta de dono, não na cópia online inicial. */
    public boolean isMigrationFrozen(String seriesKey) {
        return migrating.contains(seriesKey) && !copying.contains(seriesKey);
    }

    /** Indica se esta origem ainda aceita escritas enquanto copia uma imagem. */
    public boolean isCopying(String seriesKey) { return copying.contains(seriesKey); }

    /**
     * Faz o checkpoint e o snapshot de uma série sob o lock de escrita da entrada e libera os writers em seguida.
     *
     * <p>A espera pelo checkpoint tem o teto {@link #CLOSE_CHECKPOINT_WAIT}: estourado, lança {@link
     * CheckpointWaitTimeoutException} (a migração aborta) e mantém o handle; quem fecha a série presa é o caminho de
     * fechamento.</p>
     */
    public byte[] migrationSnapshot(String seriesKey, java.util.function.Supplier<byte[]> image) {
        for (;;) {
            HandleEntry entry = entries.computeIfAbsent(seriesKey, key -> new HandleEntry());
            entry.lock.lock();
            try {
                if (entries.get(seriesKey) != entry) { continue; }
                if (entry.handle != null) { awaitCheckpointLocked(seriesKey, entry); }
                return image.get();
            } finally {
                if (entry.handle == null) { removeEntry(seriesKey, entry); }
                entry.lock.unlock();
            }
        }
    }

    /** Indica se a série está marcada como em migração. */
    public boolean isMigrating(String seriesKey) {
        return migrating.contains(seriesKey);
    }

    /**
     * YAML cached by an earlier open in this process, if any. This is an in-memory convenience;
     * persisted or newly migrated series may exist without an entry in this cache.
     */
    public Optional<String> cachedYaml(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        String hash = hashBySeriesKey.get(seriesKey);
        DefinitionRecord definition = hash != null ? definitionByHash.get(hash) : null;
        return definition != null ? Optional.of(definition.yaml()) : Optional.empty();
    }

    /**
     * Fecha (checkpoint+close) todos os handles abertos, mesmo que alguns falhem.
     *
     * @throws IllegalStateException no fim, se alguma série falhou: agrega como {@code suppressed} as falhas comuns
     *                               (a entrada fica), os abandonos de writer ({@link WriterAbandonedException}; a
     *                               entrada sai) e a falha do journal
     */
    @Override
    public void close() {
        RuntimeException failure = null;
        for (String seriesKey : List.copyOf(entries.keySet())) {
            HandleEntry entry = entries.get(seriesKey);
            if (entry == null) {
                continue;
            }
            boolean removed = false;
            entry.lock.lock();
            try {
                if (entries.get(seriesKey) == entry && entry.handle != null) {
                    WriterAbandonedException abandoned = closeQuietly(seriesKey, entry, true, CloseLog.GROUPED);
                    removed = removeEntry(seriesKey, entry);
                    if (abandoned != null) {
                        // A entrada abandonada já saiu (SEVERE e métrica em closeQuietly); o abandono volta também
                        // no agregado, para quem fecha o registro saber que houve perda possível.
                        if (failure == null) {
                            failure = new IllegalStateException("Falha ao fechar uma ou mais séries do registry");
                        }
                        failure.addSuppressed(abandoned);
                    }
                }
            } catch (RuntimeException e) {
                // Continua fechando as demais séries; as falhas voltam agregadas no fim.
                if (failure == null) {
                    failure = new IllegalStateException("Falha ao fechar uma ou mais séries do registry");
                }
                failure.addSuppressed(e);
            } finally {
                entry.lock.unlock();
            }
            if (removed) {
                pruneIndex(seriesKey);
            }
        }
        if (lifecycle != null) {
            try { lifecycle.journal().close(); }
            catch (java.io.IOException e) {
                java.io.UncheckedIOException io = new java.io.UncheckedIOException(e);
                if (failure != null) {
                    failure.addSuppressed(io);
                } else {
                    throw io;
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Congela os horários antes de ordenar: ler lastAccessMs durante a comparação
     * viola a transitividade quando withHandle/open toca a entrada em paralelo.
     * O snapshot é aproximado; identidade, uso e TTL são reconferidos sob o lock
     * da entrada antes do fechamento.
     */
    private List<AccessSnapshot> snapshotByLastAccess() {
        List<AccessSnapshot> snapshot = new ArrayList<>(entries.size());
        entries.forEach((key, entry) -> snapshot.add(new AccessSnapshot(key, entry, entry.lastAccessMs)));
        snapshot.sort(Comparator.comparingLong(AccessSnapshot::lastAccessMs));
        return snapshot;
    }

    private record AccessSnapshot(String seriesKey, HandleEntry entry, long lastAccessMs) {
    }

    /**
     * Guarda a definição da série e devolve o registro corrente do hash. O {@code baseStepSec} é calculado uma
     * única vez por hash: um segundo {@code open} do mesmo YAML não reparseia. As opções continuam sendo as da
     * última abertura; como o registro é imutável, uma opção diferente troca o registro reaproveitando o
     * {@code baseStepSec} já calculado.
     */
    private DefinitionRecord cacheDefinition(String seriesKey, String yaml, Ngrrd.OpenOptions options) {
        String hash = DefinitionHash.hex(yaml);
        bindMemory(seriesKey, hash);
        DefinitionRecord record = definitionByHash.computeIfAbsent(hash, h -> newRecord(yaml, options));
        if (!record.options().equals(options)) {
            record = definitionByHash.compute(hash, (h, current) -> current == null
                    ? newRecord(yaml, options)
                    : current.withOptions(options));
        }
        return record;
    }

    /**
     * Registro novo do hash, com um único parse do YAML: {@code spec.time.baseStepSec} (ou {@code 0}, sem extensão do
     * TTL), {@code metadata.name} e o id da geometria (ou nulos). O YAML já foi aceito por {@link Ngrrd#open} ou veio
     * de um vínculo conferido por SHA-256, então a falha aqui não é esperada.
     */
    private DefinitionRecord newRecord(String yaml, Ngrrd.OpenOptions options) {
        try {
            return parseRecord(yaml, options);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING,
                    "Não foi possível ler spec.time.baseStepSec; o TTL de ociosidade fica no global", e);
            return new DefinitionRecord(yaml, options, 0, null, null);
        }
    }

    /**
     * Como {@link #newRecord}, mas propaga a falha de leitura do YAML ({@link RuntimeException}): usado quando o YAML não
     * passou por {@link Ngrrd#open} neste processo, como o recebido num {@code MIGRATE_COMMIT}.
     */
    private DefinitionRecord parseRecord(String yaml, Ngrrd.OpenOptions options) {
        baseStepParses.incrementAndGet();
        NgrrdDefinition definition = NgrrdYamlLoader.parse(yaml, System::getenv);
        String geometryId = null;
        try {
            geometryId = GeometryDescriptor.from(new SeriesGeometry(definition)).id();
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, "Não foi possível derivar a geometria da definição para o repositório local", e);
        }
        return new DefinitionRecord(yaml, options, definition.spec().time().baseStepSec(),
                definition.metadata().name(), geometryId);
    }

    /** Número de parses de {@code baseStepSec} feitos por este registro (um por hash de definição). */
    long baseStepParseCount() {
        return baseStepParses.get();
    }

    /**
     * Preenche {@link HandleEntry#idleTtlMs} de uma entrada recém-aberta pelo helper único e mantém o contador
     * {@code handles.idleTtlExtended}. Chamado sob o lock da entrada, logo depois de abrir o handle.
     */
    private void applyIdleTtl(HandleEntry entry, DefinitionRecord definition) {
        entry.idleTtlMs = IdleTtlPolicy.effectiveIdleTtlMs(idleTtl, idleTtlStepFactor, definition.baseStepSec());
        if (entry.idleTtlMs > idleTtl.toMillis() && !entry.extendedCounted) {
            entry.extendedCounted = true;
            idleTtlExtended.incrementAndGet();
        }
    }

    /**
     * Único ponto que tira uma entrada do mapa: mantém o contador {@code handles.idleTtlExtended}. Chamado sob o
     * lock da entrada.
     */
    private boolean removeEntry(String seriesKey, HandleEntry entry) {
        boolean removed = entries.remove(seriesKey, entry);
        if (removed && entry.extendedCounted) {
            entry.extendedCounted = false;
            idleTtlExtended.decrementAndGet();
        }
        return removed;
    }

    /**
     * Métricas de ciclo de vida dos handles, para {@code NodeMetricsSnapshot.lifecycleMetrics}:
     * {@code handles.idleTtlExtended} = entradas abertas cujo TTL efetivo é maior que o global;
     * {@code handles.idleClosed}, {@code handles.evicted} e {@code handles.selfHealed} = churn de fechar e reabrir;
     * {@code handles.writerAbandoned} = entradas removidas porque o writer foi abandonado no fechamento (force preso);
     * {@code handles.abandonedCheckpointRejected} = checkpoints/flushes remotos recusados por serem os primeiros
     * depois de um abandono;
     * {@code notOpen.<causa>} = respostas {@code NOT_OPEN} por {@link NotOpenCause}.
     */
    public Map<String, Long> handleMetrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("handles.idleTtlExtended", idleTtlExtended.get());
        metrics.put("handles.idleClosed", idleClosed.get());
        metrics.put("handles.evicted", evicted.get());
        metrics.put("handles.selfHealed", selfHealed.get());
        metrics.put("handles.writerAbandoned", writerAbandoned.get());
        metrics.put("handles.abandonedCheckpointRejected", abandonedCheckpointRejected.get());
        for (NotOpenCause cause : NotOpenCause.values()) {
            metrics.put(cause.metricKey(), notOpenByCause.get(cause).get());
        }
        metrics.putAll(definitionMetrics());
        return metrics;
    }

    /** Tamanho atual dos LRUs de causa (fechadas por cliente, recebidas por migração); para testes. */
    int[] notOpenCauseSetSizes() {
        return new int[] {recentlyClosedByClient.size(), recentlyMigratedIn.size()};
    }

    /**
     * Fecha um handle com checkpoint prévio. {@code NgrrdHandle.close()} já
     * força durabilidade internamente (materializa o CDP em progresso antes de
     * encerrar a thread do writer — ver {@code NgrrdWriter.close()}/{@code
     * checkpointAndForce()}), então o checkpoint explícito aqui é
     * redundante em condições normais; mantido porque marca a série como limpa e porque, ao contrário do
     * checkpoint final do {@code close()} (que o writer só registra no stderr), uma falha dele aparece no log do
     * registro. Chamado sempre com a entrada travada.
     *
     * <p>A espera pelo checkpoint prévio tem o teto {@link #CLOSE_CHECKPOINT_WAIT}: com um force destacado preso, o
     * Sync encadeia no force em voo e nunca concluiria. Estourado o teto, ou falhando o checkpoint, a falha só é
     * logada: quem pediu o fechamento — inclusive um {@code CLOSE} remoto — não recebe o erro, e o {@code close()}
     * do handle segue, com o teto do writer.</p>
     *
     * <p>Se o {@code close()} lançar {@link WriterAbandonedException} (force preso além do teto do writer), o
     * writer não volta mais: a exceção é pegajosa e a entrada nunca fecharia. Aqui ela é registrada (SEVERE,
     * marcador {@code NGRRD_WRITER_ABANDONED}), contada em {@code handles.writerAbandoned} e
     * <strong>devolvida</strong> (sem lançar), para o chamador remover a entrada pelo caminho normal
     * ({@link #removeEntry}) sem marcar a série como limpa; a próxima abertura reabre do disco. Qualquer outra
     * falha do {@code close()} é logada (ver {@code log}) e propagada, e a entrada permanece.</p>
     *
     * @param checkpointFirst {@code false} quando o chamador já fez o checkpoint (ou já estourou o teto dele), como
     *                        o corte da migração: o {@code close()} vai direto, sem uma segunda espera
     * @param log             como logar as falhas de checkpoint e de fechamento: agrupadas por janela nas varreduras
     *                        e no fechamento do registro, diretas nos caminhos explícitos de uma série
     * @return {@code null} se fechou normalmente (ou não havia handle); a exceção de abandono, se for o caso
     */
    private WriterAbandonedException closeQuietly(String seriesKey, HandleEntry entry, boolean checkpointFirst,
            CloseLog log) {
        NgrrdHandle handle = entry.handle;
        if (handle == null) {
            return null;
        }
        if (checkpointFirst) {
            try {
                awaitCheckpointLocked(seriesKey, entry);
            } catch (RuntimeException e) {
                logCloseFailure(log, "Falha no checkpoint final da série " + seriesKey + " antes de fechar", e);
            }
        }
        try {
            handle.close();
            return null;
        } catch (WriterAbandonedException e) {
            writerAbandoned.incrementAndGet();
            // Marcada antes de a entrada sair (ainda sob o lock dela): um checkpoint remoto que esperava esse lock
            // reconfere a marca sob o lock da entrada nova e não escapa da recusa.
            abandonedSinceCheckpoint.add(seriesKey);
            LOGGER.log(Level.SEVERE, "NGRRD_WRITER_ABANDONED seriesKey=" + seriesKey
                    + " amostras desde o último checkpoint podem ter sido perdidas; a entrada foi removida", e);
            return e;
        } catch (RuntimeException e) {
            logCloseFailure(log, "Falha ao fechar handle da série " + seriesKey, e);
            throw e;
        }
    }

    /** Como {@link #closeQuietly} loga as falhas de checkpoint e de fechamento de uma série. */
    private enum CloseLog {
        /**
         * Varreduras ({@link #closeIdle()}, {@link #evictIfOverLimit()}) e {@link #close()}: no máximo um WARNING por
         * janela, com a contagem das suprimidas (ver {@link #logCloseFailure}).
         */
        GROUPED,
        /** Caminhos explícitos de uma série ({@link #discard}, {@link #markMigrating}): sempre WARNING. */
        DIRECT
    }

    /** Lança o abandono devolvido por {@link #closeQuietly}, depois de a entrada sair e do unlock. */
    private static void rethrowAbandoned(WriterAbandonedException abandoned) {
        if (abandoned != null) {
            throw abandoned;
        }
    }

    /**
     * Loga uma falha de checkpoint ou de fechamento de uma série. {@link CloseLog#DIRECT} sai sempre em WARNING. Em
     * {@link CloseLog#GROUPED}, sai no máximo um WARNING (com stack) a cada {@link #CLOSE_FAILURE_LOG_INTERVAL_MS}
     * para todo o registro; as demais da janela saem em FINE e são contadas, e o WARNING seguinte diz quantas foram
     * suprimidas desde o anterior. Assim, com muitas séries presas falhando a cada varredura, o log não inunda e
     * as que não aparecem por nome continuam visíveis na contagem.
     */
    private void logCloseFailure(CloseLog log, String message, RuntimeException failure) {
        if (log == CloseLog.DIRECT) {
            LOGGER.log(Level.WARNING, message, failure);
            return;
        }
        long now = clock.millis();
        long suppressed;
        long sinceLastMs;
        synchronized (closeFailureLogLock) {
            if (lastCloseFailureLogMs >= 0 && now - lastCloseFailureLogMs < CLOSE_FAILURE_LOG_INTERVAL_MS) {
                suppressedCloseFailures++;
                suppressed = -1;
                sinceLastMs = 0;
            } else {
                suppressed = suppressedCloseFailures;
                sinceLastMs = lastCloseFailureLogMs >= 0 ? now - lastCloseFailureLogMs : 0;
                suppressedCloseFailures = 0;
                lastCloseFailureLogMs = now;
            }
        }
        if (suppressed < 0) {
            LOGGER.log(Level.FINE, message, failure);
        } else if (suppressed > 0) {
            LOGGER.log(Level.WARNING, message + " (" + suppressed + " falhas de fechamento suprimidas nos últimos "
                    + TimeUnit.MILLISECONDS.toSeconds(sinceLastMs) + " s)", failure);
        } else {
            LOGGER.log(Level.WARNING, message, failure);
        }
    }

    /**
     * Emite o WARNING das falhas de fechamento ainda suprimidas quando a janela de log já venceu e nenhuma nova falha
     * apareceu para carregar a contagem. Chamado no fim de cada {@link #closeIdle()}, para que a contagem das
     * suprimidas não se perca quando as séries presas entram em backoff e a varredura seguinte passa sem falhar.
     */
    private void flushSuppressedCloseFailures() {
        long now = clock.millis();
        long suppressed;
        long sinceLastMs;
        synchronized (closeFailureLogLock) {
            if (suppressedCloseFailures == 0 || lastCloseFailureLogMs < 0
                    || now - lastCloseFailureLogMs < CLOSE_FAILURE_LOG_INTERVAL_MS) {
                return;
            }
            suppressed = suppressedCloseFailures;
            sinceLastMs = now - lastCloseFailureLogMs;
            suppressedCloseFailures = 0;
            lastCloseFailureLogMs = now;
        }
        LOGGER.log(Level.WARNING, suppressed + " falhas de fechamento suprimidas nos últimos "
                + TimeUnit.MILLISECONDS.toSeconds(sinceLastMs) + " s");
    }

    /**
     * O checkpoint feito pelo registro com a série travada não concluiu no teto {@link #CLOSE_CHECKPOINT_WAIT}
     * (tipicamente, force destacado preso). A série continua suja.
     */
    static final class CheckpointWaitTimeoutException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        CheckpointWaitTimeoutException(String message) {
            super(message);
        }
    }

    /**
     * Definição cacheada (YAML + opções de abertura) para reabertura via {@link #reopenIfKnown}, com o que o parse
     * único do YAML rende: {@code baseStepSec} (TTL por série), {@code name} e {@code geometryId} (sidecar do
     * {@link DefinitionStore}; podem ser nulos).
     */
    private record DefinitionRecord(String yaml, Ngrrd.OpenOptions options, int baseStepSec, String name,
            String geometryId) {
        DefinitionRecord withOptions(Ngrrd.OpenOptions next) {
            return new DefinitionRecord(yaml, next, baseStepSec, name, geometryId);
        }
    }

    /**
     * Referência à definição de uma série, resolvida só em memória (D34).
     *
     * <p>Não confundir com a interface pública {@link dev.nishisan.utils.oss.cluster.api.DefinitionRef} do cliente
     * (8.17), que a aplicação obtém por {@code NgrrdClusterClient#definition} para abrir séries por hash: este record
     * é a referência interna do storage node ao vínculo de uma série.</p>
     *
     * @param hash          SHA-256 hex do YAML
     * @param definitionName {@code metadata.name}, pelo índice do repositório (pode ser nulo)
     * @param geometryId     id da geometria, pelo índice do repositório (pode ser nulo)
     */
    public record DefinitionRef(String hash, String definitionName, String geometryId) {
        public DefinitionRef {
            Objects.requireNonNull(hash, "hash");
        }
    }

    /**
     * Vínculo corrente de uma série, levado pela origem no {@code MIGRATE_COMMIT} (§2.3.6).
     *
     * @param yaml       YAML da definição vinculada
     * @param durability durabilidade do vínculo; nulo = padrão do nó
     */
    public record MigrationDefinition(String yaml, Durability durability) {
        public MigrationDefinition {
            Objects.requireNonNull(yaml, "yaml");
        }
    }

    /**
     * Entrada por série: o {@link ReentrantLock} vive e morre com ela — nunca é
     * compartilhado entre chaves nem sobrevive à remoção da entrada do mapa.
     * {@code handle} é {@code null} só na janela entre a criação da entrada
     * (via {@code computeIfAbsent}) e a conclusão da abertura sob o lock; todo
     * código que lê {@code handle} fora desse lock trata {@code null} como
     * "ainda não pronta" (equivalente a não aberta).
     */
    private static final class HandleEntry {
        private final ReentrantLock lock = new ReentrantLock();
        private volatile NgrrdHandle handle;
        private volatile long lastAccessMs;
        /** Escritas admitidas; só muda sob {@link #lock}, lida sem lock pelos instantâneos. */
        private volatile long writeSeq;
        /** Maior {@link #writeSeq} já coberta por um checkpoint concluído com sucesso. */
        private final AtomicLong checkpointedSeq = new AtomicLong();
        /**
         * A chave desta entrada foi inserida no índice de sujas e ainda não foi podada como limpa. Escrita só
         * sob {@link #lock} (por {@link SeriesAccess#recordWrite()} e {@link #pruneIndex}).
         */
        private volatile boolean indexed;
        /**
         * TTL de ociosidade efetivo desta série, em ms ({@link IdleTtlPolicy}); {@code 0} = não preenchido, vale o
         * global. Escrito só sob {@link #lock}, na abertura.
         */
        private volatile long idleTtlMs;
        /** Esta entrada está contada em {@code handles.idleTtlExtended}. Só muda sob {@link #lock}. */
        private boolean extendedCounted;
        /**
         * Antes deste instante (ms do relógio), {@link #closeIdle()} e {@link #evictIfOverLimit()} não tentam fechar
         * a entrada de novo: o último close delas falhou ({@link #CLOSE_RETRY_BACKOFF_MS}). Lido e escrito só sob
         * {@link #lock}.
         */
        private long closeRetryNotBeforeMs;

        long effectiveIdleTtlMs(long globalMs) {
            return idleTtlMs > 0 ? idleTtlMs : globalMs;
        }

        void touch(long now) {
            this.lastAccessMs = now;
        }

        boolean dirty() {
            return writeSeq > checkpointedSeq.get();
        }

        void markCheckpointed(long seq) {
            checkpointedSeq.accumulateAndGet(seq, Math::max);
        }
    }

    /**
     * Acesso a uma série aberta, entregue por {@link #withSeries} e válido só dentro dele, com o lock
     * da série na thread chamadora. Usar fora disso lança {@link IllegalStateException}.
     */
    public static final class SeriesAccess {
        private final String seriesKey;
        private final HandleEntry entry;
        /** Índice de sujas do registro, ou {@code null} com o índice desligado. */
        private final Set<String> dirtyIndex;

        private SeriesAccess(String seriesKey, HandleEntry entry, Set<String> dirtyIndex) {
            this.seriesKey = seriesKey;
            this.entry = entry;
            this.dirtyIndex = dirtyIndex;
        }

        /** Handle da série; o mesmo contrato de {@link #withHandle}. */
        public NgrrdHandle handle() {
            requireHeld();
            return entry.handle;
        }

        /**
         * Registra uma escrita admitida (já enfileirada no writer): a série passa a estar suja. Com o índice de
         * sujas ligado, a primeira escrita desde a última poda liga a marca {@code indexed} da entrada e insere
         * a chave no índice, nessa ordem e sob o lock da série.
         */
        public void recordWrite() {
            requireHeld();
            entry.writeSeq++;
            if (dirtyIndex != null && !entry.indexed) {
                entry.indexed = true;
                dirtyIndex.add(seriesKey);
            }
        }

        /**
         * Enfileira {@link NgrrdHandle#checkpointAsync()} e devolve sem esperar. A {@code writeSeq} é
         * capturada agora, sob o lock; no sucesso ela vira a {@code checkpointedSeq} da série antes de a
         * future devolvida concluir. Espere a future depois de soltar o lock (e o stripe).
         */
        public CompletableFuture<Void> checkpointAsync() {
            requireHeld();
            return checkpointAsyncLocked(entry);
        }

        private void requireHeld() {
            if (!entry.lock.isHeldByCurrentThread()) {
                throw new IllegalStateException("SeriesAccess usado fora de withSeries");
            }
        }
    }

    /**
     * Desfecho de {@link #tryCheckpointAsync}.
     *
     * @param outcome o que aconteceu
     * @param future  future do checkpoint enfileirado, com a medida de espera em fila e de force
     *                ({@link CheckpointTiming}); {@code null} fora de {@link Outcome#STARTED}
     */
    public record CheckpointAttempt(Outcome outcome, CompletableFuture<CheckpointTiming> future) {

        static final CheckpointAttempt BUSY = new CheckpointAttempt(Outcome.BUSY, null);
        static final CheckpointAttempt CLEAN = new CheckpointAttempt(Outcome.CLEAN, null);
        static final CheckpointAttempt UNAVAILABLE = new CheckpointAttempt(Outcome.UNAVAILABLE, null);

        /** Desfechos possíveis. */
        public enum Outcome {
            /** Checkpoint enfileirado; espere {@link CheckpointAttempt#future()}. */
            STARTED,
            /** Lock da série ocupado agora; tente no próximo ciclo. */
            BUSY,
            /** Série aberta, mas sem escrita nova desde o último checkpoint. */
            CLEAN,
            /** Série fechada, ausente ou congelada por migração. */
            UNAVAILABLE
        }
    }
}
