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

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongUnaryOperator;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Spill de um nó (política {@code SPILL}): com a memória do nó cheia, as amostras seguem para o disco, sem perder a
 * ordem de cada série.
 *
 * <p><strong>Recipientes.</strong> Uma amostra admitida passa, nesta ordem, por {@code em formação → selados → faixa
 * principal}, e daí sai para a memória do dono da série. Quando a série já é de outro nó e ele não a absorve, a amostra
 * vai para uma <em>faixa</em> à parte ({@link SpillLane}), que escoa sozinha para esse dono: a faixa principal só
 * espera por este nó, nunca por outro. A série fica com aquela faixa como <em>casa</em> enquanto tiver amostra nela,
 * mesmo que o dono mude de novo.</p>
 *
 * <p><strong>Invariante I.</strong> Para cada rota {@code r}, o conteúdo do spill, do mais antigo ao mais novo, é
 * {@code casa(r) → principal(r) → selados → em formação}, cada recipiente em ordem FIFO e com os blocos em mão no lugar
 * de onde foram lidos. Só se entrega amostra de {@code r} do recipiente não vazio mais antigo. Cada
 * transição o mantém:</p>
 * <ul>
 *   <li>T1, selado → principal: há {@code r} na principal, ou {@code r} é deste nó e não tem casa; vai para o fim.</li>
 *   <li>T2, selado → casa: não há {@code r} na principal; vai para o fim da casa (que nasce aqui, se {@code r} é de
 *       outro nó).</li>
 *   <li>T3, selado → entrega direta: não há {@code r} na principal, na casa nem retida antes num selado.</li>
 *   <li>T4, principal → casa existente: a cabeça da principal é a mais antiga de {@code r} fora da casa.</li>
 *   <li>T5, principal → casa nova: não há {@code r} em faixa, e a casa nasce com a mais antiga. Só série de outro
 *       nó.</li>
 *   <li>T6, principal → memória do dono: só sem casa.</li>
 *   <li>T7, casa → memória do dono atual, seja ele qual for: a casa é o recipiente mais antigo.</li>
 *   <li>T8 e T9, varredura da principal e de uma faixa: uma rota regravada uma vez segue regravada até o fim, e
 *       {@code cabeça ++ regravados ++ bloco da varredura ++ não lidos} é o FIFO original menos o que saiu. Uma
 *       varredura não muda amostra de uma faixa para outra.</li>
 *   <li>T10, cabeça que anda durante a varredura: só lê regravados, e toda rota com amostra neles segue regravada até o
 *       fim. O que a varredura solta nunca tem amostra mais antiga à frente.</li>
 *   <li>T11, dono que muda no meio: só o destino muda; com amostra já regravada, a rota segue regravada.</li>
 *   <li>T12, geração nova: é outro {@code routeId}; as amostras da antiga são descartadas ao sair.</li>
 *   <li>T13, falha de I/O: o disco de todos os recipientes é perdido, e o que está em memória segue a mesma ordem.</li>
 * </ul>
 *
 * <p><strong>Thread própria</strong> (M6, D21). Só a thread de plataforma {@code ngrrd-spill-<nó>} faz I/O: ela cria,
 * grava, lê e apaga os pedaços do {@link SpillChunkStore} ({@link #assertSpillThread} confere isso a cada
 * chamada). As threads de {@code write()} só põem a amostra no bloco em formação, sob o lock do buffer do nó
 * ({@link #addLocked}); o bloco é selado quando enche ou quando passa {@code batchMaxDelay} da primeira amostra, e
 * vai para uma fila limitada de {@value #SEALED_CAPACITY} blocos selados.</p>
 *
 * <p><strong>Reabastecimento.</strong> Com a memória do nó abaixo da metade ({@link Sink#refillable()}), a cabeça da
 * principal volta para a memória pela rota atual de cada série ({@link Sink#drain}). Uma amostra deste nó que não cabe
 * espera, com o bloco em mão; a de outro nó que não cabe lá vai para a casa dela, se houver espaço na casa. Um selado
 * sem nada à frente vai direto, sem passar pelo disco.</p>
 *
 * <p><strong>Faixas.</strong> A cada passada, cada faixa entrega um bloco até o destino da cabeça não ter espaço. A
 * cauda fica em memória até um lote ({@code batchMaxSamples}, no máximo {@value #MAX_TAIL_SAMPLES} amostras), por mais
 * que demore: não conta no teto do disco, conta em {@link #liveSamples()} e {@link #samplesInMemory()}, e sai quando a
 * cabeça chega nela ou por uma varredura. São no máximo {@value #MAX_LANES}; do destino seguinte em diante, ele divide
 * uma faixa existente ({@link #laneFor}).</p>
 *
 * <p><strong>Varredura</strong> (D20). A cabeça de uma faixa pode esperar por um nó <em>parado</em>
 * ({@link Sink#stalled}) ou <em>lento</em> com amostras de outros destinos atrás dela: na principal, séries deste nó à
 * frente das que já têm outro dono; nas outras, as de um destino à frente das de outro. Lento é o nó que, no ritmo do
 * último segundo, levaria mais de {@value #MAX_DRAIN_MS} ms para esvaziar o que a faixa tem em disco; sem ler nada
 * nesse segundo, qualquer bloco em disco basta. A varredura lê a faixa em ordem, solta o que anda e regrava o resto,
 * sem parar a cabeça, que segue saindo pelo que já foi regravado; por isso não recomeça quando o nó da cabeça volta a
 * andar. Com rota ainda por soltar no que foi gravado enquanto ela lia, continua por esse trecho, se for até metade do
 * anterior ({@link SpillLane#extendSweep}): sempre termina, e uma série que segue recebendo amostras acaba saindo da
 * faixa.</p>
 *
 * <p>Só começa se há na faixa uma rota que ela possa soltar: de outro destino, não parado, ou sem dono (geração
 * trocada), que é descartada. Com o nó da cabeça no ar, as sem dono só contam a partir de um oitavo da faixa
 * ({@link #OWNERLESS_SHARE}): abaixo disso, saem quando a cabeça chega nelas. Na principal, soltar é entregar ou mudar
 * para a faixa do destino, com espaço nele ou não, então o que a varredura leu não pede outra. Entre duas da mesma
 * faixa há uma pausa de {@value #SWEEP_PAUSE_FACTOR} vezes a duração da anterior: cada faixa passa no máximo um quinto
 * do tempo em varredura, dure o que durar a lentidão. O limite é por faixa, não para a soma delas.</p>
 *
 * <p><strong>Teto</strong> (D29). Um registro de {@code b} bytes só é admitido em disco se
 * {@code físico + vivo + 2b ≤ teto} (do nó e da soma dos spills); senão, fica na memória e o spill é marcado cheio
 * ({@link #isFull()}), e o dispatcher trata o nó como {@code BLOCK}, com um WARN {@code NGRRD_CLIENT_SPILL_FULL} por
 * episódio. Depois da admissão só há duas gravações. Regravar um bloco nunca o aumenta. Mudar amostras de faixa as
 * reagrupa em blocos novos, e o vivo pode crescer: a cauda só é gravada se o vivo dela couber no teto do nó com todos
 * os pedaços que podem estar lidos em parte ({@link #fitsAfterAdmission}). Assim, os arquivos do nó não passam do teto
 * dele. O teto total só vale na admissão.</p>
 *
 * <p>Sem esse espaço, a amostra fica na principal, na ordem, com as seguintes da mesma série. Para ela não segurar as
 * de trás, a varredura da principal e os blocos selados passam a soltar tudo o que pode ir direto para a memória do
 * dono, inclusive as séries deste nó. Cada entrega diminui o vivo, até a cauda caber.</p>
 *
 * <p>Uma falha de I/O ({@link #isFailed()}) também encerra a admissão, com {@code SEVERE}; o que estava em disco é dado
 * como perdido ({@link Sink#lost}) e o que está em memória segue sendo entregue.</p>
 *
 * <p><strong>Efêmero</strong> (D13). O diretório do nó é apagado antes de abrir, com o que um processo que caiu
 * tenha deixado, e de novo ao parar; nada é sincronizado com {@code fsync}.</p>
 */
final class NodeSpill {

    private static final Logger LOGGER = Logger.getLogger(NodeSpill.class.getName());

    /** Capacidade da fila de blocos selados ainda não gravados. */
    static final int SEALED_CAPACITY = 8;
    private static final long BUSY_WAIT_MS = 20L;
    private static final long IDLE_WAIT_MS = 200L;
    private static final long ERROR_PAUSE_MS = 100L;
    /** Intervalo mínimo entre dois SEVERE de falha do mesmo spill. */
    private static final long FAILURE_LOG_INTERVAL_MS = 60_000L;
    /** Faixas além da principal. */
    static final int MAX_LANES = 32;
    /**
     * Maior lote de cauda de uma faixa, com {@code batchMaxSamples} acima disso. Limita a memória das caudas, e o
     * cabeçalho e o dicionário repetidos por bloco já não pesam com tantas amostras.
     */
    static final int MAX_TAIL_SAMPLES = 1_024;
    /** Pedaços lidos em parte ao mesmo tempo, no máximo: o da cabeça e o da varredura de cada faixa e da principal. */
    static final int MAX_PARTIAL_CHUNKS = 2 * (MAX_LANES + 1);
    /** Blocos lidos por passada numa varredura. */
    private static final int SWEEP_BLOCKS_PER_STEP = 2;
    /** Pausa entre duas varreduras da mesma faixa, em durações da anterior. */
    private static final long SWEEP_PAUSE_FACTOR = 4L;
    private static final long MIN_SWEEP_PAUSE_MS = 1_000L;
    /** Janela em que o ritmo da cabeça de uma faixa é medido. */
    private static final long PACE_WINDOW_MS = 1_000L;
    /** Tempo para esvaziar uma faixa, no ritmo atual da cabeça, acima do qual o nó dela é lento. */
    private static final long MAX_DRAIN_MS = 10_000L;
    /**
     * Com o nó da cabeça no ar, as rotas sem dono só pedem varredura a partir de um oitavo das amostras da faixa. Cada
     * amostra descartada custa então no máximo a leitura de 8 e a regravação de 7, e o que fica à espera ocupa menos de
     * um oitavo do vivo, dentro da folga de 1,25 do teto {@code auto}.
     */
    private static final long OWNERLESS_SHARE = 8L;
    /**
     * Espera somada de uma varredura por espaço em cada destino que não está parado, se a varredura anterior da faixa
     * não durou mais que isto; se durou, a duração dela ({@link LaneState#waitLimitMs}).
     */
    private static final long MIN_SWEEP_WAIT_MS = 1_000L;
    /** Intervalo entre duas consultas de {@link #sweepDue} da mesma faixa, que percorre as rotas dela. */
    private static final long SWEEP_CHECK_INTERVAL_MS = 100L;

    /** Desfecho de uma amostra entregue a {@link Sink#drain}. */
    enum Outcome {
        /** Entrou na memória de um nó. */
        DELIVERED,
        /** Descartada: a rota saiu do mapa ou a geração mudou; o desfecho dela já foi contado. */
        DROPPED,
        /** Fica no spill (pedido só de redirecionadas e a série ainda é deste nó). */
        KEPT,
        /** O destino está cheio: a amostra continua na cabeça. */
        WAIT
    }

    /** Lado do dispatcher. Chamado só pela thread do spill, nunca sob o lock do buffer. */
    interface Sink {
        /**
         * Decide e aplica o destino de {@code sample}. Com {@code onlyRedirected}, uma série que ainda é deste nó
         * devolve {@link Outcome#KEPT} sem efeito.
         */
        Outcome drain(Sample sample, boolean onlyRedirected);

        /** A memória do nó está abaixo de 50% da capacidade. */
        boolean refillable();

        /** Rotas ({@code routeId}) com amostras neste spill que hoje têm outro dono ou que saíram do mapa. */
        Collection<Long> redirectedRoutes();

        /** Dono atual da rota, ou {@code null} se ela saiu do mapa. Só uma dica: quem decide é {@link #drain}. */
        String destination(long routeId);

        /**
         * O nó está parado: com ao menos um lote esperando na memória dele, menos de um lote teve desfecho definitivo
         * no último segundo.
         */
        boolean stalled(String node);

        /** As amostras em disco de cada rota ({@code routeId → sequências}) foram perdidas por falha de I/O. */
        void lost(Map<Long, SequenceRanges> lostByRoute);

        /** Teto efetivo do nó, em bytes. */
        long ceilingBytes();

        /** {@code true} se a soma dos spills comporta mais {@code incomingBytes} pela regra de D29. */
        boolean totalAllows(long incomingBytes);

        /** Um bloco de {@code bytes} com {@code samples} amostras foi gravado. */
        void blockWritten(long bytes, long samples);

        /** Fim de uma passada com progresso: agenda o flush dos destinos e confere a volta para {@code MEMORY}. */
        void afterProgress();
    }

    private final String nodeId;
    private final Path dir;
    private final ReentrantLock lock;
    /** Sinalizada quando o spill volta a aceitar amostras (bloco selado gravado, teto liberado). */
    private final Condition spaceAvailable;
    private final Condition work;
    private final int batchMaxSamples;
    /** Amostras com que a cauda de uma faixa vai para o disco. */
    private final int tailLot;
    private final long batchMaxDelayMs;
    private final Clock clock;
    private final Sink sink;
    private final LongUnaryOperator workWait;
    private final Thread thread;

    // ---- guardado por lock
    private List<Sample> forming = new ArrayList<>();
    private long formingSinceMs;
    private final ArrayDeque<List<Sample>> sealed = new ArrayDeque<>();
    private boolean stopRequested;

    // ---- publicado (métricas e admissão)
    /**
     * Falha de I/O (ou defeito) no spill: pegajosa. O disco deixa de ser usado, o que estava em memória segue para o
     * reabastecimento, e o nó fica em {@code BLOCK} até o restart do cliente (decisão da coordenação).
     */
    private volatile boolean failed;
    private volatile boolean full;
    private volatile long physicalBytes;
    private volatile long liveBytes;
    /** Blocos vivos em disco, com os regravados por varreduras em curso. */
    private volatile long liveBlocks;
    /** Bytes em disco dos blocos que as varreduras têm em mão: seguem contados no vivo até serem regravados. */
    private volatile long sweptBytes;
    private final AtomicLong liveSamples = new AtomicLong();
    private final AtomicLong fullEpisodes = new AtomicLong();
    private final AtomicLong sweeps = new AtomicLong();
    private final AtomicLong blocksWritten = new AtomicLong();
    private final AtomicLong threadViolations = new AtomicLong();
    private final AtomicLong ceilingViolations = new AtomicLong();
    private volatile long lastSweepMillis = -1L;
    /** Varreduras em curso (testes). */
    private volatile int activeSweeps;
    /** Amostras nas caudas das faixas, ainda não gravadas. */
    private volatile long tailSamples;

    // ---- confinado à thread do spill
    private final SpillChunkStore store;
    private final SpillLane main;
    private final Map<SpillLane, LaneState> lanes = new LinkedHashMap<>();
    /** Faixa aberta para cada destino. */
    private final Map<String, SpillLane> laneByNode = new HashMap<>();
    /** Faixa de cada rota que tem amostra numa faixa além da principal. */
    private final Map<Long, SpillLane> homes = new HashMap<>();
    private final LaneState mainState = new LaneState();
    private long lastCeilingLogMs = Long.MIN_VALUE;
    /** Maior teto em vigor desde que o spill esteve vazio: um recálculo para baixo não torna excesso o que já entrou. */
    private long admittedCeiling;
    /** Sequências de cada rota gravadas em disco e ainda não lidas de volta. */
    private final Map<Long, SequenceRanges> onDisk = new HashMap<>();
    private long lastFailureLogMs = Long.MIN_VALUE;
    private long suppressedFailureLogs;
    private long lastBlockBytes;

    NodeSpill(String nodeId, Path dir, ReentrantLock lock, Condition spaceAvailable, int batchMaxSamples,
            long batchMaxDelayMs, Clock clock, SpillSizing.Disk disk, Sink sink) {
        this(nodeId, dir, lock, spaceAvailable, batchMaxSamples, batchMaxDelayMs, clock, disk, sink,
                LongUnaryOperator.identity());
    }

    /**
     * Com {@code workWait}, que troca a espera por trabalho (em ms) depois de uma passada sem progresso — para testes
     * que dirigem as passadas com um relógio próprio.
     */
    NodeSpill(String nodeId, Path dir, ReentrantLock lock, Condition spaceAvailable, int batchMaxSamples,
            long batchMaxDelayMs, Clock clock, SpillSizing.Disk disk, Sink sink, LongUnaryOperator workWait) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.dir = Objects.requireNonNull(dir, "dir");
        this.lock = Objects.requireNonNull(lock, "lock");
        this.spaceAvailable = Objects.requireNonNull(spaceAvailable, "spaceAvailable");
        this.work = lock.newCondition();
        this.batchMaxSamples = batchMaxSamples;
        this.tailLot = Math.min(batchMaxSamples, MAX_TAIL_SAMPLES);
        this.batchMaxDelayMs = batchMaxDelayMs;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.workWait = Objects.requireNonNull(workWait, "workWait");
        this.store = new SpillChunkStore(dir, Objects.requireNonNull(disk, "disk"));
        this.main = newLane();
        this.mainState.stuckOn = nodeId;
        this.thread = Thread.ofPlatform().daemon(true).name("ngrrd-spill-" + nodeId).unstarted(this::run);
    }

    /** Estado da cabeça e da varredura de uma faixa, além do que está nela. */
    private static final class LaneState {
        /** Destino em que a cabeça da faixa está presa, ou {@code null}; na principal, sempre este nó. */
        private String stuckOn;
        /** Só na principal: a cabeça é de outro nó, e a faixa dela não tem espaço ({@link #hasTailRoom}). */
        private boolean noSpace;
        /** Começo da janela de {@link #measurePace} e blocos que a cabeça leu nela. */
        private long paceStartMs = Long.MIN_VALUE;
        private long paceBlocks;
        /** Resultado da última janela: a cabeça anda, mas devagar para o que há na faixa. */
        private boolean slow;
        private long nextSweepMs = Long.MIN_VALUE;
        private long nextCheckMs = Long.MIN_VALUE;
        private long sweepStartMs;
        /** Tempo desta varredura esperando um destino vivo sem espaço; não conta na duração dela. */
        private long waitedMs;
        private long waitingSinceMs = Long.MIN_VALUE;
        /** Destino da espera em curso. */
        private String waitingFor;
        /** Espera somada desta varredura por destino, e o limite dela para cada um. */
        private final Map<String, Long> waitedByDestination = new HashMap<>();
        private long waitLimitMs;
        /** Duração da varredura anterior, sem as esperas. */
        private long lastSweepWorkMs;
        /** Destinos pelos quais esta varredura não espera mais: o que falta deles nela é regravado. */
        private final Set<String> passed = new HashSet<>();
    }

    private SpillLane newLane() {
        return new SpillLane(store, () -> SpillChunkStore.chunkBytes(sink.ceilingBytes()));
    }

    void start() {
        thread.start();
    }

    // ------------------------------------------------------------------ admissão (sob lock)

    /** O spill aceita mais uma amostra agora: sem falha, fora do teto e com espaço nos blocos em memória. */
    boolean acceptsLocked() {
        return !failed && !full && !stopRequested
                && (forming.size() < batchMaxSamples || sealed.size() < SEALED_CAPACITY);
    }

    /** Põe {@code sample} no bloco em formação; exige {@link #acceptsLocked()}. */
    void addLocked(Sample sample) {
        if (forming.size() >= batchMaxSamples) {
            sealLocked();
        }
        if (forming.isEmpty()) {
            formingSinceMs = clock.millis();
        }
        forming.add(sample);
        liveSamples.incrementAndGet();
        if (forming.size() >= batchMaxSamples && sealed.size() < SEALED_CAPACITY) {
            sealLocked();
        }
        work.signalAll();
    }

    /** Nada no spill: nem em disco, nem em mão, nem em memória. Sob lock (as admissões somam sob ele). */
    boolean isEmptyLocked() {
        return liveSamples.get() == 0L;
    }

    /** Acorda a thread do spill (por exemplo, a memória do nó liberou espaço). Sob lock. */
    void signalWorkLocked() {
        work.signalAll();
    }

    private void sealLocked() {
        sealed.addLast(forming);
        forming = new ArrayList<>();
    }

    // ------------------------------------------------------------------ métricas

    String nodeId() {
        return nodeId;
    }

    long liveSamples() {
        return liveSamples.get();
    }

    /** Amostras ainda em memória (em formação, seladas e nas caudas das faixas, não gravadas). */
    long samplesInMemory() {
        lock.lock();
        try {
            long total = forming.size() + tailSamples;
            for (List<Sample> block : sealed) {
                total += block.size();
            }
            return total;
        } finally {
            lock.unlock();
        }
    }

    /** Bytes vivos em disco (gravados menos consumidos); só para a métrica {@code spill.bytes}. */
    long liveBytes() {
        return liveBytes;
    }

    /** Blocos vivos em disco (gravados menos consumidos). */
    long liveBlocks() {
        return liveBlocks;
    }

    /**
     * Vivo da regra do teto (D29): os bytes vivos mais o cabeçalho do registro de cada bloco vivo
     * ({@link SpillChunkStore#RECORD_BYTES}), que é o que eles ocupam no disco, e os blocos que uma varredura leu e
     * ainda vai regravar.
     */
    long recordedLiveBytes() {
        return liveBytes + SpillChunkStore.RECORD_BYTES * liveBlocks + sweptBytes;
    }

    /** Tamanho físico dos pedaços do spill. */
    long physicalBytes() {
        return physicalBytes;
    }

    boolean isFull() {
        return full;
    }

    boolean isFailed() {
        return failed;
    }

    long fullEpisodes() {
        return fullEpisodes.get();
    }

    /** Varreduras terminadas, de todas as faixas. */
    long sweeps() {
        return sweeps.get();
    }

    long blocksWritten() {
        return blocksWritten.get();
    }

    /** Vezes em que o uso físico passou do teto (sempre 0). */
    long ceilingViolations() {
        return ceilingViolations.get();
    }

    /** Pedaços do spill abertos ao mesmo tempo, no máximo até agora. */
    int maxOpenFiles() {
        return store.maxOpenFiles();
    }

    /** Faixas abertas, sem a principal; só na thread do spill (testes). */
    int laneCount() {
        return lanes.size();
    }

    /** Há uma varredura em curso. */
    boolean isSweeping() {
        return activeSweeps > 0;
    }

    /** Duração da última varredura, em ms, sem as esperas por destino; {@code -1} sem varredura. */
    long lastSweepMillis() {
        return lastSweepMillis;
    }

    /** Acessos ao disco do spill fora da thread dele (sempre 0; asserção de M6). */
    long threadViolations() {
        return threadViolations.get();
    }

    Thread thread() {
        return thread;
    }

    /** Para a thread, que fecha os pedaços e apaga o diretório; espera até {@code timeoutMs}. */
    void stop(long timeoutMs) {
        lock.lock();
        try {
            stopRequested = true;
            work.signalAll();
            spaceAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        try {
            thread.join(Math.max(1L, timeoutMs));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------ thread do spill

    private void run() {
        try {
            assertSpillThread();
            store.reset();
            publishUsage();
        } catch (IOException e) {
            failSafely("abrir o spill", e);
        }
        try {
            for (;;) {
                lock.lock();
                try {
                    if (stopRequested) {
                        return;
                    }
                } finally {
                    lock.unlock();
                }
                boolean progressed;
                try {
                    progressed = step();
                    sink.afterProgress();
                } catch (RuntimeException e) {
                    // Defeito inesperado: mesmo tratamento de uma falha de I/O, com o disco dado como perdido e
                    // a memória seguindo para o reabastecimento.
                    failSafely("executar a thread do spill", e);
                    sleepQuietly(ERROR_PAUSE_MS);
                    progressed = false;
                }
                if (!progressed) {
                    awaitWork();
                }
            }
        } finally {
            store.close();
            try {
                deleteRecursively(dir);
            } catch (IOException e) {
                LOGGER.log(Level.WARNING, "Falha ao apagar o diretório do spill " + dir, e);
            }
        }
    }

    private boolean step() {
        refreshFull();
        boolean refill = sink.refillable();
        boolean progressed;
        if (failed) {
            progressed = drainMemory(refill);
        } else {
            progressed = drainLanes();
            if (failed) {
                // O que sobrou das faixas em memória vem antes da principal: a próxima passada segue essa ordem.
                return true;
            }
            if (refill) {
                progressed |= refill();
            }
            progressed |= sweepLane(main, mainState);
        }
        progressed |= sealAged(refill);
        progressed |= writeSealed(refill);
        return progressed;
    }

    private void awaitWork() {
        lock.lock();
        try {
            if (stopRequested) {
                return;
            }
            long waitMs = workWait.applyAsLong(liveSamples.get() > 0
                    ? Math.max(1L, Math.min(batchMaxDelayMs, BUSY_WAIT_MS)) : IDLE_WAIT_MS);
            if (waitMs > 0L) {
                work.await(waitMs, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stopRequested = true;
        } finally {
            lock.unlock();
        }
    }

    /** Reavalia o teto (do nó e total) a partir da última medição; sinaliza as admissões quando ele libera. */
    private void refreshFull() {
        if (failed) {
            return;
        }
        setFull(!SpillSizing.admits(physicalBytes, recordedLiveBytes(), lastBlockBytes, sink.ceilingBytes())
                || !sink.totalAllows(lastBlockBytes));
    }

    private void setFull(boolean nowFull) {
        if (nowFull == full) {
            return;
        }
        full = nowFull;
        if (nowFull) {
            fullEpisodes.incrementAndGet();
            // O vivo da regra do teto (com os cabeçalhos dos registros); vivoDados é só o dado.
            LOGGER.warning("NGRRD_CLIENT_SPILL_FULL nó=" + nodeId + " fisico=" + physicalBytes + " vivo="
                    + recordedLiveBytes() + " vivoDados=" + liveBytes + " teto=" + sink.ceilingBytes()
                    + " — admissões do nó passam a bloquear (BLOCK)");
        } else {
            lock.lock();
            try {
                spaceAvailable.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    /** Sela o bloco em formação por idade, ou de imediato quando ele é a cabeça de um reabastecimento. */
    private boolean sealAged(boolean refill) {
        boolean headForRefill = refill && main.isEmpty();
        lock.lock();
        try {
            if (forming.isEmpty() || sealed.size() >= SEALED_CAPACITY) {
                return false;
            }
            if ((headForRefill && sealed.isEmpty()) || clock.millis() - formingSinceMs >= batchMaxDelayMs) {
                sealLocked();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    // ---- saída da principal e das faixas

    /**
     * Entrega um bloco da cabeça da principal pela rota atual de cada série (T4 a T6); para numa amostra deste nó sem
     * espaço.
     */
    private boolean refill() {
        if (!takeHead(main, mainState)) {
            return false;
        }
        mainState.noSpace = false;
        boolean moved = false;
        Sample sample;
        while (!failed && (sample = main.head()) != null) {
            if (!leaveMain(sample, false)) {
                return moved;
            }
            moved = true;
        }
        return true;
    }

    /**
     * Tira da principal a amostra da cabeça ou, com {@code swept}, a da varredura: entrega ou, se a série é de outro nó
     * e não anda, põe na casa dela. Devolve {@code false} se a amostra fica: é deste nó, ou não há espaço na casa
     * ({@link #hasTailRoom}). Neste caso, uma cabeça não segura as amostras atrás dela: com {@link LaneState#noSpace},
     * a varredura solta também as deste nó.
     */
    private boolean leaveMain(Sample sample, boolean swept) {
        SpillLane home = homes.get(sample.routeId());
        if (home == null) {
            Outcome outcome = sink.drain(sample, swept && !mainState.noSpace);
            if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                remove(main, swept);
                liveSamples.decrementAndGet();
                return true;
            }
            String destination = outcome == Outcome.KEPT ? null : sink.destination(sample.routeId());
            if (destination == null || destination.equals(nodeId)) {
                return false;
            }
            home = laneFor(destination);
        }
        if (!hasTailRoom(home)) {
            mainState.noSpace |= !swept;
            return false;
        }
        remove(main, swept);
        moveToTail(home, sample);
        if (home.tail().size() >= tailLot) {
            flushTail(home);
        }
        return true;
    }

    private static void remove(SpillLane lane, boolean swept) {
        if (swept) {
            lane.removeSweepHead();
        } else {
            lane.removeHead();
        }
    }

    /**
     * Garante um bloco na cabeça da faixa: do disco, do que ficou de uma varredura à espera de um destino ou, sem nada
     * disso nem varredura em curso, a cauda. {@code false} se não há o que a cabeça possa ler.
     */
    private boolean takeHead(SpillLane lane, LaneState state) {
        if (lane.head() != null) {
            return true;
        }
        if (lane.hasHeadBlock()) {
            state.paceBlocks++;
            return pollBlock(lane, false);
        }
        if (lane.isSweeping()) {
            return lane.takeKept();
        }
        long before = lane.tail().size();
        if (!lane.takeTail()) {
            return false;
        }
        tailSamples -= before;
        return true;
    }

    /** Uma passada por todas as faixas: entrega um bloco de cada e segue, ou começa, a varredura dela. */
    private boolean drainLanes() {
        boolean progressed = false;
        for (Map.Entry<SpillLane, LaneState> entry : List.copyOf(lanes.entrySet())) {
            SpillLane lane = entry.getKey();
            LaneState state = entry.getValue();
            progressed |= drainLane(lane, state);
            progressed |= sweepLane(lane, state);
            if (failed) {
                return true;
            }
            if (lane.isEmpty()) {
                if (lane.isSweeping()) {
                    // A varredura entregou o último bloco: termina aqui, porque a faixa sai do mapa.
                    finishSweep(lane, state);
                }
                lanes.remove(lane);
                laneByNode.values().remove(lane);
                progressed = true;
            }
        }
        return progressed;
    }

    /** Entrega um bloco da faixa pela rota atual de cada série (T7); para na primeira amostra sem espaço no destino. */
    private boolean drainLane(SpillLane lane, LaneState state) {
        if (!takeHead(lane, state)) {
            if (!lane.isSweeping()) {
                state.stuckOn = null;
            }
            return false;
        }
        state.stuckOn = null;
        boolean moved = false;
        Sample sample;
        while ((sample = lane.head()) != null) {
            if (sink.drain(sample, false) == Outcome.WAIT) {
                state.stuckOn = sink.destination(sample.routeId());
                return moved;
            }
            leaveLane(lane, sample, false);
            moved = true;
        }
        return true;
    }

    /** A amostra da faixa foi entregue ou descartada; sem mais nenhuma dela ali, a rota deixa de ter casa. */
    private void leaveLane(SpillLane lane, Sample sample, boolean swept) {
        remove(lane, swept);
        liveSamples.decrementAndGet();
        if (!lane.contains(sample.routeId())) {
            homes.remove(sample.routeId());
        }
    }

    /**
     * Faixa de um destino que ainda não tem a dele. Com {@value #MAX_LANES} abertas, ele divide uma: um destino que
     * escoa evita as que têm a cabeça presa num nó parado, e um parado prefere essas; entre as que servem, a de menos
     * amostras. A ordem não depende da escolha (Invariante I).
     */
    private SpillLane laneFor(String destination) {
        SpillLane lane = laneByNode.get(destination);
        if (lane != null) {
            return lane;
        }
        if (lanes.size() < MAX_LANES) {
            lane = newLane();
            lanes.put(lane, new LaneState());
            laneByNode.put(destination, lane);
            return lane;
        }
        boolean stalled = sink.stalled(destination);
        SpillLane best = null;
        boolean bestSuits = false;
        for (Map.Entry<SpillLane, LaneState> entry : lanes.entrySet()) {
            SpillLane candidate = entry.getKey();
            String stuckOn = entry.getValue().stuckOn;
            boolean suits = stalled == (stuckOn != null && sink.stalled(stuckOn));
            if (best == null || (suits && !bestSuits) || (suits == bestSuits && candidate.samples() < best.samples())) {
                best = candidate;
                bestSuits = suits;
            }
        }
        return best;
    }

    /** Fim da faixa, em memória; a rota passa a ter casa nela. */
    private void moveToTail(SpillLane lane, Sample sample) {
        lane.addToTail(sample);
        tailSamples++;
        homes.put(sample.routeId(), lane);
    }

    /**
     * Cabe mais uma amostra na cauda da faixa. Uma cauda só vai para o disco com um lote inteiro: gravá-la antes
     * repetiria o cabeçalho e o dicionário a cada poucas amostras, e o vivo cresceria depois da admissão. Com o lote
     * completo e sem espaço no teto, ela fica como está, e a faixa não recebe mais nada.
     */
    private boolean hasTailRoom(SpillLane lane) {
        return lane.tail().size() < tailLot || fitsAfterAdmission(lane.encodedTail().length);
    }

    /**
     * Um bloco de amostras já admitidas cabe no teto do nó. Conta o pior caso do físico daqui em diante sem admissão
     * nova: o vivo, que só cresce por aqui, mais os pedaços lidos em parte. Um pedaço só recebe bloco enquanto é menor
     * que o tamanho dele, então a parte lida, com algo ainda por ler, também é menor que isso.
     */
    private boolean fitsAfterAdmission(long blockBytes) {
        long ceiling = sink.ceilingBytes();
        long partialBytes = MAX_PARTIAL_CHUNKS * SpillChunkStore.chunkBytes(Math.max(ceiling, admittedCeiling));
        return recordedLiveBytes() + blockBytes + SpillChunkStore.RECORD_BYTES + partialBytes <= ceiling;
    }

    /** Grava as caudas que chegaram a um lote. */
    private void flushTails() {
        for (SpillLane lane : lanes.keySet()) {
            if (lane.tail().size() >= tailLot && !flushTail(lane) && failed) {
                return;
            }
        }
    }

    /** Grava a cauda da faixa num bloco; {@code false} se não há espaço no teto ou se a gravação falhou. */
    private boolean flushTail(SpillLane lane) {
        List<Sample> tail = lane.tail();
        byte[] bytes = lane.encodedTail();
        if (!fitsAfterAdmission(bytes.length)) {
            return false;
        }
        try {
            assertSpillThread();
            lane.append(bytes);
        } catch (IOException e) {
            fail("gravar uma faixa do spill", e);
            return false;
        }
        lane.clearTail();
        tailSamples -= tail.size();
        recordWritten(bytes, tail);
        return true;
    }

    // ---- varredura

    /** Segue a varredura da faixa ou, se for hora, começa uma. */
    private boolean sweepLane(SpillLane lane, LaneState state) {
        if (failed) {
            return false;
        }
        measurePace(lane, state);
        if (lane.isSweeping()) {
            return sweep(lane, state);
        }
        if (!sweepDue(lane, state)) {
            return false;
        }
        startSweep(lane, state);
        return true;
    }

    /**
     * Mede, por janela de {@value #PACE_WINDOW_MS} ms, se a cabeça anda devagar para o que há na faixa. Com o nó dela
     * parado, a janela não corre: a parada já pede varredura, e na volta o ritmo é medido do zero.
     */
    private void measurePace(SpillLane lane, LaneState state) {
        long now = clock.millis();
        boolean idle = lane.blocks() == 0 || (state.stuckOn != null && sink.stalled(state.stuckOn));
        if (!idle && state.paceStartMs != Long.MIN_VALUE && now - state.paceStartMs < PACE_WINDOW_MS) {
            return;
        }
        state.slow = !idle && state.paceStartMs != Long.MIN_VALUE
                && lane.blocks() * (now - state.paceStartMs) > state.paceBlocks * MAX_DRAIN_MS;
        state.paceStartMs = now;
        state.paceBlocks = 0L;
    }

    /**
     * A faixa pede varredura: a cabeça espera por um nó parado ou lento, ou por espaço numa faixa, há nela rota que a
     * varredura possa soltar, e a pausa desde a anterior passou.
     */
    private boolean sweepDue(SpillLane lane, LaneState state) {
        long now = clock.millis();
        if (state.stuckOn == null || lane.isEmpty() || now < state.nextSweepMs || now < state.nextCheckMs) {
            return false;
        }
        state.nextCheckMs = now + SWEEP_CHECK_INTERVAL_MS;
        return (state.noSpace || state.slow || sink.stalled(state.stuckOn)) && hasRouteToRelease(lane, state);
    }

    /**
     * Há na faixa rota que valha uma varredura, entre as sem amostra já regravada na que está em curso: uma de um nó
     * não parado que não é o da cabeça ou, sem dono, com o nó da cabeça parado ou a partir de um oitavo das amostras da
     * faixa ({@link #OWNERLESS_SHARE}).
     */
    private boolean hasRouteToRelease(SpillLane lane, LaneState state) {
        if (state.noSpace) {
            return hasRouteToDeliver(lane);
        }
        long ownerless = 0L;
        for (Long route : lane == main ? sink.redirectedRoutes() : lane.routes()) {
            if (lane.contains(route) && !lane.isKept(route)) {
                String destination = sink.destination(route);
                if (destination == null) {
                    ownerless += lane.samplesOf(route);
                } else if (!destination.equals(state.stuckOn) && !sink.stalled(destination)) {
                    return true;
                }
            }
        }
        return ownerless > 0L && ((state.stuckOn != null && sink.stalled(state.stuckOn))
                || ownerless * OWNERLESS_SHARE >= lane.samples());
    }

    /**
     * Há na principal rota que possa ir direto para a memória do dono, seja este nó ou outro: sem amostra mais antiga
     * numa faixa nem já regravada, e sem dono ou de um nó não parado.
     */
    private boolean hasRouteToDeliver(SpillLane lane) {
        for (Long route : lane.routes()) {
            if (!lane.isKept(route) && !homes.containsKey(route)) {
                String destination = sink.destination(route);
                if (destination == null || !sink.stalled(destination)) {
                    return true;
                }
            }
        }
        return false;
    }

    private void startSweep(SpillLane lane, LaneState state) {
        state.sweepStartMs = clock.millis();
        state.waitedMs = 0L;
        state.waitingSinceMs = Long.MIN_VALUE;
        state.waitedByDestination.clear();
        state.waitLimitMs = Math.max(MIN_SWEEP_WAIT_MS, state.lastSweepWorkMs);
        state.passed.clear();
        state.passed.add(state.stuckOn);
        lane.startSweep();
        activeSweeps++;
    }

    /**
     * Um passo da varredura (T8 a T10): lê até {@value #SWEEP_BLOCKS_PER_STEP} blocos, solta o que anda e regrava o
     * resto de cada um. Na principal, uma amostra de outro dono sem espaço vai para a casa da rota; nas faixas, espera
     * ({@link #waitsFor}) ou é regravada.
     */
    private boolean sweep(SpillLane lane, LaneState state) {
        boolean moved = false;
        for (int i = 0; i < SWEEP_BLOCKS_PER_STEP; i++) {
            if (lane.sweepHead() == null) {
                if (!lane.hasBlocksToSweep() && !extendSweep(lane, state)) {
                    return true;
                }
                if (!pollBlock(lane, true)) {
                    return true;
                }
            }
            Sample sample;
            while ((sample = lane.sweepHead()) != null) {
                if (lane.isKept(sample.routeId())) {
                    lane.keepSweepHead();
                } else if (lane == main) {
                    if (!leaveMain(sample, true)) {
                        lane.keepSweepHead();
                    }
                } else if (sink.drain(sample, false) != Outcome.WAIT) {
                    leaveLane(lane, sample, true);
                } else if (waitsFor(sink.destination(sample.routeId()), state)) {
                    return moved;
                } else {
                    lane.keepSweepHead();
                }
                if (failed) {
                    return true;
                }
                moved = true;
                endWait(state);
            }
            if (!rewriteKept(lane)) {
                return true;
            }
        }
        return true;
    }

    /**
     * A varredura de uma faixa espera, com o bloco em mão, por espaço em {@code destination}, em vez de regravar e ler
     * de novo o que é dele. Não espera pelo nó que prende a cabeça, por um parado nem por um que já teve amostra
     * regravada nesta varredura (a cabeça disputa com ela o espaço dele). Por cada um dos outros, espera no máximo
     * {@link LaneState#waitLimitMs} ao todo, com ou sem entregas no meio: sem isso, um destino lento seguraria as
     * amostras dos que estão atrás dele pelo tempo de receber todas as suas.
     */
    private boolean waitsFor(String destination, LaneState state) {
        endWait(state);
        if (state.passed.contains(destination) || (destination != null && sink.stalled(destination))
                || state.waitedByDestination.getOrDefault(destination, 0L) >= state.waitLimitMs) {
            state.passed.add(destination);
            return false;
        }
        state.waitingFor = destination;
        state.waitingSinceMs = clock.millis();
        return true;
    }

    /** Soma a espera em curso, se houver, à da varredura e à do destino dela. */
    private void endWait(LaneState state) {
        if (state.waitingSinceMs == Long.MIN_VALUE) {
            return;
        }
        long waited = Math.max(0L, clock.millis() - state.waitingSinceMs);
        state.waitedMs += waited;
        state.waitedByDestination.merge(state.waitingFor, waited, Long::sum);
        state.waitingSinceMs = Long.MIN_VALUE;
    }

    /**
     * A varredura leu o trecho dela: segue pelo que foi gravado nesse meio-tempo, se houver o que soltar nele, ou
     * termina, depois de passar pela cauda. {@code false} se terminou.
     */
    private boolean extendSweep(SpillLane lane, LaneState state) {
        if (hasRouteToRelease(lane, state)) {
            if (lane.extendSweep()) {
                return true;
            }
            if (lane.isTailNext()) {
                sweepTail(lane);
            }
        }
        finishSweep(lane, state);
        return false;
    }

    /**
     * Solta da cauda, em memória e sem esperar por espaço, as rotas que andam e não têm amostra mais antiga na faixa.
     * Só com todos os blocos em disco já lidos pela varredura: o que ficou deles está em {@link SpillLane#isKept}.
     */
    private void sweepTail(SpillLane lane) {
        for (int i = 0; i < lane.tail().size(); ) {
            Sample sample = lane.tail().get(i);
            long route = sample.routeId();
            if (lane.isKept(route) || sink.drain(sample, false) == Outcome.WAIT) {
                lane.keep(route);
                i++;
                continue;
            }
            lane.removeFromTail(i);
            tailSamples--;
            liveSamples.decrementAndGet();
            if (!lane.contains(route)) {
                homes.remove(route);
            }
        }
    }

    private void finishSweep(SpillLane lane, LaneState state) {
        lane.finishSweep();
        activeSweeps--;
        long now = clock.millis();
        long elapsed = Math.max(0L, now - state.sweepStartMs - state.waitedMs);
        state.nextSweepMs = now + Math.max(MIN_SWEEP_PAUSE_MS, SWEEP_PAUSE_FACTOR * elapsed);
        state.lastSweepWorkMs = elapsed;
        lastSweepMillis = elapsed;
        sweeps.incrementAndGet();
    }

    /**
     * Regrava o que ficou do bloco da varredura, num bloco só, que nunca é maior que o lido ({@link SpillBlockCodec});
     * o que veio da cabeça volta para ela. {@code false} se a gravação falhou.
     */
    private boolean rewriteKept(SpillLane lane) {
        List<Sample> kept = lane.keptSamples();
        long recordBytes = lane.sweepRecordBytes();
        if (recordBytes == 0L) {
            lane.returnKeptToHead();
        } else if (!kept.isEmpty()) {
            byte[] bytes = lane.encodeKept();
            try {
                assertSpillThread();
                lane.appendRewritten(bytes);
            } catch (IOException e) {
                fail("regravar um bloco do spill", e);
                return false;
            }
            sweptBytes -= recordBytes;
            recordBytes = 0L;
            recordWritten(bytes, kept);
        }
        sweptBytes -= recordBytes;
        lane.releaseSweepHand();
        return true;
    }

    // ---- gravações

    /** Contas de um bloco gravado, admitido ou regravado. */
    private void recordWritten(byte[] bytes, List<Sample> samples) {
        markOnDisk(samples);
        liveBytes += bytes.length;
        blocksWritten.incrementAndGet();
        sink.blockWritten(bytes.length, samples.size());
        publishUsage();
        checkCeiling();
    }

    /**
     * Rede de segurança: confere o uso físico com o teto a cada gravação. A admissão deixa o vivo em até metade do
     * teto, a cauda de uma faixa só é gravada se couber ({@link #fitsAfterAdmission}), e regravar só soma a parte já
     * lida dos pedaços. Passar do teto é um defeito da conta, ou um pedaço que o sistema não deixou apagar.
     */
    private void checkCeiling() {
        long ceiling = sink.ceilingBytes();
        admittedCeiling = liveBlocks > 1 ? Math.max(admittedCeiling, ceiling) : ceiling;
        if (physicalBytes > admittedCeiling) {
            ceilingViolation("físico=" + physicalBytes + " vivo=" + recordedLiveBytes() + " vivoDados=" + liveBytes
                    + " teto=" + admittedCeiling);
        }
    }

    private void ceilingViolation(String detail) {
        ceilingViolations.incrementAndGet();
        long now = clock.millis();
        if (lastCeilingLogMs == Long.MIN_VALUE || now - lastCeilingLogMs >= FAILURE_LOG_INTERVAL_MS) {
            lastCeilingLogMs = now;
            LOGGER.severe("NGRRD_CLIENT_SPILL_CEILING_VIOLATION nó=" + nodeId + " " + detail);
        }
    }

    // ---- blocos selados

    /**
     * Destino dos blocos selados, em ordem: o que pode sai direto para a memória do dono (T3) e o resto, se couber no
     * teto, vai para a principal (T1) e para as casas (T2). Com o nó absorvendo, o resto de séries dele espera na fila
     * de selados enquanto ela não passa da metade, porque sai direto quando a principal esvaziar.
     */
    private boolean writeSealed(boolean refill) {
        boolean progressed = false;
        for (int i = 0; i < SEALED_CAPACITY && !failed; i++) {
            // Com a principal parada por falta de espaço numa faixa, as séries deste nó não esperam por ela. Não tomam a
            // vez das que estão nela por muito tempo: sem espaço na faixa, o spill está cheio e não admite mais.
            boolean own = refill && (main.isEmpty() || mainState.noSpace);
            List<Sample> head;
            int sealedCount;
            lock.lock();
            try {
                head = sealed.peekFirst();
                sealedCount = sealed.size();
            } finally {
                lock.unlock();
            }
            if (head == null) {
                return progressed;
            }
            List<Sample> rest = deliverDirect(head, new HashSet<>(), own);
            if (rest != head) {
                replaceSealedHead(head, rest);
                progressed = true;
                if (rest.isEmpty()) {
                    continue;
                }
            }
            if (refill && sealedCount < SEALED_CAPACITY / 2 && allForMain(rest)) {
                return progressed;
            }
            if (!admitSealed(rest)) {
                // Cheio: os blocos seguintes ainda podem ter o que entregar direto.
                return progressed | deliverSealedFromMemory(new HashSet<>(), own);
            }
            progressed = true;
        }
        return progressed;
    }

    /** Faixa em que uma amostra selada entra: {@code null} para a principal. */
    private SpillLane laneForSealed(long routeId) {
        if (main.contains(routeId)) {
            return null;
        }
        SpillLane home = homes.get(routeId);
        if (home != null) {
            return home;
        }
        String destination = sink.destination(routeId);
        return destination == null || destination.equals(nodeId) ? null : laneFor(destination);
    }

    private boolean allForMain(List<Sample> block) {
        for (Sample sample : block) {
            long route = sample.routeId();
            if (!main.contains(route)) {
                if (homes.containsKey(route)) {
                    return false;
                }
                String destination = sink.destination(route);
                if (destination != null && !destination.equals(nodeId)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Admite no disco o primeiro bloco selado: a parte da principal é gravada agora, e a das faixas vai para as caudas
     * delas. Só depois da gravação o bloco sai da fila e as contas mudam. {@code false} se ele não coube no teto, ou se
     * uma das faixas não tem espaço.
     */
    private boolean admitSealed(List<Sample> block) {
        byte[] bytes = SpillBlockCodec.encode(block);
        lastBlockBytes = bytes.length + SpillChunkStore.RECORD_BYTES;
        if (!admits(lastBlockBytes)) {
            setFull(true);
            return false;
        }
        // O recipiente é escolhido uma vez por rota, para o bloco inteiro: o dono pode mudar no meio.
        Map<Long, SpillLane> targets = new HashMap<>();
        List<Sample> forMain = new ArrayList<>(block.size());
        for (Sample sample : block) {
            long route = sample.routeId();
            if (!targets.containsKey(route)) {
                targets.put(route, laneForSealed(route));
            }
            if (targets.get(route) == null) {
                forMain.add(sample);
            }
        }
        for (SpillLane target : targets.values()) {
            if (target != null && !hasTailRoom(target)) {
                return false;
            }
        }
        if (!forMain.isEmpty()) {
            if (forMain.size() < block.size()) {
                bytes = SpillBlockCodec.encode(forMain);
            }
            try {
                assertSpillThread();
                main.append(bytes);
            } catch (IOException e) {
                fail("gravar o spill", e);
                return true;
            }
        }
        removeSealedHead(block);
        for (Sample sample : block) {
            SpillLane target = targets.get(sample.routeId());
            if (target == null) {
                main.added(sample);
            } else {
                moveToTail(target, sample);
            }
        }
        if (!forMain.isEmpty()) {
            recordWritten(bytes, forMain);
        }
        flushTails();
        return true;
    }

    /**
     * Entrega direto as amostras do bloco sem nada da mesma rota à frente (T3) e devolve as que ficam, na ordem (o
     * próprio bloco, se ficam todas). {@code blocked} tem as rotas retidas em blocos anteriores e ganha as deste. Sem
     * {@code own}, uma série deste nó fica.
     */
    private List<Sample> deliverDirect(List<Sample> block, Set<Long> blocked, boolean own) {
        List<Sample> rest = null;
        for (int i = 0; i < block.size(); i++) {
            Sample sample = block.get(i);
            long route = sample.routeId();
            if (!blocked.contains(route) && !main.contains(route) && !homes.containsKey(route)) {
                Outcome outcome = sink.drain(sample, !own);
                if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                    liveSamples.decrementAndGet();
                    if (rest == null) {
                        rest = new ArrayList<>(block.subList(0, i));
                    }
                    continue;
                }
            }
            blocked.add(route);
            if (rest != null) {
                rest.add(sample);
            }
        }
        return rest == null ? block : rest;
    }

    /** {@link #deliverDirect} em todos os blocos selados; as rotas retidas num bloco seguem retidas nos seguintes. */
    private boolean deliverSealedFromMemory(Set<Long> blocked, boolean own) {
        List<List<Sample>> snapshot;
        lock.lock();
        try {
            snapshot = new ArrayList<>(sealed);
        } finally {
            lock.unlock();
        }
        Map<List<Sample>, List<Sample>> replaced = new IdentityHashMap<>();
        for (List<Sample> block : snapshot) {
            List<Sample> rest = deliverDirect(block, blocked, own);
            if (rest != block) {
                replaced.put(block, rest);
            }
        }
        if (replaced.isEmpty()) {
            return false;
        }
        lock.lock();
        try {
            // Só a thread do spill tira blocos da fila; as admissões só acrescentam no fim.
            List<List<Sample>> current = new ArrayList<>(sealed);
            sealed.clear();
            for (List<Sample> block : current) {
                List<Sample> replacement = replaced.getOrDefault(block, block);
                if (!replacement.isEmpty()) {
                    sealed.addLast(replacement);
                }
            }
            spaceAvailable.signalAll();
        } finally {
            lock.unlock();
        }
        return true;
    }

    /**
     * Spill em falha (R1): o disco não é mais usado, mas o que está em memória continua saindo, na ordem faixas →
     * principal → selados. Uma rota que não anda fica retida, e as amostras seguintes dela também; as outras passam.
     * Com este nó parado, isso leva ao dono novo as séries redirecionadas, como no {@code BLOCK} puro.
     */
    private boolean drainMemory(boolean refill) {
        boolean progressed = false;
        Set<Long> blocked = new HashSet<>();
        for (SpillLane lane : List.copyOf(lanes.keySet())) {
            progressed |= drainMemory(lane, blocked, false);
            if (lane.isEmpty()) {
                lanes.remove(lane);
            }
        }
        progressed |= drainMemory(main, blocked, !refill);
        progressed |= deliverSealedFromMemory(blocked, refill && main.isEmpty());
        return progressed;
    }

    private boolean drainMemory(SpillLane lane, Set<Long> blocked, boolean onlyRedirected) {
        List<Sample> memory = lane.memory();
        List<Sample> rest = new ArrayList<>();
        for (Sample sample : memory) {
            long route = sample.routeId();
            Outcome outcome = blocked.contains(route) ? Outcome.KEPT : sink.drain(sample, onlyRedirected);
            if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                liveSamples.decrementAndGet();
            } else {
                blocked.add(route);
                rest.add(sample);
            }
        }
        if (rest.size() == memory.size()) {
            return false;
        }
        lane.replaceMemory(rest);
        return true;
    }

    private void removeSealedHead(List<Sample> expected) {
        lock.lock();
        try {
            if (sealed.peekFirst() == expected) {
                sealed.pollFirst();
            }
            spaceAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void replaceSealedHead(List<Sample> expected, List<Sample> replacement) {
        lock.lock();
        try {
            if (sealed.peekFirst() == expected) {
                sealed.pollFirst();
                if (!replacement.isEmpty()) {
                    sealed.addFirst(replacement);
                }
            }
            spaceAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void publishUsage() {
        long blocks = main.blocks();
        for (SpillLane lane : lanes.keySet()) {
            blocks += lane.blocks();
        }
        liveBlocks = blocks;
        physicalBytes = store.physicalBytes();
    }

    /** {@code true} se um registro de {@code recordBytes} cabe no teto do nó e no total (D29). */
    private boolean admits(long recordBytes) {
        return SpillSizing.admits(physicalBytes, recordedLiveBytes(), recordBytes, sink.ceilingBytes())
                && sink.totalAllows(recordBytes);
    }

    // ---- leitura e falhas

    /**
     * Lê o próximo bloco em disco da faixa para a cabeça ou, com {@code swept}, para a varredura; numa falha, dá o
     * disco como perdido e devolve {@code false}.
     */
    private boolean pollBlock(SpillLane lane, boolean swept) {
        byte[] bytes;
        SpillBlockCodec.Block block;
        try {
            assertSpillThread();
            bytes = swept ? lane.pollSweep() : lane.pollHead();
            block = SpillBlockCodec.decodeBlock(bytes);
        } catch (IOException | IllegalArgumentException e) {
            fail("ler o spill", e);
            return false;
        }
        unmarkOnDisk(block.samples());
        liveBytes -= bytes.length;
        if (swept) {
            long recordBytes = bytes.length + SpillChunkStore.RECORD_BYTES;
            lane.setSweepHead(block.samples(), block.tsBase(), recordBytes);
            sweptBytes += recordBytes;
        } else {
            lane.setHead(block.samples());
        }
        publishUsage();
        return true;
    }

    /**
     * Falha de I/O (ou defeito inesperado na thread): o spill deixa de gravar e de ler o disco. As amostras em
     * disco são perdidas e reportadas pelas sequências exatas de cada rota; o que está em memória (em mão, regravando,
     * nas caudas e selado) segue na mesma ordem ({@link #drainMemory}). O SEVERE tem taxa limitada.
     */
    private void fail(String operation, Exception cause) {
        logFailure(operation, cause);
        failed = true;
        Map<Long, SequenceRanges> lost = new HashMap<>(onDisk);
        onDisk.clear();
        for (SequenceRanges ranges : lost.values()) {
            liveSamples.addAndGet(-ranges.count());
        }
        for (SpillLane lane : lanes.keySet()) {
            lane.loseDisk();
        }
        main.loseDisk();
        homes.clear();
        laneByNode.clear();
        tailSamples = 0L;
        activeSweeps = 0;
        store.close();
        liveBytes = 0L;
        liveBlocks = 0L;
        sweptBytes = 0L;
        if (!lost.isEmpty()) {
            sink.lost(lost);
        }
        lock.lock();
        try {
            spaceAvailable.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@link #fail} sem deixar a thread do spill morrer em silêncio se o próprio tratamento falhar (por exemplo,
     * no lado do dispatcher, em {@link Sink#lost}): registra em {@code SEVERE} e mantém o spill desligado.
     */
    private void failSafely(String operation, Exception cause) {
        try {
            fail(operation, cause);
        } catch (RuntimeException handling) {
            failed = true;
            handling.addSuppressed(cause);
            LOGGER.log(Level.SEVERE, "NGRRD_CLIENT_SPILL_FAILURE nó=" + nodeId + " falha ao tratar a falha ao "
                    + operation + "; o spill segue desligado", handling);
        }
    }

    private void logFailure(String operation, Exception cause) {
        long now = clock.millis();
        if (lastFailureLogMs != Long.MIN_VALUE && now - lastFailureLogMs < FAILURE_LOG_INTERVAL_MS) {
            suppressedFailureLogs++;
            LOGGER.log(Level.FINE, "Falha repetida no spill de " + nodeId, cause);
            return;
        }
        lastFailureLogMs = now;
        long suppressed = suppressedFailureLogs;
        suppressedFailureLogs = 0;
        LOGGER.log(Level.SEVERE, "NGRRD_CLIENT_SPILL_FAILURE nó=" + nodeId + " falha ao " + operation
                + (suppressed > 0 ? " (" + suppressed + " falha(s) anterior(es) suprimida(s))" : "")
                + "; o disco deixa de ser usado e as admissões do nó passam a bloquear (BLOCK)", cause);
    }

    private void markOnDisk(List<Sample> block) {
        for (Sample sample : block) {
            onDisk.computeIfAbsent(sample.routeId(), ignored -> new SequenceRanges()).add(sample.sequence());
        }
    }

    private void unmarkOnDisk(List<Sample> block) {
        for (Sample sample : block) {
            SequenceRanges ranges = onDisk.get(sample.routeId());
            if (ranges != null) {
                ranges.remove(sample.sequence());
                if (ranges.isEmpty()) {
                    onDisk.remove(sample.routeId());
                }
            }
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Apaga {@code root} recursivamente; ausente é no-op. */
    static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.deleteIfExists(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
                if (exc instanceof NoSuchFileException) {
                    return FileVisitResult.CONTINUE;
                }
                throw exc;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException exc) throws IOException {
                if (exc != null && !(exc instanceof NoSuchFileException)) {
                    throw exc;
                }
                Files.deleteIfExists(directory);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    /** Defeito de concorrência: o disco do spill só pode ser tocado pela thread dele. */
    private void assertSpillThread() {
        if (Thread.currentThread() != thread) {
            threadViolations.incrementAndGet();
            throw new IllegalStateException("disco do spill acessado fora da thread " + thread.getName());
        }
    }

    /**
     * Conjunto de sequências de admissão de uma rota, guardado como faixas {@code [início, fim]} disjuntas. As
     * sequências de uma rota entram e saem do disco quase sempre pelas pontas, então cabem em uma ou duas faixas.
     */
    static final class SequenceRanges {
        private final TreeMap<Long, Long> ranges = new TreeMap<>();
        private long count;

        void add(long seq) {
            Map.Entry<Long, Long> floor = ranges.floorEntry(seq);
            if (floor != null && floor.getValue() >= seq) {
                return;
            }
            long from = seq;
            long to = seq;
            if (floor != null && floor.getValue() == seq - 1) {
                from = floor.getKey();
            }
            Long next = ranges.get(seq + 1);
            if (next != null) {
                to = next;
                ranges.remove(seq + 1);
            }
            ranges.put(from, to);
            count++;
        }

        void remove(long seq) {
            Map.Entry<Long, Long> floor = ranges.floorEntry(seq);
            if (floor == null || floor.getValue() < seq) {
                return;
            }
            long from = floor.getKey();
            long to = floor.getValue();
            ranges.remove(from);
            if (from < seq) {
                ranges.put(from, seq - 1);
            }
            if (seq < to) {
                ranges.put(seq + 1, to);
            }
            count--;
        }

        boolean isEmpty() {
            return ranges.isEmpty();
        }

        long count() {
            return count;
        }

        /** Faixas {@code [início, fim]} em ordem crescente. */
        List<long[]> asList() {
            List<long[]> list = new ArrayList<>(ranges.size());
            for (Map.Entry<Long, Long> entry : ranges.entrySet()) {
                list.add(new long[] {entry.getKey(), entry.getValue()});
            }
            return list;
        }
    }
}
