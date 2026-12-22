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
import java.io.UncheckedIOException;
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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Spill em disco de um nó de destino (política {@code SPILL}, spec 8.16.0, §5.3.2): um FIFO de blocos, na ordem
 * bloco em mão → blocos em disco → blocos selados em memória → bloco em formação.
 *
 * <p><strong>Thread própria</strong> (M6, D21). Só a thread de plataforma {@code ngrrd-spill-<nó>} faz I/O: ela cria,
 * grava, lê e apaga os pedaços do {@link SpillChunkStore} ({@link #assertSpillThread} confere isso a cada
 * chamada). As threads de {@code write()} só põem a amostra no bloco em formação, sob o lock do buffer do nó
 * ({@link #addLocked}); o bloco é selado quando enche ou quando passa {@code batchMaxDelay} da primeira amostra, e
 * vai para uma fila limitada de {@value #SEALED_CAPACITY} blocos selados.</p>
 *
 * <p><strong>Reabastecimento.</strong> Com a memória do nó abaixo de 50% ({@link Sink#refillable}), a
 * cabeça do FIFO volta para a memória pela rota atual de cada série ({@link Sink#drain}); com o disco vazio, os
 * blocos de memória vão direto, sem passar pelo disco. Um destino cheio deixa o resto do bloco em mão, na cabeça.</p>
 *
 * <p><strong>Rotação</strong> (D20). Com o nó parado (memória acima de 50%, que é onde um nó em backoff ou em
 * manutenção para depois do reabastecimento) e amostras em disco de séries que já têm outro dono
 * ({@link Sink#redirectedRoutes}), a thread lê o spill até o fim, entrega as amostras das séries redirecionadas e
 * regrava as demais, na mesma ordem, na frente ({@link SpillLane#appendRewritten}); os blocos selados durante a rotação
 * vão para a cauda e também passam por ela. Uma série que teve uma amostra regravada continua sendo regravada até o
 * fim da rotação, para nenhuma amostra dela passar à frente de outra; uma série redirecionada cujo destino está cheio
 * ou parado também é regravada, em vez de prender a rotação, e sai do {@code keptSeries} no fim dela. Cada pedaço lido
 * é apagado, então a rotação cabe com o spill em qualquer nível. Fora da rotação, com o nó parado, uma amostra selada
 * de série redirecionada sem nada à frente dela no spill vai direto para o dono novo, em vez de ir para o disco.</p>
 *
 * <p><strong>Teto</strong> (D29). Um bloco de {@code b} bytes só é gravado se
 * {@code físico + vivo + 2b ≤ teto} (do nó e da soma dos spills); senão, fica na memória e o spill é marcado
 * cheio ({@link #isFull()}), e o dispatcher trata o nó como {@code BLOCK}, com um WARN
 * {@code NGRRD_CLIENT_SPILL_FULL} por episódio. Uma falha de I/O ({@link #isFailed()}) também encerra a admissão,
 * com {@code SEVERE}; o que estava em disco é dado como perdido ({@link Sink#lost}) e o que está em memória segue
 * para o reabastecimento.</p>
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

        /** Rotas ({@code routeId}) com amostras neste spill que hoje têm outro dono (pausadas no dono novo). */
        Collection<Long> redirectedRoutes();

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
    private final long batchMaxDelayMs;
    private final Clock clock;
    private final Sink sink;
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
    /** Blocos vivos em disco, com os regravados por uma rotação em curso. */
    private volatile long liveBlocks;
    private final AtomicLong liveSamples = new AtomicLong();
    private final AtomicLong fullEpisodes = new AtomicLong();
    private final AtomicLong rotations = new AtomicLong();
    private final AtomicLong blocksWritten = new AtomicLong();
    private final AtomicLong threadViolations = new AtomicLong();
    private final AtomicLong ceilingViolations = new AtomicLong();
    private volatile long lastRotationMillis = -1L;
    /** Espelho publicado de {@link #rotating} (métricas e testes). */
    private volatile boolean rotatingPublished;

    // ---- confinado à thread do spill
    private final SpillChunkStore store;
    private final SpillLane lane;
    private boolean rotating;
    private final Set<Long> keptSeries = new HashSet<>();
    private final List<Sample> keptForming = new ArrayList<>();
    private List<Sample> inHand;
    private int inHandCursor;
    /** Base de timestamp do bloco em mão (a do bloco de origem, mantida ao regravar o subconjunto dele). */
    private long inHandTsBase;
    private long rotationStartNanos;
    private long lastCeilingLogMs = Long.MIN_VALUE;
    /** Maior teto em vigor desde que o spill esteve vazio: um recálculo para baixo não torna excesso o que já entrou. */
    private long admittedCeiling;
    /** Amostras de cada rota à frente dos blocos selados: em disco, em mão ou regravadas na rotação. */
    private final Map<Long, Integer> ahead = new HashMap<>();
    /** Sequências de cada rota gravadas em disco e ainda não lidas de volta. */
    private final Map<Long, SequenceRanges> onDisk = new HashMap<>();
    private long lastFailureLogMs = Long.MIN_VALUE;
    private long suppressedFailureLogs;
    private long lastBlockBytes;

    NodeSpill(String nodeId, Path dir, ReentrantLock lock, Condition spaceAvailable, int batchMaxSamples,
            long batchMaxDelayMs, Clock clock, SpillSizing.Disk disk, Sink sink) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.dir = Objects.requireNonNull(dir, "dir");
        this.lock = Objects.requireNonNull(lock, "lock");
        this.spaceAvailable = Objects.requireNonNull(spaceAvailable, "spaceAvailable");
        this.work = lock.newCondition();
        this.batchMaxSamples = batchMaxSamples;
        this.batchMaxDelayMs = batchMaxDelayMs;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.store = new SpillChunkStore(dir, Objects.requireNonNull(disk, "disk"));
        this.lane = new SpillLane(store, () -> SpillChunkStore.chunkBytes(sink.ceilingBytes()));
        this.thread = Thread.ofPlatform().daemon(true).name("ngrrd-spill-" + nodeId).unstarted(this::run);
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

    /** Amostras ainda nos blocos em memória (em formação e selados, não gravados). */
    long samplesInMemory() {
        lock.lock();
        try {
            long total = forming.size();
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
     * ({@link SpillChunkStore#RECORD_BYTES}), que é o que eles ocupam no disco.
     */
    long recordedLiveBytes() {
        return liveBytes + SpillChunkStore.RECORD_BYTES * liveBlocks;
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

    long rotations() {
        return rotations.get();
    }

    long blocksWritten() {
        return blocksWritten.get();
    }

    /** Vezes em que o uso físico passou do teto (sempre 0). */
    long reserveViolations() {
        return ceilingViolations.get();
    }

    /** Sempre 0: a rotação cabe com o spill em qualquer nível, então nunca é adiada. */
    long rotationDeferred() {
        return 0L;
    }

    /** Pedaços do spill abertos ao mesmo tempo, no máximo até agora. */
    int maxOpenFiles() {
        return store.maxOpenFiles();
    }

    /** Há uma rotação em curso. */
    boolean isRotating() {
        return rotatingPublished;
    }

    /** Duração da última rotação concluída, em ms; {@code -1} sem rotação. */
    long lastRotationMillis() {
        return lastRotationMillis;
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
        boolean progressed = false;
        if (rotating) {
            // Até dois blocos lidos por passo, contra no máximo um bloco admitido gravado na cauda (writeSealed): os
            // não lidos perdem ao menos um bloco por passo, e a rotação termina mesmo com admissões contínuas.
            progressed |= rotateStep();
            if (rotating) {
                progressed |= rotateStep();
            }
        } else if (refill) {
            progressed |= refillStep();
        } else if (failed) {
            progressed |= redirectFromMemory();
        } else if (rotationWanted()) {
            startRotation();
            progressed = true;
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
            long waitMs = liveSamples.get() > 0 ? Math.max(1L, Math.min(batchMaxDelayMs, BUSY_WAIT_MS)) : IDLE_WAIT_MS;
            work.await(waitMs, TimeUnit.MILLISECONDS);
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
        boolean headForRefill = refill && !rotating && inHand == null && lane.blocks() == 0;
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

    // ---- reabastecimento

    private boolean refillStep() {
        if (inHand == null && !takeHead()) {
            return false;
        }
        return processInHand(false);
    }

    /** Põe em mão a cabeça do FIFO: o próximo bloco do disco ou, com o disco vazio, o primeiro selado. */
    private boolean takeHead() {
        if (lane.blocks() > 0) {
            // pollBlock põe o bloco em mão; numa falha de leitura, o que estava em memória volta para a mão.
            pollBlock();
            return inHand != null;
        }
        List<Sample> block;
        lock.lock();
        try {
            block = sealed.pollFirst();
            if (block != null) {
                spaceAvailable.signalAll();
            }
        } finally {
            lock.unlock();
        }
        if (block == null) {
            return false;
        }
        for (Sample sample : block) {
            incAhead(sample.routeId(), 1);
        }
        setInHand(block, block.get(0).write().tsEpochMs());
        return true;
    }

    private void setInHand(List<Sample> block, long tsBase) {
        inHand = block;
        inHandCursor = 0;
        inHandTsBase = tsBase;
    }

    /**
     * Entrega as amostras em mão a partir do cursor. Na rotação ({@code rotation}), uma série deste nó (ou que já
     * teve amostra regravada nesta rotação) é regravada na frente. Devolve {@code true} se andou.
     */
    private boolean processInHand(boolean rotation) {
        boolean moved = false;
        while (inHandCursor < inHand.size()) {
            Sample sample = inHand.get(inHandCursor);
            long key = sample.routeId();
            if (rotation && keptSeries.contains(key)) {
                keptForming.add(sample);
            } else {
                Outcome outcome = sink.drain(sample, rotation);
                if (outcome == Outcome.WAIT && !rotation) {
                    return moved;
                }
                if (outcome == Outcome.KEPT || outcome == Outcome.WAIT) {
                    // Na rotação, um destino cheio ou parado (WAIT) não a prende: a série é regravada como as deste
                    // nó, pela mesma regra de ordem, e sai do keptSeries no fim da rotação.
                    keptSeries.add(key);
                    keptForming.add(sample);
                } else {
                    decAhead(key, 1);
                    liveSamples.decrementAndGet();
                }
            }
            inHandCursor++;
            moved = true;
        }
        if (rotation && !flushKeptBlock()) {
            return moved;
        }
        inHand = null;
        inHandCursor = 0;
        return true;
    }

    // ---- rotação

    private boolean rotationWanted() {
        if (failed || (lane.blocks() == 0 && inHand == null)) {
            return false;
        }
        for (Long key : sink.redirectedRoutes()) {
            if (ahead.getOrDefault(key, 0) > 0) {
                return true;
            }
        }
        return false;
    }

    private void startRotation() {
        rotationStartNanos = System.nanoTime();
        rotating = true;
        rotatingPublished = true;
        keptSeries.clear();
        keptForming.clear();
    }

    /**
     * Um passo da rotação (D20): lê um bloco, entrega o que anda e regrava o resto na frente. Cada passada lê até dois
     * blocos e grava na cauda no máximo um admitido (ver {@link #step}), então os não lidos perdem ao menos um bloco
     * por passada e a rotação termina mesmo com admissões contínuas. Uma série redirecionada com o destino cheio ou
     * parado é regravada, não espera.
     */
    private boolean rotateStep() {
        if (inHand == null && lane.unreadBlocks() > 0) {
            pollBlock();
            if (inHand == null) {
                return !rotating;
            }
        }
        if (inHand != null) {
            return processInHand(true);
        }
        // Tudo lido: fecha a rotação.
        lane.restoreRewritten();
        rotating = false;
        rotatingPublished = false;
        keptSeries.clear();
        lastRotationMillis = (System.nanoTime() - rotationStartNanos) / 1_000_000L;
        rotations.incrementAndGet();
        return true;
    }

    /**
     * Regrava o que foi mantido do bloco em mão, com a base de timestamp do bloco de origem (um bloco regravado por
     * bloco lido).
     */
    private boolean flushKeptBlock() {
        if (keptForming.isEmpty()) {
            return true;
        }
        if (!rotating || failed) {
            return false;
        }
        byte[] bytes = SpillBlockCodec.encode(keptForming, inHandTsBase, inHand);
        try {
            assertSpillThread();
            lane.appendRewritten(bytes);
        } catch (IOException e) {
            fail("regravar um bloco do spill", e);
            return false;
        }
        recordWritten(bytes, keptForming);
        keptForming.clear();
        return true;
    }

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
     * Confere o uso físico com o teto a cada gravação. A admissão deixa o vivo em até metade do teto; regravar só soma
     * a ele a parte já lida dos pedaços, então o teto nunca é alcançado: passar dele é um defeito da conta.
     */
    private void checkCeiling() {
        long ceiling = sink.ceilingBytes();
        admittedCeiling = lane.blocks() > 1 ? Math.max(admittedCeiling, ceiling) : ceiling;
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

    // ---- gravação dos blocos selados

    /**
     * Grava os blocos selados na cauda. Com o nó parado, entrega antes as amostras de séries redirecionadas que não
     * têm nada à frente no spill. Num reabastecimento, só grava quando a
     * fila de selados passa da metade ou a cabeça está esperando, porque o reabastecimento consome os selados direto.
     */
    private boolean writeSealed(boolean refill) {
        if (failed) {
            return false;
        }
        boolean progressed = false;
        for (;;) {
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
            if (refill && !rotating && inHand == null && sealedCount < SEALED_CAPACITY / 2) {
                return progressed;
            }
            List<Sample> toWrite = refill ? head : filterRedirected(head, new HashSet<>());
            if (toWrite.isEmpty()) {
                removeSealedHead(head);
                progressed = true;
                continue;
            }
            if (toWrite != head) {
                replaceSealedHead(head, toWrite);
                progressed = true;
            }
            byte[] bytes = SpillBlockCodec.encode(toWrite);
            lastBlockBytes = bytes.length + SpillChunkStore.RECORD_BYTES;
            if (!admits(lastBlockBytes)) {
                setFull(true);
                return progressed;
            }
            try {
                assertSpillThread();
                lane.append(bytes);
            } catch (IOException e) {
                fail("gravar o spill", e);
                return progressed;
            }
            for (Sample sample : toWrite) {
                incAhead(sample.routeId(), 1);
            }
            removeSealedHead(toWrite);
            recordWritten(bytes, toWrite);
            progressed = true;
            if (rotating) {
                // Um bloco admitido por passo durante a rotação (ver step); o resto espera na fila de selados.
                return true;
            }
        }
    }

    /** Tira do bloco as amostras entregues direto ao dono novo; as que ficam, na ordem, vão para o disco. */
    private List<Sample> filterRedirected(List<Sample> block, Set<Long> keptHere) {
        List<Sample> kept = null;
        for (int i = 0; i < block.size(); i++) {
            Sample sample = block.get(i);
            long key = sample.routeId();
            boolean mustKeep = ahead.getOrDefault(key, 0) > 0 || keptHere.contains(key);
            Outcome outcome = mustKeep ? Outcome.KEPT : sink.drain(sample, true);
            if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                liveSamples.decrementAndGet();
                if (kept == null) {
                    kept = new ArrayList<>(block.subList(0, i));
                }
                continue;
            }
            // KEPT ou WAIT: fica no bloco, e as amostras seguintes da série também.
            keptHere.add(key);
            if (kept != null) {
                kept.add(sample);
            }
        }
        return kept == null ? block : kept;
    }

    /**
     * Spill em falha com o nó parado (R1): o disco não é mais usado, mas o que está em memória (em mão e selado)
     * continua indo para o dono novo das séries redirecionadas, como no {@code BLOCK} puro, em que a série seguiria
     * com o backlog. Mesma regra de ordem do filtro de gravação: uma amostra de série redirecionada só sai se nenhuma
     * outra da mesma série ficou à frente dela (em mão ou num bloco anterior); as que ficam, e as seguintes da série,
     * esperam o reabastecimento. Devolve {@code true} se entregou algo.
     */
    private boolean redirectFromMemory() {
        if (sink.redirectedRoutes().isEmpty()) {
            return false;
        }
        boolean progressed = false;
        Set<Long> blocked = new HashSet<>();
        if (inHand != null) {
            List<Sample> rest = new ArrayList<>();
            boolean changed = false;
            for (int i = inHandCursor; i < inHand.size(); i++) {
                Sample sample = inHand.get(i);
                long key = sample.routeId();
                Outcome outcome = blocked.contains(key) ? Outcome.KEPT : sink.drain(sample, true);
                if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                    decAhead(key, 1);
                    liveSamples.decrementAndGet();
                    changed = true;
                } else {
                    blocked.add(key);
                    rest.add(sample);
                }
            }
            if (changed) {
                progressed = true;
                if (rest.isEmpty()) {
                    inHand = null;
                    inHandCursor = 0;
                } else {
                    setInHand(rest, inHandTsBase);
                }
            }
        }
        List<List<Sample>> snapshot;
        lock.lock();
        try {
            snapshot = new ArrayList<>(sealed);
        } finally {
            lock.unlock();
        }
        Map<List<Sample>, List<Sample>> replaced = new IdentityHashMap<>();
        for (List<Sample> block : snapshot) {
            List<Sample> kept = filterRedirected(block, blocked);
            if (kept != block) {
                replaced.put(block, kept);
            }
        }
        if (!replaced.isEmpty()) {
            progressed = true;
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
        }
        return progressed;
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
                sealed.addFirst(replacement);
            }
        } finally {
            lock.unlock();
        }
    }

    private void publishUsage() {
        liveBlocks = lane.blocks();
        physicalBytes = store.physicalBytes();
    }

    /** {@code true} se um registro de {@code recordBytes} cabe no teto do nó e no total (D29). */
    private boolean admits(long recordBytes) {
        return SpillSizing.admits(physicalBytes, recordedLiveBytes(), recordBytes, sink.ceilingBytes())
                && sink.totalAllows(recordBytes);
    }

    // ---- leitura e falhas

    /** Lê o próximo bloco do disco; numa falha, dá o disco como perdido e devolve {@code null}. */
    private List<Sample> pollBlock() {
        byte[] bytes;
        SpillBlockCodec.Block block;
        try {
            assertSpillThread();
            bytes = lane.poll();
            block = SpillBlockCodec.decodeBlock(bytes);
        } catch (IOException | IllegalArgumentException e) {
            fail("ler o spill", e);
            return null;
        }
        unmarkOnDisk(block.samples());
        liveBytes -= bytes.length;
        setInHand(block.samples(), block.tsBase());
        publishUsage();
        return block.samples();
    }

    /**
     * Falha de I/O (ou defeito inesperado na thread): o spill deixa de gravar e de ler o disco. As amostras em
     * disco são perdidas e reportadas pelas sequências exatas de cada rota; o que está em
     * memória (em mão, regravando e selado) segue para o reabastecimento. O SEVERE tem taxa limitada.
     */
    private void fail(String operation, Exception cause) {
        logFailure(operation, cause);
        failed = true;
        List<Sample> rest = new ArrayList<>(keptForming);
        if (inHand != null) {
            rest.addAll(inHand.subList(inHandCursor, inHand.size()));
        }
        Map<Long, SequenceRanges> lost = new HashMap<>(onDisk);
        onDisk.clear();
        for (Map.Entry<Long, SequenceRanges> entry : lost.entrySet()) {
            long count = entry.getValue().count();
            decAhead(entry.getKey(), (int) Math.min(Integer.MAX_VALUE, count));
            liveSamples.addAndGet(-count);
        }
        keptForming.clear();
        keptSeries.clear();
        if (rest.isEmpty()) {
            inHand = null;
        } else {
            setInHand(rest, inHandTsBase);
        }
        inHandCursor = 0;
        rotating = false;
        rotatingPublished = false;
        lane.clear();
        store.close();
        liveBytes = 0L;
        liveBlocks = 0L;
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

    private void incAhead(long key, int count) {
        ahead.merge(key, count, Integer::sum);
    }

    private void decAhead(long key, int count) {
        ahead.computeIfPresent(key, (ignored, value) -> value - count <= 0 ? null : value - count);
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
