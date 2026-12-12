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
import dev.nishisan.utils.queue.NQueue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Clock;
import java.time.Duration;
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
 * bloco em mão → segmento em disco → blocos selados em memória → bloco em formação.
 *
 * <p><strong>Thread própria</strong> (M6, D21). O NQueue faz I/O sob {@code synchronized}, então só a thread de
 * plataforma {@code ngrrd-spill-<nó>} abre, grava, lê e fecha os segmentos ({@link Segment} confere isso a cada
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
 * ({@link Sink#redirectedRoutes}), a thread lê o segmento antigo até o fim, entrega as amostras das séries
 * redirecionadas e regrava as demais, na mesma ordem, num segmento novo; os blocos selados durante a rotação vão
 * para a cauda do segmento antigo e também passam por ela. Uma série que teve uma amostra regravada continua sendo
 * regravada até o fim da rotação, para nenhuma amostra dela passar à frente de outra; uma série redirecionada cujo
 * destino está cheio ou parado também é regravada, em vez de prender a rotação, e sai do {@code keptSeries} no fim
 * dela. A rotação só começa se couber a reserva ({@code físico + vivo + 2·L_antigo ≤ teto}), que fica valendo até o
 * fim dela e garante o término (ver {@link #rotateStep}); sem espaço, ela não começa e o reabastecimento normal
 * segue. Fora da rotação, com o nó parado, uma amostra selada de série redirecionada sem nada à frente dela no
 * spill vai direto para o dono novo, em vez de ir para o disco.</p>
 *
 * <p><strong>Teto</strong> (D29). Um bloco de {@code b} bytes só é gravado se
 * {@code físico + vivo + 2b ≤ teto} (do nó e da soma dos spills); senão, fica na memória e o spill é marcado
 * cheio ({@link #isFull()}), e o dispatcher trata o nó como {@code BLOCK}, com um WARN
 * {@code NGRRD_CLIENT_SPILL_FULL} por episódio. Uma falha de I/O ({@link #isFailed()}) também encerra a admissão,
 * com {@code SEVERE}; o que estava em disco é dado como perdido ({@link Sink#lost}) e o que está em memória segue
 * para o reabastecimento.</p>
 *
 * <p><strong>Efêmero</strong> (D13). O diretório do nó é apagado antes de abrir e de novo ao parar; os segmentos
 * usam {@code withFsync(false)} e {@code withShutdownCompaction(false)} (D33).</p>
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
    /**
     * Bytes por registro que o NQueue grava além do bloco (prefixo, cabeçalho e serialização Java do
     * {@code byte[]}), com folga; somados ao bloco na conta do teto, para o uso físico não passar dele.
     */
    static final long RECORD_OVERHEAD_BYTES = 128L;
    /** Folga do custo de cópia de um bloco na rotação sobre o tamanho dele (ver {@link #copyCost}). */
    static final double COPY_FACTOR = 1.1;
    /**
     * Bytes dos arquivos fixos de um segmento NQueue recém-aberto (o {@code queue.meta}, de 38 B no formato atual,
     * e o {@code data.log} vazio), com folga. A rotação soma este custo à reserva ao conferir se começa, porque abre
     * o segmento novo depois dessa conferência (ver {@link #startRotation}).
     */
    static final long NEW_SEGMENT_BYTES = 128L;
    /**
     * Bytes exatos do registro do NQueue de cada bloco além dos bytes do bloco, no formato atual: prefixo de 9 B (MAGIC
     * 4, versão 1, tamanho do cabeçalho 4), cabeçalho de 34 B (índice 8, timestamp 8, tamanho da chave 4 sem chave,
     * contagem de headers 2, tamanho do payload 4, tamanho do nome da classe 2 e {@code "byte[]"} 6) e 27 B da
     * serialização Java do {@code byte[]}. A compactação copia o trecho vivo com esses registros, então a regra do
     * teto (D29) conta o vivo com eles ({@link #recordedLiveBytes}); um teste trava o valor contra o formato real.
     */
    static final long NQUEUE_RECORD_BYTES = 70L;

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
    private final SpillSizing.Disk disk;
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
    /**
     * Parte de {@link #physicalBytes} em cópias de compactação do NQueue, vistas na mesma medição. Confinado à thread
     * do spill.
     */
    private long compactingBytes;
    private volatile long liveBytes;
    /** Blocos vivos em disco, nos dois segmentos (espelho publicado de {@code currentBlocks + rotationTargetBlocks}). */
    private volatile long liveBlocks;
    private final AtomicLong liveSamples = new AtomicLong();
    private final AtomicLong fullEpisodes = new AtomicLong();
    private final AtomicLong rotations = new AtomicLong();
    private final AtomicLong blocksWritten = new AtomicLong();
    private final AtomicLong threadViolations = new AtomicLong();
    /** Reserva da rotação em curso, em bytes ({@code 2 × custo de cópia do que falta regravar}); 0 fora dela. */
    private volatile long rotationReserve;
    private final AtomicLong reserveViolations = new AtomicLong();
    private final AtomicLong reserveChecks = new AtomicLong();
    /** Episódios em que a rotação era desejada e não começou por falta de reserva. */
    private final AtomicLong rotationDeferred = new AtomicLong();
    private volatile long lastRotationMillis = -1L;
    /** Espelho publicado de {@link #rotating} (métricas e testes). */
    private volatile boolean rotatingPublished;

    // ---- confinado à thread do spill
    private Segment current;
    private int currentBlocks;
    private Segment rotationTarget;
    private int rotationTargetBlocks;
    private boolean rotating;
    private final Set<Long> keptSeries = new HashSet<>();
    private final List<Sample> keptForming = new ArrayList<>();
    private List<Sample> inHand;
    private int inHandCursor;
    /** Base de timestamp do bloco em mão (a do bloco de origem, mantida ao regravar o subconjunto dele). */
    private long inHandTsBase;
    /** Custo de cópia reservado para o bloco em mão durante a rotação; 0 fora dela ou com o bloco já regravado. */
    private long inHandReserve;
    /** Bytes vivos no segmento novo da rotação (o resto de {@link #liveBytes} está no segmento antigo). */
    private long targetLiveBytes;
    /** Teto fixado no início da rotação (um recálculo do teto no meio não a invalida). */
    private long rotationCeiling;
    private long rotationStartNanos;
    private long lastReserveLogMs = Long.MIN_VALUE;
    /** A rotação está adiada por falta de reserva (o episódio já foi contado). */
    private boolean rotationDeferring;
    /** Amostras de cada rota à frente dos blocos selados: em disco, em mão ou regravadas na rotação. */
    private final Map<Long, Integer> ahead = new HashMap<>();
    /** Sequências de cada rota gravadas em disco (nos dois segmentos) e ainda não lidas de volta. */
    private final Map<Long, SequenceRanges> onDisk = new HashMap<>();
    private long lastFailureLogMs = Long.MIN_VALUE;
    private long suppressedFailureLogs;
    private int segmentSeq;
    private long lastBlockBytes;
    /** {@code false} só nos testes do invariante da reserva: os segmentos não compactam. */
    private final boolean compaction;

    NodeSpill(String nodeId, Path dir, ReentrantLock lock, Condition spaceAvailable, int batchMaxSamples,
            long batchMaxDelayMs, Clock clock, SpillSizing.Disk disk, Sink sink) {
        this(nodeId, dir, lock, spaceAvailable, batchMaxSamples, batchMaxDelayMs, clock, disk, sink, true);
    }

    NodeSpill(String nodeId, Path dir, ReentrantLock lock, Condition spaceAvailable, int batchMaxSamples,
            long batchMaxDelayMs, Clock clock, SpillSizing.Disk disk, Sink sink, boolean compaction) {
        this.compaction = compaction;
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.dir = Objects.requireNonNull(dir, "dir");
        this.lock = Objects.requireNonNull(lock, "lock");
        this.spaceAvailable = Objects.requireNonNull(spaceAvailable, "spaceAvailable");
        this.work = lock.newCondition();
        this.batchMaxSamples = batchMaxSamples;
        this.batchMaxDelayMs = batchMaxDelayMs;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.disk = Objects.requireNonNull(disk, "disk");
        this.sink = Objects.requireNonNull(sink, "sink");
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

    /** Blocos vivos em disco, nos dois segmentos (gravados menos consumidos). */
    long liveBlocks() {
        return liveBlocks;
    }

    /**
     * Vivo da regra do teto (D29): os bytes vivos mais o registro do NQueue de cada bloco vivo
     * ({@link #NQUEUE_RECORD_BYTES}), que é o tamanho da cópia da compactação.
     */
    long recordedLiveBytes() {
        return liveBytes + NQUEUE_RECORD_BYTES * liveBlocks;
    }

    /** Tamanho físico do diretório do spill na última medição. */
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

    /** Reserva da rotação em curso, em bytes; 0 fora dela. Entra na conta do teto total. */
    long rotationReserve() {
        return rotationReserve;
    }

    /** Violações do invariante da reserva da rotação (sempre 0). */
    long reserveViolations() {
        return reserveViolations.get();
    }

    /**
     * Episódios em que a rotação era desejada e não começou por falta de reserva: conta uma vez por episódio, que
     * termina quando a rotação começa ou deixa de ser desejada.
     */
    long rotationDeferred() {
        return rotationDeferred.get();
    }

    /** Conferências do invariante da reserva feitas até agora. */
    long reserveChecks() {
        return reserveChecks.get();
    }

    /** Há uma rotação em curso. */
    boolean isRotating() {
        return rotatingPublished;
    }

    /** Duração da última rotação concluída, em ms; {@code -1} sem rotação. */
    long lastRotationMillis() {
        return lastRotationMillis;
    }

    /** Chamadas ao NQueue fora da thread do spill (sempre 0; asserção de M6). */
    long threadViolations() {
        return threadViolations.get();
    }

    Thread thread() {
        return thread;
    }

    /** Para a thread, que fecha os segmentos e apaga o diretório; espera até {@code timeoutMs}. */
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
            deleteRecursively(dir);
            current = openSegment();
            measurePhysical();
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
            closeSegments();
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
            // Até dois blocos lidos do segmento antigo por passo, contra no máximo um bloco admitido gravado nele
            // (writeSealed): o segmento antigo perde ao menos um bloco por passo, e a rotação termina mesmo com
            // admissões contínuas.
            progressed |= rotateStep();
            if (rotating) {
                progressed |= rotateStep();
            }
        } else if (refill) {
            // Reabastecer encerra o episódio de rotação adiada (ver rotationDeferred).
            rotationDeferring = false;
            progressed |= refillStep();
        } else if (failed) {
            rotationDeferring = false;
            progressed |= redirectFromMemory();
        } else if (rotationWanted()) {
            progressed |= startRotation();
        } else {
            rotationDeferring = false;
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
        boolean nowFull = rotating ? !rotationAdmits(lastBlockBytes)
                : !SpillSizing.admits(physicalBytes, recordedLiveBytes(), lastBlockBytes, sink.ceilingBytes())
                        || !sink.totalAllows(lastBlockBytes);
        setFull(nowFull);
    }

    private void setFull(boolean nowFull) {
        if (nowFull == full) {
            return;
        }
        full = nowFull;
        if (nowFull) {
            fullEpisodes.incrementAndGet();
            // O vivo da regra do teto (com os registros do NQueue) e a reserva da rotação; vivoDados é só o dado.
            LOGGER.warning("NGRRD_CLIENT_SPILL_FULL nó=" + nodeId + " fisico=" + physicalBytes + " vivo="
                    + recordedLiveBytes() + " vivoDados=" + liveBytes + " reserva=" + currentReserve() + " teto="
                    + sink.ceilingBytes() + " — admissões do nó passam a bloquear (BLOCK)");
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
        boolean headForRefill = refill && !rotating && inHand == null && currentBlocks == 0;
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
        if (current != null && currentBlocks > 0) {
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
     * teve amostra regravada nesta rotação) é regravada no segmento novo. Devolve {@code true} se andou.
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
        inHandReserve = 0L;
        updateReserve();
        return true;
    }

    // ---- rotação

    private boolean rotationWanted() {
        if (failed || current == null || (currentBlocks == 0 && inHand == null)) {
            return false;
        }
        for (Long key : sink.redirectedRoutes()) {
            if (ahead.getOrDefault(key, 0) > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Custo de cópia, na rotação, de {@code bytes} vivos em {@code blocks} blocos. O subconjunto regravado de um bloco
     * mantém a base de timestamp e a ordem do dicionário do bloco de origem e ocupa no máximo {@code 13/12} dele
     * (ver {@link SpillBlockCodec#encode(List, long, List)}); o fator {@value #COPY_FACTOR} cobre isso, e o registro do
     * NQueue soma {@link #RECORD_OVERHEAD_BYTES} por bloco.
     */
    private static long copyCost(long bytes, long blocks) {
        return (long) Math.ceil(bytes * COPY_FACTOR) + RECORD_OVERHEAD_BYTES * blocks;
    }

    /**
     * Reserva da rotação: {@code 2 × (custo de cópia do segmento antigo + do bloco em mão)}. É o {@code 2·L_antigo}
     * do invariante {@code físico + vivo + 2·L_antigo ≤ teto}, em bytes de cópia.
     */
    private long currentReserve() {
        if (!rotating) {
            return 0L;
        }
        return 2L * (copyCost(liveBytes - targetLiveBytes, currentBlocks) + inHandReserve);
    }

    private void updateReserve() {
        rotationReserve = currentReserve();
        rotatingPublished = rotating;
    }

    /**
     * Inicia a rotação só se a reserva couber (D29 aplicado à rotação): {@code físico + vivo + 2·L_antigo ≤ teto},
     * no nó e na soma dos spills, com o vivo contado com os registros do NQueue ({@link #recordedLiveBytes}) e o
     * custo dos arquivos fixos do segmento novo ({@link #NEW_SEGMENT_BYTES}) somado à reserva, já que ele é aberto
     * depois da conferência e a primeira medição da rotação o inclui no físico. Sem espaço, a rotação não começa, as
     * séries redirecionadas seguem pausadas e o reabastecimento normal continua (§5.3.2: "Sem espaço, a rotação
     * espera").
     */
    private boolean startRotation() {
        long handReserve = 0L;
        if (inHand != null) {
            // O bloco em mão já saiu do vivo; a reserva dele é a do resto, na ordem do dicionário de origem.
            byte[] rest = SpillBlockCodec.encode(inHand.subList(inHandCursor, inHand.size()), inHandTsBase, inHand);
            handReserve = copyCost(rest.length, 1);
        }
        long reserve = 2L * (copyCost(liveBytes, currentBlocks) + handReserve);
        // O segmento novo só é aberto depois desta conferência: os arquivos fixos dele já entram na conta aqui.
        long required = reserve + NEW_SEGMENT_BYTES;
        long ceiling = sink.ceilingBytes();
        if (physicalBytes + recordedLiveBytes() + required > ceiling || !sink.totalAllows((required + 1) / 2)) {
            if (!rotationDeferring) {
                rotationDeferring = true;
                rotationDeferred.incrementAndGet();
            }
            return false;
        }
        rotationDeferring = false;
        try {
            rotationTarget = openSegment();
        } catch (IOException e) {
            fail("abrir o segmento de rotação", e);
            return false;
        }
        rotationTargetBlocks = 0;
        targetLiveBytes = 0L;
        rotationCeiling = ceiling;
        rotationStartNanos = System.nanoTime();
        rotating = true;
        inHandReserve = handReserve;
        keptSeries.clear();
        keptForming.clear();
        measurePhysical();
        updateReserve();
        checkReserve();
        return true;
    }

    /**
     * Um passo da rotação (D20, com a reserva que garante o término). Invariante, conferido a cada passo
     * ({@link #checkReserve}): {@code físico + vivo + 2·L_antigo ≤ teto}, onde {@code L_antigo} é o custo de cópia do
     * que falta regravar. Saldo por bloco de {@code b} bytes: ler libera {@code 3b} (o vivo {@code b} e a reserva
     * {@code 2b}, que passa ao bloco em mão até ele terminar), e regravar o subconjunto mantido consome no máximo
     * {@code 2b} (físico e vivo no segmento novo); o saldo é {@code −b} ou melhor, então a regravação sempre cabe e
     * a rotação nunca espera por espaço. Uma admissão durante a rotação vai para a cauda do segmento antigo e paga
     * {@code +4b} (a gravação e a cópia futura; ver {@link #rotationAdmits}), então o segmento antigo encolhe a cada
     * passo; além disso, cada passo lê até dois blocos do antigo e grava nele no máximo um admitido (ver
     * {@link #step}), então o antigo perde ao menos um bloco por passo e a rotação termina mesmo com admissões
     * contínuas. Uma série redirecionada com o destino cheio ou parado é regravada, não espera.
     */
    private boolean rotateStep() {
        if (inHand == null && currentBlocks > 0) {
            pollBlock();
            if (inHand == null) {
                return !rotating;
            }
        }
        if (inHand != null) {
            return processInHand(true);
        }
        // Segmento antigo esgotado: fecha a rotação.
        if (!flushKeptBlock()) {
            return false;
        }
        Segment old = current;
        current = rotationTarget;
        currentBlocks = rotationTargetBlocks;
        rotationTarget = null;
        rotationTargetBlocks = 0;
        publishLiveBlocks();
        targetLiveBytes = 0L;
        rotating = false;
        keptSeries.clear();
        old.close();
        try {
            deleteRecursively(old.dir);
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Falha ao apagar o segmento antigo do spill " + old.dir, e);
        }
        measurePhysical();
        updateReserve();
        lastRotationMillis = (System.nanoTime() - rotationStartNanos) / 1_000_000L;
        rotations.incrementAndGet();
        return true;
    }

    /**
     * Regrava no segmento novo o que foi mantido do bloco em mão, com a base de timestamp do bloco de origem (um
     * bloco regravado por bloco lido). A reserva garante que caiba; se não couber, é um defeito da conta: grava mesmo
     * assim (a rotação não pode parar), conta em {@link #reserveViolations()} e registra em {@code SEVERE}.
     */
    private boolean flushKeptBlock() {
        if (keptForming.isEmpty()) {
            return true;
        }
        if (!rotating || failed) {
            return false;
        }
        byte[] bytes = SpillBlockCodec.encode(keptForming, inHandTsBase, inHand != null ? inHand : keptForming);
        if (!SpillSizing.admits(stablePhysicalBytes(), recordedLiveBytes(), bytes.length + RECORD_OVERHEAD_BYTES,
                rotationCeiling)) {
            reserveViolation("regravação de " + bytes.length + " B não coube");
        }
        try {
            rotationTarget.offer(bytes);
        } catch (IOException e) {
            fail("gravar o segmento de rotação", e);
            return false;
        }
        rotationTargetBlocks++;
        publishLiveBlocks();
        markOnDisk(keptForming);
        liveBytes += bytes.length;
        targetLiveBytes += bytes.length;
        blocksWritten.incrementAndGet();
        sink.blockWritten(bytes.length, keptForming.size());
        keptForming.clear();
        inHandReserve = 0L;
        updateReserve();
        measurePhysical();
        checkReserve();
        return true;
    }

    /**
     * Admissão de um bloco de {@code blockBytes} (com o registro) na cauda do segmento antigo durante a rotação: paga a
     * gravação e a cópia futura, {@code +4b}, para o invariante da reserva continuar valendo. O vivo é o da regra do
     * teto, com os registros do NQueue ({@link #recordedLiveBytes}), como no início da rotação e fora dela: assim o
     * invariante vale com os registros a cada passo, e não só no fim da rotação.
     */
    private boolean rotationAdmits(long blockBytes) {
        long copy = (long) Math.ceil(blockBytes * COPY_FACTOR) + RECORD_OVERHEAD_BYTES;
        // O teto da admissão segue o recálculo, se ele cair; a reserva continua medida contra o teto do início.
        long ceiling = Math.min(rotationCeiling, sink.ceilingBytes());
        return physicalBytes + recordedLiveBytes() + currentReserve() + 2L * blockBytes + 2L * copy <= ceiling
                && sink.totalAllows(blockBytes + copy);
    }

    /**
     * Confere o invariante da reserva ({@code físico + vivo + 2·L_antigo ≤ teto}) durante a rotação, com o vivo da
     * regra do teto ({@link #recordedLiveBytes}) e o físico sem as cópias de compactação
     * ({@link #stablePhysicalBytes}): a cópia do segmento antigo em curso é transitória e coberta pelo próprio
     * {@code 2·L_antigo}.
     */
    private void checkReserve() {
        if (!rotating) {
            return;
        }
        reserveChecks.incrementAndGet();
        long stable = stablePhysicalBytes();
        long recordedLive = recordedLiveBytes();
        if (stable + recordedLive + currentReserve() > rotationCeiling) {
            reserveViolation("físico=" + stable + " compactando=" + compactingBytes + " vivo=" + recordedLive
                    + " vivoDados=" + liveBytes + " reserva=" + currentReserve() + " teto=" + rotationCeiling);
        }
    }

    /**
     * Físico da última medição sem as cópias de compactação que ela mesma viu. A compactação do NQueue roda em outra
     * thread e troca {@code data.log} pela cópia sob o lock da fila, então a cópia pode sumir entre a medição e uma
     * conferência: a conta da reserva usa só o que a medição separou, nunca o estado do diretório lido depois. Com a
     * troca no meio da varredura, o resultado é o físico de antes ou o de depois da compactação, e os dois respeitam o
     * invariante.
     */
    private long stablePhysicalBytes() {
        return physicalBytes - compactingBytes;
    }

    private void reserveViolation(String detail) {
        reserveViolations.incrementAndGet();
        long now = clock.millis();
        if (lastReserveLogMs == Long.MIN_VALUE || now - lastReserveLogMs >= FAILURE_LOG_INTERVAL_MS) {
            lastReserveLogMs = now;
            LOGGER.severe("NGRRD_CLIENT_SPILL_RESERVE_VIOLATION nó=" + nodeId + " " + detail);
        }
    }

    // ---- gravação dos blocos selados

    /**
     * Grava os blocos selados no segmento atual (o antigo, durante a rotação). Com o nó parado, entrega antes as
     * amostras de séries redirecionadas que não têm nada à frente no spill. Num reabastecimento, só grava quando a
     * fila de selados passa da metade ou a cabeça está esperando, porque o reabastecimento consome os selados direto.
     */
    private boolean writeSealed(boolean refill) {
        if (failed || current == null) {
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
            boolean admitted = rotating ? rotationAdmits(bytes.length + RECORD_OVERHEAD_BYTES) : fits(bytes.length);
            if (!admitted) {
                lastBlockBytes = bytes.length + RECORD_OVERHEAD_BYTES;
                setFull(true);
                return progressed;
            }
            try {
                current.offer(bytes);
            } catch (IOException e) {
                fail("gravar o spill", e);
                return progressed;
            }
            currentBlocks++;
            publishLiveBlocks();
            markOnDisk(toWrite);
            liveBytes += bytes.length;
            lastBlockBytes = bytes.length + RECORD_OVERHEAD_BYTES;
            blocksWritten.incrementAndGet();
            for (Sample sample : toWrite) {
                incAhead(sample.routeId(), 1);
            }
            removeSealedHead(toWrite);
            sink.blockWritten(bytes.length, toWrite.size());
            measurePhysical();
            updateReserve();
            checkReserve();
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

    private void publishLiveBlocks() {
        liveBlocks = (long) currentBlocks + rotationTargetBlocks;
    }

    private boolean fits(long bytes) {
        long incoming = bytes + RECORD_OVERHEAD_BYTES;
        return SpillSizing.admits(physicalBytes, recordedLiveBytes(), incoming, sink.ceilingBytes())
                && sink.totalAllows(incoming);
    }

    // ---- leitura e falhas

    /** Lê o próximo bloco do segmento atual; numa falha, dá o disco como perdido e devolve {@code null}. */
    private List<Sample> pollBlock() {
        byte[] bytes;
        SpillBlockCodec.Block block;
        try {
            bytes = current.poll();
            if (bytes == null) {
                throw new IOException("segmento do spill sem o bloco esperado (" + currentBlocks + " pendentes)");
            }
            block = SpillBlockCodec.decodeBlock(bytes);
        } catch (IOException | IllegalArgumentException e) {
            fail("ler o spill", e);
            return null;
        }
        currentBlocks--;
        publishLiveBlocks();
        unmarkOnDisk(block.samples());
        liveBytes -= bytes.length;
        // Em mão antes de medir: o bloco já saiu do disco (onDisk), e um erro na medição não pode deixá-lo fora das
        // duas contas; com ele em mão, fail() o trata como memória e ele segue para o reabastecimento.
        setInHand(block.samples(), block.tsBase());
        if (rotating) {
            // A reserva do bloco passa do segmento antigo para o bloco em mão até ele ser regravado.
            inHandReserve = copyCost(bytes.length, 1);
        }
        updateReserve();
        measurePhysical();
        checkReserve();
        return block.samples();
    }

    /**
     * Falha de I/O (ou defeito inesperado na thread): o spill deixa de gravar e de ler o disco. As amostras em
     * disco (nos dois segmentos) são perdidas e reportadas pelas sequências exatas de cada rota; o que está em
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
        inHandReserve = 0L;
        targetLiveBytes = 0L;
        rotating = false;
        updateReserve();
        currentBlocks = 0;
        rotationTargetBlocks = 0;
        publishLiveBlocks();
        liveBytes = 0L;
        closeSegments();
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

    private void measurePhysical() {
        try {
            SpillSizing.Usage usage = disk.directoryUsage(dir);
            physicalBytes = usage.bytes();
            compactingBytes = usage.compactingBytes();
        } catch (IOException | UncheckedIOException e) {
            LOGGER.log(Level.FINE, "Falha ao medir o diretório do spill " + dir, e);
        }
    }

    private Segment openSegment() throws IOException {
        return new Segment(dir, "seg-" + (segmentSeq++));
    }

    private void closeSegments() {
        if (current != null) {
            current.close();
            current = null;
        }
        if (rotationTarget != null) {
            rotationTarget.close();
            rotationTarget = null;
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

    /** Um segmento do spill: um NQueue de blocos codificados, acessado só pela thread do spill. */
    private final class Segment {
        private final Path dir;
        private final NQueue<byte[]> queue;

        Segment(Path base, String name) throws IOException {
            assertSpillThread();
            this.dir = base.resolve(name);
            Files.createDirectories(base);
            NQueue.Options options = NQueue.Options.defaults()
                    .withFsync(false)
                    .withShutdownCompaction(false);
            if (!compaction) {
                options.withCompactionWasteThreshold(1.0).withCompactionInterval(Duration.ZERO);
            }
            this.queue = NQueue.open(base, name, options);
        }

        void offer(byte[] block) throws IOException {
            assertSpillThread();
            queue.offer(block);
        }

        byte[] poll() throws IOException {
            assertSpillThread();
            return queue.poll().orElse(null);
        }

        void close() {
            assertSpillThread();
            try {
                queue.close();
            } catch (IOException e) {
                LOGGER.log(Level.WARNING, "Falha ao fechar o segmento do spill " + dir, e);
            }
        }

        private void assertSpillThread() {
            if (Thread.currentThread() != thread) {
                threadViolations.incrementAndGet();
                throw new IllegalStateException("NQueue do spill acessado fora da thread " + thread.getName());
            }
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
