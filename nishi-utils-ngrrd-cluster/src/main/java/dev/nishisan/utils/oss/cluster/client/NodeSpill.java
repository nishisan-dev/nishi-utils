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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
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
 * regravada até o fim da rotação, para nenhuma amostra dela passar à frente de outra. Fora da rotação, com o nó
 * parado, uma amostra selada de série redirecionada sem nada à frente dela no spill vai direto para o dono novo,
 * em vez de ir para o disco.</p>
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
    private volatile long liveBytes;
    private final AtomicLong liveSamples = new AtomicLong();
    private final AtomicLong fullEpisodes = new AtomicLong();
    private final AtomicLong rotations = new AtomicLong();
    private final AtomicLong blocksWritten = new AtomicLong();
    private final AtomicLong threadViolations = new AtomicLong();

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
    /** Amostras de cada rota à frente dos blocos selados: em disco, em mão ou regravadas na rotação. */
    private final Map<Long, Integer> ahead = new HashMap<>();
    /** Sequências de cada rota gravadas em disco (nos dois segmentos) e ainda não lidas de volta. */
    private final Map<Long, SequenceRanges> onDisk = new HashMap<>();
    private long lastFailureLogMs = Long.MIN_VALUE;
    private long suppressedFailureLogs;
    private int segmentSeq;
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
            progressed |= rotateStep();
        } else if (refill) {
            progressed |= refillStep();
        } else if (rotationWanted()) {
            progressed |= startRotation();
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
        boolean nowFull = !SpillSizing.admits(physicalBytes, liveBytes, lastBlockBytes, sink.ceilingBytes())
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
            LOGGER.warning("NGRRD_CLIENT_SPILL_FULL nó=" + nodeId + " fisico=" + physicalBytes + " vivo=" + liveBytes
                    + " teto=" + sink.ceilingBytes() + " — admissões do nó passam a bloquear (BLOCK)");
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
            List<Sample> block = pollBlock();
            if (block != null) {
                setInHand(block);
                return true;
            }
            // Falha de leitura: o que estava em memória voltou para a mão (ver fail).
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
        setInHand(block);
        return true;
    }

    private void setInHand(List<Sample> block) {
        inHand = block;
        inHandCursor = 0;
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
                if (!keep(sample)) {
                    return moved;
                }
            } else {
                Outcome outcome = sink.drain(sample, rotation);
                if (outcome == Outcome.WAIT) {
                    return moved;
                }
                if (outcome == Outcome.KEPT) {
                    keptSeries.add(key);
                    if (!keep(sample)) {
                        return moved;
                    }
                } else {
                    decAhead(key, 1);
                    liveSamples.decrementAndGet();
                }
            }
            inHandCursor++;
            moved = true;
        }
        inHand = null;
        inHandCursor = 0;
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

    private boolean startRotation() {
        try {
            rotationTarget = openSegment();
        } catch (IOException e) {
            fail("abrir o segmento de rotação", e);
            return false;
        }
        rotationTargetBlocks = 0;
        rotating = true;
        keptSeries.clear();
        keptForming.clear();
        measurePhysical();
        return true;
    }

    private boolean rotateStep() {
        if (inHand == null && currentBlocks > 0) {
            List<Sample> block = pollBlock();
            if (block == null) {
                return !rotating;
            }
            setInHand(block);
        }
        if (inHand != null) {
            return processInHand(true);
        }
        // Segmento antigo esgotado: fecha a rotação com o resto regravado.
        if (!keptForming.isEmpty() && !flushKept()) {
            return false;
        }
        Segment old = current;
        current = rotationTarget;
        currentBlocks = rotationTargetBlocks;
        rotationTarget = null;
        rotationTargetBlocks = 0;
        rotating = false;
        keptSeries.clear();
        old.close();
        try {
            deleteRecursively(old.dir);
        } catch (IOException e) {
            LOGGER.log(Level.WARNING, "Falha ao apagar o segmento antigo do spill " + old.dir, e);
        }
        measurePhysical();
        rotations.incrementAndGet();
        return true;
    }

    /** Regrava {@code sample} no segmento novo; {@code false} se o bloco regravado não coube (a rotação espera). */
    private boolean keep(Sample sample) {
        if (keptForming.size() >= batchMaxSamples && !flushKept()) {
            return false;
        }
        keptForming.add(sample);
        return true;
    }

    private boolean flushKept() {
        if (!rotating || failed) {
            return false;
        }
        byte[] bytes = SpillBlockCodec.encode(keptForming);
        if (!fits(bytes.length)) {
            lastBlockBytes = bytes.length + RECORD_OVERHEAD_BYTES;
            setFull(true);
            return false;
        }
        try {
            rotationTarget.offer(bytes);
        } catch (IOException e) {
            fail("gravar o segmento de rotação", e);
            return false;
        }
        rotationTargetBlocks++;
        markOnDisk(keptForming);
        liveBytes += bytes.length;
        lastBlockBytes = bytes.length + RECORD_OVERHEAD_BYTES;
        blocksWritten.incrementAndGet();
        sink.blockWritten(bytes.length, keptForming.size());
        keptForming.clear();
        measurePhysical();
        return true;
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
            List<Sample> toWrite = refill ? head : filterRedirected(head);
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
            if (!fits(bytes.length)) {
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
            progressed = true;
        }
    }

    /** Tira do bloco as amostras entregues direto ao dono novo; as que ficam, na ordem, vão para o disco. */
    private List<Sample> filterRedirected(List<Sample> block) {
        List<Sample> kept = null;
        Set<Long> keptHere = null;
        for (int i = 0; i < block.size(); i++) {
            Sample sample = block.get(i);
            long key = sample.routeId();
            boolean mustKeep = ahead.getOrDefault(key, 0) > 0 || (keptHere != null && keptHere.contains(key));
            Outcome outcome = mustKeep ? Outcome.KEPT : sink.drain(sample, true);
            if (outcome == Outcome.DELIVERED || outcome == Outcome.DROPPED) {
                liveSamples.decrementAndGet();
                if (kept == null) {
                    kept = new ArrayList<>(block.subList(0, i));
                }
                continue;
            }
            // KEPT ou WAIT: fica no bloco, e as amostras seguintes da série também.
            if (keptHere == null) {
                keptHere = new HashSet<>();
            }
            keptHere.add(key);
            if (kept != null) {
                kept.add(sample);
            }
        }
        return kept == null ? block : kept;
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

    private boolean fits(long bytes) {
        long incoming = bytes + RECORD_OVERHEAD_BYTES;
        return SpillSizing.admits(physicalBytes, liveBytes, incoming, sink.ceilingBytes())
                && sink.totalAllows(incoming);
    }

    // ---- leitura e falhas

    /** Lê o próximo bloco do segmento atual; numa falha, dá o disco como perdido e devolve {@code null}. */
    private List<Sample> pollBlock() {
        byte[] bytes;
        List<Sample> block;
        try {
            bytes = current.poll();
            if (bytes == null) {
                throw new IOException("segmento do spill sem o bloco esperado (" + currentBlocks + " pendentes)");
            }
            block = SpillBlockCodec.decode(bytes);
        } catch (IOException | IllegalArgumentException e) {
            fail("ler o spill", e);
            return null;
        }
        currentBlocks--;
        unmarkOnDisk(block);
        liveBytes -= bytes.length;
        // Em mão antes de medir: o bloco já saiu do disco (onDisk), e um erro na medição não pode deixá-lo fora das
        // duas contas; com ele em mão, fail() o trata como memória e ele segue para o reabastecimento.
        setInHand(block);
        measurePhysical();
        return block;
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
        inHand = rest.isEmpty() ? null : rest;
        inHandCursor = 0;
        rotating = false;
        currentBlocks = 0;
        rotationTargetBlocks = 0;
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
            physicalBytes = disk.directoryBytes(dir);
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
            this.queue = NQueue.open(base, name, NQueue.Options.defaults()
                    .withFsync(false)
                    .withShutdownCompaction(false));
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
