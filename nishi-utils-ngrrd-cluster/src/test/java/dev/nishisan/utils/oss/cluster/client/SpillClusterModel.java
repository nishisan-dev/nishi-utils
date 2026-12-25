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
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.IntUnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Modelo do cluster visto por um {@link NodeSpill}: faz o papel do dispatcher, com as decisões do {@code SpillSink}
 * (espaço do dono, metade da memória de A para reabastecer e, em {@link #redirectedRoutes}, as rotas de outro dono e as
 * que saíram do mapa). As séries x saíram do nó A (o do spill) para o nó B logo depois da carga, y continua em A, e
 * cada nó tem uma memória com capacidade. A rota 0 é y; as demais são x.
 *
 * <p>A unidade de tempo é a passada da thread do spill ({@code afterProgress}, chamada uma vez por passada): em cada
 * uma o relógio anda 1 ms e cada nó no ar absorve um lote a cada {@code period} passadas. Depois da carga, tudo roda
 * na própria thread do spill, sem espera entre as passadas, então nem a sequência de decisões nem o fim da execução
 * dependem do ritmo da máquina. O modelo não reproduz a pausa de x no dono novo (ver
 * {@code WriteDispatcher#releaseStuckSpillPauses}): um nó no ar absorve qualquer amostra da memória dele.</p>
 *
 * <p>Toda execução confere, por sequência, que cada rota sai em ordem, que entregues, descartadas pela troca de
 * geração, perdidas e ainda no spill somam as admitidas, e que o uso do spill cabe no teto. O diretório é percorrido
 * logo depois de toda gravação que pode levar o uso a um novo máximo, então o pico real é visto no disco, e não só na
 * conta do spill. As duas medidas também têm de bater a cada {@value #DISK_CHECK_STEPS} passadas e no fim.</p>
 *
 * <p>Com um {@link SharedTotal}, vários modelos dividem um teto total e avançam uma passada cada um por vez.</p>
 */
final class SpillClusterModel implements NodeSpill.Sink {

    static final int BATCH = 10;
    /** Passadas sem gravação que dão o trabalho pendente por terminado, depois do objetivo. */
    private static final long QUIET_STEPS = 50L;
    /** Passadas entre duas conferências de que o uso contado é igual ao do diretório. */
    private static final long DISK_CHECK_STEPS = 500L;
    private static final long REAL_WAIT_SECONDS = 60L;
    /** Folga para o maior registro dos cenários, que é o que um pedaço pode passar do tamanho dele. */
    static final long MAX_RECORD_BYTES = 1_024L;

    final ModelNode nodeA = new ModelNode("storage-a");
    final ModelNode nodeB = new ModelNode("storage-b");
    final ModelNode nodeC = new ModelNode("storage-c");
    /** Todos os nós; um cenário pode acrescentar destinos. */
    final List<ModelNode> nodes = new ArrayList<>(List.of(nodeA, nodeB, nodeC));
    final StepClock clock = new StepClock();
    final FaultyDisk disk = new FaultyDisk();
    final CountDownLatch finished = new CountDownLatch(1);
    /** Todas as rotas, pelo id; {@link #current} tem a atual de cada série. */
    final List<Route> routes = new ArrayList<>();
    final List<Route> current = new ArrayList<>();
    final int dataBlocks;
    /** Amostras por bloco cheio ({@code batchMaxSamples}). */
    int batch = BATCH;
    private final double redirectedShare;
    long stepBudget = 40_000L;
    Runnable onStep = () -> { };
    long ceiling = 8L << 20;
    private double fill;
    /** Na carga, reparte as amostras por igual entre todas as séries, y inclusive. */
    boolean spreadLoad;
    /** Na carga, a série de cada amostra, pela posição dela; {@code null} para a repartição normal. */
    IntUnaryOperator loadPlan;
    private int loaded;
    String dataSource = "in";
    /** Começo da geração de cada série, que ocupa uma vez o dicionário de cada bloco com amostra dela. */
    String generationPrefix = "g-";
    int admissionsLeft;
    private double admissionShare;
    private int admissionPeriod = 1;

    /** Recusas ao acaso, uma em quatro: o espaço de um dono muda entre duas entregas da mesma passada. */
    Random refusals;

    volatile boolean held = true;
    volatile long steps;
    long ownDelivered;
    long redirectedDelivered;
    long orderViolations;
    long lostSamples;
    long liveAtEnd;
    boolean failedSpill;
    String usageAtLoad;
    volatile Report report;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition spaceAvailable = lock.newCondition();
    private volatile NodeSpill spill;
    private Path dir;
    private BooleanSupplier goal;
    /** Teto total dividido com outros modelos, ou {@code null}. */
    private SharedTotal total;
    private final Semaphore turn = new Semaphore(0);
    private boolean inTurn;
    /** Maior uso do disco, medido no diretório depois das gravações. */
    long maxOnDisk;
    /** Maior uso contado pelo spill no fim de uma passada. */
    long maxCounted;
    /** Maior diferença entre o uso contado pelo spill e o do diretório, sem falha simulada. */
    long maxMiscount;
    /** Maior diferença entre o uso físico e o vivo com os cabeçalhos: o que já foi lido e ainda ocupa o disco. */
    long maxWaste;
    long maxInMemory;
    int maxOpenFiles;
    int maxLanes;
    private double redirectedCredit;
    private int nextRedirected;
    private long samplesWritten;
    private long ownStall;
    private long maxOwnStall;
    private long ownDeliveredAtStepStart;
    private boolean roomAtStepStart;
    private long goalStep = -1L;
    private long writtenAtLastStep;
    private long quietSteps;

    SpillClusterModel(int dataBlocks, double redirectedShare, int redirectedSeries) {
        this.dataBlocks = dataBlocks;
        this.redirectedShare = redirectedShare;
        for (int i = 0; i <= redirectedSeries; i++) {
            Route route = new Route(i, i == 0 ? "y" : "x" + i, i == 0 ? nodeA : nodeB);
            routes.add(route);
            current.add(route);
        }
        // A primeira amostra é de x: ela fica na cabeça do FIFO.
        this.redirectedCredit = redirectedShare == 0.0 ? 0.0 : 1.0 - redirectedShare;
    }

    /** Carrega até o uso do teto ({@code físico + vivo}) chegar a {@code targetFill}, ou até o spill encher. */
    void fillTo(long targetCeiling, double targetFill) {
        this.ceiling = targetCeiling;
        this.fill = targetFill;
    }

    boolean filled() {
        return fill > 0.0 && (spill.isFull()
                || spill.physicalBytes() + spill.recordedLiveBytes() >= fill * ceiling);
    }

    /** Admite {@code blocks} blocos, um a cada {@code period} passadas, com {@code share} de x. */
    void admit(double share, int period, int blocks) {
        this.admissionShare = share;
        this.admissionPeriod = period;
        this.admissionsLeft = blocks;
    }

    private Sample nextLoaded() {
        if (loadPlan != null) {
            return admitted(current.get(loadPlan.applyAsInt(loaded++)));
        }
        if (spreadLoad) {
            nextRedirected = (nextRedirected + 1) % current.size();
            return admitted(current.get(nextRedirected));
        }
        return nextSample(redirectedShare);
    }

    /** Próxima amostra, com x na fração pedida e espalhada por igual entre as séries x. */
    private Sample nextSample(double share) {
        redirectedCredit += share;
        if (redirectedCredit < 1.0 - 1e-9) {
            return admitted(current.get(0));
        }
        redirectedCredit -= 1.0;
        nextRedirected = nextRedirected % (current.size() - 1) + 1;
        return admitted(current.get(nextRedirected));
    }

    private Sample admitted(Route route) {
        int seq = route.admitted++;
        route.admittedAt.add(steps);
        route.pending++;
        return new Sample(new SeriesWrite(route.key, dataSource, 1_000L + seq, seq, generationPrefix + route.id), 0L,
                route.id, seq);
    }

    /** Há varredura em curso; só para quem roda na thread do spill ou depois do fim. */
    boolean sweeping() {
        return spill.isSweeping();
    }

    long ownPending() {
        return pending(true);
    }

    long redirectedPending() {
        return pending(false);
    }

    long pending() {
        long total = 0L;
        for (Route route : routes) {
            total += route.pending;
        }
        return total;
    }

    private long pending(boolean own) {
        long total = 0L;
        for (Route route : routes) {
            if (!route.detached && (route.owner == nodeA) == own) {
                total += route.pending;
            }
        }
        return total;
    }

    Route currentRoute(Random random) {
        return current.get(random.nextInt(current.size()));
    }

    /** Geração nova da série, no nó A; as amostras da antiga no spill passam a ser descartadas. */
    void replaceGeneration(int index) {
        Route old = current.get(index);
        old.detached = true;
        Route fresh = new Route(routes.size(), old.key, nodeA);
        routes.add(fresh);
        current.set(index, fresh);
    }

    @Override
    public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
        if (held) {
            return onlyRedirected ? NodeSpill.Outcome.KEPT : NodeSpill.Outcome.WAIT;
        }
        Route route = routes.get((int) sample.routeId());
        int seq = (int) sample.sequence();
        if (route.detached) {
            route.dropped.set(seq);
            route.pending--;
            return NodeSpill.Outcome.DROPPED;
        }
        if (onlyRedirected && route.owner == nodeA) {
            return NodeSpill.Outcome.KEPT;
        }
        if (!route.owner.hasRoom() || (refusals != null && refusals.nextInt(4) == 0)) {
            return NodeSpill.Outcome.WAIT;
        }
        route.owner.memory++;
        route.owner.received++;
        route.owner.maxWait = Math.max(route.owner.maxWait,
                steps - Math.max(route.owner.liveSince, route.admittedAt.get(seq)));
        // Em ordem e sem pular ninguém que ainda esteja no spill: o que falta entre as duas só pode ser perda.
        if (seq <= route.lastDelivered || route.lost.get(seq)
                || route.lost.get(route.lastDelivered + 1, seq).cardinality() != seq - route.lastDelivered - 1) {
            orderViolations++;
        }
        route.lastDelivered = seq;
        route.delivered.set(seq);
        route.pending--;
        if (route.owner == nodeA) {
            ownDelivered++;
        } else {
            redirectedDelivered++;
        }
        return NodeSpill.Outcome.DELIVERED;
    }

    @Override
    public boolean refillable() {
        return !held && nodeA.memory * 2 < nodeA.capacity;
    }

    @Override
    public String destination(long routeId) {
        Route route = routes.get((int) routeId);
        // Na carga, todas as séries ainda são de A.
        return held ? nodeA.name : route.detached ? null : route.owner.name;
    }

    /** Parado no modelo: fora do ar, com ao menos um lote esperando, ou na metade parada de {@code flapPeriod}. */
    @Override
    public boolean stalled(String node) {
        for (ModelNode candidate : nodes) {
            if (candidate.name.equals(node)) {
                return candidate.flapPeriod > 0 ? steps % candidate.flapPeriod < candidate.flapPeriod / 2
                        : candidate.stopped && candidate.memory >= BATCH;
            }
        }
        return false;
    }

    @Override
    public Collection<Long> redirectedRoutes() {
        List<Long> ids = new ArrayList<>();
        if (!held) {
            for (Route route : routes) {
                if (route.pending > 0 && (route.detached || route.owner != nodeA)) {
                    ids.add((long) route.id);
                }
            }
        }
        return ids;
    }

    @Override
    public void lost(Map<Long, NodeSpill.SequenceRanges> lostByRoute) {
        for (Map.Entry<Long, NodeSpill.SequenceRanges> entry : lostByRoute.entrySet()) {
            Route route = routes.get(entry.getKey().intValue());
            for (long[] range : entry.getValue().asList()) {
                route.lost.set((int) range[0], (int) range[1] + 1);
                route.pending -= range[1] - range[0] + 1;
                lostSamples += range[1] - range[0] + 1;
            }
        }
    }

    @Override
    public long ceilingBytes() {
        return ceiling;
    }

    @Override
    public boolean totalAllows(long incomingBytes) {
        return total == null || total.allows(incomingBytes);
    }

    @Override
    public void blockWritten(long bytes, long samples) {
        samplesWritten += samples;
        // O uso publicado ainda não tem este bloco e pode ter um pedaço já apagado: na dúvida, percorre o diretório.
        if (!held && spill.physicalBytes() + bytes + SpillChunkStore.RECORD_BYTES > maxOnDisk) {
            maxOnDisk = Math.max(maxOnDisk, onDisk());
        }
    }

    @Override
    public void afterProgress() {
        if (held) {
            return;
        }
        if (total != null && !inTurn) {
            awaitTurn();
            inTurn = true;
        }
        // Com o spill vazio, uma passada da thread dele não faz nada: o modelo avança sozinho até a próxima admissão.
        do {
            advance();
        } while (!held && spill.liveSamples() == 0L);
        if (total != null) {
            total.endTurn(this);
        }
    }

    /** Espera a vez no {@link SharedTotal}. */
    private void awaitTurn() {
        try {
            if (!turn.tryAcquire(REAL_WAIT_SECONDS, TimeUnit.SECONDS)) {
                throw new IllegalStateException("rodízio dos modelos parado na passada " + steps);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("rodízio dos modelos interrompido", e);
        }
    }

    private void advance() {
        steps++;
        clock.millis.incrementAndGet();
        boolean starved = roomAtStepStart && ownPending() > 0L && ownDelivered == ownDeliveredAtStepStart;
        ownStall = starved ? ownStall + 1L : 0L;
        maxOwnStall = Math.max(maxOwnStall, ownStall);
        onStep.run();
        for (ModelNode node : nodes) {
            node.absorb(steps);
        }
        measure();
        admitScheduled();
        roomAtStepStart = refillable();
        ownDeliveredAtStepStart = ownDelivered;
        failedSpill = spill.isFailed();
        finishIfDone();
    }

    private void measure() {
        maxCounted = Math.max(maxCounted, spill.physicalBytes());
        if (steps == 1L || steps % DISK_CHECK_STEPS == 0L) {
            checkDisk();
        }
        maxWaste = Math.max(maxWaste, spill.physicalBytes() - spill.recordedLiveBytes());
        maxInMemory = Math.max(maxInMemory, spill.samplesInMemory());
        maxLanes = Math.max(maxLanes, spill.laneCount());
        maxOpenFiles = Math.max(maxOpenFiles, spill.maxOpenFiles());
    }

    /** Uma falha simulada pode deixar o arquivo menor do que o contado; o uso real entra no máximo de todo jeito. */
    private void checkDisk() {
        long onDisk = onDisk();
        maxOnDisk = Math.max(maxOnDisk, onDisk);
        if (disk.applied == 0) {
            maxMiscount = Math.max(maxMiscount, Math.abs(onDisk - spill.physicalBytes()));
        }
    }

    private long onDisk() {
        try {
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void finishIfDone() {
        if (goalStep < 0L && goal.getAsBoolean()) {
            goalStep = steps;
        }
        quietSteps = samplesWritten == writtenAtLastStep ? quietSteps + 1L : 0L;
        writtenAtLastStep = samplesWritten;
        boolean settled = goalStep >= 0L && quietSteps >= QUIET_STEPS;
        if (!settled && steps < stepBudget) {
            return;
        }
        long dataSamples = 0L;
        for (Route route : routes) {
            dataSamples += route.admitted;
        }
        report = new Report(goalStep >= 0L, steps, goalStep, dataSamples, samplesWritten, spill.blocksWritten(),
                ownDelivered, ownPending(), redirectedDelivered, redirectedPending(), maxOwnStall,
                spill.sweeps(), usageAtLoad);
        checkDisk();
        liveAtEnd = spill.liveSamples();
        held = true;
        finished.countDown();
    }

    private void admitScheduled() {
        if (admissionsLeft == 0 || steps % admissionPeriod != 0) {
            return;
        }
        lock.lock();
        try {
            if (spill.acceptsLocked()) {
                for (int i = 0; i < batch; i++) {
                    spill.addLocked(nextSample(admissionShare));
                }
                admissionsLeft--;
            }
        } finally {
            lock.unlock();
        }
    }

    /** Admite {@code samples} amostras das rotas dadas, em rodízio, se ainda têm algo no spill. */
    void admitFrom(List<Integer> routeIds, int samples) {
        lock.lock();
        try {
            for (int i = 0; i < samples && spill.acceptsLocked(); i++) {
                Route route = routes.get(routeIds.get(i % routeIds.size()));
                if (route.pending > 0) {
                    spill.addLocked(admitted(route));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Admite até {@code samples} amostras de séries ao acaso; sem nada no spill e com outro dono, não passa por ele. */
    void admitRandom(Random random, int samples) {
        lock.lock();
        try {
            for (int i = 0; i < samples && spill.acceptsLocked(); i++) {
                Route route = currentRoute(random);
                if (route.owner == nodeA || route.pending > 0) {
                    spill.addLocked(admitted(route));
                }
            }
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ execução

    /**
     * Carrega o spill com os destinos segurados, solta o modelo e espera {@code goal} (mais o fim das gravações que
     * ele deixou em curso) ou o orçamento de passadas.
     */
    Report run(Path root, BooleanSupplier targetGoal) throws Exception {
        goal = targetGoal;
        dir = root.resolve("spill-" + System.nanoTime());
        // Sem espera entre as passadas depois da carga; nela, quem dirige é a thread do teste.
        spill = new NodeSpill(nodeA.name, dir, lock, spaceAvailable, batch, 1L, clock, disk, this,
                waitMs -> held ? waitMs : 0L);
        spill.start();
        try {
            load();
            if (total != null) {
                total.awaitLoaded();
            }
            lock.lock();
            try {
                held = false;
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }
            assertTrue(finished.await(REAL_WAIT_SECONDS, TimeUnit.SECONDS), "modelo sem fim: passadas="
                    + steps);
            assertEquals(0L, orderViolations, "ordem por série violada: " + report);
            assertEquals(0L, spill.ceilingViolations(), "conta do teto violada: " + report);
            assertTrue(maxOnDisk <= ceiling, "maior uso do disco: " + maxOnDisk + " " + report);
            assertTrue(maxCounted <= ceiling, "maior uso contado: " + maxCounted + " " + report);
            assertEquals(0L, maxMiscount, "uso contado diferente do diretório: " + report);
            assertAccounted();
            if (report.goalReached() && pending() == 0L) {
                assertFalse(spill.isSweeping(), "varredura aberta com o spill vazio: " + report);
            }
            return report;
        } finally {
            spill.stop(5_000L);
        }
    }

    /** Entregues, descartadas, perdidas e vivas são disjuntas e somam as admitidas. */
    private void assertAccounted() {
        long pending = 0L;
        for (Route route : routes) {
            assertFalse(route.delivered.intersects(route.lost) || route.delivered.intersects(route.dropped)
                    || route.lost.intersects(route.dropped), "dois desfechos, rota " + route.key + ": " + report);
            assertEquals(route.admitted, route.delivered.cardinality() + route.lost.cardinality()
                    + route.dropped.cardinality() + route.pending, "sem desfecho, rota " + route.key + ": " + report);
            pending += route.pending;
        }
        assertEquals(pending, liveAtEnd, "vivas no spill: " + report);
    }

    /** Um bloco inteiro por vez, cada um depois de o anterior ser gravado: o disco fica igual em toda execução. */
    private void load() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(REAL_WAIT_SECONDS);
        for (int block = 0; block < dataBlocks && !filled(); block++) {
            lock.lock();
            try {
                for (int i = 0; i < batch; i++) {
                    spill.addLocked(nextLoaded());
                }
                while (spill.blocksWritten() <= block && !spill.isFull()) {
                    assertTrue(System.nanoTime() < deadline, "carga do spill parada no bloco " + block);
                    spaceAvailable.await(1, TimeUnit.MILLISECONDS);
                }
            } finally {
                lock.unlock();
            }
        }
        usageAtLoad = usage(spill, ceiling);
    }

    /** Ocupação do spill antes de o modelo ser solto. */
    private static String usage(NodeSpill spill, long ceiling) {
        return "fisico=" + spill.physicalBytes() + " vivo=" + spill.recordedLiveBytes() + " blocos="
                + spill.liveBlocks() + " usoPorTeto="
                + ratio(spill.physicalBytes() + spill.recordedLiveBytes(), ceiling);
    }

    private static double ratio(long value, long base) {
        return Math.round(1000.0 * value / Math.max(1L, base)) / 1000.0;
    }

    // ------------------------------------------------------------------ tipos

    /**
     * Teto total ({@code maxBytesTotal}) dividido por vários modelos, cada um com o spill dele, na regra de admissão do
     * dispatcher. Depois da carga de todos, eles avançam em rodízio, uma passada cada um, então a sequência não depende
     * da máquina. A cada passada, soma o uso dos spills; num novo máximo da soma, percorre todos os diretórios.
     */
    static final class SharedTotal {
        final long max;
        private final List<SpillClusterModel> members;
        private final CyclicBarrier loaded;
        /** Posição do modelo da vez. Só quem está na vez muda isto e o resto do estado abaixo. */
        private int next;
        private final Set<SpillClusterModel> finishedMembers = new HashSet<>();
        /** Maior soma do uso contado e do medido nos diretórios. */
        long maxCounted;
        long maxOnDisk;

        SharedTotal(long max, List<SpillClusterModel> members) {
            this.max = max;
            this.members = List.copyOf(members);
            this.loaded = new CyclicBarrier(members.size());
            members.forEach(member -> member.total = this);
            members.get(0).turn.release();
        }

        /**
         * Limite calculado da soma física, sem o que as amostras crescem ao mudar de faixa: a admissão garante
         * {@code físico + vivo ≤ total}; depois dela, cada amostra viva pode ser copiada uma vez antes de o original
         * sair do disco, e a principal de cada spill ainda pode ter dois pedaços lidos em parte.
         */
        long limit() {
            long limit = max;
            for (SpillClusterModel member : members) {
                limit += 2L * (SpillChunkStore.chunkBytes(member.ceiling) + MAX_RECORD_BYTES);
            }
            return limit;
        }

        private boolean allows(long incomingBytes) {
            long used = 0L;
            for (SpillClusterModel member : members) {
                NodeSpill spill = member.spill;
                used += spill == null ? 0L : spill.physicalBytes() + spill.recordedLiveBytes();
            }
            return used + 2L * incomingBytes <= max;
        }

        private void awaitLoaded() throws Exception {
            loaded.await(REAL_WAIT_SECONDS, TimeUnit.SECONDS);
        }

        /** Mede, passa a vez e, se o modelo segue, só volta na próxima vez dele: a passada inteira é feita na vez. */
        private void endTurn(SpillClusterModel member) {
            measure();
            if (member.held) {
                finishedMembers.add(member);
            }
            for (int i = 0; i < members.size(); i++) {
                next = (next + 1) % members.size();
                if (!finishedMembers.contains(members.get(next))) {
                    break;
                }
            }
            members.get(next).turn.release();
            if (!member.held) {
                member.awaitTurn();
            }
        }

        private void measure() {
            long counted = 0L;
            for (SpillClusterModel member : members) {
                counted += finishedMembers.contains(member) ? 0L : member.spill.physicalBytes();
            }
            maxCounted = Math.max(maxCounted, counted);
            if (counted > maxOnDisk) {
                long onDisk = 0L;
                for (SpillClusterModel member : members) {
                    onDisk += finishedMembers.contains(member) ? 0L : member.onDisk();
                }
                maxOnDisk = Math.max(maxOnDisk, onDisk);
            }
        }
    }

    /**
     * Contas de uma execução. {@code dataSamples}: admitidas no spill; {@code samplesWritten}: gravadas em disco, com
     * a carga e as regravações; {@code goalStep}: passada em que o objetivo foi atingido; {@code maxOwnStall}: maior
     * sequência de passadas em que A tinha espaço, y tinha amostras no spill e nenhuma foi entregue. A ocupação
     * é só informativa.
     */
    record Report(boolean goalReached, long steps, long goalStep, long dataSamples, long samplesWritten,
            long blocksWritten, long ownDelivered, long ownLeft, long redirectedDelivered, long redirectedLeft,
            long maxOwnStall, long sweeps, String usageAtLoad) {
        @Override
        public String toString() {
            return "[fim=" + goalReached + " passadas=" + steps + " passadaDoObjetivo=" + goalStep + " dado="
                    + dataSamples + " gravadas=" + samplesWritten + " gravadasPorDado="
                    + ratio(samplesWritten, dataSamples) + " blocosGravados=" + blocksWritten + " y=" + ownDelivered
                    + " yNoSpill=" + ownLeft + " x=" + redirectedDelivered + " xNoSpill=" + redirectedLeft
                    + " maiorEsperaDeY=" + maxOwnStall + " varreduras=" + sweeps + " carga: " + usageAtLoad + "]";
        }
    }

    /** Memória e ritmo de um nó do modelo. */
    static final class ModelNode {
        final String name;
        int capacity = 10 * BATCH;
        /** Amostras absorvidas a cada {@link #period} passadas. */
        int lot = BATCH;
        int period = 4;
        boolean stopped;
        /** Com valor, alterna entre parado e não parado a cada meio período, seja qual for o ritmo: o nó no limiar. */
        int flapPeriod;
        int memory;
        /** Passada em que o nó voltou, para {@link #maxWait}. */
        long liveSince;
        /** Maior espera de uma amostra entregue a este nó, em passadas desde a admissão ou a volta dele. */
        long maxWait;
        long received;

        ModelNode(String name) {
            this.name = name;
        }

        boolean hasRoom() {
            return memory < capacity;
        }

        void absorb(long step) {
            if (!stopped && step % period == 0) {
                memory -= Math.min(lot, memory);
            }
        }
    }

    /** Uma rota (série e geração), com o desfecho de cada sequência dela. */
    static final class Route {
        final int id;
        final String key;
        ModelNode owner;
        boolean detached;
        int admitted;
        /** Passada em que cada sequência foi admitida. */
        final List<Long> admittedAt = new ArrayList<>();
        int lastDelivered = -1;
        final BitSet delivered = new BitSet();
        final BitSet lost = new BitSet();
        final BitSet dropped = new BitSet();
        long pending;

        Route(int id, String key, ModelNode owner) {
            this.id = id;
            this.key = key;
            this.owner = owner;
        }
    }

    /** Relógio que anda só com as passadas da thread do spill. */
    static final class StepClock extends Clock {
        final AtomicLong millis = new AtomicLong(1_000L);

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }
    }

    /** Falha simulada na próxima leitura ou gravação de um bloco que ela atinja. */
    enum Fault {
        /** Erro inesperado (defeito, não I/O), na leitura ou na gravação. */
        DEFECT,
        /** Disco cheio no meio da gravação. */
        NO_SPACE,
        /** O arquivo acaba no meio do registro lido. */
        SHORT_READ,
        /** Um bit trocado no bloco lido. */
        CORRUPT
    }

    /** Disco real que aplica {@link #fault} uma vez e conta as aplicadas. */
    static final class FaultyDisk implements SpillSizing.Disk {
        volatile Fault fault;
        volatile int applied;

        @Override
        public long directoryBytes(Path dir) throws IOException {
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }

        private boolean take(Fault candidate) {
            if (fault != candidate) {
                return false;
            }
            fault = null;
            applied++;
            return true;
        }

        @Override
        public RandomAccessFile openFile(Path file) throws IOException {
            return new RandomAccessFile(file.toFile(), "rw") {
                @Override
                public void write(byte[] bytes) throws IOException {
                    failOnDefect();
                    if (take(Fault.NO_SPACE)) {
                        super.write(bytes, 0, bytes.length / 2);
                        throw new IOException("No space left on device");
                    }
                    super.write(bytes);
                }

                @Override
                public int read(byte[] bytes, int offset, int length) throws IOException {
                    if (length == SpillChunkStore.RECORD_BYTES) {
                        failOnDefect();
                        long record = getFilePointer();
                        if (take(Fault.SHORT_READ)) {
                            setLength(record + SpillChunkStore.RECORD_BYTES + 1L);
                        } else if (take(Fault.CORRUPT)) {
                            seek(record + SpillChunkStore.RECORD_BYTES + 2L);
                            int value = read();
                            seek(record + SpillChunkStore.RECORD_BYTES + 2L);
                            write(value ^ 0x04);
                        }
                        seek(record);
                    }
                    return super.read(bytes, offset, length);
                }

                private void failOnDefect() {
                    if (take(Fault.DEFECT)) {
                        throw new IllegalStateException("defeito simulado no disco do spill");
                    }
                }
            };
        }
    }
}
