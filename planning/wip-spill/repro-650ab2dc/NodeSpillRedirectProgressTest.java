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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Trabalho e progresso do {@link NodeSpill} com séries redirecionadas, medidos em entregas, ordem, amostras gravadas e
 * passadas da thread do spill, nunca em tempo de relógio nem pelo estado interno do spill (que só aparece nas
 * mensagens).
 *
 * <p>O {@link ClusterModel} faz o papel do dispatcher e decide como ele: as séries x saíram do nó A (o do spill) para
 * o nó B, y continua em A, e cada nó tem uma memória com capacidade. A unidade de tempo é a passada da thread do spill
 * ({@code afterProgress}, chamada uma vez por passada): em cada uma o relógio anda 1 ms e cada nó no ar absorve um
 * lote a cada {@code period} passadas. Depois da carga, tudo roda na própria thread do spill, então a sequência de
 * decisões não depende da máquina. O modelo não reproduz a pausa de x no dono novo (ver
 * {@code WriteDispatcher#releaseStuckSpillPauses}): um nó no ar absorve qualquer amostra da memória dele.</p>
 *
 * <p>Toda execução confere, por sequência, que cada rota sai em ordem e que entregues, descartadas pela troca de
 * geração, perdidas e ainda no spill somam as admitidas.</p>
 */
@Timeout(90)
class NodeSpillRedirectProgressTest {

    static final int BATCH = 10;
    /** Limite de passadas seguidas sem entrega de y havendo espaço em A. */
    private static final long MAX_OWN_STALL = 20L;
    /** Passadas sem gravação que dão o trabalho pendente por terminado, depois do objetivo. */
    private static final long QUIET_STEPS = 50L;
    private static final long REAL_WAIT_SECONDS = 60L;
    private static final long CEILING = 1L << 20;

    @TempDir
    Path tempDir;

    // ------------------------------------------------------------------ nó do spill saudável

    /** Com A drenando e B vivo, cada amostra é gravada na admissão e no máximo mais uma vez. */
    @Test
    void comONoSaudavelOTrabalhoEProporcionalAoDado() throws Exception {
        ClusterModel model = healthyNode();
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertWorkBounded(report));
    }

    /** Com A drenando, y não fica sem entrega enquanto há espaço na memória de A. */
    @Test
    void comONoSaudavelASerieDeleNaoFicaSemEntregaHavendoEspaco() throws Exception {
        ClusterModel model = healthyNode();
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertOwnStallBounded(report));
    }

    /** A parado, com x saindo para B, volta no meio disso: y volta a ser entregue sem esperar x terminar. */
    @Test
    void comONoDeVoltaASerieDeleAndaSemEsperarARedirecionada() throws Exception {
        ClusterModel model = new ClusterModel(400, 0.2, 1);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.onStep = () -> {
            if (model.nodeA.stopped && model.redirectedDelivered >= 2 * BATCH) {
                model.nodeA.stopped = false;
            }
        };
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertOwnStallBounded(report));
    }

    // ------------------------------------------------------------------ nó do spill parado

    /** A parado e B vivo, com memória pequena: x sai toda com trabalho proporcional ao dado, seja qual for a fatia. */
    @ParameterizedTest
    @ValueSource(doubles = {0.05, 0.5, 0.95})
    void comONoParadoODonoNovoVivoRecebeTudoComTrabalhoProporcional(double redirectedShare) throws Exception {
        ClusterModel model = stoppedNode(200, redirectedShare, 1, 4);
        Report report = run(model, () -> model.redirectedPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x entregue com A parado: " + report),
                () -> assertWorkBounded(report));
    }

    /** A parado e o spill dele perto do teto: x, com B vivo, sai mesmo sem espaço para copiar o spill inteiro. */
    @ParameterizedTest
    @ValueSource(doubles = {0.6, 1.0})
    void comONoParadoEOSpillPertoDoTetoARedirecionadaSai(double fill) throws Exception {
        ClusterModel model = stoppedNode(Integer.MAX_VALUE, 0.2, 1, 1);
        model.nodeB.capacity = 10 * BATCH;
        model.fillTo(CEILING, fill);
        model.stepBudget = 10_000L;
        Report report = run(model, () -> model.redirectedPending() == 0L);
        assertTrue(report.goalReached(), "x entregue com A parado e o spill em " + fill + " do teto: " + report);
    }

    /** A vivo, mas lento (um lote por segundo): x não espera o ritmo de A, e o trabalho continua proporcional. */
    @Test
    void comONoLentoARedirecionadaNaoEsperaORitmoDele() throws Exception {
        ClusterModel model = new ClusterModel(200, 0.2, 1);
        model.nodeA.period = 1_000;
        // y sozinha levaria 160 s do relógio do modelo; x tem de sair em 10.
        model.stepBudget = 10_000L;
        Report report = run(model, () -> model.redirectedPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x entregue com A em um lote por segundo: " + report),
                () -> assertWorkBounded(report));
    }

    // ------------------------------------------------------------------ caso inverso: dono novo parado ou lento

    /**
     * A drena, mas a cabeça do FIFO é de x, e B está fora do ar com a memória cheia. y não espera B, nem a que já
     * estava no spill nem a admitida depois.
     */
    @Test
    void comODonoNovoForaDoArASerieDoNoSaudavelNaoEspera() throws Exception {
        ClusterModel model = blockedHead(200);
        model.admit(0.0, 10, 50);
        Report report = run(model, () -> model.ownPending() == 0L && model.admissionsLeft == 0);
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B fora do ar: " + report),
                () -> assertWorkBounded(report),
                () -> assertOwnStallBounded(report));
    }

    /** O mesmo, com B de volta: tudo chega, em ordem e sem perda. */
    @Test
    void comODonoNovoDeVoltaTudoChegaEmOrdem() throws Exception {
        ClusterModel model = blockedHead(200);
        model.admit(0.2, 10, 50);
        model.stepBudget = 20_000L;
        model.onStep = () -> {
            if (model.steps == 1_500L) {
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.pending() == 0L && model.admissionsLeft == 0);
        assertTrue(report.goalReached(), "x e y entregues depois da volta de B: " + report);
    }

    /** O mesmo, com o spill de A em 60% do teto e no teto: não há espaço para copiar o spill. */
    @ParameterizedTest
    @ValueSource(doubles = {0.6, 1.0})
    void comODonoNovoForaDoAreOSpillPertoDoTetoASerieDoNoSaudavelNaoEspera(double fill) throws Exception {
        ClusterModel model = blockedHead(Integer.MAX_VALUE);
        model.fillTo(CEILING, fill);
        Report report = run(model, () -> model.ownDelivered >= 5L * model.nodeA.capacity);
        assertTrue(report.goalReached(), "y andando com B fora do ar e o spill em " + fill + " do teto: " + report);
    }

    /**
     * B fora do ar o tempo todo, com A alternando entre parado (y nova vai para o disco, atrás de x) e drenando: em
     * todos os ciclos y sai, e o trabalho não cresce com o número de ciclos.
     */
    @Test
    void comODonoNovoForaDoArOTempoTodoASerieDoNoQueEncheEEsvaziaContinuaSaindo() throws Exception {
        ClusterModel model = blockedHead(100);
        int cycle = 200;
        int cycles = 10;
        model.admit(0.2, 20, cycle * cycles / 20);
        long[] deliveredAtCycle = new long[cycles + 1];
        model.onStep = () -> {
            model.nodeA.stopped = model.steps < (long) cycle * cycles && model.steps % cycle < cycle / 2;
            if (model.steps % cycle == 0 && model.steps / cycle <= cycles) {
                deliveredAtCycle[(int) (model.steps / cycle)] = model.ownDelivered;
            }
        };
        Report report = run(model, () -> model.steps >= (long) cycle * cycles && model.ownPending() == 0L
                && model.admissionsLeft == 0);
        int stalledCycles = 0;
        for (int i = 1; i <= cycles; i++) {
            stalledCycles += deliveredAtCycle[i] == deliveredAtCycle[i - 1] ? 1 : 0;
        }
        int withoutDelivery = stalledCycles;
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B fora do ar: " + report),
                () -> assertEquals(0, withoutDelivery, "ciclos de " + cycles + " sem entrega de y: " + report),
                () -> assertWorkBounded(report),
                () -> assertOwnStallBounded(report));
    }

    /** B vivo, mas lento (um lote por segundo) e com a memória cheia: y não anda no ritmo de B. */
    @Test
    void comODonoNovoLentoASerieDoNoSaudavelNaoAndaNoRitmoDele() throws Exception {
        ClusterModel model = blockedHead(200);
        model.nodeB.stopped = false;
        model.nodeB.period = 1_000;
        Report report = run(model, () -> model.ownPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B em um lote por segundo: " + report),
                () -> assertWorkBounded(report),
                () -> assertOwnStallBounded(report));
    }

    // ------------------------------------------------------------------ ordem por série

    static LongStream seeds() {
        return LongStream.rangeClosed(1L, 20L);
    }

    /**
     * Propriedade: séries andando entre A, B e C (com volta a A), nós que param e voltam e trocas de geração. Cada
     * rota sai em ordem e sem duplicata, e nada some.
     */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComRedirecionamentosETrocaDeGeracao(long seed) throws Exception {
        runRandom(seed, false);
    }

    /** A mesma propriedade com uma falha no meio: o que não sai é exatamente o reportado como perdido. */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComRedirecionamentosTrocaDeGeracaoEFalhaDeIo(long seed) throws Exception {
        runRandom(seed, true);
    }

    private void runRandom(long seed, boolean failDisk) throws Exception {
        Random random = new Random(seed);
        ClusterModel model = new ClusterModel(60, 0.5, 5);
        model.nodeB.capacity = 3 * BATCH;
        model.nodeC.capacity = 3 * BATCH;
        long chaosSteps = 2_500L;
        model.stepBudget = chaosSteps + 5_000L;
        long failStep = failDisk ? 200L + random.nextInt(1_500) : -1L;
        model.onStep = () -> {
            ModelNode[] nodes = {model.nodeA, model.nodeB, model.nodeC};
            if (model.steps >= chaosSteps) {
                for (ModelNode node : nodes) {
                    node.stopped = false;
                }
                return;
            }
            if (random.nextInt(40) == 0) {
                ModelNode node = nodes[random.nextInt(nodes.length)];
                node.stopped = !node.stopped;
            }
            if (random.nextInt(30) == 0) {
                model.currentRoute(random).owner = nodes[random.nextInt(nodes.length)];
            }
            if (random.nextInt(250) == 0) {
                model.replaceGeneration(random.nextInt(model.current.size()));
            }
            if (model.steps == failStep) {
                model.disk.failNext = true;
            }
            if (random.nextInt(6) == 0) {
                model.admitRandom(random, 1 + random.nextInt(BATCH));
            }
        };
        Report report = run(model, () -> model.steps > chaosSteps && model.pending() == 0L);
        String context = "semente=" + seed + " " + report;
        assertTrue(report.goalReached(), "pendentes no fim: " + context);
        assertEquals(failDisk, model.failedSpill, "falha simulada: " + context);
        if (!failDisk) {
            assertEquals(0L, model.lostSamples, "perda sem falha: " + context);
        }
    }

    // ------------------------------------------------------------------ cenários

    private static void assertWorkBounded(Report report) {
        assertTrue(report.samplesWritten() <= 2L * report.dataSamples(), "amostras gravadas por amostra de dado: "
                + report);
    }

    private static void assertOwnStallBounded(Report report) {
        assertTrue(report.maxOwnStall() <= MAX_OWN_STALL, "passadas seguidas sem entrega de y com espaço em A: "
                + report);
    }

    /** A e B no ar, com o mesmo ritmo; x é uma em cada cinco amostras. */
    static ClusterModel healthyNode() {
        return new ClusterModel(400, 0.2, 1);
    }

    /** A parado com a memória tomada; B no ar, com memória de dois lotes e um lote a cada {@code periodB} passadas. */
    static ClusterModel stoppedNode(int dataBlocks, double redirectedShare, int redirectedSeries, int periodB) {
        ClusterModel model = new ClusterModel(dataBlocks, redirectedShare, redirectedSeries);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.nodeB.capacity = 2 * BATCH;
        model.nodeB.period = periodB;
        return model;
    }

    /** A no ar, B fora do ar com a memória cheia e x na cabeça do FIFO. */
    static ClusterModel blockedHead(int dataBlocks) {
        ClusterModel model = new ClusterModel(dataBlocks, 0.2, 1);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.stepBudget = 5_000L;
        return model;
    }

    /**
     * Carrega o spill com os destinos segurados, solta o modelo e espera {@code goal} (mais o fim das gravações que
     * ele deixou em curso) ou o orçamento de passadas.
     */
    Report run(ClusterModel model, BooleanSupplier goal) throws Exception {
        ReentrantLock lock = new ReentrantLock();
        Condition spaceAvailable = lock.newCondition();
        NodeSpill spill = new NodeSpill("storage-a", tempDir.resolve("spill-" + System.nanoTime()), lock,
                spaceAvailable, BATCH, 1L, model.clock, model.disk, model);
        model.attach(spill, lock, goal);
        spill.start();
        try {
            load(model, spill, lock, spaceAvailable);
            lock.lock();
            try {
                model.held = false;
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }
            assertTrue(model.finished.await(REAL_WAIT_SECONDS, TimeUnit.SECONDS), "modelo sem fim: passadas="
                    + model.steps);
            Report report = model.report;
            assertEquals(0L, model.orderViolations, "ordem por série violada: " + report);
            assertEquals(0L, spill.reserveViolations(), "conta do teto violada: " + report);
            assertAccounted(model, report);
            return report;
        } finally {
            spill.stop(5_000L);
        }
    }

    /** Entregues, descartadas, perdidas e vivas são disjuntas e somam as admitidas. */
    private static void assertAccounted(ClusterModel model, Report report) {
        long pending = 0L;
        for (Route route : model.routes) {
            assertFalse(route.delivered.intersects(route.lost) || route.delivered.intersects(route.dropped)
                    || route.lost.intersects(route.dropped), "dois desfechos, rota " + route.key + ": " + report);
            assertEquals(route.admitted, route.delivered.cardinality() + route.lost.cardinality()
                    + route.dropped.cardinality() + route.pending, "sem desfecho, rota " + route.key + ": " + report);
            pending += route.pending;
        }
        assertEquals(pending, model.liveAtEnd, "vivas no spill: " + report);
    }

    /** Um bloco inteiro por vez, cada um depois de o anterior ser gravado: o disco fica igual em toda execução. */
    private static void load(ClusterModel model, NodeSpill spill, ReentrantLock lock, Condition spaceAvailable)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(REAL_WAIT_SECONDS);
        for (int block = 0; block < model.dataBlocks && !model.filled(); block++) {
            lock.lock();
            try {
                for (int i = 0; i < BATCH; i++) {
                    spill.addLocked(model.nextLoaded());
                }
                while (spill.blocksWritten() <= block && !spill.isFull()) {
                    assertTrue(System.nanoTime() < deadline, "carga do spill parada no bloco " + block);
                    spaceAvailable.await(1, TimeUnit.MILLISECONDS);
                }
            } finally {
                lock.unlock();
            }
        }
        model.usageAtLoad = usage(spill, model.ceiling);
    }

    /** Ocupação do spill parado e o que uma cópia inteira dele pediria (2 cópias de 1,1x mais 128 B por bloco). */
    private static String usage(NodeSpill spill, long ceiling) {
        long copy = (long) Math.ceil(spill.liveBytes() * 1.1) + 128L * spill.liveBlocks();
        long required = spill.physicalBytes() + spill.recordedLiveBytes() + 2L * copy;
        return "fisico=" + spill.physicalBytes() + " vivo=" + spill.recordedLiveBytes() + " blocos="
                + spill.liveBlocks() + " reservaDaCopia=" + 2L * copy + " necessario=" + required + " teto="
                + (ceiling == Long.MAX_VALUE / 4 ? "sem" : ceiling + " usoPorTeto="
                + ratio(spill.physicalBytes() + spill.recordedLiveBytes(), ceiling) + " necessarioPorTeto="
                + ratio(required, ceiling));
    }

    private static double ratio(long value, long base) {
        return Math.round(1000.0 * value / Math.max(1L, base)) / 1000.0;
    }

    /**
     * Contas de uma execução. {@code dataSamples}: admitidas no spill; {@code samplesWritten}: gravadas em disco, com
     * a carga e as regravações; {@code goalStep}: passada em que o objetivo foi atingido; {@code maxOwnStall}: maior
     * sequência de passadas em que A tinha espaço, y tinha amostras no spill e nenhuma foi entregue. As rotações e a
     * ocupação são só informativas.
     */
    record Report(boolean goalReached, long steps, long goalStep, long dataSamples, long samplesWritten,
            long blocksWritten, long ownDelivered, long ownLeft, long redirectedDelivered, long redirectedLeft,
            long maxOwnStall, long rotations, long rotationsDeferred, String usageAtLoad) {
        @Override
        public String toString() {
            return "[fim=" + goalReached + " passadas=" + steps + " passadaDoObjetivo=" + goalStep + " dado="
                    + dataSamples + " gravadas=" + samplesWritten + " gravadasPorDado="
                    + ratio(samplesWritten, dataSamples) + " blocosGravados=" + blocksWritten + " y=" + ownDelivered
                    + " yNoSpill=" + ownLeft + " x=" + redirectedDelivered + " xNoSpill=" + redirectedLeft
                    + " maiorEsperaDeY=" + maxOwnStall + " rotacoes=" + rotations + " rotacoesAdiadas="
                    + rotationsDeferred + " carga: " + usageAtLoad + "]";
        }
    }

    /** Memória e ritmo de um nó do modelo. */
    static final class ModelNode {
        int capacity = 10 * BATCH;
        int period = 4;
        boolean stopped;
        int memory;

        boolean hasRoom() {
            return memory < capacity;
        }

        void absorb(long step) {
            if (!stopped && step % period == 0) {
                memory -= Math.min(BATCH, memory);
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

    /** Disco real; com {@code failNext}, a próxima medição lança um erro inesperado. */
    static final class FailingDisk implements SpillSizing.Disk {
        volatile boolean failNext;

        @Override
        public SpillSizing.Usage directoryUsage(Path dir) throws IOException {
            if (failNext) {
                failNext = false;
                throw new IllegalStateException("defeito simulado na medição do spill");
            }
            return SpillSizing.REAL_DISK.directoryUsage(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }
    }

    /**
     * Lado do dispatcher com as decisões do {@code SpillSink}: espaço do dono, metade da memória de A para reabastecer
     * e, em {@link #redirectedRoutes}, só destinos no ar e com espaço. A rota 0 é y; as demais são x. Depois da carga,
     * todo o estado é da thread do spill.
     */
    static final class ClusterModel implements NodeSpill.Sink {
        final ModelNode nodeA = new ModelNode();
        final ModelNode nodeB = new ModelNode();
        final ModelNode nodeC = new ModelNode();
        final StepClock clock = new StepClock();
        final FailingDisk disk = new FailingDisk();
        final CountDownLatch finished = new CountDownLatch(1);
        /** Todas as rotas, pelo id; {@link #current} tem a atual de cada série. */
        final List<Route> routes = new ArrayList<>();
        final List<Route> current = new ArrayList<>();
        final int dataBlocks;
        private final double redirectedShare;
        long stepBudget = 40_000L;
        Runnable onStep = () -> { };
        long ceiling = Long.MAX_VALUE / 4;
        private double fill;
        int admissionsLeft;
        private double admissionShare;
        private int admissionPeriod = 1;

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

        private NodeSpill spill;
        private ReentrantLock lock;
        private BooleanSupplier goal;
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

        ClusterModel(int dataBlocks, double redirectedShare, int redirectedSeries) {
            this.dataBlocks = dataBlocks;
            this.redirectedShare = redirectedShare;
            for (int i = 0; i <= redirectedSeries; i++) {
                Route route = new Route(i, i == 0 ? "y" : "x" + i, i == 0 ? nodeA : nodeB);
                routes.add(route);
                current.add(route);
            }
            // A primeira amostra é de x: ela fica na cabeça do FIFO.
            this.redirectedCredit = 1.0 - redirectedShare;
        }

        void attach(NodeSpill target, ReentrantLock targetLock, BooleanSupplier targetGoal) {
            this.spill = target;
            this.lock = targetLock;
            this.goal = targetGoal;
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

        Sample nextLoaded() {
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

        private static Sample admitted(Route route) {
            int seq = route.admitted++;
            route.pending++;
            return new Sample(new SeriesWrite(route.key, "in", 1_000L + seq, seq, "g-" + route.id), 0L, route.id, seq);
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
            if (!route.owner.hasRoom()) {
                return NodeSpill.Outcome.WAIT;
            }
            route.owner.memory++;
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
        public Collection<Long> redirectedRoutes() {
            List<Long> ids = new ArrayList<>();
            if (!held) {
                for (Route route : current) {
                    if (route.owner != nodeA && route.pending > 0 && !route.owner.stopped && route.owner.hasRoom()) {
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
            return true;
        }

        @Override
        public void blockWritten(long bytes, long samples) {
            samplesWritten += samples;
        }

        @Override
        public void afterProgress() {
            if (held) {
                return;
            }
            // Com o spill vazio, a thread dele espera 200 ms por passada: o modelo avança sozinho até a próxima admissão.
            do {
                advance();
            } while (!held && spill.liveSamples() == 0L);
        }

        private void advance() {
            steps++;
            clock.millis.incrementAndGet();
            boolean starved = roomAtStepStart && ownPending() > 0L && ownDelivered == ownDeliveredAtStepStart;
            ownStall = starved ? ownStall + 1L : 0L;
            maxOwnStall = Math.max(maxOwnStall, ownStall);
            onStep.run();
            nodeA.absorb(steps);
            nodeB.absorb(steps);
            nodeC.absorb(steps);
            admitScheduled();
            roomAtStepStart = refillable();
            ownDeliveredAtStepStart = ownDelivered;
            failedSpill = spill.isFailed();
            finishIfDone();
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
                    spill.rotations(), spill.rotationDeferred(), usageAtLoad);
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
                    for (int i = 0; i < BATCH; i++) {
                        spill.addLocked(nextSample(admissionShare));
                    }
                    admissionsLeft--;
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
    }
}
