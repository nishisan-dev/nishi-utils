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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O critério de "nó parado" do spill ({@link WriteDispatcher#refreshStalledNodes}) e o que ele decide na varredura, com
 * o relógio parado e sem tick: só o teste avança o tempo e reavalia os nós, e as respostas dos nós são seguradas por
 * chamada. O lote de referência é de {@value #BATCH} amostras, e a janela, de {@value #WINDOW_MS} ms.
 */
@Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherStalledNodeTest {

    private static final String A = "storage-a";
    private static final String B = "storage-b";
    private static final String C = "storage-c";
    private static final int BATCH = 10;
    private static final int CAPACITY = 2 * BATCH;
    private static final long WINDOW_MS = 1_000L;
    /** Mais que o intervalo entre duas consultas da thread do spill às séries que pedem varredura. */
    private static final long SWEEP_CHECK_MS = 200L;
    private static final Duration AWAIT = Duration.ofSeconds(20);
    /** O tick dorme isto entre duas passadas: nunca roda durante o teste. */
    private static final Duration NO_TICK = Duration.ofHours(1);
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40));

    @TempDir
    Path tempDir;

    private final ManualClock clock = new ManualClock();
    private final FakeCluster cluster = new FakeCluster();
    private final Map<String, String> generations = new HashMap<>();
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        cluster.releaseAll();
        clock.resume();
        if (dispatcher != null) {
            long violations = dispatcher.spillOrderViolations();
            dispatcher.close(Duration.ofSeconds(2));
            assertEquals(0L, violations, "invariante de ordem do spill violado");
        }
    }

    private void newDispatcher(int capacity) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget((target, command, body) -> cluster.respond(target.value(), (WriteBatchRequest) body));
        WriteDispatcher.SpillSettings settings = new WriteDispatcher.SpillSettings(tempDir.resolve("spill"),
                64L << 20, 1L << 30, Duration.ofMinutes(15), new RoomyDisk());
        dispatcher = new WriteDispatcher(rpc, new UnusedPlacementLookup(), RETRY, BATCH, NO_TICK,
                new BufferLimit.Samples(capacity), NgrrdClusterConfig.BufferFullPolicy.SPILL, Duration.ofSeconds(5),
                key -> true, (key, owner) -> { }, clock, null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 2, settings);
    }

    private void open(String key, String generation, String owner) {
        generations.put(key, generation);
        dispatcher.beginGeneration(key, generation, owner);
    }

    private void write(String key, long ts) {
        dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, generations.get(key)));
    }

    private void writeRange(String key, long from, long toExclusive) {
        for (long ts = from; ts < toExclusive; ts++) {
            write(key, ts);
        }
    }

    private long buffered(String node) {
        return dispatcher.bufferMetrics().get(node).bufferSamples();
    }

    /** Uma janela inteira depois, com a reavaliação no fim dela. */
    private void nextWindow() {
        clock.advance(WINDOW_MS);
        dispatcher.refreshStalledNodes();
    }

    // ------------------------------------------------------------------ critério

    /** Um lote esperando e nenhum desfecho numa janela inteira: parado, e nem um instante antes. */
    @Test
    void semDesfechoPorUmaJanelaComUmLoteEsperandoONoFicaParado() {
        newDispatcher(10 * BATCH);
        cluster.down.add(A);
        open("s", "g", A);
        writeRange("s", 0, 2 * BATCH);
        Await.untilTrue("envio falhou", AWAIT, () -> dispatcher.isInTransportBackoff(A));

        dispatcher.refreshStalledNodes();
        clock.advance(WINDOW_MS - 1L);
        dispatcher.refreshStalledNodes();
        assertFalse(dispatcher.nodeStalled(A), "janela incompleta");
        clock.advance(1L);
        dispatcher.refreshStalledNodes();
        assertTrue(dispatcher.nodeStalled(A));
    }

    /** No limiar, um lote com desfecho a cada janela: não está parado em nenhuma delas, sem alternar. */
    @Test
    void noLimiarDeUmLotePorJanelaONoNuncaFicaParado() throws Exception {
        int windows = 6;
        newDispatcher(10 * BATCH);
        List<CountDownLatch> gates = new ArrayList<>();
        for (int call = 1; call <= windows + 1; call++) {
            gates.add(cluster.hold(A, call));
        }
        open("s", "g", A);
        writeRange("s", 0, BATCH);
        cluster.awaitHeld(A, 1);
        writeRange("s", BATCH, 9L * BATCH);
        dispatcher.refreshStalledNodes();
        for (int window = 1; window <= windows; window++) {
            gates.get(window - 1).countDown();
            // A chamada seguinte só sai depois de os desfechos desta serem contados.
            cluster.awaitHeld(A, window + 1);
            nextWindow();
            assertFalse(dispatcher.nodeStalled(A), "janela " + window);
        }
    }

    /** Abaixo do limiar, com meio lote de desfecho na janela: parado, e mais meio lote não o tira daí. */
    @Test
    void comMenosDeUmLotePorJanelaONoFicaParado() throws Exception {
        newDispatcher(10 * BATCH);
        CountDownLatch first = cluster.hold(A, 1);
        CountDownLatch second = cluster.hold(A, 2);
        cluster.hold(A, 3);
        // Metade de cada um dos dois primeiros lotes fica sem desfecho.
        cluster.forced.put("migrating", SeriesStatus.MIGRATING);
        cluster.forced.put("migrating-too", SeriesStatus.MIGRATING);
        for (String key : List.of("ok", "migrating", "migrating-too")) {
            open(key, "g", A);
        }
        for (long ts = 0; ts < BATCH / 2; ts++) {
            write("ok", ts);
            write("migrating", ts);
        }
        cluster.awaitHeld(A, 1);
        for (long ts = 0; ts < 2 * BATCH; ts++) {
            write("ok", BATCH / 2 + ts);
            write("migrating-too", ts);
        }
        dispatcher.refreshStalledNodes();

        first.countDown();
        cluster.awaitHeld(A, 2);
        nextWindow();
        assertTrue(dispatcher.nodeStalled(A), "meio lote com desfecho na janela");
        second.countDown();
        cluster.awaitHeld(A, 3);
        dispatcher.refreshStalledNodes();
        assertTrue(dispatcher.nodeStalled(A), "mais meio lote: ainda menos de um lote desde o começo da janela");
    }

    /** Parado, o nó sai do estado no primeiro lote com desfecho, sem esperar o fim da janela. */
    @Test
    void oPrimeiroLoteComDesfechoTiraONoDaParada() throws Exception {
        newDispatcher(10 * BATCH);
        CountDownLatch first = cluster.hold(A, 1);
        cluster.hold(A, 2);
        open("s", "g", A);
        writeRange("s", 0, BATCH);
        cluster.awaitHeld(A, 1);
        writeRange("s", BATCH, 4L * BATCH);
        dispatcher.refreshStalledNodes();
        nextWindow();
        assertTrue(dispatcher.nodeStalled(A));

        first.countDown();
        cluster.awaitHeld(A, 2);
        clock.advance(1L);
        dispatcher.refreshStalledNodes();
        assertFalse(dispatcher.nodeStalled(A));
    }

    /**
     * Um envio sem resposta com nada esperando atrás dele não torna o nó parado: não há o que uma varredura desvie. Mas
     * um nó já parado continua assim com o último lote em voo, senão ele alternaria a cada nova tentativa.
     */
    @Test
    void envioSemRespostaENadaEsperandoNaoMudaOEstadoDoNo() throws Exception {
        newDispatcher(10 * BATCH);
        cluster.hold(A, 1);
        open("s", "g", A);
        writeRange("s", 0, BATCH);
        cluster.awaitHeld(A, 1);
        dispatcher.refreshStalledNodes();
        nextWindow();
        assertFalse(dispatcher.nodeStalled(A), "só um envio em voo");

        cluster.down.add(B);
        open("t", "g", B);
        writeRange("t", 0, BATCH);
        Await.untilTrue("envio a B falhou", AWAIT, () -> dispatcher.isInTransportBackoff(B) && buffered(B) == BATCH);
        dispatcher.refreshStalledNodes();
        nextWindow();
        assertTrue(dispatcher.nodeStalled(B));
        cluster.hold(B, FakeCluster.ANY_CALL);
        // Cada amostra nova dispara um envio, depois do backoff. A primeira basta, a não ser que o envio que falhou
        // ainda esteja terminando.
        long next = BATCH;
        do {
            clock.advance(RETRY.backoffMax().toMillis());
            write("t", next++);
        } while (!cluster.isHeldWithin(B, FakeCluster.ANY_CALL, 1_000L) && next < 2 * BATCH);
        assertTrue(buffered(B) < BATCH, "um lote em voo e menos de um esperando");
        nextWindow();
        assertTrue(dispatcher.nodeStalled(B), "o último lote em voo, ainda sem desfecho");
    }

    /**
     * B só tem na memória amostras de uma série pausada pelo spill de A: não há o que ele possa receber, então não está
     * parado, por mais que elas esperem.
     */
    @Test
    void soComSeriesPausadasPeloSpillONoNaoEstaParado() throws Exception {
        newDispatcher(CAPACITY);
        dispatcher.holdSpillDrain(true);
        CountDownLatch first = cluster.hold(A, 1);
        open("x", "g", A);
        writeRange("x", 0, BATCH);
        cluster.awaitHeld(A, 1);
        writeRange("x", BATCH, 6L * BATCH);
        cluster.owner.put("x", B);
        first.countDown();
        Await.untilTrue("x na memória de B", AWAIT, () -> dispatcher.bufferMetrics().containsKey(B)
                && buffered(B) == BATCH + CAPACITY);
        assertEquals(3L * BATCH, dispatcher.spilledPending("x"));

        dispatcher.refreshStalledNodes();
        for (int window = 1; window <= 3; window++) {
            nextWindow();
            assertFalse(dispatcher.nodeStalled(B), "janela " + window);
        }
        assertEquals(0, cluster.calls(B), "nada de x pode sair antes do spill dela");
        dispatcher.holdSpillDrain(false);
    }

    /** Sem o tick, que para no começo do fechamento, os nós seguem reavaliados enquanto ele drena. */
    @Test
    void duranteOFechamentoAParadaContinuaSendoAvaliada() throws Exception {
        newDispatcher(10 * BATCH);
        cluster.down.add(A);
        open("s", "g", A);
        writeRange("s", 0, 3L * BATCH);
        Await.untilTrue("envio falhou", AWAIT, () -> dispatcher.isInTransportBackoff(A));
        assertFalse(dispatcher.nodeStalled(A));

        clock.resume();
        Thread closing = Thread.ofPlatform().start(() -> dispatcher.close(Duration.ofSeconds(60)));
        Await.untilTrue("A parado durante o fechamento", AWAIT, () -> dispatcher.nodeStalled(A));
        cluster.down.remove(A);
        closing.join(AWAIT.toMillis());
        assertFalse(closing.isAlive());
        assertEquals(LongStream.range(0, 3L * BATCH).boxed().toList(), cluster.delivered("s", "g"));
    }

    // ------------------------------------------------------------------ o que pede varredura

    /**
     * A parado, e x, dele, passou para C, no ar (um lote por janela) e com a memória sempre cheia. A varredura tira x
     * da principal mesmo sem espaço em C: as amostras vão para a faixa dele, e tudo chega em ordem no fim.
     */
    @Test
    void comODonoNovoNoArESempreCheioAPrincipalEVarrida() throws Exception {
        newDispatcher(CAPACITY);
        CountDownLatch toA = cluster.hold(A, 1);
        CountDownLatch toC = cluster.hold(C, 1);
        cluster.hold(C, 2);
        open("x", "g", A);
        open("y", "g", A);
        cluster.owner.put("z", C);
        open("z", "g", C);
        writeRange("z", 0, BATCH);
        cluster.awaitHeld(C, 1);
        writeRange("z", BATCH, BATCH + CAPACITY);
        // x e y intercaladas: um lote em voo, a memória de A cheia e o resto no spill.
        long rounds = (BATCH + CAPACITY + 4L * BATCH) / 2;
        for (long ts = 0; ts < rounds; ts++) {
            write("x", ts);
            write("y", ts);
            if (ts == BATCH / 2 - 1) {
                cluster.awaitHeld(A, 1);
            }
        }
        NodeSpill spill = dispatcher.nodeSpill(A);
        Await.untilTrue("spill de A em disco", AWAIT, () -> spill.samplesInMemory() == 0
                && spill.liveSamples() == 4L * BATCH && spill.liveBytes() > 0L);

        cluster.owner.put("x", C);
        cluster.forced.put("y", SeriesStatus.MIGRATING);
        toA.countDown();
        Await.untilTrue("x na memória de C, acima da capacidade", AWAIT, () -> buffered(C) == CAPACITY
                + (BATCH + CAPACITY) / 2);
        dispatcher.refreshStalledNodes();
        toC.countDown();
        cluster.awaitHeld(C, 2);
        nextWindow();
        assertTrue(dispatcher.nodeStalled(A));
        assertFalse(dispatcher.nodeStalled(C), "um lote de C teve desfecho na janela");
        assertTrue(buffered(C) >= CAPACITY, "C sem espaço");
        clock.advance(SWEEP_CHECK_MS);

        Await.untilTrue("principal de A varrida com C cheio", AWAIT, () -> spill.sweeps() == 1L);
        assertEquals(2L * BATCH, dispatcher.spilledPending("x"), "x continua no spill, agora na faixa de C");

        cluster.forced.remove("y");
        cluster.releaseAll();
        clock.resume();
        dispatcher.close(AWAIT);
        assertEquals(0L, dispatcher.samplesFailed());
        for (String key : List.of("x", "y")) {
            assertEquals(LongStream.range(0, rounds).boxed().toList(), cluster.delivered(key, "g"), key);
        }
    }

    /**
     * A parado, e x com geração nova: as amostras da antiga, atrás das de y no spill, não têm mais dono e só ocupam o
     * teto. A varredura as descarta sem esperar A voltar.
     */
    @Test
    void comONoParadoAGeracaoTrocadaSaiDoSpill() {
        newDispatcher(CAPACITY);
        cluster.down.add(A);
        open("x", "old", A);
        open("y", "g", A);
        long rounds = 3L * BATCH;
        for (long ts = 0; ts < rounds; ts++) {
            write("x", ts);
            write("y", ts);
            if (ts == BATCH / 2 - 1) {
                Await.untilTrue("lote de volta à memória de A", AWAIT, () -> dispatcher.isInTransportBackoff(A)
                        && buffered(A) == BATCH);
            }
        }
        NodeSpill spill = dispatcher.nodeSpill(A);
        Await.untilTrue("spill de A em disco", AWAIT, () -> spill.samplesInMemory() == 0
                && spill.liveSamples() == 4L * BATCH && spill.liveBytes() > 0L);

        open("x", "new", A);
        assertEquals(BATCH, buffered(A), "só y na memória de A");
        dispatcher.refreshStalledNodes();
        nextWindow();
        assertTrue(dispatcher.nodeStalled(A));
        clock.advance(SWEEP_CHECK_MS);

        // Outro envio a A pode falhar aqui: com a memória vazia por um instante, o reabastecimento leva um lote de y do
        // spill para ela, então o que resta de y no spill não é fixo. Com a geração antiga ainda lá, o spill tem mais que
        // o que resta de y. Que nada de y se perde, a entrega no fim prova.
        Await.untilTrue("geração antiga de x fora do spill", AWAIT,
                () -> spill.liveSamples() == dispatcher.spilledPending("y"));
        assertEquals(rounds, dispatcher.samplesFailed(), "a geração antiga, contada uma vez, na troca");

        cluster.down.remove(A);
        clock.resume();
        dispatcher.close(AWAIT);
        assertEquals(LongStream.range(0, rounds).boxed().toList(), cluster.delivered("y", "g"));
        assertTrue(cluster.delivered("x", "old").isEmpty());
    }

    // ------------------------------------------------------------------ apoio

    /** Nós simulados, com as chamadas seguradas por {@code nó} e número. */
    private static final class FakeCluster {
        /** Em {@link #hold}, todas as chamadas ao nó daí em diante. */
        static final int ANY_CALL = 0;

        final Set<String> down = ConcurrentHashMap.newKeySet();
        /** Dono de cada série; sem valor, quem recebe é o dono. */
        final Map<String, String> owner = new ConcurrentHashMap<>();
        final Map<String, SeriesStatus> forced = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> gates = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> entered = new ConcurrentHashMap<>();
        private final Map<String, List<Long>> delivered = new HashMap<>();

        CountDownLatch hold(String node, int call) {
            CountDownLatch gate = new CountDownLatch(1);
            entered.put(node + "#" + call, new CountDownLatch(1));
            gates.put(node + "#" + call, gate);
            return gate;
        }

        void awaitHeld(String node, int call) throws InterruptedException {
            assertTrue(entered.get(node + "#" + call).await(AWAIT.toSeconds(), TimeUnit.SECONDS), "chamada " + call
                    + " a " + node);
        }

        boolean isHeldWithin(String node, int call, long millis) throws InterruptedException {
            return entered.get(node + "#" + call).await(millis, TimeUnit.MILLISECONDS);
        }

        void releaseAll() {
            gates.values().forEach(CountDownLatch::countDown);
        }

        int calls(String node) {
            AtomicInteger count = calls.get(node);
            return count == null ? 0 : count.get();
        }

        synchronized List<Long> delivered(String key, String generation) {
            return List.copyOf(delivered.getOrDefault(key + "/" + generation, List.of()));
        }

        WriteBatchResponse respond(String node, WriteBatchRequest request) {
            int call = calls.computeIfAbsent(node, ignored -> new AtomicInteger()).incrementAndGet();
            String held = gates.containsKey(node + "#" + ANY_CALL) ? node + "#" + ANY_CALL : node + "#" + call;
            CountDownLatch gate = gates.get(held);
            if (gate != null) {
                entered.get(held).countDown();
                try {
                    gate.await(80, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (down.contains(node)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "nó fora do ar: " + node);
            }
            Map<String, SeriesStatus> status = new LinkedHashMap<>();
            Map<String, String> owners = new LinkedHashMap<>();
            synchronized (this) {
                for (SeriesWrite write : request.writes()) {
                    String key = write.seriesKey();
                    String current = owner.getOrDefault(key, node);
                    if (!current.equals(node)) {
                        status.put(key, SeriesStatus.WRONG_OWNER);
                        owners.put(key, current);
                    } else if (forced.containsKey(key)) {
                        status.put(key, forced.get(key));
                    } else {
                        status.put(key, SeriesStatus.OK);
                        delivered.computeIfAbsent(key + "/" + write.generationId(), ignored -> new ArrayList<>())
                                .add(write.tsEpochMs());
                    }
                }
            }
            return new WriteBatchResponse(status, owners, Map.of());
        }
    }

    /** Relógio parado, que só anda com {@link #advance}, até {@link #resume()} devolvê-lo ao tempo real. */
    private static final class ManualClock extends Clock {
        private volatile long now = 1_000_000L;
        private volatile long resumedAtNanos = -1L;

        void advance(long millis) {
            now += millis;
        }

        void resume() {
            if (resumedAtNanos < 0L) {
                resumedAtNanos = System.nanoTime();
            }
        }

        @Override
        public long millis() {
            long resumed = resumedAtNanos;
            return resumed < 0L ? now : now + (System.nanoTime() - resumed) / 1_000_000L;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    /** Disco real com espaço livre fixo, para o teto não depender do host. */
    private static final class RoomyDisk implements SpillSizing.Disk {
        @Override
        public long directoryBytes(Path dir) throws IOException {
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }
    }

    private static final class UnusedPlacementLookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            throw new UnsupportedOperationException("não usado");
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public void invalidate(String seriesKey) {
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
        }
    }
}
