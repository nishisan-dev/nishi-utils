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
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pool de reabertura com donos em manutenção (T9): a reabertura estendida das séries dos donos {@code x0..x(m-1)}, em
 * manutenção e com mais séries que {@code reopenParallelism}, não pode atrasar a reabertura das séries de um dono
 * saudável Y, nem com {@code reopenParallelism = 1} nem com tantos donos em manutenção quanto threads no pool (teto
 * global de reaberturas estendidas). Nenhuma escrita se perde e nenhuma série tem duas reaberturas ao mesmo tempo.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MaintenanceReopenPoolTest {

    private static final String Y = "y";
    private static final int Y_SERIES = 2;
    private static final MaintenanceInfo INFO = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(100));
    /**
     * Backoff da sonda de um dono fora do ar. O portão do dono garante uma sonda por intervalo de backoff: com os 10 ms
     * de {@link #RETRY}, um host carregado não esvazia a fila do pool antes de a sonda seguinte ser permitida, e Y
     * espera mais de uma. Com 2 s, a fila inteira passa dentro do intervalo.
     */
    private static final RetryPolicy PROBE_RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofSeconds(2), Duration.ofSeconds(2));
    /** Prazo normal de uma reabertura de Y: bem abaixo do retryTimeout e do maintenanceTimeout. */
    private static final Duration Y_REOPEN_BUDGET = Duration.ofSeconds(3);

    /** Donos em manutenção do cenário. */
    private final Set<String> inMaintenance = ConcurrentHashMap.newKeySet();
    private ClientMaintenance maintenance;
    private final Map<String, RemoteSeriesHandle> handles = new ConcurrentHashMap<>();
    /** Séries de Y que já receberam o NOT_OPEN da primeira escrita. */
    private final Set<String> notOpenSent = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> openInFlight = new ConcurrentHashMap<>();
    private final AtomicInteger maxOpenInFlightPerSeries = new AtomicInteger();
    /** NOT_OPEN devolvidos às séries dos donos em manutenção. */
    private final AtomicInteger notOpenToMaintenance = new AtomicInteger();
    private volatile boolean initialOpen = true;
    /** O OPEN para um dono em manutenção segura até o prazo da tentativa (nó fora do ar sem resposta). */
    private volatile boolean holdOpenUntilTimeout;
    /** Aberto (contagem zero) por padrão; fechado, segura as reaberturas novas (ver {@link #assertRetained}). */
    private volatile CountDownLatch reopenGate = new CountDownLatch(0);
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.close(Duration.ofMillis(500));
        }
    }

    @ParameterizedTest(name = "reopenParallelism={0}, donos em manutenção={1}, séries por dono={2}")
    @CsvSource({"2, 1, 4", "1, 1, 2", "2, 2, 2", "3, 3, 2"})
    void donosEmManutencaoNaoAtrasamAReaberturaDasSeriesDeOutroDono(int reopenParallelism, int maintenanceOwners,
            int seriesPerOwner) {
        for (int i = 0; i < maintenanceOwners; i++) {
            inMaintenance.add("x" + i);
        }
        maintenance = new ClientMaintenance(
                nodeId -> inMaintenance.contains(nodeId) ? Optional.of(INFO) : Optional.empty(), Duration.ofSeconds(30),
                reopenParallelism);
        dispatcher = new WriteDispatcher(new FakeRpc(), new FixedPlacement(), RETRY, 10, Duration.ofMillis(20),
                new BufferLimit.Samples(100_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, reopenParallelism);
        dispatcher.maintenanceView(maintenance.view());
        List<RemoteSeriesHandle> xHandles = new ArrayList<>();
        for (String owner : inMaintenance) {
            for (int i = 0; i < seriesPerOwner; i++) {
                xHandles.add(open(owner + "-" + i));
            }
        }
        List<RemoteSeriesHandle> yHandles = new ArrayList<>();
        for (int i = 0; i < Y_SERIES; i++) {
            yHandles.add(open(Y + "-" + i));
        }
        initialOpen = false;

        // As séries em manutenção entram primeiro no pool: sem os limites, ocupariam todas as threads por até 30 s.
        xHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));
        Await.untilTrue("reaberturas dos donos em manutenção pedidas", Duration.ofSeconds(10),
                () -> notOpenToMaintenance.get() >= xHandles.size());
        long startedAt = System.nanoTime();
        yHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));

        Await.untilTrue("as escritas de Y confirmadas depois da reabertura", Y_REOPEN_BUDGET.plusSeconds(2),
                () -> dispatcher.samplesSent() >= Y_SERIES);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        assertTrue(elapsedMs < Y_REOPEN_BUDGET.toMillis(),
                "a reabertura de Y esperou atrás de X em manutenção: " + elapsedMs + " ms");
        assertEquals(Y_SERIES, dispatcher.samplesSent(), "só as escritas de Y podem ter saído");
        assertEquals(0L, dispatcher.samplesFailed(), "nenhuma escrita dos donos em manutenção se perde");
        assertRetained(inMaintenance, seriesPerOwner);
        assertTrue(maxOpenInFlightPerSeries.get() <= 1, "nenhuma série com duas reaberturas ao mesmo tempo");
    }

    @Test
    void modoDegradadoComReopenParallelismUmEmiteOD12SemPerdaERetomaDepoisDoOff() {
        int seriesPerOwner = 2;
        inMaintenance.add("x0");
        maintenance = new ClientMaintenance(
                nodeId -> inMaintenance.contains(nodeId) ? Optional.of(INFO) : Optional.empty(), Duration.ofSeconds(1),
                1);
        dispatcher = new WriteDispatcher(new FakeRpc(), new FixedPlacement(), RETRY, 10, Duration.ofMillis(20),
                new BufferLimit.Samples(100_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 1);
        dispatcher.maintenanceView(maintenance.view());
        dispatcher.seriesSucceededListener(maintenance::endDeferredEpisode);
        dispatcher.maintenanceSweep(() -> maintenance.sweep(Clock.systemUTC().millis(),
                (key, holder) -> handles.get(key) == holder));
        List<RemoteSeriesHandle> xHandles = new ArrayList<>();
        for (int i = 0; i < seriesPerOwner; i++) {
            xHandles.add(open("x0-" + i));
        }
        RemoteSeriesHandle yHandle = open(Y + "-0");
        initialOpen = false;
        // A abertura inicial pelo cliente já é estendida (x0 em manutenção) e conta na métrica; a base fica aqui.
        long extendedBefore = maintenance.extendedOperations();
        WriteDispatcherMaintenanceTest.LevelLog log = WriteDispatcherMaintenanceTest.LevelLog.on(
                RemoteSeriesHandle.class);
        try {
            xHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));
            yHandle.write("in", new Sample(1L, 1.0));

            // Passado o maintenanceTimeout desde o primeiro adiamento: o mesmo D12 e a mesma métrica, por série.
            Await.untilTrue("estouro do modo degradado nas séries de x0", Duration.ofSeconds(15),
                    () -> maintenance.extendedOperations() >= extendedBefore + seriesPerOwner);
            assertEquals(extendedBefore + seriesPerOwner, maintenance.extendedOperations());
            // A métrica sobe antes do registro no log: espera os dois registros antes de conferir a contagem exata.
            Await.untilTrue("D12 de cada série no log", Duration.ofSeconds(10),
                    () -> expiredReopens(log).size() >= seriesPerOwner);
            List<Throwable> expired = expiredReopens(log);
            assertEquals(seriesPerOwner, expired.size(), "um D12 por série e episódio");
            assertTrue(log.count(Level.WARNING, "Falha ao reabrir a série x0-") >= 1, "ao menos um WARNING");
            for (Throwable failure : expired) {
                assertEquals(ErrorCode.TIMEOUT, ((NgrrdClusterException) failure).code());
                assertTrue(failure.getMessage().matches("nó x0 em manutenção desde .*; maintenanceTimeout=PT1S esgotado"),
                        failure.getMessage());
            }
            assertEquals(0L, dispatcher.samplesFailed(), "nenhuma escrita se perde no modo degradado");
            assertRetained(Set.of("x0"), seriesPerOwner);
            Await.untilTrue("Y conclui no prazo normal", Duration.ofSeconds(3), () -> dispatcher.samplesSent() >= 1);

            // --off e o nó de volta: as séries de x0 reabrem e as escritas retidas saem.
            inMaintenance.clear();
            Await.untilTrue("escritas de x0 confirmadas depois do --off", Duration.ofSeconds(15),
                    () -> dispatcher.samplesSent() == seriesPerOwner + 1L);
            assertEquals(0L, dispatcher.samplesFailed());
            assertEquals(extendedBefore + seriesPerOwner, maintenance.extendedOperations());
        } finally {
            log.close();
        }
    }

    /**
     * Regressão da sonda por dono: com {@code reopenParallelism = 1} e x0 em manutenção, fora do ar (o OPEN segura até o
     * {@code requestTimeout} de 1 s) e com 8 séries, as reaberturas de Y concluem no prazo normal. Uma tentativa por
     * série deixaria Y atrás de 8 × {@code requestTimeout}; a sonda por dono deixa no máximo uma.
     */
    @Test
    void sondaPorDonoForaDoArComMuitasSeriesNaoAtrasaY() {
        int xSeries = 8;
        inMaintenance.add("x0");
        holdOpenUntilTimeout = true;
        maintenance = new ClientMaintenance(
                nodeId -> inMaintenance.contains(nodeId) ? Optional.of(INFO) : Optional.empty(), Duration.ofSeconds(30),
                1);
        dispatcher = new WriteDispatcher(new FakeRpc(), new FixedPlacement(), RETRY, 10, Duration.ofMillis(20),
                new BufferLimit.Samples(100_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, 1);
        dispatcher.maintenanceView(maintenance.view());
        List<RemoteSeriesHandle> xHandles = new ArrayList<>();
        for (int i = 0; i < xSeries; i++) {
            xHandles.add(open("x0-" + i, PROBE_RETRY));
        }
        List<RemoteSeriesHandle> yHandles = new ArrayList<>();
        for (int i = 0; i < Y_SERIES; i++) {
            yHandles.add(open(Y + "-" + i));
        }
        initialOpen = false;

        xHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));
        Await.untilTrue("reaberturas de x0 pedidas", Duration.ofSeconds(10),
                () -> notOpenToMaintenance.get() >= xSeries);
        long startedAt = System.nanoTime();
        yHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));

        Await.untilTrue("as escritas de Y confirmadas", Duration.ofSeconds(15),
                () -> dispatcher.samplesSent() >= Y_SERIES);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        // Prazo normal: no máximo uma sonda de x0 (≤ requestTimeout = 1 s) na frente de Y, com folga.
        assertTrue(elapsedMs < 3_000, "Y esperou atrás das tentativas de x0: " + elapsedMs + " ms");
        assertEquals(0L, dispatcher.samplesFailed(), "nenhuma escrita de x0 se perde");
        assertRetained(Set.of("x0"), xSeries);
    }

    /** Estouros do {@code maintenanceTimeout} registrados nas reaberturas das séries de x0. */
    private static List<Throwable> expiredReopens(WriteDispatcherMaintenanceTest.LevelLog log) {
        List<Throwable> expired = new ArrayList<>(log.thrown(Level.WARNING, "Falha ao reabrir a série x0-"));
        expired.addAll(log.thrown(Level.FINE, "Falha ao reabrir a série x0-").stream()
                .filter(t -> t.getMessage().contains("esgotado")).toList());
        return expired;
    }

    /**
     * Relógio do handle que, com {@link #reopenGate} fechado, segura quem o lê. O dispatcher chama a reabertura direto
     * no contexto da rota, e ler o relógio é a primeira coisa que ela faz, antes de pedir vaga ou sonda. A escrita não
     * o lê: nos cenários desta classe, só as threads do pool de reabertura esperam aqui.
     */
    private final class ReopenGateClock extends Clock {
        @Override
        public long millis() {
            try {
                reopenGate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return System.currentTimeMillis();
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

    /**
     * Confere que cada dono retém exatamente {@code samplesPerOwner} amostras. {@code bufferedSamples} não conta o lote
     * em voo, e as séries em manutenção seguem no ciclo envio, {@code NOT_OPEN} e reabertura: uma leitura avulsa pode
     * cair no meio de um envio. Com as reaberturas seguradas, cada série para na fila, pausada, no primeiro
     * {@code NOT_OPEN}, e a contagem fica estável. Uma amostra perdida nunca voltaria a ela.
     */
    private void assertRetained(Set<String> owners, int samplesPerOwner) {
        CountDownLatch gate = new CountDownLatch(1);
        reopenGate = gate;
        try {
            for (String owner : owners) {
                Await.untilTrue("as " + samplesPerOwner + " escritas de " + owner + " continuam retidas",
                        Duration.ofSeconds(10), () -> dispatcher.bufferedSamples().get(owner) == samplesPerOwner);
            }
            assertEquals(0L, dispatcher.samplesFailed(), "nenhuma escrita retida falhou");
        } finally {
            gate.countDown();
        }
    }

    private RemoteSeriesHandle open(String key) {
        return open(key, RETRY);
    }

    private RemoteSeriesHandle open(String key, RetryPolicy retryPolicy) {
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml", "hash", Map.of(),
                Ngrrd.OpenOptions.defaults(), new FixedPlacement(), new FakeRpc(), dispatcher, retryPolicy,
                Duration.ofSeconds(1), Duration.ofSeconds(1), new ReopenGateClock(), (k, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false, null, null, maintenance);
        handle.open();
        handles.put(key, handle);
        return handle;
    }

    private static String ownerOf(String key) {
        return key.substring(0, key.indexOf('-'));
    }

    private final class FakeRpc implements ClusterRpc {
        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type) {
            return call(target, command, body, type, Duration.ofSeconds(1));
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
            if (command.equals(Commands.OPEN)) {
                return type.cast(open(target.value(), ((OpenRequest) body).seriesKey(), timeout));
            }
            if (command.equals(Commands.WRITE_BATCH)) {
                Map<String, SeriesStatus> status = new LinkedHashMap<>();
                for (SeriesWrite write : ((WriteBatchRequest) body).writes()) {
                    // Os donos em manutenção respondem NOT_OPEN sempre; Y só na primeira escrita de cada série
                    // (restart do nó).
                    boolean toMaintenance = inMaintenance.contains(target.value());
                    if (toMaintenance) {
                        notOpenToMaintenance.incrementAndGet();
                    }
                    boolean notOpen = toMaintenance || notOpenSent.add(write.seriesKey());
                    status.put(write.seriesKey(), notOpen ? SeriesStatus.NOT_OPEN : SeriesStatus.OK);
                }
                return type.cast(new WriteBatchResponse(status, Map.of(), Map.of()));
            }
            throw new AssertionError("comando inesperado: " + command);
        }

        private SeriesStatusResponse open(String target, String key, Duration timeout) {
            if (initialOpen) {
                return new SeriesStatusResponse(SeriesStatus.OK, target, null);
            }
            AtomicInteger inFlight = openInFlight.computeIfAbsent(key, ignored -> new AtomicInteger());
            maxOpenInFlightPerSeries.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                if (inMaintenance.contains(target)) {
                    // O nó caiu logo depois de responder NOT_OPEN: o OPEN só tem falha de transporte (na hora, ou
                    // depois de esperar a resposta até o prazo).
                    if (holdOpenUntilTimeout) {
                        sleep(timeout.toMillis());
                        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta de " + target);
                    }
                    sleep(20L);
                    throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "No connection available for " + target,
                            new IOException("connection refused"));
                }
                return new SeriesStatusResponse(SeriesStatus.OK, target, null);
            } finally {
                inFlight.decrementAndGet();
            }
        }

        @Override
        public NodeId localId() {
            return NodeId.of("client");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(NodeId.of("leader"));
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido", e);
        }
    }

    private static final class FixedPlacement implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String key, String hash) {
            return new SeriesPlacement(ownerOf(key), null, PlacementState.ACTIVE, null, 0, 0, null, false, null,
                    "fixture-generation", null);
        }

        @Override
        public SeriesPlacement resolve(String key, String hash, GeometryDescriptor geometry, Duration maxWait) {
            return resolve(key, hash);
        }

        @Override
        public SeriesPlacement resolveExisting(String key, Duration maxWait) {
            return resolve(key, null);
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String key, Duration maxWait) {
            return resolve(key, null);
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String key) {
            return Optional.of(resolve(key, null));
        }

        @Override
        public void invalidate(String key) {
        }

        @Override
        public void noteOwner(String key, String newOwner) {
        }
    }
}
