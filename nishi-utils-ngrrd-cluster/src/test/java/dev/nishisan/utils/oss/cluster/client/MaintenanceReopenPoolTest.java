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

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pool de reabertura com um dono em manutenção (T9): a reabertura estendida das séries do dono X, em manutenção e com
 * mais séries que {@code reopenParallelism}, não pode atrasar a reabertura das séries de um dono saudável Y. Nenhuma
 * escrita se perde e nenhuma série tem duas reaberturas ao mesmo tempo.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MaintenanceReopenPoolTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final int REOPEN_PARALLELISM = 2;
    private static final int X_SERIES = 4;
    private static final int Y_SERIES = 2;
    private static final MaintenanceInfo INFO = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(10), Duration.ofMillis(100));
    /** Prazo normal de uma reabertura de Y: bem abaixo do retryTimeout e do maintenanceTimeout. */
    private static final Duration Y_REOPEN_BUDGET = Duration.ofSeconds(3);

    private final ClientMaintenance maintenance = new ClientMaintenance(
            nodeId -> X.equals(nodeId) ? Optional.of(INFO) : Optional.empty(), Duration.ofSeconds(30));
    private final Map<String, RemoteSeriesHandle> handles = new ConcurrentHashMap<>();
    /** Séries de Y que já receberam o NOT_OPEN da primeira escrita. */
    private final Set<String> notOpenSent = ConcurrentHashMap.newKeySet();
    private final Map<String, AtomicInteger> openInFlight = new ConcurrentHashMap<>();
    private final AtomicInteger maxOpenInFlightPerSeries = new AtomicInteger();
    private final AtomicInteger reopensToX = new AtomicInteger();
    private volatile boolean initialOpen = true;
    private WriteDispatcher dispatcher;

    @AfterEach
    void tearDown() {
        if (dispatcher != null) {
            dispatcher.close(Duration.ofMillis(500));
        }
    }

    @Test
    void donoEmManutencaoNaoAtrasaAReaberturaDasSeriesDeOutroDono() {
        dispatcher = new WriteDispatcher(new FakeRpc(), new FixedPlacement(), RETRY, 10, Duration.ofMillis(20),
                new BufferLimit.Samples(100_000), NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                key -> {
                    RemoteSeriesHandle handle = handles.get(key);
                    return handle != null && handle.reopen();
                }, (key, owner) -> { }, Clock.systemUTC(), null, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER, REOPEN_PARALLELISM);
        dispatcher.maintenanceView(maintenance.view());
        List<RemoteSeriesHandle> xHandles = new ArrayList<>();
        for (int i = 0; i < X_SERIES; i++) {
            xHandles.add(open(X + "-" + i));
        }
        List<RemoteSeriesHandle> yHandles = new ArrayList<>();
        for (int i = 0; i < Y_SERIES; i++) {
            yHandles.add(open(Y + "-" + i));
        }
        initialOpen = false;

        // As séries de X entram primeiro no pool: sem limite por dono, ocupariam as duas threads por até 30 s.
        xHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));
        Await.untilTrue("reaberturas de X em curso", Duration.ofSeconds(10), () -> reopensToX.get() >= 1);
        long startedAt = System.nanoTime();
        yHandles.forEach(handle -> handle.write("in", new Sample(1L, 1.0)));

        Await.untilTrue("as escritas de Y confirmadas depois da reabertura", Y_REOPEN_BUDGET.plusSeconds(2),
                () -> dispatcher.samplesSent() >= Y_SERIES);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

        assertTrue(elapsedMs < Y_REOPEN_BUDGET.toMillis(),
                "a reabertura de Y esperou atrás de X em manutenção: " + elapsedMs + " ms");
        assertEquals(Y_SERIES, dispatcher.samplesSent(), "só as escritas de Y podem ter saído");
        assertEquals(0L, dispatcher.samplesFailed(), "nenhuma escrita de X se perde");
        assertEquals((long) X_SERIES, dispatcher.bufferedSamples().get(X), "as escritas de X continuam retidas");
        assertEquals(1, maxOpenInFlightPerSeries.get(), "nenhuma série com duas reaberturas ao mesmo tempo");
    }

    private RemoteSeriesHandle open(String key) {
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml", "hash", Map.of(),
                Ngrrd.OpenOptions.defaults(), new FixedPlacement(), new FakeRpc(), dispatcher, RETRY,
                Duration.ofSeconds(1), Duration.ofSeconds(1), Clock.systemUTC(), (k, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false, null, null, maintenance);
        handle.open();
        handles.put(key, handle);
        return handle;
    }

    private static String ownerOf(String key) {
        return key.startsWith(X + "-") ? X : Y;
    }

    private final class FakeRpc implements ClusterRpc {
        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type) {
            return call(target, command, body, type, Duration.ofSeconds(1));
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
            if (command.equals(Commands.OPEN)) {
                return type.cast(open(target.value(), ((OpenRequest) body).seriesKey()));
            }
            if (command.equals(Commands.WRITE_BATCH)) {
                Map<String, SeriesStatus> status = new LinkedHashMap<>();
                for (SeriesWrite write : ((WriteBatchRequest) body).writes()) {
                    // X responde NOT_OPEN sempre; Y só na primeira escrita de cada série (restart do nó).
                    boolean notOpen = X.equals(target.value()) || notOpenSent.add(write.seriesKey());
                    status.put(write.seriesKey(), notOpen ? SeriesStatus.NOT_OPEN : SeriesStatus.OK);
                }
                return type.cast(new WriteBatchResponse(status, Map.of(), Map.of()));
            }
            throw new AssertionError("comando inesperado: " + command);
        }

        private SeriesStatusResponse open(String target, String key) {
            if (initialOpen) {
                return new SeriesStatusResponse(SeriesStatus.OK, target, null);
            }
            AtomicInteger inFlight = openInFlight.computeIfAbsent(key, ignored -> new AtomicInteger());
            maxOpenInFlightPerSeries.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                if (X.equals(target)) {
                    reopensToX.incrementAndGet();
                    // O nó X caiu logo depois de responder NOT_OPEN: o OPEN só tem falha de transporte.
                    sleep(20L);
                    throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "No connection available for x",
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
