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
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.RouteMetrics;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Origem de cada métrica de {@link RouteMetrics} publicada pelo cliente (8.17, §9.6). */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class ClientRouteMetricsTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String OWNER = "storage-a";
    private static final String GENERATION = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));

    private final RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));

    /** Uma fonte com um valor próprio por contador da escrita direta. */
    private static final class FixedCounters implements DirectWriteCounters {
        @Override
        public long lookupBatches() {
            return 101L;
        }

        @Override
        public long lookupKeys() {
            return 102L;
        }

        @Override
        public long created() {
            return 103L;
        }

        @Override
        public int unreportedFailures() {
            return 104;
        }

        @Override
        public long samples() {
            return 105L;
        }
    }

    private WriteDispatcher newDispatcher() {
        return new WriteDispatcher(rpc, new FixedPlacementLookup(OWNER, GENERATION), RETRY, 100,
                Duration.ofMinutes(10), 10_000, NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER);
    }

    private static void write(WriteDispatcher dispatcher, String prefix, int count) {
        for (int i = 0; i < count; i++) {
            FakeWriterContext writer = new FakeWriterContext().epoch(5L);
            dispatcher.beginGeneration(prefix + i, GENERATION, OWNER, writer, 5L);
            dispatcher.enqueue(OWNER, new SeriesWrite(prefix + i, "in", 1L, 1d, GENERATION), writer);
        }
        dispatcher.flushNodeSync(OWNER, AWAIT);
    }

    /** Todos os valores são diferentes: trocar duas fontes de lugar aparece. */
    @Test
    void cadaMetricaVemDaPropriaFonte() {
        BatchEpochNodes nodes = new BatchEpochNodes();
        nodes.versions.put(OWNER, BatchEpochNodes.Version.V816); // não ecoa a época do lote: um reenvio
        nodes.advertisedAt.put(OWNER, 100L);
        rpc.respondByTarget(nodes::respond);
        WriteDispatcher dispatcher = newDispatcher();
        WriteDispatcher handleDispatcher = newDispatcher();
        try {
            dispatcher.batchEpochSupport(nodes.support());
            dispatcher.routeLimits(new WriteDispatcher.RouteLimits(Duration.ZERO, 1_000, Duration.ZERO));
            write(dispatcher, "evicted-", 7);
            Await.untilTrue("rotas ociosas saem", AWAIT, () -> {
                dispatcher.sweepRoutes();
                return dispatcher.routes() == 0;
            });
            write(dispatcher, "active-", 3);

            BoundedRouteCache routeCache = new BoundedRouteCache(2, Clock.systemUTC());
            for (int i = 0; i < 8; i++) {
                routeCache.leaderAnswered("s" + i, new SeriesPlacement(OWNER, null, PlacementState.ACTIVE, null, 1L,
                        1L, null, false, null, GENERATION, null), routeCache.now());
            }
            for (int i = 0; i < 4; i++) {
                assertNotNull(routeCache.lookup("s7"));
            }
            for (int i = 0; i < 5; i++) {
                assertNull(routeCache.lookup("ausente"));
            }

            AtomicLong nanos = new AtomicLong(1L);
            SeriesHandleCache handles = new SeriesHandleCache(0, Duration.ofNanos(1), key -> false, nanos::get);
            List<NgrrdHandle> alive = new ArrayList<>();
            for (int i = 0; i < 8 + 9; i++) {
                String key = "h" + i;
                alive.add(handles.open(key, true, () -> openHandle(key, handleDispatcher, handles)));
            }
            nanos.addAndGet(1_000L);
            handles.sweep();
            for (int i = 0; i < 9; i++) {
                assertTrue(((IdleHandleTracker.TrackedHandle) handles.entry("h" + i)).enqueue());
            }

            assertEquals(new RouteMetrics(3, 2, 4L, 5L, 6L, 7L, 101L, 102L, 103L, 104, 8, 9L, 106L, 105L, 1L),
                    DefaultNgrrdClusterClient.routeMetrics(dispatcher, routeCache, handles, 106L,
                            new FixedCounters()));
            assertEquals(17, alive.size());
        } finally {
            dispatcher.close();
            handleDispatcher.close();
        }
    }

    private RemoteSeriesHandle openHandle(String key, WriteDispatcher dispatcher, SeriesHandleCache handles) {
        RemoteSeriesHandle handle = new RemoteSeriesHandle(key, "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults(), new FixedPlacementLookup(OWNER, GENERATION), rpc, dispatcher, RETRY,
                Duration.ofSeconds(5), Duration.ofSeconds(5), Clock.systemUTC(), handles::remove,
                CapabilityFixtures.advertisingAll(), () -> false);
        handle.open();
        return handle;
    }

    /** {@code metrics()} do cliente montado como em produção, com o próprio cache de rotas e o de handles. */
    @Test
    void clientePublicaAsMetricasDasRotasEDosHandles(@TempDir Path dataDir) throws Exception {
        String key = "device:r1/iface:eth0";
        Map<String, String> tags = Map.of("deviceId", "r1", "interfaceId", "eth0");
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        SeriesPlacement placement = new SeriesPlacement(OWNER, null, PlacementState.ACTIVE, null, 1L, 1L, null, false,
                null, GENERATION, null);
        rpc.leader(NodeId.of("leader"));
        rpc.respondByTarget((target, command, body) -> switch (command) {
            case Commands.CATALOG_LOOKUP -> CatalogLookupResponse.ok(Map.of(key, placement));
            case Commands.PLACE -> new PlaceResponse(SeriesStatus.OK, placement, null, null);
            case Commands.OPEN -> new SeriesStatusResponse(((OpenRequest) body).yaml() == null
                    ? SeriesStatus.DEFINITION_UNKNOWN : SeriesStatus.OK, target.value(), null, Boolean.TRUE);
            default -> new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE);
        });
        NgrrdClusterConfig config = NgrrdClusterConfig.builder().clientId("client-under-test").host("127.0.0.1")
                .port(0).peers("127.0.0.1:1").dataDir(dataDir).batchMaxDelay(Duration.ofMillis(10))
                .handlesIdleTtl(Duration.ofMillis(1)).build();
        NGridNode node = DefaultNgrrdClusterClient.nodeBuilder(config, dataDir).start();
        try (DefaultNgrrdClusterClient client = DefaultNgrrdClusterClient.assemble(config, node, dataDir, false,
                new ClientCatalogView(node), rpc, CapabilityFixtures.advertisingAll())) {
            NgrrdHandle handle = client.open(yaml, tags);
            Await.untilTrue("handle fraco no snapshot", AWAIT,
                    () -> client.metrics().routeMetrics().handlesWeak() == 1);

            ClientMetricsSnapshot snapshot = client.metrics();
            assertEquals(1, snapshot.openHandles(), "o handle fraco continua contado");
            assertEquals(new RouteMetrics(snapshot.routes(), 1, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0, 1, 0L, 1L, 0L, 0L),
                    snapshot.routeMetrics());
            handle.close();
        }
    }
}
