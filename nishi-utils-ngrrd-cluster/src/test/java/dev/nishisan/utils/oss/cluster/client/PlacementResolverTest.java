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
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.PlaceRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link PlacementResolver} com {@link RecordingClusterRpc} fake e {@link BoundedRouteCache} real — sem
 * {@code ClusterCoordinator}/{@code Transport}. O cliente não tem réplica do catálogo (8.17, §5.1): o que o resolver
 * sabe sem RPC é o que está no cache.
 */
class PlacementResolverTest {

    private static final NodeId LEADER = NodeId.of("leader-1");
    private static final NodeId CLIENT = NodeId.of("client-under-test");

    private RecordingClusterRpc rpc;
    private BoundedRouteCache cache;
    private PlacementResolver resolver;

    @BeforeEach
    void setUp() {
        rpc = new RecordingClusterRpc(CLIENT);
        rpc.leader(LEADER);
        cache = new BoundedRouteCache(100, Clock.systemUTC());
        resolver = resolver(cache, Clock.systemUTC());
    }

    /** O cache já conhece {@code placement}, sem a retenção de 2 s que uma resposta recém-chegada do líder tem. */
    private void cached(String seriesKey, SeriesPlacement placement) {
        cache.routeRetired(seriesKey, placement.ownerNodeId(), placement.generationId(), null, 0L);
    }

    @Test
    void entradaDoCacheRespondeSemChamarOLider() {
        SeriesPlacement known = SeriesPlacement.active("storage-b", 1_000L);
        cached("series-1", known);

        assertEquals("storage-b", resolver.resolve("series-1", "hash-1").ownerNodeId());
        SeriesPlacement existing = resolver.resolveExisting("series-1", Duration.ofSeconds(1));

        assertEquals("storage-b", existing.ownerNodeId());
        assertEquals(known.generationId(), existing.generationId());
        assertEquals(PlacementState.ACTIVE, existing.state());
        assertEquals(0, rpc.calls().size(), "não deveria ter chamado o líder com a série no cache");
    }

    @Test
    void chamaOLiderQuandoOCacheNaoConheceASerie() {
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.PLACE, cmd);
            // 8.10.0: o resolver anuncia que entende PLACEMENT_UNAVAILABLE.
            assertEquals(new PlaceRequest("series-1", "hash-1", null, null, null, false, true), body);
            return new PlaceResponse(SeriesStatus.OK, placed, null, null);
        });

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(1, rpc.calls().size());
        assertEquals(LEADER, rpc.calls().get(0).target());
    }

    @Test
    void resolveComDefinitionNameEnviaONomeAoLider() {
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L).withDefinitionName("ifaceStats", 1_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.PLACE, cmd);
            assertEquals(new PlaceRequest("series-1", "hash-1", null, null, "ifaceStats", false, true), body);
            return new PlaceResponse(SeriesStatus.OK, placed, null, null);
        });

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1", null, Duration.ofSeconds(5), "ifaceStats");

        assertEquals(placed, resolved);
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void placeComFalhaDeTransporteNaPrimeiraTentativaRetentaEConclui() {
        // B3 (achado do Refuter): TIMEOUT/REMOTE_ERROR(IOException) ao chamar o líder não deve subir
        // direto — o resolver retenta com backoff em vez de propagar a falha de transporte.
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "timeout simulado");
        });
        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.OK, placed, null, null));

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(2, rpc.calls().size());
        assertEquals(LEADER, rpc.calls().get(0).target());
        assertEquals(LEADER, rpc.calls().get(1).target());
    }

    @Test
    void reResolveOLiderAposNotLeaderERepeteAChamada() {
        NodeId secondLeader = NodeId.of("leader-2");
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);

        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.NOT_LEADER, null,
                "este nó não é o líder atual", secondLeader.value()));
        rpc.respondNext((cmd, body) -> {
            rpc.leader(secondLeader);
            return new PlaceResponse(SeriesStatus.OK, placed, null, null);
        });

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(2, rpc.calls().size());
        assertEquals(LEADER, rpc.calls().get(0).target());
    }

    @Test
    void usaOLeaderNodeIdDaRespostaNotLeaderSemReconsultarRpcLeaderId() {
        // B2 (achado do Refuter): a 2a tentativa vai direto ao líder indicado na resposta NOT_LEADER —
        // rpc.leader() nunca muda aqui (continua devolvendo LEADER, que já sabemos estar errado), então
        // só passa se o resolver usou response.leaderNodeId() em vez de reconsultar rpc.leaderId().
        NodeId indicatedLeader = NodeId.of("leader-2");
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);

        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.NOT_LEADER, null,
                "este nó não é o líder atual", indicatedLeader.value()));
        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.OK, placed, null, null));

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(2, rpc.calls().size());
        assertEquals(LEADER, rpc.calls().get(0).target());
        assertEquals(indicatedLeader, rpc.calls().get(1).target());
    }

    @Test
    void semLeaderNodeIdNaRespostaCaiDeVoltaParaRpcLeaderId() {
        // Sem indicação de líder na resposta NOT_LEADER (leaderNodeId == null), o fallback continua
        // sendo rpc.leaderId() — atualizado aqui (como efeito colateral da 1a resposta, antes da 2a
        // tentativa escolher o alvo) simulando a reconvergência do gossip.
        NodeId fallbackLeader = NodeId.of("leader-2");
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);

        rpc.respondNext((cmd, body) -> {
            rpc.leader(fallbackLeader);
            return new PlaceResponse(SeriesStatus.NOT_LEADER, null, "este nó não é o líder atual", null);
        });
        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.OK, placed, null, null));

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(2, rpc.calls().size());
        assertEquals(LEADER, rpc.calls().get(0).target());
        assertEquals(fallbackLeader, rpc.calls().get(1).target());
    }

    @Test
    void lancaExcecaoComCodigoNoStorageNodeAvailable() {
        rpc.respondDefault((cmd, body) ->
                new PlaceResponse(SeriesStatus.NO_STORAGE_NODE_AVAILABLE, null, "sem candidatos", null));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve("series-1", "hash-1"));
        assertEquals(ErrorCode.NO_STORAGE_NODE_AVAILABLE, ex.code());
    }

    @Test
    void placementUnavailableLancaNaHoraComCodigoENosSemRetentar() {
        rpc.respondDefault((cmd, body) -> new PlaceResponse(SeriesStatus.PLACEMENT_UNAVAILABLE, null,
                "series=series-1; ngrrd.series.inspect sem resposta de [storage-b, storage-c]", null,
                List.of("storage-b", "storage-c")));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve("series-1", "hash-1"));

        assertEquals(ErrorCode.PLACEMENT_UNAVAILABLE, ex.code());
        assertEquals(List.of("storage-b", "storage-c"), ex.unavailableNodeIds());
        assertTrue(ex.getMessage().contains("ngrrd.series.inspect"), ex.getMessage());
        assertEquals(1, rpc.calls().size(), "falha transitória do gate não é retentada pelo resolver");
    }

    @Test
    void statusDesconhecidoDoLiderViraRemoteErrorSemNpe() {
        // Líder mais novo: o codec lê um status que esta versão não conhece como null.
        rpc.respondDefault((cmd, body) -> new PlaceResponse(null, null, "status futuro", null));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve("series-1", "hash-1"));

        assertEquals(ErrorCode.REMOTE_ERROR, ex.code());
        assertTrue(ex.getMessage().contains("status desconhecido"), ex.getMessage());
        assertTrue(ex.unavailableNodeIds().isEmpty());
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void noteOwnerTrocaODonoNoCacheEMantemAGeracaoSemRpc() {
        SeriesPlacement known = SeriesPlacement.active("storage-a", 1_000L);
        cached("series-1", known);
        resolver.noteOwner("series-1", "storage-c");

        SeriesPlacement placement = resolver.resolve("series-1", "hash-1");

        assertEquals("storage-c", placement.ownerNodeId());
        assertEquals(known.generationId(), placement.generationId());
        assertEquals(PlacementState.ACTIVE, placement.state());
        assertEquals(0, rpc.calls().size());
    }

    @Test
    void invalidateForcaNovaConsultaAoLider() {
        cached("series-1", SeriesPlacement.active("storage-b", 1_000L));
        resolver.invalidate("series-1");

        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondDefault((cmd, body) -> new PlaceResponse(SeriesStatus.OK, placed, null, null));

        SeriesPlacement resolved = resolver.resolve("series-1", "hash-1");

        assertEquals(placed, resolved);
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void leaderRedirectAndTransportFailureUseOnlyTheCallersRemainingBudget() {
        long[] now = {0};
        Clock clock = new Clock() {
            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return this; }
            public Instant instant() { return Instant.ofEpochMilli(now[0]); }
            public long millis() { return now[0]; }
        };
        List<Duration> budgets = new ArrayList<>();
        ClusterRpc boundedRpc = new ClusterRpc() {
            public <R> R call(NodeId target, String command, Object body, Class<R> type) {
                throw new AssertionError("placement RPC must be bounded");
            }
            public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
                budgets.add(timeout);
                if (budgets.size() == 1) {
                    now[0] += 70;
                    return type.cast(new PlaceResponse(SeriesStatus.NOT_LEADER, null, null, "leader-2"));
                }
                assertEquals(NodeId.of("leader-2"), target);
                now[0] += timeout.toMillis();
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "slow leader");
            }
            public NodeId localId() { return CLIENT; }
            public Optional<NodeId> leaderId() { return Optional.of(LEADER); }
        };
        RetryPolicy boundedRetry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(1), Duration.ofMillis(2));
        var bounded = new PlacementResolver(new BoundedRouteCache(100, clock), boundedRpc, boundedRetry, clock,
                new CatalogLookupClient(boundedRpc, boundedRetry, clock, 2000, CapabilityFixtures.advertisingAll()));

        assertEquals(ErrorCode.TIMEOUT, assertThrows(NgrrdClusterException.class,
                () -> bounded.resolve("uncached", "hash", null, Duration.ofMillis(100))).code());

        assertEquals(List.of(Duration.ofMillis(100), Duration.ofMillis(30)), budgets);
        assertEquals(100, now[0]);
    }

    @Test
    @Timeout(2)
    void waitingForLeaderDoesNotRestartTheFullRetryTimeout() {
        rpc.leader(null);
        long start = System.nanoTime();
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> resolver.resolve("uncached", "hash", null, Duration.ofMillis(30)));
        assertTrue(failure.code() == ErrorCode.NO_LEADER || failure.code() == ErrorCode.TIMEOUT);
        assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() < 500);
        assertTrue(rpc.calls().isEmpty());
    }

    @Test
    void resolveExistingComMissConsultaLiderENuncaFazPlace() {
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of("series-1", placed));
        });

        SeriesPlacement resolved = resolver.resolveExisting("series-1", Duration.ofSeconds(1));

        assertEquals(placed, resolved);
        assertTrue(rpc.calls().stream().noneMatch(c -> c.command().equals(Commands.PLACE)),
                "resolveExisting nunca deveria disparar PLACE");
    }

    @Test
    void resolveExistingAusenteNoLiderLancaSeriesNotFound() {
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(Map.of()));

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class,
                () -> resolver.resolveExisting("series-1", Duration.ofSeconds(1)));

        assertEquals("series-1", ex.seriesKey());
        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, ex.reason());
    }

    @Test
    void handleSomenteLeituraComWrongOwnerSemDonoTerminaEmNotPlaced() {
        // Ponta a ponta no cliente: o dono responde WRONG_OWNER sem dono (o líder não tem placement), o
        // handle re-resolve por resolveExisting, o líder confirma a ausência e a exceção sai NOT_PLACED.
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of("series-1", placed));
        });
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.OPEN, cmd);
            return new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, null, null);
        });
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of());
        });
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(1), Duration.ofMillis(5));
        RemoteSeriesHandle handle = new RemoteSeriesHandle("series-1", "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), resolver, rpc, new UnusedWriteBuffer(),
                retry, Duration.ofSeconds(1), Duration.ofSeconds(1), Clock.systemUTC(), (key, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class, handle::open);

        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, ex.reason());
        assertTrue(rpc.calls().stream().noneMatch(c -> c.command().equals(Commands.PLACE)),
                "handle somente leitura nunca posiciona");
    }

    @Test
    void handleSomenteLeituraComCacheVelhoEWrongOwnerSemDonoTerminaRapidoEmNotPlaced() {
        // O cache ainda diz storage-a, mas o líder já não tem placement: o dono responde WRONG_OWNER sem
        // dono e o handle precisa confirmar direto com o líder, sem voltar ao cache.
        cached("series-1", SeriesPlacement.active("storage-a", 1_000L));
        rpc.respondDefault((cmd, body) -> switch (cmd) {
            case Commands.OPEN -> new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, null, null);
            case Commands.CATALOG_LOOKUP -> CatalogLookupResponse.ok(Map.of());
            default -> throw new AssertionError("comando inesperado: " + cmd);
        });
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(1), Duration.ofMillis(5));
        RemoteSeriesHandle handle = new RemoteSeriesHandle("series-1", "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), resolver, rpc, new UnusedWriteBuffer(),
                retry, Duration.ofSeconds(1), Duration.ofSeconds(1), Clock.systemUTC(), (key, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);
        long start = System.nanoTime();

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class, handle::open);

        long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();
        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, ex.reason());
        assertTrue(elapsedMs < 2_000, "deveria terminar sem esperar o retryTimeout; levou " + elapsedMs + " ms");
        assertEquals(List.of(Commands.OPEN, Commands.CATALOG_LOOKUP),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
    }

    @Test
    void handleSomenteLeituraComCacheVelhoEWrongOwnerSemDonoSegueComODonoDoLider() {
        cached("series-1", SeriesPlacement.active("storage-a", 1_000L));
        SeriesPlacement atLeader = SeriesPlacement.active("storage-b", 2_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.OPEN, cmd);
            return new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, null, null);
        });
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of("series-1", atLeader));
        });
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.OPEN, cmd);
            return new SeriesStatusResponse(SeriesStatus.OK, "storage-b", null, Boolean.TRUE);
        });
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(1), Duration.ofMillis(5));
        RemoteSeriesHandle handle = new RemoteSeriesHandle("series-1", "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(false), resolver, rpc, new UnusedWriteBuffer(),
                retry, Duration.ofSeconds(1), Duration.ofSeconds(1), Clock.systemUTC(), (key, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);

        handle.open();

        List<RecordingClusterRpc.Recorded> calls = rpc.calls();
        assertEquals(3, calls.size());
        assertEquals(NodeId.of("storage-a"), calls.get(0).target());
        assertEquals(NodeId.of("storage-b"), calls.get(2).target(), "segue com o dono informado pelo líder");
    }

    @Test
    void resolveExistingAtLeaderIgnoraOCache() {
        cached("series-1", SeriesPlacement.active("storage-a", 1_000L));
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(Map.of()));

        SeriesNotFoundException ex = assertThrows(SeriesNotFoundException.class,
                () -> resolver.resolveExistingAtLeader("series-1", Duration.ofSeconds(1)));

        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, ex.reason());
        assertEquals(List.of(Commands.CATALOG_LOOKUP),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList());
    }

    @Test
    void resolveExistingComPlacementMigrandoNoLiderNaoGravaNoCache() {
        SeriesPlacement before = SeriesPlacement.active("storage-a", 1_000L);
        SeriesPlacement migratingAtLeader = SeriesPlacement.migrating(before, "storage-b", "mig-1", 2_000L);
        rpc.respondDefault((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of("series-1", migratingAtLeader));
        });

        SeriesPlacement first = resolver.resolveExisting("series-1", Duration.ofSeconds(1));
        // Sem override gravado (placement não ACTIVE), a segunda chamada consulta o líder de novo.
        SeriesPlacement second = resolver.resolveExisting("series-1", Duration.ofSeconds(1));

        assertEquals(migratingAtLeader, first);
        assertEquals(migratingAtLeader, second);
        assertEquals(2, rpc.calls().size(), "placement MIGRATING não deveria ser cacheado como override");
    }

    @Test
    @Timeout(2)
    void resolveExistingSemLiderLancaNgrrdClusterExceptionENaoSeriesNotFound() {
        rpc.leader(null);

        assertThrows(NgrrdClusterException.class,
                () -> resolver.resolveExisting("series-1", Duration.ofMillis(30)));
        assertTrue(rpc.calls().isEmpty(), "sem líder eleito, nenhuma chamada deveria ter sido feita");
    }

    @Test
    void placeNoLiderTambemEAutoritativo() {
        long[] now = {10_000L};
        PlacementResolver clocked = resolverWithClock(now);
        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.OK,
                SeriesPlacement.active("storage-b", 9_000L), null, null));
        clocked.resolve("series-1", "hash-1");

        clocked.noteOwner("series-1", "storage-a");

        assertEquals("storage-b", clocked.placementCached("series-1").orElseThrow().ownerNodeId());
    }

    @Test
    void consultaEmLoteAoLiderFazUmaUnicaChamada() {
        long[] now = {10_000L};
        PlacementResolver clocked = resolverWithClock(now);
        SeriesPlacement active = SeriesPlacement.active("storage-c", 3_000L);
        SeriesPlacement migrating = SeriesPlacement.migrating(SeriesPlacement.active("storage-a", 1_000L),
                "storage-b", "mig-1", 2_000L);
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(
                Map.of("s3", SeriesPlacement.active("storage-x", 500L))));
        clocked.resolveExistingAtLeader("s3", Duration.ofSeconds(1));
        assertTrue(clocked.placementCached("s3").isPresent());
        now[0] += 10L;
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            return CatalogLookupResponse.ok(Map.of("s1", active, "s2", migrating));
        });

        Map<String, SeriesPlacement> found = clocked.resolveExistingAtLeader(List.of("s1", "s2", "s3"),
                Duration.ofSeconds(1));

        assertEquals(Map.of("s1", active, "s2", migrating), found);
        assertEquals(2, rpc.calls().size(), "uma única consulta para o lote inteiro");
        assertEquals(Optional.empty(), clocked.placementCached("s3"), "ausente no líder descarta a entrada");
        clocked.noteOwner("s1", "storage-a");
        assertEquals("storage-c", clocked.placementCached("s1").orElseThrow().ownerNodeId(),
                "ACTIVE do lote vira entrada autoritativa");
    }

    // ------------------------------------------------------------ geração apagada

    @Test
    void lapideDeGeracaoAntigaNaoEscondeANova() {
        SeriesPlacement old = SeriesPlacement.active("storage-a", 1_000L);
        SeriesPlacement fresh = SeriesPlacement.active("storage-a", 2_000L);
        cached("series-1", fresh);

        resolver.noteDeleted("series-1", old.generationId());

        assertEquals(fresh.generationId(), resolver.placementCached("series-1").orElseThrow().generationId());
        assertFalse(resolver.masksDeletedGeneration("series-1"));
    }

    @Test
    void ausenciaNoLiderTiraALapide() {
        long[] now = {10_000L};
        PlacementResolver clocked = resolverWithClock(now);
        clocked.noteDeleted("series-1", "g1");
        now[0] += 10L;
        rpc.respondDefault((cmd, body) -> CatalogLookupResponse.ok(Map.of()));

        assertThrows(SeriesNotFoundException.class,
                () -> clocked.resolveExisting("series-1", Duration.ofSeconds(1)));

        assertFalse(clocked.masksDeletedGeneration("series-1"));
        assertTrue(clocked.placementCached("series-1").isEmpty());
    }

    @Test
    void respostaAntigaDoLiderNaoMostraAGeracaoApagada() {
        SeriesPlacement removed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            // A exclusão chega enquanto o líder responde com a geração que ela apagou.
            resolver.noteDeleted("series-1", removed.generationId());
            return CatalogLookupResponse.ok(Map.of("series-1", removed));
        });

        resolver.resolveExistingAtLeader("series-1", Duration.ofSeconds(1));
        assertTrue(resolver.placementCached("series-1").isEmpty());
        assertTrue(resolver.masksDeletedGeneration("series-1"));
    }

    @Test
    @Timeout(60)
    void reaberturaDaSerieRecriadaDepoisDaLapideNaoViraSeriesDeleted() {
        AtomicLong skippedMs = new AtomicLong();
        Clock clock = new Clock() {
            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return this; }
            public Instant instant() { return Instant.ofEpochMilli(System.currentTimeMillis() + skippedMs.get()); }
        };
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(1), Duration.ofMillis(5));
        PlacementResolver clocked = resolver(new BoundedRouteCache(100, clock), clock);
        SeriesPlacement removed = SeriesPlacement.active("storage-a", 1_000L);
        SeriesPlacement recreated = SeriesPlacement.active("storage-b", 2_000L);
        clocked.noteDeleted("series-1", removed.generationId());
        skippedMs.addAndGet(10L);
        rpc.respondDefault((cmd, body) -> switch (cmd) {
            case Commands.PLACE -> new PlaceResponse(SeriesStatus.OK, recreated, null, null);
            case Commands.CATALOG_LOOKUP -> CatalogLookupResponse.ok(Map.of("series-1", recreated));
            case Commands.OPEN -> new SeriesStatusResponse(SeriesStatus.OK, "storage-b", null, Boolean.TRUE);
            default -> throw new AssertionError("comando inesperado: " + cmd);
        });
        RemoteSeriesHandle handle = new RemoteSeriesHandle("series-1", "yaml: fake", "hash-1", Map.of(),
                Ngrrd.OpenOptions.defaults(), clocked, rpc, new DiscardingWriteBuffer(), retry,
                Duration.ofSeconds(1), Duration.ofSeconds(1), clock, (key, closed) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);
        handle.open();
        assertEquals(recreated.generationId(), handle.generationId());
        assertTrue(clocked.placementCached("series-1").isPresent());
        skippedMs.addAndGet(2_001L);

        assertTrue(handle.reopen(), "a geração nova está viva no líder");
        assertTrue(handle.isOpen());
    }

    // ------------------------------------------------------------ validade da entrada (§5.1)

    @Test
    void entradaValeAteSerDesmentida() {
        long[] now = {10_000L};
        PlacementResolver light = resolverWithClock(now);
        SeriesPlacement placed = SeriesPlacement.active("storage-b", 4_000L);
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(Map.of("series-1", placed)));
        light.resolveExisting("series-1", Duration.ofSeconds(1));

        now[0] += 3_600_000L;

        assertEquals(placed, light.resolveExisting("series-1", Duration.ofSeconds(1)));
        assertEquals(placed, light.resolve("series-1", "hash-1"));
        assertEquals(1, rpc.calls().size());
    }

    @Test
    void dicaSegueARetencaoDaRespostaDoLider() {
        long[] now = {10_000L};
        PlacementResolver light = resolverWithClock(now);
        SeriesPlacement atLeader = SeriesPlacement.active("storage-c", 5_000L);
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(Map.of("series-1", atLeader)));
        light.resolveExistingAtLeader("series-1", Duration.ofSeconds(1));

        now[0] += 1_999L;
        light.noteOwner("series-1", "storage-a");
        assertEquals("storage-c", light.placementCached("series-1").orElseThrow().ownerNodeId());

        now[0] += 1L;
        light.noteOwner("series-1", "storage-a");
        SeriesPlacement hinted = light.placementCached("series-1").orElseThrow();
        assertEquals("storage-a", hinted.ownerNodeId());
        assertEquals(5_000L, hinted.updatedAtEpochMs());
        assertEquals(atLeader.generationId(), hinted.generationId());
    }

    @Test
    void dicaDeSerieDesconhecidaNaoInventaGeracao() {
        long[] now = {10_000L};
        PlacementResolver light = resolverWithClock(now);
        light.noteOwner("series-1", "storage-a");
        assertTrue(light.placementCached("series-1").isEmpty());

        SeriesPlacement placed = SeriesPlacement.active("storage-b", 4_000L);
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.ok(Map.of("series-1", placed)));
        assertEquals(placed, light.resolveExisting("series-1", Duration.ofSeconds(1)));
    }

    @Test
    void lapideSoSaiPelaRespostaDoLider() {
        long[] now = {10_000L};
        PlacementResolver light = resolverWithClock(now);
        SeriesPlacement old = SeriesPlacement.active("storage-a", 1_000L);
        light.noteDeleted("series-1", old.generationId());
        light.invalidate("series-1");
        assertTrue(light.placementCached("series-1").isEmpty());
        assertTrue(light.masksDeletedGeneration("series-1"), "ler e invalidar não tiram a lápide");

        now[0] += 10L;
        SeriesPlacement fresh = SeriesPlacement.active("storage-b", 4_000L);
        rpc.respondNext((cmd, body) -> new PlaceResponse(SeriesStatus.OK, fresh, null, null));
        assertEquals(fresh, light.resolve("series-1", "hash-1"));
        assertFalse(light.masksDeletedGeneration("series-1"));
    }

    @Test
    void placeDaEscritaDiretaNaoGravaNoCache() {
        long[] now = {10_000L};
        PlacementResolver light = resolverWithClock(now);
        var definition = new DefinitionInterner.InternedDefinition("yaml: fake", "hash-1", null, "ifaceStats", "{a}");
        SeriesPlacement placed = SeriesPlacement.active("storage-a", 1_000L);
        rpc.respondNext((cmd, body) -> {
            assertEquals(new PlaceRequest("series-1", "hash-1", null, null, "ifaceStats", false, true), body);
            return new PlaceResponse(SeriesStatus.OK, placed, null, null);
        });

        SeriesPlacement resolved = light.placeForRoute("series-1",
                new RouteResolver.RouteRequest(definition, true, 0L, null, null), Duration.ofSeconds(1));

        assertEquals(placed, resolved);
        assertTrue(light.placementCached("series-1").isEmpty(), "a série só existe no dono depois do OPEN");
    }

    private PlacementResolver resolver(BoundedRouteCache routeCache, Clock clock) {
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(2), Duration.ofMillis(10), Duration.ofMillis(100));
        return new PlacementResolver(routeCache, rpc, retry, clock,
                new CatalogLookupClient(rpc, retry, clock, 2000, CapabilityFixtures.advertisingAll()));
    }

    private static Clock clockOf(long[] now) {
        return new Clock() {
            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return this; }
            public Instant instant() { return Instant.ofEpochMilli(now[0]); }
            public long millis() { return now[0]; }
        };
    }

    private PlacementResolver resolverWithClock(long[] now) {
        Clock clock = clockOf(now);
        return resolver(new BoundedRouteCache(100, clock), clock);
    }

    /** {@link WriteBuffer} sem efeito, para um handle que abre e reabre sem escrever. */
    private static final class DiscardingWriteBuffer implements WriteBuffer {
        @Override
        public void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context) {
        }

        @Override
        public void flushNodeSync(String ownerNodeId) {
        }

        @Override
        public void flushNodeSync(String ownerNodeId, Duration maxWait) {
        }
    }

    /** {@link WriteBuffer} que falha se for usado: um handle somente leitura nunca escreve. */
    private static final class UnusedWriteBuffer implements WriteBuffer {
        @Override
        public void enqueue(String ownerNodeId, SeriesWrite write, WriterContext context) {
            throw new AssertionError("handle somente leitura não deveria enfileirar escritas");
        }

        @Override
        public void flushNodeSync(String ownerNodeId) {
            throw new AssertionError("handle somente leitura não deveria drenar o buffer");
        }

        @Override
        public void flushNodeSync(String ownerNodeId, Duration maxWait) {
            throw new AssertionError("handle somente leitura não deveria drenar o buffer");
        }
    }
}
