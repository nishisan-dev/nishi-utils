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
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DeleteBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Séries apagadas e recriadas vistas por {@code open} e {@code deleteSeries} (8.17, §5.1): o cliente montado como em
 * produção, com um nó NGrid real e sozinho e a rede trocada por {@link RecordingClusterRpc}.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RemovedGenerationClientTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final NodeId LEADER = NodeId.of("leader");
    private static final NodeId A = NodeId.of("storage-a");
    private static final Map<String, String> TAGS = Map.of("deviceId", "r1", "interfaceId", "eth0");
    private static final String KEY = "device:r1/iface:eth0";
    private static final DeletePrecondition ANY = new DeletePrecondition(Long.MAX_VALUE);

    @TempDir
    private Path dataDir;
    private final RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
    private DefaultNgrrdClusterClient client;
    private String yaml;
    /** Placement da série no líder; {@code null} se ela não existe. */
    private volatile SeriesPlacement atLeader;
    /** Roda uma vez, entre a consulta ao líder ser respondida e o cliente receber a resposta. */
    private volatile Runnable duringLookup;
    /** Segura a resposta dos lotes enquanto não for {@code null}. */
    private volatile CountDownLatch batchGate;
    private final CountDownLatch batchHeld = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"));
        rpc.leader(LEADER);
        rpc.respondByTarget((target, command, body) -> switch (command) {
            case Commands.CATALOG_LOOKUP -> {
                CatalogLookupResponse answer =
                        CatalogLookupResponse.ok(atLeader == null ? Map.of() : Map.of(KEY, atLeader));
                Runnable action = duringLookup;
                duringLookup = null;
                if (action != null) {
                    action.run();
                }
                yield answer;
            }
            case Commands.PLACE -> new PlaceResponse(SeriesStatus.OK, atLeader, null, null);
            case Commands.SERIES_DELETE_BATCH -> {
                atLeader = null;
                yield new DeleteBatchResponse(Map.of(KEY, DeleteResult.of(DeleteStatus.DELETED, A.value())));
            }
            case Commands.WRITE_BATCH -> {
                CountDownLatch gate = batchGate;
                if (gate != null) {
                    batchHeld.countDown();
                    await(gate);
                }
                yield new WriteBatchResponse(Map.of(KEY, SeriesStatus.OK), Map.of(), Map.of());
            }
            default -> new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE);
        });
        NgrrdClusterConfig config = NgrrdClusterConfig.builder().clientId("client-under-test").host("127.0.0.1")
                .port(0).peers("127.0.0.1:1").dataDir(dataDir).build();
        NGridNode node = DefaultNgrrdClusterClient.nodeBuilder(config, dataDir).start();
        client = DefaultNgrrdClusterClient.assemble(config, node, dataDir, false, new ClientCatalogView(node), rpc,
                CapabilityFixtures.advertisingAll());
    }

    @AfterEach
    void tearDown() {
        CountDownLatch gate = batchGate;
        if (gate != null) {
            gate.countDown();
        }
        client.close();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(AWAIT.toSeconds(), TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static SeriesPlacement placement(String generation) {
        return new SeriesPlacement(A.value(), null, PlacementState.ACTIVE, null, 1L, 1L, null, false, null, generation,
                null);
    }

    private NgrrdHandle openWritable(String generation) {
        atLeader = placement(generation);
        return client.open(yaml, TAGS);
    }

    private long opens() {
        return rpc.calls().stream().filter(call -> call.command().equals(Commands.OPEN)).count();
    }

    private void assertDeleted(NgrrdHandle handle) {
        assertEquals(ErrorCode.SERIES_DELETED, assertThrows(NgrrdClusterException.class,
                () -> handle.write("in_octets", new Sample(1L, 1d))).code());
    }

    /** O handle falha e a rota dele sai: sem a lápide, a rota devolveria a geração ao cache e o OPEN iria ao dono. */
    @Test
    void openDeSerieApagadaPorOutroClienteNaoTentaAGeracaoApagadaNoDono() {
        NgrrdHandle handle = openWritable("g1");
        atLeader = null;
        long opensBefore = opens();

        SeriesNotFoundException absent = assertThrows(SeriesNotFoundException.class,
                () -> client.open(yaml, TAGS, Ngrrd.OpenOptions.defaults().withCreateIfMissing(false)));

        assertEquals(SeriesNotFoundException.Reason.NOT_PLACED, absent.reason());
        assertEquals(opensBefore, opens(), "nenhum OPEN com a geração apagada");
        assertDeleted(handle);
    }

    /** A série é recriada por outra thread depois de o líder responder "ausente" e antes de o cliente ler a resposta. */
    @Test
    void deleteDeSerieAusenteNaoEncerraOHandleDaSerieRecriadaDuranteAConsulta() {
        atLeader = null;
        NgrrdHandle[] recreated = new NgrrdHandle[1];
        duringLookup = () -> recreated[0] = openWritable("g2");

        DeleteResult result = client.deleteSeries(KEY, ANY);

        assertEquals(DeleteStatus.NOT_FOUND, result.status());
        recreated[0].write("in_octets", new Sample(1L, 1d));
        recreated[0].flush();
    }

    /** Handle na geração antiga e cache na nova: a lápide que fica é a da geração que o líder acabou de apagar. */
    @Test
    void respostaAtrasadaDoLiderNaoTrazDeVoltaAGeracaoQueODeleteApagou() {
        NgrrdHandle handle = openWritable("g1");
        SeriesPlacement deleted = placement("g2");
        atLeader = deleted;
        client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);

        assertEquals(DeleteStatus.DELETED, client.deleteSeries(KEY, ANY).status());
        assertDeleted(handle);

        atLeader = deleted;
        client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);
        assertTrue(client.resolver().placementCached(KEY).isEmpty(), "geração apagada voltou ao cache");
    }

    /** Sem handle nem lápide: só a resposta do líder diz que a geração da rota acabou. */
    @Test
    void ausenciaNoLiderComLoteEmVooNaoDeixaAGeracaoVoltarAoCache() {
        NgrrdHandle handle = openWritable("g1");
        batchGate = new CountDownLatch(1);
        handle.write("in_octets", new Sample(1L, 1d));
        await(batchHeld);
        ((RemoteSeriesHandle) handle).discard();

        atLeader = null;
        client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);
        assertTrue(client.dispatcher().hasRoute(KEY), "o lote em voo segura a rota");
        batchGate.countDown();
        Await.untilTrue("rota sai", AWAIT, () -> !client.dispatcher().hasRoute(KEY));

        assertTrue(client.resolver().placementCached(KEY).isEmpty(), "geração ausente no líder voltou ao cache");
    }

    @Test
    void presencaConfirmadaPeloLiderDeixaARotaVoltarAoCache() {
        NgrrdHandle handle = openWritable("g1");
        handle.write("in_octets", new Sample(1L, 1d));
        handle.flush();
        client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);
        assertTrue(client.dispatcher().hasRoute(KEY));
        client.resolver().invalidate(KEY);

        ((RemoteSeriesHandle) handle).discard();
        Await.untilTrue("rota sai", AWAIT, () -> !client.dispatcher().hasRoute(KEY));

        assertEquals("g1", client.resolver().placementCached(KEY).orElseThrow().generationId());
    }

    /** A resposta "ausente" é de antes da recriação: a rota da geração nova segue valendo. */
    @Test
    void ausenciaRespondidaAntesDaRecriacaoNaoMarcaARotaNova() {
        atLeader = null;
        NgrrdHandle[] recreated = new NgrrdHandle[1];
        duringLookup = () -> {
            recreated[0] = openWritable("g2");
            recreated[0].write("in_octets", new Sample(1L, 1d));
            recreated[0].flush();
        };
        client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);
        assertTrue(client.dispatcher().hasRoute(KEY));
        client.resolver().invalidate(KEY);

        ((RemoteSeriesHandle) recreated[0]).discard();
        Await.untilTrue("rota sai", AWAIT, () -> !client.dispatcher().hasRoute(KEY));

        assertEquals("g2", client.resolver().placementCached(KEY).orElseThrow().generationId());
    }

    @Test
    void deleteComLoteEmVooNaoDeixaAGeracaoVoltarAoCacheDepoisDeALapideSair() {
        NgrrdHandle handle = openWritable("g1");
        batchGate = new CountDownLatch(1);
        handle.write("in_octets", new Sample(1L, 1d));
        await(batchHeld);

        assertEquals(DeleteStatus.DELETED, client.deleteSeries(KEY, ANY).status());
        Await.untilTrue("a ausência confirmada pelo líder tira a lápide", AWAIT, () -> {
            client.resolver().resolveExistingAtLeader(List.of(KEY), AWAIT);
            return !client.resolver().masksDeletedGeneration(KEY);
        });
        assertTrue(client.dispatcher().hasRoute(KEY), "o lote em voo segura a rota");
        batchGate.countDown();
        Await.untilTrue("rota sai", AWAIT, () -> !client.dispatcher().hasRoute(KEY));

        assertTrue(client.resolver().placementCached(KEY).isEmpty(), "geração apagada voltou ao cache");
        assertFalse(client.resolver().masksDeletedGeneration(KEY));
    }
}
