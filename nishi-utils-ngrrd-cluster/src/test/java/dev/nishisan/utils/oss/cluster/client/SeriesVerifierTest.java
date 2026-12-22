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
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.SeriesVerification;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupRequest;
import dev.nishisan.utils.oss.cluster.protocol.CatalogLookupResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Cobre {@link SeriesVerifier} (lógica de {@code verify} do cliente) com {@link CatalogLookupClient} real sobre
 * {@link RecordingClusterRpc} — mesma técnica de {@link ClientExistenceTest}, sem {@code NGridNode} real. A primeira
 * chamada é sempre a consulta do dono no líder ({@link #leaderPlaces}).
 */
class SeriesVerifierTest {

    private static final Duration MAX_WAIT = Duration.ofSeconds(2);
    private static final NodeId LEADER = NodeId.of("storage-leader");
    private static final NodeId NODE_A = NodeId.of("storage-a");
    private static final NodeId NODE_B = NodeId.of("storage-b");

    private RecordingClusterRpc rpc;
    private SeriesVerifier verifier;

    private void newVerifier(int batchSize) {
        newVerifier(batchSize, CapabilityFixtures.advertisingAll());
    }

    private void newVerifier(int batchSize, NodeCapabilities capabilities) {
        rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.leader(LEADER);
        RetryPolicy retry = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(50));
        CatalogLookupClient catalogLookupClient = new CatalogLookupClient(rpc, retry, Clock.systemUTC(), 2_000,
                capabilities);
        verifier = new SeriesVerifier(catalogLookupClient, rpc, capabilities, MAX_WAIT, MAX_WAIT, batchSize);
    }

    /** Programa a próxima chamada: o líder responde os donos de {@code ownerByKey}, só das chaves pedidas. */
    private void leaderPlaces(Map<String, NodeId> ownerByKey) {
        rpc.respondNext((cmd, body) -> {
            assertEquals(Commands.CATALOG_LOOKUP, cmd);
            Map<String, SeriesPlacement> found = new HashMap<>();
            for (String key : ((CatalogLookupRequest) body).seriesKeys()) {
                if (ownerByKey.containsKey(key)) {
                    found.put(key, SeriesPlacement.active(ownerByKey.get(key).value(), 1L));
                }
            }
            return CatalogLookupResponse.ok(found);
        });
    }

    private List<String> commands() {
        return rpc.calls().stream().map(RecordingClusterRpc.Recorded::command).toList();
    }

    @Test
    void agrupaPorDonoEPagina() {
        newVerifier(2);
        leaderPlaces(Map.of("nodeA-0", NODE_A, "nodeA-1", NODE_A, "nodeA-2", NODE_A, "nodeA-3", NODE_A,
                "nodeA-4", NODE_A, "nodeB-0", NODE_B));
        rpc.respondDefault((cmd, body) -> {
            assertEquals(Commands.SERIES_EXISTS_BATCH, cmd);
            SeriesExistsBatchRequest request = (SeriesExistsBatchRequest) body;
            return SeriesExistsBatchResponse.ok(Set.copyOf(request.seriesKeys()));
        });

        Map<String, SeriesVerification> result = verifier.verify(
                List.of("nodeA-0", "nodeA-1", "nodeA-2", "nodeA-3", "nodeA-4", "nodeB-0"));

        assertEquals(Map.of(
                "nodeA-0", SeriesVerification.PRESENT,
                "nodeA-1", SeriesVerification.PRESENT,
                "nodeA-2", SeriesVerification.PRESENT,
                "nodeA-3", SeriesVerification.PRESENT,
                "nodeA-4", SeriesVerification.PRESENT,
                "nodeB-0", SeriesVerification.PRESENT), result);
        List<Integer> pageSizesForNodeA = rpc.calls().stream()
                .filter(call -> call.target().equals(NODE_A))
                .map(call -> ((SeriesExistsBatchRequest) call.body()).seriesKeys().size())
                .toList();
        assertEquals(List.of(2, 2, 1), pageSizesForNodeA, "5 chaves em páginas de 2 -> tamanhos 2,2,1");
        long callsToNodeB = rpc.calls().stream().filter(call -> call.target().equals(NODE_B)).count();
        assertEquals(1, callsToNodeB);
        assertEquals(5, rpc.calls().size(), "uma consulta ao líder e quatro páginas aos donos");
    }

    @Test
    void donoVemDoLiderACadaVerificacao() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of("s1")));
        assertEquals(SeriesVerification.PRESENT, verifier.verify(List.of("s1")).get("s1"));

        // Migrou: a origem ainda pode guardar a cópia retida e responderia PRESENT.
        leaderPlaces(Map.of("s1", NODE_B));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of("s1")));
        assertEquals(SeriesVerification.PRESENT, verifier.verify(List.of("s1")).get("s1"));

        assertEquals(List.of(LEADER, NODE_A, LEADER, NODE_B),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::target).toList());
    }

    @Test
    void semPlacementEhNotPlaced() {
        newVerifier(2_000);
        leaderPlaces(Map.of());

        Map<String, SeriesVerification> result = verifier.verify(List.of("inexistente"));

        assertEquals(SeriesVerification.NOT_PLACED, result.get("inexistente"));
        assertEquals(List.of(Commands.CATALOG_LOOKUP), commands());
    }

    @Test
    void ausenteNoDonoEhMissingOnOwner() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of()));
        leaderPlaces(Map.of("s1", NODE_A));

        Map<String, SeriesVerification> result = verifier.verify(List.of("s1"));

        assertEquals(SeriesVerification.MISSING_ON_OWNER, result.get("s1"));
        assertEquals(List.of(Commands.CATALOG_LOOKUP, Commands.SERIES_EXISTS_BATCH, Commands.CATALOG_LOOKUP),
                commands());
        assertEquals(NODE_A, rpc.calls().get(1).target());
    }

    @Test
    void donoMudouDuranteVerificacaoReperguntaAoNovoDono() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of()));
        leaderPlaces(Map.of("s1", NODE_B));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of("s1")));

        Map<String, SeriesVerification> result = verifier.verify(List.of("s1"));

        assertEquals(SeriesVerification.PRESENT, result.get("s1"));
        assertEquals(List.of(LEADER, NODE_A, LEADER, NODE_B),
                rpc.calls().stream().map(RecordingClusterRpc.Recorded::target).toList());
        assertEquals(Commands.SERIES_EXISTS_BATCH, rpc.calls().get(3).command());
    }

    @Test
    void donoMudouEContinuaAusenteEhMissingOnOwner() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of()));
        leaderPlaces(Map.of("s1", NODE_B));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of()));

        Map<String, SeriesVerification> result = verifier.verify(List.of("s1"));

        assertEquals(SeriesVerification.MISSING_ON_OWNER, result.get("s1"));
    }

    @Test
    void falhaNumNoMarcaSoSuasChavesComoUnverified() {
        newVerifier(2_000);
        leaderPlaces(Map.of("keyA", NODE_A, "keyB", NODE_B));
        rpc.respondByTarget((target, cmd, body) -> {
            if (target.equals(NODE_A)) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "timeout simulado no dono");
            }
            return SeriesExistsBatchResponse.ok(Set.of("keyB"));
        });

        Map<String, SeriesVerification> result = verifier.verify(List.of("keyA", "keyB"));

        assertEquals(SeriesVerification.UNVERIFIED, result.get("keyA"));
        assertEquals(SeriesVerification.PRESENT, result.get("keyB"));
    }

    @Test
    void falhaNumaPaginaDoMeioMarcaSoAquelaPaginaComoUnverified() {
        newVerifier(2);
        leaderPlaces(Map.of("p-0", NODE_A, "p-1", NODE_A, "p-2", NODE_A, "p-3", NODE_A, "p-4", NODE_A));
        // Falha NÃO-timeout (status ERROR) na página do meio — prova o isolamento por página, sem
        // cortar a página seguinte (diferente de um TIMEOUT, ver timeoutNumaPaginaCortaAsPaginasRestantesDoMesmoNo).
        rpc.respondNext((cmd, body) ->
                SeriesExistsBatchResponse.ok(Set.copyOf(((SeriesExistsBatchRequest) body).seriesKeys())));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.error("falha simulada na página do meio"));
        rpc.respondNext((cmd, body) ->
                SeriesExistsBatchResponse.ok(Set.copyOf(((SeriesExistsBatchRequest) body).seriesKeys())));

        Map<String, SeriesVerification> result =
                verifier.verify(List.of("p-0", "p-1", "p-2", "p-3", "p-4"));

        assertEquals(SeriesVerification.PRESENT, result.get("p-0"));
        assertEquals(SeriesVerification.PRESENT, result.get("p-1"));
        assertEquals(SeriesVerification.UNVERIFIED, result.get("p-2"));
        assertEquals(SeriesVerification.UNVERIFIED, result.get("p-3"));
        assertEquals(SeriesVerification.PRESENT, result.get("p-4"), "a 3a página segue normalmente após a falha isolada da 2a");
        assertEquals(4, rpc.calls().size(), "o líder e as 3 páginas — falha ERROR não corta o nó");
    }

    @Test
    void timeoutNumaPaginaCortaAsPaginasRestantesDoMesmoNo() {
        newVerifier(2);
        leaderPlaces(Map.of("p-0", NODE_A, "p-1", NODE_A, "p-2", NODE_A, "p-3", NODE_A, "p-4", NODE_A,
                "nodeB-0", NODE_B));
        rpc.respondNext((cmd, body) ->
                SeriesExistsBatchResponse.ok(Set.copyOf(((SeriesExistsBatchRequest) body).seriesKeys())));
        rpc.respondNext((cmd, body) -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "timeout simulado no dono");
        });
        rpc.respondDefault((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of("nodeB-0")));

        Map<String, SeriesVerification> result =
                verifier.verify(List.of("p-0", "p-1", "p-2", "p-3", "p-4", "nodeB-0"));

        assertEquals(SeriesVerification.PRESENT, result.get("p-0"));
        assertEquals(SeriesVerification.PRESENT, result.get("p-1"));
        assertEquals(SeriesVerification.UNVERIFIED, result.get("p-2"), "página que sofreu o TIMEOUT");
        assertEquals(SeriesVerification.UNVERIFIED, result.get("p-3"), "mesma página do TIMEOUT");
        assertEquals(SeriesVerification.UNVERIFIED, result.get("p-4"),
                "página seguinte do MESMO nó, cortada sem RPC depois do TIMEOUT");
        assertEquals(SeriesVerification.PRESENT, result.get("nodeB-0"), "outro nó segue normalmente");
        long callsToNodeA = rpc.calls().stream().filter(call -> call.target().equals(NODE_A)).count();
        assertEquals(2, callsToNodeA, "só as 2 primeiras páginas do nó A foram chamadas — a 3a foi cortada");
    }

    @Test
    void respostaComStatusDeErroNaoViraAusencia() {
        newVerifier(2_000);
        leaderPlaces(Map.of("erro", NODE_A, "statusNulo", NODE_B));
        rpc.respondByTarget((target, cmd, body) -> target.equals(NODE_A)
                ? SeriesExistsBatchResponse.error("falha simulada")
                : new SeriesExistsBatchResponse(null, Set.of(), null));

        Map<String, SeriesVerification> result = verifier.verify(List.of("erro", "statusNulo"));

        assertEquals(SeriesVerification.UNVERIFIED, result.get("erro"));
        assertEquals(SeriesVerification.UNVERIFIED, result.get("statusNulo"));
        assertEquals(List.of(Commands.CATALOG_LOOKUP, Commands.SERIES_EXISTS_BATCH, Commands.SERIES_EXISTS_BATCH),
                commands(), "nenhuma reconfirmação no líder para chaves UNVERIFIED");
    }

    @Test
    void respostaOkSemPresentNaoViraTodasAusentes() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> new SeriesExistsBatchResponse(SeriesStatus.OK, null, null));

        Map<String, SeriesVerification> result = verifier.verify(List.of("s1"));

        assertEquals(SeriesVerification.UNVERIFIED, result.get("s1"));
        assertEquals(2, rpc.calls().size(), "um OK sem present é tratado como falha da página, não como ausência");
    }

    @Test
    void semCapacidadeNoDonoMarcaChavesComoUnverifiedSemRpcAoDono() {
        newVerifier(2_000, CapabilityFixtures.advertisingByNode(Map.of(NODE_A.value(), Set.of(),
                LEADER.value(), StorageCapabilities.ALL)));
        leaderPlaces(Map.of("s1", NODE_A));

        Map<String, SeriesVerification> result = verifier.verify(List.of("s1"));

        assertEquals(SeriesVerification.UNVERIFIED, result.get("s1"));
        assertEquals(List.of(Commands.CATALOG_LOOKUP), commands(),
                "sem a capacidade, nenhum RPC deveria ser enviado ao dono");
    }

    @Test
    void falhaNoLookupDoLiderLancaExcecao() {
        newVerifier(2_000);
        rpc.respondDefault((cmd, body) -> CatalogLookupResponse.error("falha simulada no líder"));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> verifier.verify(List.of("inexistente")));

        assertEquals(ErrorCode.REMOTE_ERROR, ex.code());
    }

    @Test
    void falhaNoLookupDeReconfirmacaoDosAusentesLancaExcecao() {
        newVerifier(2_000);
        leaderPlaces(Map.of("s1", NODE_A));
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of())); // ausente no dono
        rpc.respondNext((cmd, body) -> CatalogLookupResponse.error("falha simulada na reconfirmação"));

        NgrrdClusterException ex = assertThrows(NgrrdClusterException.class,
                () -> verifier.verify(List.of("s1")));

        assertEquals(ErrorCode.REMOTE_ERROR, ex.code());
        assertEquals(3, rpc.calls().size(), "a falha é a da reconfirmação");
    }

    @Test
    void devolveTodasAsChaves() {
        newVerifier(2_000);
        Map<String, NodeId> placed = Map.of("presente", NODE_A, "ausente", NODE_A);
        leaderPlaces(placed);
        rpc.respondNext((cmd, body) -> SeriesExistsBatchResponse.ok(Set.of("presente")));
        leaderPlaces(placed);

        Map<String, SeriesVerification> result = verifier.verify(
                List.of("presente", "ausente", "sem-placement"));

        assertEquals(Map.of("presente", SeriesVerification.PRESENT,
                "ausente", SeriesVerification.MISSING_ON_OWNER,
                "sem-placement", SeriesVerification.NOT_PLACED), result);
    }
}
