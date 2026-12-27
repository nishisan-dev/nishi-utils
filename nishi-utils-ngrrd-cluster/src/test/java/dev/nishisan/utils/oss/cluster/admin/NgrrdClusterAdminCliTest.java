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

package dev.nishisan.utils.oss.cluster.admin;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.RebalanceTrigger;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;
import dev.nishisan.utils.oss.cluster.api.SeriesVerification;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.BlobVolumeSummary;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResponse;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusView;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileResponse;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre {@link NgrrdClusterAdminCli#run} sem cluster real: um {@link NgrrdClusterClient} fake substitui
 * a conexão de verdade ({@link NgrrdClusterAdminCli} nunca fala com {@code ClusterRpc} diretamente — só
 * através do cliente transparente, que é o que o seam de teste injeta).
 */
class NgrrdClusterAdminCliTest {

    private final NgrrdClusterAdminCli cli = new NgrrdClusterAdminCli();

    @Test
    void semSeedFalhaComCodigoUmESemConectar() {
        AtomicInteger connectCalls = new AtomicInteger();
        Capture capture = run(new String[] {"status"}, cfg -> {
            connectCalls.incrementAndGet();
            return new ClientFake();
        });

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("--seed"), capture.err);
        assertEquals(0, connectCalls.get(), "não deveria tentar conectar sem --seed");
    }

    @Test
    void semComandoFalhaComCodigoUm() {
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000"}, cfg -> new ClientFake());

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("comando"), capture.err);
    }

    @Test
    void metricsSemNodeIdFalhaComCodigoUm() {
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "metrics"}, cfg -> new ClientFake());

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("nodeId"), capture.err);
    }

    @Test
    void statusImprimeLiderNosEMigracoes() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(
                SeriesStatus.OK, "storage-0",
                List.of(
                        new NodeStatusView(new StorageNodeStatus("storage-0", NodeState.ACTIVE, 5, 1_000, 10_000, 1L), true),
                        new NodeStatusView(new StorageNodeStatus("storage-1", NodeState.DRAINING, 2, 500, 10_000, 1L), false)),
                0, Map.of("storage-0", 5L, "storage-1", 2L));

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(capture.out.contains("storage-0"), capture.out);
        assertTrue(capture.out.contains("storage-1"), capture.out);
        assertTrue(capture.out.contains("ACTIVE"), capture.out);
        assertTrue(capture.out.contains("DRAINING"), capture.out);
        assertTrue(capture.out.contains("MIGRACOES"), capture.out);
        assertTrue(client.closed.get(), "o cliente deveria ser fechado ao final");
    }

    @Test
    void statusImprimeAsCapacidadesAnunciadasPorNo() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-0",
                List.of(
                        new NodeStatusView(new StorageNodeStatus("storage-0", NodeState.ACTIVE, 5, 1_000, 10_000, 1L,
                                DistributionMode.COUNT, 1, 0, Set.of(StorageCapabilities.SERIES_EXISTS_BATCH,
                                        StorageCapabilities.CATALOG_LOOKUP,
                                        StorageCapabilities.OPEN_CREATE_IF_MISSING)), true),
                        new NodeStatusView(new StorageNodeStatus("storage-1", NodeState.ACTIVE, 2, 500, 10_000, 1L),
                                true)),
                0, Map.of("storage-0", 5L, "storage-1", 2L));

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(capture.out.contains("CAPABILITIES"), capture.out);
        String node0 = lineOf(capture.out, "storage-0");
        assertTrue(node0.endsWith("catalog.lookup,open.createIfMissing,series.exists.batch"), node0);
        String node1 = lineOf(capture.out, "storage-1");
        assertTrue(node1.endsWith(" -"), "nó sem capacidades anunciadas deveria mostrar '-': " + node1);
    }

    @Test
    void statusImprimeOLagDaReplicaDoCatalogoPorNo() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-lider",
                List.of(
                        viewWithReplica("storage-lider", CatalogReplicaStatus.ofLeader()),
                        viewWithReplica("storage-emdia", new CatalogReplicaStatus(false, 12L, 500L, 489L, false, false,
                                true)),
                        viewWithReplica("storage-sync", new CatalogReplicaStatus(false, 0L, 500L, 1L, true, false,
                                false)),
                        viewWithReplica("storage-boot", new CatalogReplicaStatus(false, 0L, 500L, 1L, false, true,
                                false)),
                        viewWithReplica("storage-desconh", CatalogReplicaStatus.from(false, null)),
                        viewWithReplica("storage-antigo", null)),
                0, Map.of());

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        String header = capture.out.lines().filter(line -> line.startsWith("NODE ")).findFirst().orElseThrow();
        assertTrue(header.contains(" CAT_LAG "), header);
        assertTrue(header.indexOf("CAT_LAG") < header.indexOf("CAPABILITIES"), header);
        assertEquals("lider", catLagOf(capture.out, "storage-lider"));
        assertEquals("12", catLagOf(capture.out, "storage-emdia"));
        assertEquals("sync", catLagOf(capture.out, "storage-sync"));
        assertEquals("boot", catLagOf(capture.out, "storage-boot"));
        assertEquals("?", catLagOf(capture.out, "storage-desconh"));
        assertEquals("-", catLagOf(capture.out, "storage-antigo"));
    }

    /** Issue #167 (item 3): cabeçalho {@code REGRAS:} e colunas {@code QUOTA}/{@code RULES} (com {@code !} na divergência). */
    @Test
    void statusImprimeCotaERegrasPorNoMarcandoDivergenciaDoLider() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-lider",
                List.of(
                        viewWithQuota("storage-lider", 200_000, 68_719_476_736L, "0123456789abcdef"),
                        viewWithQuota("storage-igual", 0, 1_024, "0123456789abcdef"),
                        viewWithQuota("storage-diverg", 10, 0, "fedcba9876543210"),
                        viewWithQuota("storage-semregra", 0, 0, null)),
                0, Map.of(), 0L, "0123456789abcdef", 2);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(capture.out.contains("REGRAS: 0123456789abcdef (2 regras)"), capture.out);
        String header = capture.out.lines().filter(line -> line.startsWith("NODE ")).findFirst().orElseThrow();
        assertTrue(header.indexOf("RESERVED") < header.indexOf("QUOTA"), header);
        assertTrue(header.indexOf("QUOTA") < header.indexOf("RULES"), header);
        assertTrue(header.indexOf("RULES") < header.indexOf("CAT_LAG"), header);
        assertEquals("200000/68719476736", columnOf(capture.out, "storage-lider", 4));
        assertEquals("01234567", columnOf(capture.out, "storage-lider", 3));
        assertEquals("-/1024", columnOf(capture.out, "storage-igual", 4));
        assertEquals("01234567", columnOf(capture.out, "storage-igual", 3));
        assertEquals("10/-", columnOf(capture.out, "storage-diverg", 4));
        assertEquals("fedcba98!", columnOf(capture.out, "storage-diverg", 3));
        assertEquals("-/-", columnOf(capture.out, "storage-semregra", 4));
        assertEquals("-!", columnOf(capture.out, "storage-semregra", 3));
    }

    @Test
    void statusSemRegrasNoLiderImprimeTracoENaoMarcaNosSemRegra() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-lider",
                List.of(viewWithQuota("storage-lider", 0, 0, null), viewWithQuota("storage-antigo", 0, 0, null)),
                0, Map.of());

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(capture.out.contains("REGRAS: - (0 regras)"), capture.out);
        assertEquals("-", columnOf(capture.out, "storage-lider", 3));
        assertEquals("-", columnOf(capture.out, "storage-antigo", 3));
    }

    private static NodeStatusView viewWithQuota(String nodeId, long quotaMaxSeries, long quotaMaxBytes, String hash) {
        return new NodeStatusView(new StorageNodeStatus(nodeId, NodeState.ACTIVE, 1, 10, 100, 1L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL, CatalogReplicaStatus.ofLeader(),
                quotaMaxSeries, quotaMaxBytes, hash), true);
    }

    /** Coluna contada a partir do fim da linha do nó (1 = CAPABILITIES, 2 = CAT_LAG, 3 = RULES, 4 = QUOTA). */
    private static String columnOf(String output, String nodeId, int fromEnd) {
        String[] columns = lineOf(output, nodeId).trim().split("\\s+");
        return columns[columns.length - fromEnd];
    }

    private static NodeStatusView viewWithReplica(String nodeId, CatalogReplicaStatus replica) {
        return new NodeStatusView(new StorageNodeStatus(nodeId, NodeState.ACTIVE, 1, 10, 100, 1L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL, replica), true);
    }

    /** Penúltima coluna da linha do nó (a última é CAPABILITIES, sem espaços). */
    private static String catLagOf(String output, String nodeId) {
        String[] columns = lineOf(output, nodeId).trim().split("\\s+");
        return columns[columns.length - 2];
    }

    private static String lineOf(String output, String nodeId) {
        return output.lines()
                .filter(line -> line.startsWith(nodeId + " "))
                .findFirst()
                .orElseThrow(() -> new AssertionError("linha de " + nodeId + " ausente em:\n" + output));
    }

    @Test
    void metricsImprimeSnapshotDoNoPedido() {
        ClientFake client = new ClientFake();
        // As métricas de lifecycle são um mapa aberto: a CLI imprime qualquer chave, conhecida ou não (como na 8.15).
        client.metricsResponse = fixedSnapshot("storage-7").withLifecycleMetrics(Map.of("seriesDelete.unconfirmed", 3L));

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "metrics", "storage-7"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(capture.out.contains("seriesDelete.unconfirmed: 3"), capture.out);
        assertEquals("storage-7", client.metricsRequestedNodeId);
        assertTrue(capture.out.contains("storage-7"), capture.out);
        assertTrue(capture.out.contains("SERIES: 5"), capture.out);
        assertTrue(capture.out.contains("REDIRECT_CONFIRMATIONS: 6"), capture.out);
        assertTrue(capture.out.contains("REDIRECT_OVERRIDES: 7"), capture.out);
        assertTrue(capture.out.contains("REDIRECT_CONFIRMATION_FAILURES: 8"), capture.out);
        assertTrue(capture.out.contains("REDIRECT_CACHE_HITS: 9"), capture.out);
        assertTrue(capture.out.contains("VOLUME_WRITE_MODE: PWRITE"), capture.out);
        assertTrue(capture.out.contains("VOLUME_BYTES_WRITTEN: 4096"), capture.out);
    }

    @Test
    void drainImprimeNodeIdEEstadoResultante() {
        ClientFake client = new ClientFake();
        client.drainResponse = new StorageNodeStatus("storage-2", NodeState.DRAINING, 3, 100, 1_000, 1L);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "drain", "storage-2"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertEquals("storage-2", client.drainRequestedNodeId);
        assertTrue(capture.out.contains("drain OK"), capture.out);
        assertTrue(capture.out.contains("storage-2"), capture.out);
        assertTrue(capture.out.contains("DRAINING"), capture.out);
    }

    @Test
    void maintenanceMarcaOMotivoEImprimeOEstadoComAManutencao() {
        ClientFake client = new ClientFake();
        client.maintenanceResponse = new StorageNodeStatus("storage-2", NodeState.ACTIVE, 3, 100, 1_000, 1L)
                .withMaintenance(new MaintenanceInfo(1_234L, "cli", "troca de disco"), 1L);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "maintenance", "storage-2", "--reason",
                "troca de disco"}, cfg -> client);

        assertEquals(0, capture.exitCode, capture.err);
        assertEquals("storage-2", client.maintenanceRequestedNodeId);
        assertTrue(client.maintenanceEnable);
        assertEquals("troca de disco", client.maintenanceReason);
        assertTrue(capture.out.contains("maintenance OK"), capture.out);
        assertTrue(capture.out.contains("ACTIVE (MAINTENANCE)"), capture.out);
        assertTrue(capture.out.contains("troca de disco"), capture.out);
    }

    @Test
    void maintenanceOffDesmarcaSemMotivo() {
        ClientFake client = new ClientFake();
        client.maintenanceResponse = new StorageNodeStatus("storage-2", NodeState.DRAINING, 3, 100, 1_000, 1L);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "maintenance", "storage-2", "--off"},
                cfg -> client);

        assertEquals(0, capture.exitCode, capture.err);
        assertFalse(client.maintenanceEnable);
        assertNull(client.maintenanceReason);
        assertTrue(capture.out.contains("maintenance --off OK"), capture.out);
        assertTrue(capture.out.contains("DRAINING"), capture.out);
        assertFalse(capture.out.contains("MAINTENANCE"), capture.out);
    }

    @Test
    void maintenanceExigeNoERecusaOpcoesIncoerentes() {
        ClientFake client = new ClientFake();

        assertEquals(1, run(new String[] {"--seed", "127.0.0.1:9000", "maintenance"}, cfg -> client).exitCode);
        Capture both = run(new String[] {"--seed", "127.0.0.1:9000", "maintenance", "storage-2", "--off", "--reason",
                "x"}, cfg -> client);
        assertEquals(1, both.exitCode);
        assertTrue(both.err.contains("--reason"), both.err);
        Capture misplaced = run(new String[] {"--seed", "127.0.0.1:9000", "drain", "storage-2", "--off"}, cfg -> client);
        assertEquals(1, misplaced.exitCode);
        assertNull(client.maintenanceRequestedNodeId);
    }

    @Test
    void statusMostraEstadoComMaintenance() {
        ClientFake client = new ClientFake();
        StorageNodeStatus inMaintenance = new StorageNodeStatus("storage-9", NodeState.ACTIVE, 3, 100, 1_000, 1L)
                .withMaintenance(new MaintenanceInfo(1_234L, "cli", null), 1L);
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-1",
                List.of(new NodeStatusView(inMaintenance, true)), 0, Map.of());

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);

        assertEquals(0, capture.exitCode, capture.err);
        assertTrue(capture.out.contains("ACTIVE (MAINTENANCE)"), capture.out);
    }

    @Test
    void activateImprimeNodeIdEEstadoResultante() {
        ClientFake client = new ClientFake();
        client.activateResponse = new StorageNodeStatus("storage-2", NodeState.ACTIVE, 3, 100, 1_000, 1L);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "activate", "storage-2"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertEquals("storage-2", client.activateRequestedNodeId);
        assertTrue(capture.out.contains("activate OK"), capture.out);
        assertTrue(capture.out.contains("ACTIVE"), capture.out);
    }

    @Test
    void rebalanceDisparaEImprimeConfirmacao() {
        ClientFake client = new ClientFake();

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "rebalance"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(client.rebalanceCalled.get());
        assertTrue(capture.out.toLowerCase().contains("rebalance"), capture.out);
    }

    @Test
    void rebalanceImprimePlanejadosIniciadosEExclusoes() {
        ClientFake client = new ClientFake();
        client.rebalanceTrigger = new RebalanceTrigger(4, 3, Map.of("storage-c", "lag=12345>1000",
                "storage-b", "sincronizando"));

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "rebalance"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        List<String> lines = capture.out.lines().toList();
        assertEquals("rebalanceamento disparado: planejados=4 iniciados=3", lines.get(0));
        assertEquals("destino excluído: storage-b (sincronizando)", lines.get(1));
        assertEquals("destino excluído: storage-c (lag=12345>1000)", lines.get(2));
    }

    @Test
    void rebalanceContraClienteSemContagensImprimeSoAConfirmacao() {
        ClientFake client = new ClientFake();

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "rebalance"}, cfg -> client);

        assertEquals(0, capture.exitCode);
        assertTrue(client.rebalanceCalled.get());
        assertEquals(List.of("rebalanceamento disparado"), capture.out.lines().toList());
    }

    @Test
    void comandoDesconhecidoFalhaComCodigoUm() {
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "chute"}, cfg -> new ClientFake());

        assertEquals(1, capture.exitCode);
        assertFalse(capture.err.isBlank());
    }

    @Test
    void erroRemotoDoClienteVirraCodigoUmComMensagem() {
        ClientFake client = new ClientFake();
        client.drainFailure = new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó desconhecido pelo catálogo: storage-x");

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "drain", "storage-x"}, cfg -> client);

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("storage-x"), capture.err);
        assertTrue(client.closed.get(), "o cliente deveria ser fechado mesmo em erro");
    }

    private static NodeMetricsSnapshot fixedSnapshot(String nodeId) {
        return new NodeMetricsSnapshot(nodeId, 1_000L, true, 5L, 100L, 1_000L, 2, 3L, 30L, 0L, 1L, 0L, 4L,
                LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, Map.of(),
                new BlobVolumeSummary(1, 100L, 1_000L, 0.1, 5, 0L, "PWRITE", 4_096L), 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L,
                LatencySnapshot.EMPTY, 6L, 7L, 8L, 9L);
    }

    @Test
    void writerEpochInitPassaExpectEAbsentEImprimeAConfiguracao() {
        ClientFake client = new ClientFake();
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-init", "--expect",
                "storage-2,storage-1", "--absent", "storage-9"}, cfg -> client);
        assertEquals(0, capture.exitCode, capture.err);
        assertEquals(Set.of("storage-1", "storage-2"), client.epochExpect);
        assertEquals(Set.of("storage-9"), client.epochAbsent);
        assertTrue(capture.out.contains("writer-epoch-init OK: formado"), capture.out);
        assertTrue(capture.out.contains("MV: 1"), capture.out);
        assertTrue(capture.out.contains("VOTANTES: storage-1,storage-2"), capture.out);
        assertTrue(capture.out.contains("AUSENTES: storage-9"), capture.out);
    }

    @Test
    void writerEpochInitExigeExpectEAbsentSoNoInit() {
        Capture missing = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-init"}, cfg -> new ClientFake());
        assertEquals(1, missing.exitCode);
        assertTrue(missing.err.contains("exige --expect"), missing.err);
        Capture absent = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-reset", "--expect", "a",
                "--absent", "b"}, cfg -> new ClientFake());
        assertEquals(1, absent.exitCode);
        assertTrue(absent.err.contains("--absent exige writer-epoch-init"), absent.err);
    }

    @Test
    void writerEpochAdmitComForceEResetImprimemOResultado() {
        ClientFake client = new ClientFake();
        Capture admit = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-admit", "storage-3", "--force"},
                cfg -> client);
        assertEquals(0, admit.exitCode, admit.err);
        assertEquals("storage-3", client.epochAdmitted);
        assertTrue(client.epochForce);
        assertTrue(admit.out.contains("writer-epoch-admit OK: admitido"), admit.out);
        Capture reset = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-reset", "--expect",
                "storage-1,storage-2"}, cfg -> client);
        assertEquals(0, reset.exitCode, reset.err);
        assertTrue(reset.out.contains("APAGADOS: storage-1,storage-2"), reset.out);
        Capture force = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "x", "--force"},
                cfg -> client);
        assertEquals(1, force.exitCode);
        assertTrue(force.err.contains("--force exige writer-epoch-admit"), force.err);
    }

    @Test
    void custodyReleaseRepassaNoSerieEForceEImprimeAEvidencia() {
        ClientFake client = new ClientFake();
        client.custodyStatus = "REFUSED_NEEDS_FORCE";
        Capture refused = run(new String[] {"--seed", "127.0.0.1:9000", "custody", "storage-1", "--release", "s-1"},
                cfg -> client);
        assertEquals(1, refused.exitCode);
        assertEquals("storage-1/s-1/false", client.custodyRequest);
        assertTrue(refused.out.contains("REFUSED_NEEDS_FORCE série=s-1 nó=storage-1"), refused.out);
        assertTrue(refused.out.contains("evidência"), refused.out);
        client.custodyStatus = "RELEASED";
        Capture released = run(new String[] {"--seed", "127.0.0.1:9000", "custody", "storage-1", "--release", "s-1",
                "--force"}, cfg -> client);
        assertEquals(0, released.exitCode, released.err);
        assertEquals("storage-1/s-1/true", client.custodyRequest);
        Capture missing = run(new String[] {"--seed", "127.0.0.1:9000", "custody", "storage-1"}, cfg -> client);
        assertEquals(1, missing.exitCode);
        assertTrue(missing.err.contains("custody <nodeId> --release <seriesKey>"), missing.err);
        Capture misplaced = run(new String[] {"--seed", "127.0.0.1:9000", "status", "--release", "s-1"}, cfg -> client);
        assertEquals(1, misplaced.exitCode);
        assertTrue(misplaced.err.contains("--release exige o comando custody"), misplaced.err);
    }

    @Test
    void writerEpochRecusadoPeloLiderRetornaUmComOComandoDeSaida() {
        ClientFake client = new ClientFake();
        client.epochFailure = new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                "writer-epoch-init: nó inalcançável: [storage-3]; suba-o ou liste em --absent");
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "writer-epoch-init", "--expect", "storage-1"},
                cfg -> client);
        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("UNSUPPORTED_BY_NODE"), capture.err);
        assertTrue(capture.err.contains("liste em --absent"), capture.err);
    }

    @Test
    void statusMostraPendentesDeAdmitDoRegistrador() {
        ClientFake client = new ClientFake();
        client.statusResponse = new AdminStatusResponse(SeriesStatus.OK, "storage-1", List.of(), 0, Map.of(), 0L,
                null, 0, List.of("storage-2"));
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "status"}, cfg -> client);
        assertEquals(0, capture.exitCode, capture.err);
        assertTrue(capture.out.contains("EPOCA PENDENTE DE ADMIT: storage-2"), capture.out);
    }

    @Test
    void forgetNodeComAssumeUninitializedPassaAFlagSoNoForget() {
        ClientFake client = new ClientFake();
        client.forgetResponse = new AdminForgetResponse(SeriesStatus.OK, "storage-1", "storage-old",
                List.of("storage-1"), List.of(), null);
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "storage-old",
                "--assume-uninitialized"}, cfg -> client);
        assertEquals(0, capture.exitCode, capture.err);
        assertTrue(client.forgetAssumeUninitialized);

        ClientFake plain = new ClientFake();
        plain.forgetResponse = client.forgetResponse;
        assertEquals(0, run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "storage-old"},
                cfg -> plain).exitCode);
        assertFalse(plain.forgetAssumeUninitialized);

        Capture misplaced = run(new String[] {"--seed", "127.0.0.1:9000", "drain", "x", "--assume-uninitialized"},
                cfg -> new ClientFake());
        assertEquals(1, misplaced.exitCode);
        assertTrue(misplaced.err.contains("--assume-uninitialized exige forget-node"), misplaced.err);
    }

    @Test
    void forgetNodeImprimeOndeFoiEsquecidoERetornaZero() {
        ClientFake client = new ClientFake();
        client.forgetResponse = new AdminForgetResponse(SeriesStatus.OK, "storage-1", "storage-old",
                List.of("storage-2", "storage-1"), List.of(), null);

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "storage-old"}, cfg -> client);

        assertEquals(0, capture.exitCode, capture.err);
        assertEquals("storage-old", client.forgetRequestedNodeId);
        assertTrue(capture.out.contains("forget-node OK: storage-old"), capture.out);
        assertTrue(capture.out.contains("esquecido em: storage-2"), capture.out);
        assertTrue(capture.out.contains("esquecido em: storage-1"), capture.out);
        assertTrue(capture.err.isBlank(), capture.err);
    }

    @Test
    void forgetNodeComStorageSemConfirmacaoRetornaUmEListaOndeRepetir() {
        ClientFake client = new ClientFake();
        client.forgetResponse = new AdminForgetResponse(SeriesStatus.OK, "storage-1", "storage-old",
                List.of("storage-1"), List.of("storage-3"), "repita o comando quando voltarem: storage-3");

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "storage-old"}, cfg -> client);

        assertEquals(1, capture.exitCode);
        assertTrue(capture.out.contains("esquecido em: storage-1"), capture.out);
        assertTrue(capture.err.contains("NAO confirmado em: storage-3"), capture.err);
        assertTrue(capture.err.contains("forget-node storage-old"), capture.err);
    }

    @Test
    void forgetNodeRecusadoPeloLiderRetornaUmComOMotivo() {
        ClientFake client = new ClientFake();
        client.forgetFailure = new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                "ngrrd.admin.forget respondeu ERROR (nó ainda tem 3 série(s))");

        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node", "storage-old"}, cfg -> client);

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("REMOTE_ERROR"), capture.err);
        assertTrue(capture.err.contains("3 série(s)"), capture.err);
    }

    @Test
    void forgetNodeExigeNodeId() {
        Capture capture = run(new String[] {"--seed", "127.0.0.1:9000", "forget-node"}, cfg -> new ClientFake());

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("exige <nodeId>"), capture.err);
    }

    @Test
    void seriesDeletePassesCutoffAndReportsItsOutcome() {
        var client = new ClientFake();
        var capture = run(new String[]{"--seed", "127.0.0.1:9000", "series-delete", "s", "--last-write-before", "123"}, cfg -> client);
        assertEquals(0, capture.exitCode); assertTrue(capture.out.contains("DELETED"));
        assertEquals(123, client.deleteCutoff.lastWriteBefore()); assertTrue(client.closed.get());
    }
    @Test
    void reconcileRequiresExplicitMutuallyExclusiveResolution() {
        var client = new ClientFake();
        var report = run(new String[]{"--seed", "127.0.0.1:9000", "reconcile", "storage-1"}, cfg -> client);
        assertEquals(0, report.exitCode); assertEquals(ReconcileRequest.Action.REPORT, client.reconcileRequest.action());
        var adopted = run(new String[]{"--seed", "127.0.0.1:9000", "reconcile", "storage-1", "--adopt", "--series", "s"}, cfg -> client);
        assertEquals(0, adopted.exitCode); assertEquals(ReconcileRequest.Action.ADOPT, client.reconcileRequest.action());
        assertEquals("s", client.reconcileRequest.seriesKey());
        var conflicting = run(new String[]{"--seed", "127.0.0.1:9000", "reconcile", "storage-1", "--adopt", "--purge-orphans"}, cfg -> { throw new AssertionError("must validate before connection"); });
        assertEquals(1, conflicting.exitCode);
    }

    private Capture run(String[] args, Function<NgrrdClusterConfig, NgrrdClusterClient> factory) {
        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
                PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            exitCode = cli.run(args, out, err, factory);
        }
        return new Capture(exitCode, outBytes.toString(StandardCharsets.UTF_8), errBytes.toString(StandardCharsets.UTF_8));
    }

    private record Capture(int exitCode, String out, String err) {
    }

    /** {@link NgrrdClusterClient} fake: cada método devolve/lança o que o teste configurou. */
    private static final class ClientFake implements NgrrdClusterClient {
        DeletePrecondition deleteCutoff;
        ReconcileRequest reconcileRequest;
        public DeleteResult deleteSeries(String key, DeletePrecondition condition) {
            deleteCutoff = condition; return DeleteResult.of(DeleteStatus.DELETED, "owner");
        }
        public ReconcileResponse reconcile(String node, ReconcileRequest request) {
            reconcileRequest = request; return new ReconcileResponse(Map.of("s", "QUARANTINED"), 100);
        }
        AdminStatusResponse statusResponse;
        NodeMetricsSnapshot metricsResponse;
        StorageNodeStatus drainResponse;
        StorageNodeStatus activateResponse;
        StorageNodeStatus maintenanceResponse;
        String maintenanceRequestedNodeId;
        boolean maintenanceEnable;
        String maintenanceReason;
        AdminForgetResponse forgetResponse;
        Set<String> epochExpect;
        Set<String> epochAbsent;
        String epochAdmitted;
        boolean epochForce;
        RuntimeException epochFailure;
        RuntimeException forgetFailure;
        String forgetRequestedNodeId;
        boolean forgetAssumeUninitialized;
        RuntimeException drainFailure;
        String metricsRequestedNodeId;
        String drainRequestedNodeId;
        String activateRequestedNodeId;
        final AtomicBoolean rebalanceCalled = new AtomicBoolean();
        /** {@code null} = usa o default de {@link NgrrdClusterClient#triggerRebalance()}. */
        RebalanceTrigger rebalanceTrigger;
        final AtomicBoolean closed = new AtomicBoolean();
        String custodyStatus = "RELEASED";
        String custodyRequest;

        @Override
        public dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse custodyRelease(String nodeId,
                String seriesKey, boolean force) {
            custodyRequest = nodeId + "/" + seriesKey + "/" + force;
            return new dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseResponse(custodyStatus,
                    "evidência de teste", null, null);
        }

        @Override
        public NgrrdHandle open(String yaml, Map<String, String> tags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public NgrrdHandle open(String yaml, Map<String, String> tags, Ngrrd.OpenOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public NgrrdHandle open(Path yamlFile, Map<String, String> tags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(String seriesKey) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Boolean> exists(Collection<String> seriesKeys) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<SeriesInfo> find(String seriesKey) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, SeriesVerification> verify(Collection<String> seriesKeys) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void flushAll() {
        }

        @Override
        public ClientMetricsSnapshot metrics() {
            throw new UnsupportedOperationException();
        }

        @Override
        public AdminStatusResponse clusterStatus() {
            return statusResponse;
        }

        @Override
        public NodeMetricsSnapshot nodeMetrics(String nodeId) {
            metricsRequestedNodeId = nodeId;
            return metricsResponse;
        }

        @Override
        public void rebalanceNow() {
            rebalanceCalled.set(true);
        }

        @Override
        public RebalanceTrigger triggerRebalance() {
            if (rebalanceTrigger == null) {
                return NgrrdClusterClient.super.triggerRebalance();
            }
            rebalanceCalled.set(true);
            return rebalanceTrigger;
        }

        @Override
        public StorageNodeStatus drainNode(String nodeId) {
            drainRequestedNodeId = nodeId;
            if (drainFailure != null) {
                throw drainFailure;
            }
            return drainResponse;
        }

        @Override
        public StorageNodeStatus maintenanceNode(String nodeId, boolean enable, String reason) {
            maintenanceRequestedNodeId = nodeId;
            maintenanceEnable = enable;
            maintenanceReason = reason;
            return maintenanceResponse;
        }

        @Override
        public StorageNodeStatus activateNode(String nodeId) {
            activateRequestedNodeId = nodeId;
            return activateResponse;
        }

        @Override
        public AdminWriterEpochResponse writerEpochInit(Set<String> expect, Set<String> absent) {
            epochExpect = expect;
            epochAbsent = absent;
            if (epochFailure != null) {
                throw epochFailure;
            }
            return new AdminWriterEpochResponse(SeriesStatus.OK, "storage-1", null, null,
                    new WriterEpochLineage(1_700_000_000_000_001L, 0xABCL), 1, Map.of("storage-1", 5L, "storage-2", 6L),
                    List.copyOf(absent), "formado");
        }

        @Override
        public AdminWriterEpochResponse writerEpochAdmit(String nodeId, boolean force) {
            epochAdmitted = nodeId;
            epochForce = force;
            if (epochFailure != null) {
                throw epochFailure;
            }
            return new AdminWriterEpochResponse(SeriesStatus.OK, "storage-1", null, null,
                    new WriterEpochLineage(1_700_000_000_000_001L, 0xABCL), 2,
                    Map.of("storage-1", 5L, "storage-2", 6L, nodeId, 7L), List.of(nodeId), "admitido");
        }

        @Override
        public AdminWriterEpochResponse writerEpochReset(Set<String> expect) {
            epochExpect = expect;
            if (epochFailure != null) {
                throw epochFailure;
            }
            return new AdminWriterEpochResponse(SeriesStatus.OK, "storage-1", null, null, null, 0L, Map.of(),
                    List.copyOf(expect), "reset");
        }

        @Override
        public AdminForgetResponse forgetNode(String nodeId, boolean assumeUninitialized) {
            forgetAssumeUninitialized = assumeUninitialized;
            return forgetNode(nodeId);
        }

        @Override
        public AdminForgetResponse forgetNode(String nodeId) {
            forgetRequestedNodeId = nodeId;
            if (forgetFailure != null) {
                throw forgetFailure;
            }
            return forgetResponse;
        }

        @Override
        public NodeId clientNodeId() {
            return NodeId.of("cli-fake");
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }
}
