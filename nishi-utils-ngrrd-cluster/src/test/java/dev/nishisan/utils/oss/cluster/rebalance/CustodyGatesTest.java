package dev.nishisan.utils.oss.cluster.rebalance;

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.CustodyWorker;
import dev.nishisan.utils.oss.cluster.node.MigrationTag;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DeleteControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateControlRequest;
import dev.nishisan.utils.oss.cluster.protocol.MigrateResponse;
import dev.nishisan.utils.oss.cluster.protocol.MigrateStatus;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsBatchResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesExistsResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static dev.nishisan.utils.oss.cluster.rebalance.CustodyHarness.image;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Interações da marca "cedida" (8.16.0, §5 e §9 itens 7, 8 e 14): o nó marcado não serve, não migra, não exclui como
 * dono, não reabre e não confirma posse; ADOPT/PURGE recusam; e a limpeza do ABORT no destino exige prova.
 */
class CustodyGatesTest {
    @TempDir Path base;
    private CustodyHarness h;

    @BeforeEach
    void setUp() throws Exception {
        h = new CustodyHarness(base);
        for (String id : new String[] {"a", "b", "c"}) h.add(id);
        h.leaderAt("leader");
    }

    @AfterEach
    void tearDown() {
        h.close();
    }

    /** A cede X a B e o commit se perde; o catálogo volta para A. */
    private SeriesPlacement cededLost(String key) throws Exception {
        SeriesPlacement placement = h.seed(key, "a", image(4_000, key.hashCode()));
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate(key, "a", "b", "x-" + key));
        h.rpc.interceptor = (target, command, body) -> { };
        h.abort(key, "a", "b", "x-" + key);
        return placement;
    }

    @Test
    void noMarcadoNaoServeComOForteEmSiMesmoERedirecionaComOForteNoutroDono() throws Exception {
        cededLost("k");
        var a = h.side("a");
        // OPEN: ACTIVE(self) no forte → MIGRATING, com o resolvedor na fila; nunca initialize nem criação (4b).
        SeriesStatusResponse open = (SeriesStatusResponse) a.storageHandler().handleLocal(Commands.OPEN,
                new OpenRequest("k", "não é lido", Map.of(), Durability.FSYNC, OnGeometryChange.FAIL, null));
        assertEquals(SeriesStatus.MIGRATING, open.status());
        assertTrue(a.resolutions.contains("k"));
        // WRITE_BATCH e comandos de dono.
        WriteBatchResponse write = (WriteBatchResponse) a.storageHandler().handleLocal(Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite("k", "in_octets", 1_000L, 1d))));
        assertEquals(SeriesStatus.MIGRATING, write.statusBySeries().get("k"));
        SeriesStatusResponse checkpoint = (SeriesStatusResponse) a.storageHandler().handleLocal(Commands.CHECKPOINT,
                new SeriesCommandRequest("k"));
        assertEquals(SeriesStatus.MIGRATING, checkpoint.status());
        // Forte e réplica local em ACTIVE(B): WRONG_OWNER com a dica B.
        SeriesPlacement onA = h.catalog.placementStrong("k").orElseThrow();
        h.catalog.put("k", SeriesPlacement.reassigned(onA, "b", 5L));
        open = (SeriesStatusResponse) a.storageHandler().handleLocal(Commands.OPEN,
                new OpenRequest("k", "não é lido", Map.of(), Durability.FSYNC, OnGeometryChange.FAIL, null));
        assertEquals(SeriesStatus.WRONG_OWNER, open.status());
        assertEquals("b", open.ownerNodeId());
        write = (WriteBatchResponse) a.storageHandler().handleLocal(Commands.WRITE_BATCH,
                new WriteBatchRequest(List.of(new SeriesWrite("k", "in_octets", 1_000L, 1d))));
        assertEquals(SeriesStatus.WRONG_OWNER, write.statusBySeries().get("k"));
        assertEquals("b", write.ownerBySeries().get("k"));
        checkpoint = (SeriesStatusResponse) a.storageHandler().handleLocal(Commands.CHECKPOINT,
                new SeriesCommandRequest("k"));
        assertEquals(SeriesStatus.WRONG_OWNER, checkpoint.status());
        assertEquals("b", checkpoint.ownerNodeId());
        assertTrue(a.entry("k").marked(), "nenhuma recusa mexe na marca");
    }

    @Test
    void noMarcadoNaoReabreNaoConfirmaPosseNaoMigraENaoExcluiComoDono() throws Exception {
        SeriesPlacement placement = cededLost("k");
        var a = h.side("a");
        assertTrue(a.registry.reopenIfKnown("k").isEmpty(), "§5.3");
        assertFalse(a.registry.needsOwnerBarrier("k"), "§5.2");
        // E2: SERIES_EXISTS unitário nega a posse; o _BATCH responde a presença física (R-C3).
        SeriesExistsResponse exists = (SeriesExistsResponse) a.storageHandler().handleLocal(Commands.SERIES_EXISTS,
                new SeriesExistsRequest("k"));
        assertFalse(exists.exists());
        SeriesExistsBatchResponse batch = (SeriesExistsBatchResponse) a.storageHandler().handleLocal(
                Commands.SERIES_EXISTS_BATCH, new SeriesExistsBatchRequest(List.of("k")));
        assertEquals(Set.of("k"), batch.present());
        // MIGRATE_START com marca: ceded=true.
        h.catalog.put("k", SeriesPlacement.migrating(h.catalog.placementStrong("k").orElseThrow(), "c", "again", 6L));
        MigrateResponse start = (MigrateResponse) a.executor.handleLocal(Commands.MIGRATE_START,
                new dev.nishisan.utils.oss.cluster.protocol.MigrateStartRequest("k", "again", "c"));
        assertEquals(MigrateStatus.ERROR, start.status());
        assertTrue(start.declaresCeded());
        assertFalse(a.registry.isMigrating("k"));
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 7L));
        // Exclusão com A como dono da reserva: REFUSED_MIGRATING.
        SeriesPlacement reserved = h.catalog.placementStrong("k").orElseThrow()
                .withDeletion(new SeriesDeletion("op", Long.MAX_VALUE, List.of("a", "b"), false), 8L);
        h.catalog.put("k", reserved);
        var result = a.lifecycle.prepare(new DeleteControlRequest("k", reserved));
        assertEquals(dev.nishisan.utils.oss.cluster.api.DeleteStatus.REFUSED_MIGRATING, result.status());
        assertEquals(placement.generationId(), a.entry("k").generationId());
    }

    @Test
    void adoptEPurgeRecusamEntradaComCustodiaN6() throws Exception {
        cededLost("k");
        var a = h.side("a");
        h.catalog.placements.remove("k"); // placement perdido: a série vira quarentena no inspect
        ReconcileResponse adopt = a.lifecycle.reconcile(new ReconcileRequest(ReconcileRequest.Action.ADOPT, "k"), h.rpc);
        assertEquals("REFUSED_CUSTODY", adopt.results().get("k"));
        ReconcileResponse purge = a.lifecycle.reconcile(new ReconcileRequest(ReconcileRequest.Action.PURGE, "k"), h.rpc);
        assertEquals("REFUSED_CUSTODY", purge.results().get("k"));
        assertTrue(a.hasObject("k"));
        assertTrue(a.entry("k").marked(), "a marca sobrevive à quarentena");
    }

    // ------------------------------------------------------------------ limpeza do ABORT no destino (§5.6)

    @Test
    void abortNoDestinoCommittedNaoFazRpcNemApagaEALimpezaSoApagaComAProvaCompleta() throws Exception {
        h.seed("k", "a", image(4_000, 1));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        int callsBefore = h.rpc.calls.size();
        MigrateResponse abort = (MigrateResponse) h.side("b").executor.handleLocal(Commands.MIGRATE_ABORT,
                new MigrateControlRequest("k", "x"));
        assertEquals(MigrateStatus.OK, abort.status());
        assertEquals(callsBefore, h.rpc.calls.size(), "F9: sem RPC no handler");
        assertTrue(h.side("b").hasObject("k"), "o handler nunca apaga");
        long tag = MigrationTag.of("x");
        assertTrue(h.side("b").worker.heldTasks().contains("cleanup:k:" + tag), h.side("b").worker.heldTasks().toString());
        // A está marcada com X: sem prova, a cópia fica e conta em unprovenCopies.
        assertEquals(CustodyWorker.Outcome.KEPT, h.side("b").worker.cleanupOnce("k", tag));
        assertTrue(h.side("b").hasObject("k"));
        assertEquals(1L, h.side("b").worker.metrics().get("custody.unprovenCopies"));
        // Origem inalcançável: não decide.
        h.rpc.interceptor = (target, command, body) -> {
            if (target.value().equals("a")) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "a fora");
        };
        assertEquals(CustodyWorker.Outcome.RETRY, h.side("b").worker.cleanupOnce("k", tag));
        h.rpc.interceptor = (target, command, body) -> { };
        // O operador libera A (A volta a servir a série): agora a origem prova, e a cópia de B sai com o revokeIn.
        assertEquals("RELEASED", h.leader.adminRelease(
                new dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseRequest("a", "k", true)).status());
        long seq = h.side("b").entry("k").custodySeq();
        assertEquals(CustodyWorker.Outcome.RELEASED, h.side("b").worker.cleanupOnce("k", tag));
        assertFalse(h.side("b").hasObject("k"));
        assertEquals(0L, h.side("b").entry("k").custody().inTag(), "revokeIn restaurou a custódia anterior");
        assertEquals(seq + 1, h.side("b").entry("k").custodySeq());
        assertEquals(0L, h.side("b").worker.metrics().get("custody.unprovenCopies"));
    }

    @Test
    void limpezaComOrigemSemObjetoOuDeOutraEpocaMantemACopia() throws Exception {
        h.seed("k", "a", image(4_000, 2));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.catalog.put("k", SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L));
        h.leader.adminRelease(new dev.nishisan.utils.oss.cluster.protocol.AdminCustodyReleaseRequest("a", "k", true));
        h.side("a").volume.storage().delete(CustodyHarness.objectKey("k"));
        long tag = MigrationTag.of("x");
        assertEquals(CustodyWorker.Outcome.KEPT, h.side("b").worker.cleanupOnce("k", tag), "origem sem objeto");
        assertTrue(h.side("b").hasObject("k"));
    }

    @Test
    void d5LimpezaComMarcaAdianteMantemACopiaEAMarca() throws Exception {
        h.seed("k", "a", image(4_000, 3));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.complete("k", "a", "x");
        // B cede Y a C (commit perdido): B fica marcada.
        h.rpc.interceptor = (target, command, body) -> {
            if (Commands.MIGRATE_COMMIT.equals(command)) throw new NgrrdClusterException(ErrorCode.TIMEOUT, "perdido");
        };
        assertEquals(MigrateStatus.ERROR, h.migrate("k", "b", "c", "y"));
        h.rpc.interceptor = (target, command, body) -> { };
        assertTrue(h.side("b").entry("k").marked());
        assertEquals(CustodyWorker.Outcome.KEPT, h.side("b").worker.cleanupOnce("k", MigrationTag.of("x")));
        assertTrue(h.side("b").hasObject("k"));
        assertTrue(h.side("b").entry("k").marked(), "a marca Y → C fica");
        assertFalse(h.side("b").journal.revokeIn("k", h.side("b").entry("k").generationId(), MigrationTag.of("x"),
                h.side("b").entry("k").custodySeq()), "D5: revokeIn nunca age com marca");
    }

    @Test
    void reconciliadorNuncaApagaCopiaComReivindicacaoN4() throws Exception {
        h.seed("k", "a", image(4_000, 4));
        assertEquals(MigrateStatus.COMMITTED, h.migrate("k", "a", "b", "x"));
        h.catalog.put("k", SeriesPlacement.reassigned(
                SeriesPlacement.aborted(h.catalog.placementStrong("k").orElseThrow(), 2L), "a", 1L));
        var reconciler = h.side("b").reconciler(java.time.Duration.ZERO);
        reconciler.reconcileOnce();
        reconciler.reconcileOnce();
        assertTrue(h.side("b").hasObject("k"), "N4: cópia com inTag sem marca não é apagada pelo reconciliador");
        assertTrue(h.side("b").worker.heldTasks().contains("cleanup:k:" + MigrationTag.of("x")));
        assertTrue(h.rpc.count(Commands.CUSTODY_RECONCILE) >= 1, "e pede a reconciliação ao líder");
    }
}
