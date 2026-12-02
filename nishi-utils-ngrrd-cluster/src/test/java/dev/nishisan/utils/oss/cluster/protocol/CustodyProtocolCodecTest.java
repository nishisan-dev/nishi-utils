package dev.nishisan.utils.oss.cluster.protocol;

import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Ida e volta pelo codec real do transporte dos campos e comandos novos da custódia (8.16.0, marca "cedida"), e a
 * leitura dos campos opcionais ausentes, como chegam de um nó 8.15.
 */
class CustodyProtocolCodecTest {
    private final JacksonMessageCodec codec = new JacksonMessageCodec();

    private Object request(String command, Object body) throws IOException {
        ClientRequestPayload payload = new ClientRequestPayload(UUID.randomUUID(), command, body);
        ClusterMessage message = ClusterMessage.request(MessageType.CLIENT_REQUEST, command, NodeId.of("a"),
                NodeId.of("b"), payload);
        return codec.decode(codec.encode(message)).payload(ClientRequestPayload.class).body();
    }

    private Object response(String command, Object body) throws IOException {
        ClientRequestPayload requestPayload = new ClientRequestPayload(UUID.randomUUID(), command, "trigger");
        ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST, command, NodeId.of("a"),
                NodeId.of("b"), requestPayload);
        ClusterMessage response = ClusterMessage.response(request,
                new ClientResponsePayload(requestPayload.requestId(), true, body, null));
        return codec.decode(codec.encode(response)).payload(ClientResponsePayload.class).body();
    }

    @Test
    void respostaDaMigracaoLevaEpocaSeqCededEFenceLimit() throws Exception {
        MigrateResponse full = new MigrateResponse(MigrateStatus.COPY_READY, null, 0L, 77L, 3L, Boolean.TRUE, Boolean.TRUE);
        MigrateResponse back = (MigrateResponse) response(Commands.MIGRATE_PREPARE, full);
        assertEquals(full, back);
        assertTrue(back.declaresCeded());
        assertTrue(back.declaresFenceLimit());
        MigrateResponse legacy = (MigrateResponse) response(Commands.MIGRATE_PREPARE,
                MigrateResponse.of(MigrateStatus.COPY_READY, null));
        assertNull(legacy.custodyEpoch(), "resposta sem os campos: destino sem custódia");
        assertFalse(legacy.declaresCeded());
        assertFalse(legacy.declaresFenceLimit());
    }

    @Test
    void commitLevaCustodiaEEpocaDaOrigem() throws Exception {
        MigrateCommitRequest commit = new MigrateCommitRequest("k", "x", "aa", 10L, "series/k.ngrr", 5L, null, null,
                null, Boolean.TRUE, 99L);
        MigrateCommitRequest back = (MigrateCommitRequest) request(Commands.MIGRATE_COMMIT, commit);
        assertEquals(commit, back);
        assertTrue(back.carriesCustody());
        MigrateCommitRequest old = (MigrateCommitRequest) request(Commands.MIGRATE_COMMIT,
                new MigrateCommitRequest("k", "x", "aa", 10L, "series/k.ngrr"));
        assertFalse(old.carriesCustody());
    }

    @Test
    void comandosDeCustodiaFazemIdaEVolta() throws Exception {
        SeriesCustodyRequest query = new SeriesCustodyRequest("k", "g", 42L);
        assertEquals(query, request(Commands.SERIES_CUSTODY, query));
        SeriesCustodyResponse answer = new SeriesCustodyResponse(1L, 2L, "g", "ACTIVE", true, 3L, "a", 4L, 5L, 6L, "b",
                7L, 8L, 9L, true, false, CustodyOutcome.NOT_RECEIVED_FENCED, null);
        assertEquals(answer, response(Commands.SERIES_CUSTODY, answer));
        CustodyReconcileRequest reconcile = new CustodyReconcileRequest(List.of("k1", "k2"));
        assertEquals(reconcile, request(Commands.CUSTODY_RECONCILE, reconcile));
        CustodyReconcileResponse reconciled = new CustodyReconcileResponse(Map.of("k1", "QUEUED"));
        assertEquals(reconciled, response(Commands.CUSTODY_RECONCILE, reconciled));
        CustodyReleaseRequest release = new CustodyReleaseRequest("k", 42L);
        assertEquals(release, request(Commands.CUSTODY_RELEASE, release));
        CustodyReleaseResponse released = new CustodyReleaseResponse(true, null);
        assertEquals(released, response(Commands.CUSTODY_RELEASE, released));
        AdminCustodyReleaseRequest admin = new AdminCustodyReleaseRequest("a", "k", true);
        assertEquals(admin, request(Commands.ADMIN_CUSTODY_RELEASE, admin));
        AdminCustodyReleaseResponse adminResponse = new AdminCustodyReleaseResponse("RELEASED", "evidência", answer,
                null);
        assertEquals(adminResponse, response(Commands.ADMIN_CUSTODY_RELEASE, adminResponse));
    }
}
