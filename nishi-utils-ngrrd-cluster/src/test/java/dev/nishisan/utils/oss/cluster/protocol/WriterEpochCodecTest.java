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

package dev.nishisan.utils.oss.cluster.protocol;

import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.ngrid.common.ClientRequestPayload;
import dev.nishisan.utils.ngrid.common.ClientResponsePayload;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Os payloads do registrador de época (8.16.0) sobrevivem ao codec de transporte do core. */
class WriterEpochCodecTest {

    private final JacksonMessageCodec codec = new JacksonMessageCodec();

    private Object roundTripRequest(String command, Object body) throws IOException {
        ClientRequestPayload payload = new ClientRequestPayload(UUID.randomUUID(), command, body);
        ClusterMessage message = ClusterMessage.request(MessageType.CLIENT_REQUEST, command,
                NodeId.of("node-a"), NodeId.of("node-b"), payload);
        return codec.decode(codec.encode(message)).payload(ClientRequestPayload.class).body();
    }

    private Object roundTripResponse(String command, Object body) throws IOException {
        ClientRequestPayload requestPayload = new ClientRequestPayload(UUID.randomUUID(), command, "trigger");
        ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST, command,
                NodeId.of("node-a"), NodeId.of("node-b"), requestPayload);
        ClusterMessage response = ClusterMessage.response(request,
                new ClientResponsePayload(requestPayload.requestId(), true, body, null));
        return codec.decode(codec.encode(response)).payload(ClientResponsePayload.class).body();
    }

    @Test
    void pedidosERespostasDoRegistradorSobrevivemAoCodec() throws IOException {
        WriterEpochPromiseRequest promise = new WriterEpochPromiseRequest(1_700_000_000_000_001L, 1_700_000_000_000_008L);
        assertEquals(promise, roundTripRequest(Commands.WRITER_EPOCH_PROMISE, promise));
        WriterEpochSyncRequest sync = new WriterEpochSyncRequest(42L);
        assertEquals(sync, roundTripRequest(Commands.WRITER_EPOCH_SYNC, sync));
        assertNull(roundTripRequest(Commands.WRITER_EPOCH_READ, null));
        WriterEpochAcquireRequest acquire = new WriterEpochAcquireRequest("partição-7");
        assertEquals(acquire, roundTripRequest(Commands.WRITER_EPOCH_ACQUIRE, acquire));

        for (WriterEpochVote.Outcome outcome : WriterEpochVote.Outcome.values()) {
            WriterEpochVote vote = new WriterEpochVote(outcome, 99L);
            assertEquals(vote, roundTripResponse(Commands.WRITER_EPOCH_PROMISE, vote));
        }
        WriterEpochAcquireResponse ok = WriterEpochAcquireResponse.ok("storage-1", 1_700_000_000_000_123L);
        assertEquals(ok, roundTripResponse(Commands.WRITER_EPOCH_ACQUIRE, ok));
        WriterEpochAcquireResponse error = WriterEpochAcquireResponse.error("storage-1", ErrorCode.UNSUPPORTED_BY_NODE,
                "votantes de época abaixo da maioria");
        assertEquals(error, roundTripResponse(Commands.WRITER_EPOCH_ACQUIRE, error));
        WriterEpochAcquireResponse notLeader = new WriterEpochAcquireResponse(SeriesStatus.NOT_LEADER, "storage-2",
                0L, null, null);
        assertEquals(notLeader, roundTripResponse(Commands.WRITER_EPOCH_ACQUIRE, notLeader));
    }

    @Test
    void intervaloInvalidoNaoEConstruido() {
        assertThrows(IllegalArgumentException.class, () -> new WriterEpochPromiseRequest(0, 1));
        assertThrows(IllegalArgumentException.class, () -> new WriterEpochPromiseRequest(5, 4));
        assertThrows(IllegalArgumentException.class, () -> new WriterEpochSyncRequest(-1));
    }
}
