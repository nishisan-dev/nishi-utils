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
    void pedidoERespostaDoAcquireSobrevivemAoCodec() throws IOException {
        WriterEpochAcquireRequest acquire = new WriterEpochAcquireRequest("partição-7");
        assertEquals(acquire, roundTripRequest(Commands.WRITER_EPOCH_ACQUIRE, acquire));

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
    void pedidosERespostasDoRegistradorV2SobrevivemAoCodec() throws IOException {
        WriterEpochLineage lin = new WriterEpochLineage(1_700_000_000_000_001L, 0x7FFF_FFFF_FFFF_FFF1L);
        java.util.Map<String, Long> voters = java.util.Map.of("storage-a", 11L, "storage-b", -12L);
        WriterEpochConfig cfg = new WriterEpochConfig(lin, 2, 1_700_000_000_000_050L, voters,
                java.util.Map.of("storage-a", 11L));
        Object[][] requests = {
                {Commands.WRITER_EPOCH_READ, new WriterEpochReadRequest(lin, 2)},
                {Commands.WRITER_EPOCH_READ, WriterEpochReadRequest.ANY},
                {Commands.WRITER_EPOCH_PROMISE, new WriterEpochPromiseRequest(lin, 2, 1_700_000_000_000_060L,
                        1_700_000_000_000_069L)},
                {Commands.WRITER_EPOCH_PREPARE, new WriterEpochPrepareRequest(lin, 1, 1_700_000_000_000_001L, -77L)},
                {Commands.WRITER_EPOCH_ACCEPT, new WriterEpochAcceptRequest(2, 1_700_000_000_000_050L, cfg)},
                {Commands.WRITER_EPOCH_SYNC, new WriterEpochSyncRequest(cfg, 1_700_000_000_000_050L)},
                {Commands.WRITER_EPOCH_RESET, new WriterEpochResetRequest("r-1", 11L, lin, 2, true, 99L)},
        };
        for (Object[] request : requests) {
            assertEquals(request[1], roundTripRequest((String) request[0], request[1]));
        }
        WriterEpochRegister register = new WriterEpochRegister(11L, lin, WriterEpochLineage.NONE, 99L, 2,
                1_700_000_000_000_050L, true, false, voters, java.util.Map.of("storage-a", 11L));
        for (WriterEpochReply.Outcome outcome : WriterEpochReply.Outcome.values()) {
            WriterEpochReply reply = outcome == WriterEpochReply.Outcome.FAILED ? WriterEpochReply.failed()
                    : new WriterEpochReply(outcome, 99L, register);
            assertEquals(reply, roundTripResponse(Commands.WRITER_EPOCH_READ, reply));
        }
    }
}
