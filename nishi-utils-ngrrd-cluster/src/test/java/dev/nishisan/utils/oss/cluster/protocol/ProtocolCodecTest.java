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
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.api.OnGeometryChange;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.BlobVolumeSummary;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifica que todo payload do protocolo do cluster ngrrd sobrevive a um
 * round-trip completo pelo {@link JacksonMessageCodec} do core — o mesmo codec
 * usado pelo transporte real — dentro de {@link ClientRequestPayload}/
 * {@link ClientResponsePayload}, exatamente como trafegam em produção.
 */
class ProtocolCodecTest {

    private final JacksonMessageCodec codec = new JacksonMessageCodec();

    private <T> T roundTripRequestBody(String command, T body) throws IOException {
        ClientRequestPayload payload = new ClientRequestPayload(UUID.randomUUID(), command, body);
        ClusterMessage message = ClusterMessage.request(MessageType.CLIENT_REQUEST, command,
                NodeId.of("node-a"), NodeId.of("node-b"), payload);

        byte[] encoded = codec.encode(message);
        ClusterMessage decoded = codec.decode(encoded);
        ClientRequestPayload decodedPayload = decoded.payload(ClientRequestPayload.class);

        @SuppressWarnings("unchecked")
        T result = (T) decodedPayload.body();
        return result;
    }

    private <T> T roundTripResponseBody(String command, T body) throws IOException {
        ClientRequestPayload requestPayload = new ClientRequestPayload(UUID.randomUUID(), command, "trigger");
        ClusterMessage request = ClusterMessage.request(MessageType.CLIENT_REQUEST, command,
                NodeId.of("node-a"), NodeId.of("node-b"), requestPayload);
        ClientResponsePayload responsePayload =
                new ClientResponsePayload(requestPayload.requestId(), true, body, null);
        ClusterMessage response = ClusterMessage.response(request, responsePayload);

        byte[] encoded = codec.encode(response);
        ClusterMessage decoded = codec.decode(encoded);
        ClientResponsePayload decodedPayload = decoded.payload(ClientResponsePayload.class);

        @SuppressWarnings("unchecked")
        T result = (T) decodedPayload.body();
        return result;
    }

    @Test
    void liveCopyNegotiationAndPatchesSurviveTheWire() throws IOException {
        var prepare = new MigratePrepareRequest("series", "move", "series/series.ngrr", 16384, true);
        assertEquals(prepare, roundTripRequestBody(Commands.MIGRATE_PREPARE, prepare));
        var ready = MigrateResponse.of(MigrateStatus.COPY_READY, null);
        assertEquals(ready, roundTripResponseBody(Commands.MIGRATE_PREPARE, ready));
        var patch = new MigratePatchRequest("series", "move", 2, 4096, new byte[]{1, 2, 3});
        assertEquals(patch, roundTripRequestBody(Commands.MIGRATE_PATCH, patch));
        var legacy = new com.fasterxml.jackson.databind.ObjectMapper().readValue(
                "{\"seriesKey\":\"s\",\"migrationId\":\"m\",\"storageKey\":\"series/s.ngrr\",\"totalBytes\":4096}",
                MigratePrepareRequest.class);
        assertEquals(false, legacy.liveCopy());
    }

    @Test
    void placeRequestComPreferredOwnerSobreviveAoRoundTrip() throws IOException {
        PlaceRequest original = new PlaceRequest("series-1", "abc123def456", "node-a");
        assertEquals(original, roundTripRequestBody(Commands.PLACE, original));
    }

    @Test
    void placeRequestSemPreferredOwnerSobreviveAoRoundTrip() throws IOException {
        PlaceRequest original = new PlaceRequest("series-1", "abc123def456", null);
        assertEquals(original, roundTripRequestBody(Commands.PLACE, original));
    }

    @Test
    void migrateResponseQuotaExceededSobreviveAoRoundTrip() throws IOException {
        MigrateResponse original = MigrateResponse.of(MigrateStatus.QUOTA_EXCEEDED, "quota_series(6/5)");
        assertEquals(original, roundTripResponseBody(Commands.MIGRATE_PREPARE, original));
        assertEquals(MigrateStatus.QUOTA_EXCEEDED, MigrateStatus.values()[MigrateStatus.values().length - 1],
                "QUOTA_EXCEEDED fica no fim do enum");
    }

    @Test
    void placeRequestComDefinitionNameSobreviveAoRoundTrip() throws IOException {
        PlaceRequest original = new PlaceRequest("series-1", "abc123def456", null, null, "ifaceStats");
        assertEquals(original, roundTripRequestBody(Commands.PLACE, original));
        assertEquals("ifaceStats", roundTripRequestBody(Commands.PLACE, original).definitionName());
    }

    @Test
    void placeRequestDaVersao870SemDefinitionNameLeNomeNulo() throws Exception {
        PlaceRequest legacy = new com.fasterxml.jackson.databind.ObjectMapper().readValue(
                "{\"seriesKey\":\"s\",\"definitionHashHex\":\"h\",\"preferredOwnerNodeId\":null,\"geometry\":null}",
                PlaceRequest.class);
        assertEquals(new PlaceRequest("s", "h", null), legacy);
        assertEquals(null, legacy.definitionName());
    }

    @Test
    void placeRequestDaVersao890SemAcceptsPlacementUnavailableLeFlagFalsa() throws Exception {
        PlaceRequest legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"seriesKey\":\"s\",\"definitionHashHex\":\"h\",\"preferredOwnerNodeId\":null,\"geometry\":null,"
                        + "\"definitionName\":\"ifaceStats\",\"explicitAdoption\":false}",
                PlaceRequest.class);
        assertEquals(new PlaceRequest("s", "h", null, null, "ifaceStats"), legacy);
        assertFalse(legacy.acceptsPlacementUnavailable());
    }

    @Test
    void placeRequestComAcceptsPlacementUnavailableSobreviveAoRoundTrip() throws IOException {
        PlaceRequest original = new PlaceRequest("series-1", "h", null, null, "ifaceStats", false, true);
        PlaceRequest roundTripped = roundTripRequestBody(Commands.PLACE, original);
        assertEquals(original, roundTripped);
        assertTrue(roundTripped.acceptsPlacementUnavailable());
    }

    @Test
    void placeResponseDaVersao890SemUnavailableNodeIdsLeListaVazia() throws Exception {
        PlaceResponse legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"status\":\"NO_STORAGE_NODE_AVAILABLE\",\"placement\":null,\"message\":\"m\",\"leaderNodeId\":null}",
                PlaceResponse.class);
        assertEquals(new PlaceResponse(SeriesStatus.NO_STORAGE_NODE_AVAILABLE, null, "m", null), legacy);
        assertEquals(List.of(), legacy.unavailableNodeIds());
    }

    @Test
    void placeResponsePlacementUnavailableComNosSobreviveAoRoundTrip() throws IOException {
        PlaceResponse original = new PlaceResponse(SeriesStatus.PLACEMENT_UNAVAILABLE, null,
                "series=s; ngrrd.series.inspect sem resposta de [storage-2]", null, List.of("storage-2"));
        PlaceResponse roundTripped = roundTripResponseBody(Commands.PLACE, original);
        assertEquals(original, roundTripped);
        assertEquals(List.of("storage-2"), roundTripped.unavailableNodeIds());
    }

    @Test
    void placeResponseComStatusDesconhecidoLeStatusNulo() throws Exception {
        // Como um cliente lê o status de um líder mais novo: o resolver trata null como REMOTE_ERROR.
        PlaceResponse future = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"status\":\"STATUS_FUTURO\",\"placement\":null,\"message\":\"m\",\"leaderNodeId\":null}",
                PlaceResponse.class);
        assertNull(future.status());
    }

    @Test
    void adminForgetSobreviveAoRoundTrip() throws IOException {
        AdminNodeRequest request = new AdminNodeRequest("storage-old", true);
        assertEquals(request, roundTripRequestBody(Commands.ADMIN_FORGET, request));
        AdminForgetResponse response = new AdminForgetResponse(SeriesStatus.OK, "storage-1", "storage-old",
                List.of("storage-1", "storage-2"), List.of("storage-3"), "repita em storage-3");
        assertEquals(response, roundTripResponseBody(Commands.ADMIN_FORGET, response));
        AdminForgetResponse refusal = AdminForgetResponse.of(SeriesStatus.ERROR, "storage-1", "storage-old", "motivo");
        assertEquals(refusal, roundTripResponseBody(Commands.ADMIN_FORGET, refusal));
    }

    @Test
    void placeResponseComPlacementMigrandoSobreviveAoRoundTrip() throws IOException {
        SeriesPlacement placement = new SeriesPlacement("node-a", "node-b", PlacementState.MIGRATING,
                "migration-1", 1_000L, 2_000L);
        PlaceResponse original = new PlaceResponse(SeriesStatus.OK, placement, null, null);
        assertEquals(original, roundTripResponseBody(Commands.PLACE, original));
    }

    @Test
    void placeResponseDeErroSemPlacementSobreviveAoRoundTrip() throws IOException {
        PlaceResponse original = new PlaceResponse(SeriesStatus.NO_STORAGE_NODE_AVAILABLE, null,
                "sem nós disponíveis", null);
        PlaceResponse roundTripped = roundTripResponseBody(Commands.PLACE, original);
        assertEquals(original, roundTripped);
        assertNull(roundTripped.placement());
    }

    @Test
    void placeResponseNotLeaderComLeaderNodeIdSobreviveAoRoundTrip() throws IOException {
        PlaceResponse original = new PlaceResponse(SeriesStatus.NOT_LEADER, null,
                "este nó não é o líder atual", "storage-1");
        PlaceResponse roundTripped = roundTripResponseBody(Commands.PLACE, original);
        assertEquals(original, roundTripped);
        assertEquals("storage-1", roundTripped.leaderNodeId());
    }

    @Test
    void openRequestComTagsEPlacementHintSobreviveAoRoundTrip() throws IOException {
        SeriesPlacement placement = SeriesPlacement.active("node-a", 1_000L);
        OpenRequest original = new OpenRequest("series-1", "ds: [in_octets]", Map.of("iface", "eth0"),
                Durability.FSYNC, OnGeometryChange.MIGRATE, placement);
        assertEquals(original, roundTripRequestBody(Commands.OPEN, original));
    }

    @Test
    void openRequestComTagsNulasViramVaziasNaoNull() throws IOException {
        OpenRequest original = new OpenRequest("series-1", "ds: [in_octets]", null,
                Durability.OS_CACHE, OnGeometryChange.FAIL, null);
        OpenRequest roundTripped = roundTripRequestBody(Commands.OPEN, original);
        assertEquals(Map.of(), roundTripped.tags());
        assertEquals(original, roundTripped);
    }

    @Test
    void seriesStatusResponseComWrongOwnerSobreviveAoRoundTrip() throws IOException {
        SeriesStatusResponse original = new SeriesStatusResponse(SeriesStatus.WRONG_OWNER, "node-c", "dono mudou");
        assertEquals(original, roundTripResponseBody(Commands.OPEN, original));
    }

    @Test
    void writeBatchRequestComVariasSeriesSobreviveAoRoundTrip() throws IOException {
        WriteBatchRequest original = new WriteBatchRequest(List.of(
                new SeriesWrite("series-1", "in_octets", 1_700_000_000_000L, 42.5),
                new SeriesWrite("series-2", "out_octets", 1_700_000_000_500L, 7.0)));
        assertEquals(original, roundTripRequestBody(Commands.WRITE_BATCH, original));
    }

    @Test
    void writeBatchRequestComListaNulaVemVaziaNaoNull() throws IOException {
        WriteBatchRequest original = new WriteBatchRequest(null);
        WriteBatchRequest roundTripped = roundTripRequestBody(Commands.WRITE_BATCH, original);
        assertEquals(List.of(), roundTripped.writes());
    }

    @Test
    void writeBatchResponseComMapasNulosViramVazios() throws IOException {
        WriteBatchResponse original = new WriteBatchResponse(null, null, null);
        WriteBatchResponse roundTripped = roundTripResponseBody(Commands.WRITE_BATCH, original);
        assertEquals(Map.of(), roundTripped.statusBySeries());
        assertEquals(Map.of(), roundTripped.ownerBySeries());
        assertEquals(Map.of(), roundTripped.errorBySeries());
        assertEquals(original, roundTripped);
    }

    @Test
    void writeBatchResponseComStatusMistoPorSerieSobreviveAoRoundTrip() throws IOException {
        WriteBatchResponse original = new WriteBatchResponse(
                Map.of("series-1", SeriesStatus.OK, "series-2", SeriesStatus.MIGRATING),
                Map.of("series-2", "node-b"),
                Map.of());
        assertEquals(original, roundTripResponseBody(Commands.WRITE_BATCH, original));
    }

    @Test
    void writeBatchRequestCompactoSobreviveAoRoundTrip() throws IOException {
        WriteBatchRequest original = new WriteBatchRequest(List.of(
                new SeriesWrite("series-1", "in_octets", 1_700_000_000_000L, 42.5),
                new SeriesWrite("series-2", "out_octets", 1_700_000_000_500L, 7.0)), Map.of("series-2", 0L), 7L);
        WriteBatchRequest roundTripped = roundTripRequestBody(Commands.WRITE_BATCH, original);
        assertEquals(original, roundTripped);
        assertEquals(7L, roundTripped.batchWriterEpoch());
    }

    @Test
    void writeBatchRequestDaVersao816ChegaSemEpocaPadrao() throws IOException {
        // Cliente 8.16 -> nó 8.17: sem batchWriterEpoch, a semântica é exatamente a da 8.16.
        WriteBatchRequest legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"writes\":[{\"seriesKey\":\"s\",\"dsName\":\"in_octets\",\"tsEpochMs\":1700000000000,"
                        + "\"value\":1.0}],\"writerEpochs\":{\"s\":5}}",
                WriteBatchRequest.class);
        assertEquals(Map.of("s", 5L), legacy.writerEpochs());
        assertNull(legacy.batchWriterEpoch());
        assertEquals(new WriteBatchRequest(legacy.writes(), Map.of("s", 5L)), legacy);
    }

    /** Forma do {@code WriteBatchRequest} da 8.16, sem a época padrão do lote. */
    private record LegacyWriteBatchRequest(List<SeriesWrite> writes, Map<String, Long> writerEpochs) {
    }

    /** Forma do {@code WriteBatchResponse} da 8.16, sem o eco de leitura da época padrão. */
    private record LegacyWriteBatchResponse(Map<String, SeriesStatus> statusBySeries,
            Map<String, String> ownerBySeries, Map<String, String> errorBySeries, Boolean writerEpochsHonored) {
    }

    @Test
    void writeBatchRequestCompactoELidoPorNo816QueIgnoraAEpocaPadrao() throws IOException {
        // Cliente 8.17 -> nó 8.16: o mapper tolerante ignora batchWriterEpoch (o cliente percebe pela falta do eco).
        var mapper = JacksonMessageCodec.createDefaultMapper();
        SeriesWrite write = new SeriesWrite("s", "in_octets", 1_700_000_000_000L, 1.0);
        String json = mapper.writeValueAsString(new WriteBatchRequest(List.of(write), Map.of("t", 0L), 9L));

        LegacyWriteBatchRequest legacy = mapper.readValue(json, LegacyWriteBatchRequest.class);

        assertEquals(new LegacyWriteBatchRequest(List.of(write), Map.of("t", 0L)), legacy);
    }

    @Test
    void writeBatchResponseDaVersao817ELidaPorClienteDa816() throws IOException {
        // Nó 8.17 -> cliente 8.16: o eco de leitura é ignorado, o eco da cerca continua.
        var mapper = JacksonMessageCodec.createDefaultMapper();
        String json = mapper.writeValueAsString(new WriteBatchResponse(Map.of("s", SeriesStatus.OK), Map.of(),
                Map.of(), Boolean.TRUE, Boolean.TRUE));

        LegacyWriteBatchResponse legacy = mapper.readValue(json, LegacyWriteBatchResponse.class);

        assertEquals(new LegacyWriteBatchResponse(Map.of("s", SeriesStatus.OK), Map.of(), Map.of(), Boolean.TRUE),
                legacy);
        WriteBatchResponse fromLegacyNode = mapper.readValue(mapper.writeValueAsString(legacy),
                WriteBatchResponse.class);
        assertNull(fromLegacyNode.batchWriterEpochHonored(), "resposta de nó 8.16 chega sem o eco de leitura");
        assertEquals(Boolean.TRUE, fromLegacyNode.writerEpochsHonored());
    }

    @Test
    void seriesCommandRequestSobreviveAoRoundTrip() throws IOException {
        SeriesCommandRequest original = new SeriesCommandRequest("series-1");
        assertEquals(original, roundTripRequestBody(Commands.CHECKPOINT, original));
    }

    @Test
    void readRequestComEndExclusiveNuloSobreviveAoRoundTrip() throws IOException {
        ReadRequest original = new ReadRequest("series-1", "in_octets", Duration.ofDays(1).toMillis(),
                60, ConsolidationFunction.AVERAGE, 500, null);
        ReadRequest roundTripped = roundTripRequestBody(Commands.READ, original);
        assertEquals(original, roundTripped);
        assertNull(roundTripped.endExclusiveEpochMs());
    }

    @Test
    void readRequestConstruidoAPartirDeViewQueryPreservaOsCampos() throws IOException {
        ViewQuery query = new ViewQuery(Duration.ofHours(6), 30, ConsolidationFunction.MAX, 200);
        ReadRequest original = ReadRequest.of("series-1", "in_octets", query, 1_700_000_000_000L);
        ReadRequest roundTripped = roundTripRequestBody(Commands.READ, original);
        assertEquals(original, roundTripped);
        assertEquals(query, roundTripped.toViewQuery());
    }

    @Test
    void readResponseComSeriesResultDePontosSobreviveAoRoundTrip() throws IOException {
        SeriesResult result = new SeriesResult("in_octets", "rra-1min", ConsolidationFunction.AVERAGE, 60,
                List.of(new DataPoint(1_000L, 1.5), new DataPoint(1_060L, Double.NaN)));
        ReadResponse original = new ReadResponse(SeriesStatus.OK, "node-a", result, null);
        assertEquals(original, roundTripResponseBody(Commands.READ, original));
    }

    @Test
    void readPresetRequestSobreviveAoRoundTrip() throws IOException {
        ReadPresetRequest original = new ReadPresetRequest("series-1", "dashboard-24h", 1_700_000_000_000L);
        assertEquals(original, roundTripRequestBody(Commands.READ_PRESET, original));
    }

    @Test
    void readPresetResponseComResultadosNulosViramVazios() throws IOException {
        ReadPresetResponse original = new ReadPresetResponse(SeriesStatus.MIGRATING, "node-a", null, "em migração");
        ReadPresetResponse roundTripped = roundTripResponseBody(Commands.READ_PRESET, original);
        assertEquals(Map.of(), roundTripped.results());
        assertEquals(original, roundTripped);
    }

    @Test
    void readPresetResponseComMultiplosSeriesResultSobreviveAoRoundTrip() throws IOException {
        SeriesResult inOctets = new SeriesResult("in_octets", "rra-1min", ConsolidationFunction.AVERAGE, 60,
                List.of(new DataPoint(1_000L, 10.0)));
        SeriesResult outOctets = new SeriesResult("out_octets", "rra-1min", ConsolidationFunction.LAST, 60,
                List.of(new DataPoint(1_000L, 20.0)));
        ReadPresetResponse original = new ReadPresetResponse(SeriesStatus.OK, "node-a",
                Map.of("in_octets", inOctets, "out_octets", outOctets), null);
        assertEquals(original, roundTripResponseBody(Commands.READ_PRESET, original));
    }

    @Test
    void geometryAndReservationProtocolSurviveTheWire() throws IOException {
        String yaml = java.nio.file.Files.readString(java.nio.file.Path.of("src/test/resources/iface-traffic-blob.yaml"));
        var geometry = dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor.from(
                new dev.nishisan.utils.oss.format.SeriesGeometry(
                        dev.nishisan.utils.oss.config.NgrrdYamlLoader.parse(yaml, ignored -> null)));
        var place = new PlaceRequest("series", "definition", null, geometry);
        assertEquals(place, roundTripRequestBody(Commands.PLACE, place));
        var update = new GeometryUpdateRequest("series", "owner", geometry);
        assertEquals(update, roundTripRequestBody(Commands.GEOMETRY_UPDATE, update));
        var prepare = new MigratePrepareRequest("series", "move", "series/series.ngrr", geometry.objectBytes());
        assertEquals(prepare, roundTripRequestBody(Commands.MIGRATE_PREPARE, prepare));
    }

    @Test
    void migrateStartRequestSobreviveAoRoundTrip() throws IOException {
        MigrateStartRequest original = new MigrateStartRequest("series-1", "migration-1", "node-b");
        assertEquals(original, roundTripRequestBody(Commands.MIGRATE_START, original));
    }

    @Test
    void migrateChunkRequestComTrezentosKibDeBytesSobreviveAoRoundTrip() throws IOException {
        byte[] data = new byte[300 * 1024];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i % 251);
        }
        MigrateChunkRequest original = new MigrateChunkRequest("series-1", "migration-1", 3, 7, data);
        MigrateChunkRequest roundTripped = roundTripRequestBody(Commands.MIGRATE_CHUNK, original);
        assertEquals(original, roundTripped);
        assertEquals(data.length, roundTripped.data().length);
    }

    @Test
    void migrateCommitRequestSobreviveAoRoundTrip() throws IOException {
        MigrateCommitRequest original = new MigrateCommitRequest("series-1", "migration-1",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 1_677_721L,
                "series/series-1.ngrr");
        assertEquals(original, roundTripRequestBody(Commands.MIGRATE_COMMIT, original));
    }

    @Test
    void migrateCommitRequestComVinculoEEpochSobreviveAoRoundTrip() throws IOException {
        MigrateCommitRequest original = new MigrateCommitRequest("series-1", "migration-1",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 1_677_721L,
                "series/series-1.ngrr", 42L, "apiVersion: ngrrd/v1\n", Durability.FSYNC, 7L);
        assertEquals(original, roundTripRequestBody(Commands.MIGRATE_COMMIT, original));
    }

    @Test
    void migrateCommitRequestDeOrigem815SemCamposNovosChegaSemVinculoNemEpoch() throws Exception {
        // Origem 8.15 -> destino 8.16: os campos novos ausentes chegam nulos (D28: vínculo nulo no destino).
        MigrateCommitRequest legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"seriesKey\":\"s\",\"migrationId\":\"m\",\"sha256Hex\":\"h\",\"totalBytes\":4096,"
                        + "\"storageKey\":\"series/s.ngrr\",\"receivedThrough\":9}",
                MigrateCommitRequest.class);
        assertEquals(new MigrateCommitRequest("s", "m", "h", 4096L, "series/s.ngrr", 9L), legacy);
        assertNull(legacy.definitionYaml());
        assertNull(legacy.durability());
        assertNull(legacy.writerEpoch());
    }

    /** Forma do {@code MigrateCommitRequest} da 8.15, sem vínculo nem epoch. */
    private record LegacyMigrateCommitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes,
            String storageKey, Long receivedThrough) {
    }

    @Test
    void migrateCommitRequestNovoELidoPorDestino815QueIgnoraOsCamposNovos() throws Exception {
        // Origem 8.16 -> destino 8.15: o mapper tolerante ignora definitionYaml, durability e writerEpoch.
        var mapper = JacksonMessageCodec.createDefaultMapper();
        String json = mapper.writeValueAsString(new MigrateCommitRequest("s", "m", "h", 4096L, "series/s.ngrr", 9L,
                "apiVersion: ngrrd/v1\n", Durability.FSYNC, 7L));

        LegacyMigrateCommitRequest legacy = mapper.readValue(json, LegacyMigrateCommitRequest.class);

        assertEquals(new LegacyMigrateCommitRequest("s", "m", "h", 4096L, "series/s.ngrr", 9L), legacy);
    }

    @Test
    void migrateControlRequestSobreviveAoRoundTrip() throws IOException {
        MigrateControlRequest original = new MigrateControlRequest("series-1", "migration-1");
        assertEquals(original, roundTripRequestBody(Commands.MIGRATE_ABORT, original));
    }

    @Test
    void migrateResponseDeHashMismatchSobreviveAoRoundTrip() throws IOException {
        MigrateResponse original = new MigrateResponse(MigrateStatus.HASH_MISMATCH, "sha256 não confere", 0L);
        assertEquals(original, roundTripResponseBody(Commands.MIGRATE_COMMIT, original));
    }

    @Test
    void seriesExistsRequestSobreviveAoRoundTrip() throws IOException {
        SeriesExistsRequest original = new SeriesExistsRequest("series-1");
        assertEquals(original, roundTripRequestBody(Commands.SERIES_EXISTS, original));
    }

    @Test
    void seriesExistsResponseComExistsTrueSobreviveAoRoundTrip() throws IOException {
        SeriesExistsResponse original = new SeriesExistsResponse(true, 1_677_721L);
        assertEquals(original, roundTripResponseBody(Commands.SERIES_EXISTS, original));
    }

    @Test
    void seriesExistsResponseComExistsFalseSobreviveAoRoundTrip() throws IOException {
        SeriesExistsResponse original = new SeriesExistsResponse(false, 0L);
        SeriesExistsResponse roundTripped = roundTripResponseBody(Commands.SERIES_EXISTS, original);
        assertEquals(original, roundTripped);
        assertEquals(0L, roundTripped.bytes());
    }

    @Test
    void adminNodeStatusResponseOkComNodeStatusSobreviveAoRoundTrip() throws IOException {
        StorageNodeStatus status = new StorageNodeStatus("node-a", NodeState.DRAINING, 5, 1_000, 10_000, 5_000L);
        AdminNodeStatusResponse original = new AdminNodeStatusResponse(SeriesStatus.OK, "node-a", status, null);
        assertEquals(original, roundTripResponseBody(Commands.ADMIN_DRAIN, original));
    }

    @Test
    void adminNodeStatusResponseComCapacidadesSobreviveAoRoundTrip() throws IOException {
        StorageNodeStatus status = new StorageNodeStatus("node-a", NodeState.ACTIVE, 5, 1_000, 10_000, 5_000L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL);
        AdminNodeStatusResponse original = new AdminNodeStatusResponse(SeriesStatus.OK, "node-a", status, null);

        AdminNodeStatusResponse roundTripped = roundTripResponseBody(Commands.ADMIN_ACTIVATE, original);

        assertEquals(original, roundTripped);
        assertEquals(StorageCapabilities.ALL, roundTripped.nodeStatus().capabilities());
    }

    @Test
    void statusDeNoSemCapacidadesNoJsonDesserializaComCapacidadesVazias() throws IOException {
        StorageNodeStatus legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"nodeId\":\"node-a\",\"state\":\"ACTIVE\",\"seriesCount\":5,\"usedBytes\":1000,"
                        + "\"capacityBytes\":10000,\"reportedAtEpochMs\":5000,\"distributionMode\":\"COUNT\","
                        + "\"weight\":1.0,\"reservedBytes\":0}", StorageNodeStatus.class);

        assertEquals("node-a", legacy.nodeId());
        assertEquals(Set.of(), legacy.capabilities());
    }

    @Test
    void adminNodeStatusResponseDeErroSemNodeStatusSobreviveAoRoundTrip() throws IOException {
        AdminNodeStatusResponse original = new AdminNodeStatusResponse(SeriesStatus.ERROR, "node-a", null,
                "nó desconhecido pelo catálogo: node-x");
        AdminNodeStatusResponse roundTripped = roundTripResponseBody(Commands.ADMIN_DRAIN, original);
        assertEquals(original, roundTripped);
        assertNull(roundTripped.nodeStatus());
    }

    @Test
    void adminNodeStatusResponseNotLeaderSobreviveAoRoundTrip() throws IOException {
        AdminNodeStatusResponse original = new AdminNodeStatusResponse(SeriesStatus.NOT_LEADER, "storage-1", null, null);
        assertEquals(original, roundTripResponseBody(Commands.ADMIN_ACTIVATE, original));
    }

    @Test
    void adminMaintenanceRequestSobreviveAoRoundTrip() throws IOException {
        AdminMaintenanceRequest on = new AdminMaintenanceRequest("node-a", true, "troca de disco");
        assertEquals(on, roundTripRequestBody(Commands.ADMIN_MAINTENANCE, on));
        AdminMaintenanceRequest off = new AdminMaintenanceRequest("node-a", false, null);
        assertEquals(off, roundTripRequestBody(Commands.ADMIN_MAINTENANCE, off));
    }

    @Test
    void nodeStatusReportSobreviveAoRoundTripSemStateNemManutencao() throws IOException {
        NodeStatusReport original = NodeStatusReport.from(new StorageNodeStatus("node-a", NodeState.ACTIVE, 5, 1_000,
                10_000, 5_000L, DistributionMode.WEIGHT, 2.5, 7, StorageCapabilities.ALL, null, 3, 4, "hash"));

        NodeStatusReport roundTripped = roundTripRequestBody(Commands.NODE_STATUS_REPORT, original);

        assertEquals(original, roundTripped);
        StorageNodeStatus merged = roundTripped.mergeInto(java.util.Optional.of(
                new StorageNodeStatus("node-a", NodeState.DRAINING, 0, 0, 0, 1L).withMaintenance(
                        new dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo(9L, "admin", "r"), 1L)));
        assertEquals(NodeState.DRAINING, merged.state());
        assertEquals(9L, merged.maintenanceSinceEpochMs());
        assertEquals(5, merged.seriesCount());
    }

    @Test
    void adminNodeStatusResponseComManutencaoSobreviveAoRoundTrip() throws IOException {
        StorageNodeStatus status = new StorageNodeStatus("node-a", NodeState.DRAINING, 5, 1_000, 10_000, 5_000L)
                .withMaintenance(new dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo(9L, "admin", "r"), 5_000L);
        AdminNodeStatusResponse original = new AdminNodeStatusResponse(SeriesStatus.OK, "node-a", status, null);

        AdminNodeStatusResponse roundTripped = roundTripResponseBody(Commands.ADMIN_MAINTENANCE, original);

        assertEquals(original, roundTripped);
        assertTrue(roundTripped.nodeStatus().inMaintenance());
    }

    @Test
    void adminNodeRequestSobreviveAoRoundTrip() throws IOException {
        AdminNodeRequest original = new AdminNodeRequest("node-a", false);
        assertEquals(original, roundTripRequestBody(Commands.ADMIN_DRAIN, original));
    }

    @Test
    void adminNodeRequestEncaminhadoSobreviveAoRoundTrip() throws IOException {
        AdminNodeRequest original = new AdminNodeRequest("node-a", true);
        AdminNodeRequest roundTripped = roundTripRequestBody(Commands.ADMIN_METRICS, original);
        assertEquals(original, roundTripped);
        assertTrue(roundTripped.forwarded());
    }

    @Test
    void adminStatusResponseComNosEContagensSobreviveAoRoundTrip() throws IOException {
        StorageNodeStatus nodeA = new StorageNodeStatus("node-a", NodeState.ACTIVE, 120, 1_000_000, 10_000_000, 5_000L);
        StorageNodeStatus nodeB = new StorageNodeStatus("node-b", NodeState.DRAINING, 80, 500_000, 10_000_000, 5_000L);
        AdminStatusResponse original = new AdminStatusResponse(SeriesStatus.OK, "node-a",
                List.of(new NodeStatusView(nodeA, true), new NodeStatusView(nodeB, false)), 1,
                Map.of("node-a", 120L, "node-b", 80L));
        assertEquals(original, roundTripResponseBody(Commands.ADMIN_STATUS, original));
    }

    @Test
    void adminStatusResponseComReplicaDoCatalogoSobreviveAoRoundTrip() throws IOException {
        StorageNodeStatus leader = new StorageNodeStatus("node-a", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL, CatalogReplicaStatus.ofLeader());
        StorageNodeStatus follower = new StorageNodeStatus("node-b", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1, 0, StorageCapabilities.ALL,
                new CatalogReplicaStatus(false, 7L, 900L, 894L, false, false, true));
        StorageNodeStatus legacy = new StorageNodeStatus("node-c", NodeState.ACTIVE, 1, 2, 3, 4L);
        AdminStatusResponse original = new AdminStatusResponse(SeriesStatus.OK, "node-a",
                List.of(new NodeStatusView(leader, true), new NodeStatusView(follower, true),
                        new NodeStatusView(legacy, true)), 0, Map.of());

        AdminStatusResponse roundTripped = roundTripResponseBody(Commands.ADMIN_STATUS, original);

        assertEquals(original, roundTripped);
        assertEquals(follower.catalogReplica(), roundTripped.nodes().get(1).status().catalogReplica());
        assertNull(roundTripped.nodes().get(2).status().catalogReplica());
    }

    @Test
    void nodeMetricsSnapshotComMetricasDeRedirecionamentoSobreviveAoRoundTrip() throws IOException {
        NodeMetricsSnapshot original = new NodeMetricsSnapshot("storage-0", 1L, false, 0L, 0L, 0L, 0, 0L, 0L, 0L,
                0L, 0L, 0L, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, Map.of(),
                new BlobVolumeSummary(1, 0L, 0L, 0.0, 0, 0L), 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, LatencySnapshot.EMPTY,
                21L, 3L, 1L, 17L);

        NodeMetricsSnapshot roundTripped = roundTripResponseBody(Commands.ADMIN_METRICS, original);

        assertEquals(original, roundTripped);
        assertEquals(21L, roundTripped.redirectConfirmations());
        assertEquals(17L, roundTripped.redirectCacheHits());
    }

    @Test
    void adminRebalanceResponseComExclusoesSobreviveAoRoundTrip() throws IOException {
        AdminRebalanceResponse original = new AdminRebalanceResponse(SeriesStatus.OK, "node-a", 3, 3,
                Map.of("node-c", "lag=12345>1000", "node-d", "sincronizando"));

        assertEquals(original, roundTripResponseBody(Commands.ADMIN_REBALANCE, original));
    }

    @Test
    void adminRebalanceResponseDeUmLiderAnteriorSemExclusoesLeMapaVazio() throws IOException {
        AdminRebalanceResponse legacy = new ObjectMapper().readValue(
                "{\"status\":\"OK\",\"leaderNodeId\":\"node-a\",\"planned\":2,\"started\":2}",
                AdminRebalanceResponse.class);

        assertEquals(Map.of(), legacy.excludedDestinations());
        assertEquals(2, legacy.planned());
        assertEquals(Map.of(), new AdminRebalanceResponse(SeriesStatus.OK, "node-a", 1, 1).excludedDestinations());
    }

    @Test
    void adminStatusResponseComListasEMapasNulosViramVazios() throws IOException {
        AdminStatusResponse original = new AdminStatusResponse(SeriesStatus.NOT_LEADER, null, null, 0, null);
        AdminStatusResponse roundTripped = roundTripResponseBody(Commands.ADMIN_STATUS, original);
        assertEquals(List.of(), roundTripped.nodes());
        assertEquals(Map.of(), roundTripped.seriesCountByNode());
        assertEquals(original, roundTripped);
    }

    @Test
    void nodeMetricsSnapshotComHistogramasEErrosPorStatusSobreviveAoRoundTrip() throws IOException {
        // M2 (achado do Refuter): cobre especificamente os campos que um round-trip vazio não
        // exercitaria — Map<SeriesStatus, Long> não vazio, os três LatencySnapshot com valores reais
        // (não LatencySnapshot.EMPTY) e o BlobVolumeSummary.
        LatencySnapshot writeBatchLatency = new LatencySnapshot(120L, 850L, 4_200L, 9_100L);
        LatencySnapshot checkpointLatency = new LatencySnapshot(30L, 1_500L, 6_000L, 12_000L);
        LatencySnapshot readLatency = new LatencySnapshot(75L, 300L, 1_100L, 2_500L);
        LatencySnapshot leaderConfirmationLatency = new LatencySnapshot(9L, 700L, 2_000L, 3_000L);
        BlobVolumeSummary blobStats = new BlobVolumeSummary(4, 10_485_760L, 104_857_600L, 0.42, 350, 8_192L);
        Map<SeriesStatus, Long> errorsByStatus = Map.of(
                SeriesStatus.WRONG_OWNER, 3L,
                SeriesStatus.NOT_OPEN, 1L,
                SeriesStatus.ERROR, 2L);
        NodeMetricsSnapshot original = new NodeMetricsSnapshot("storage-0", 1_700_000_000_000L, true, 350L,
                10_485_760L, 104_857_600L, 12, 120L, 4_800L, 7L, 30L, 5L, 75L, writeBatchLatency, checkpointLatency,
                readLatency, errorsByStatus, blobStats, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 9L, leaderConfirmationLatency);

        NodeMetricsSnapshot roundTripped = roundTripResponseBody(Commands.ADMIN_METRICS, original);

        assertEquals(original, roundTripped);
        assertEquals(errorsByStatus, roundTripped.errorsByStatus());
        assertEquals(writeBatchLatency, roundTripped.writeBatchLatency());
        assertEquals(checkpointLatency, roundTripped.checkpointLatency());
        assertEquals(readLatency, roundTripped.readLatency());
        assertEquals(leaderConfirmationLatency, roundTripped.leaderConfirmationLatency());
        assertEquals(blobStats, roundTripped.blobStats());
    }

    @Test
    void latencySnapshotComRecentMaxSobreviveAoRoundTripNoNodeMetrics() throws IOException {
        // recentMaxMicros diferente de maxMicros: prova que o campo novo trafega, não só o construtor de 4 args.
        LatencySnapshot writeBatchLatency = new LatencySnapshot(120L, 850L, 4_200L, 9_100L, 300L);
        BlobVolumeSummary blobStats = new BlobVolumeSummary(4, 10_485_760L, 104_857_600L, 0.42, 350, 8_192L);
        NodeMetricsSnapshot original = new NodeMetricsSnapshot("storage-0", 1_700_000_000_000L, true, 350L,
                10_485_760L, 104_857_600L, 12, 120L, 4_800L, 7L, 30L, 5L, 75L, writeBatchLatency,
                LatencySnapshot.EMPTY, LatencySnapshot.EMPTY, Map.of(), blobStats, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 9L,
                LatencySnapshot.EMPTY);

        NodeMetricsSnapshot roundTripped = roundTripResponseBody(Commands.ADMIN_METRICS, original);

        assertEquals(300L, roundTripped.writeBatchLatency().recentMaxMicros());
        assertEquals(original, roundTripped);
    }

    @Test
    void latencySnapshotDeNoAnteriorSemRecentMaxLeZero() throws Exception {
        // Nó 8.14.x -> leitor 8.15: o campo ausente chega como 0 (aditivo).
        LatencySnapshot legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"count\":10,\"p50Micros\":1,\"p99Micros\":2,\"maxMicros\":9}", LatencySnapshot.class);
        assertEquals(new LatencySnapshot(10L, 1L, 2L, 9L, 0L), legacy);
        assertEquals(0L, legacy.recentMaxMicros());
    }

    /** Forma do {@code LatencySnapshot} de um nó anterior à 8.15, sem {@code recentMaxMicros}. */
    private record LegacyLatencySnapshot(long count, long p50Micros, long p99Micros, long maxMicros) {
    }

    @Test
    void latencySnapshotNovoELidoPorLeitorAnteriorQueIgnoraCampoDesconhecido() throws Exception {
        // Nó 8.15 -> leitor 8.14.x: o mesmo mapper tolerante ignora recentMaxMicros.
        var mapper = JacksonMessageCodec.createDefaultMapper();
        String json = mapper.writeValueAsString(new LatencySnapshot(10L, 1L, 2L, 9L, 5L));

        LegacyLatencySnapshot legacy = mapper.readValue(json, LegacyLatencySnapshot.class);

        assertEquals(new LegacyLatencySnapshot(10L, 1L, 2L, 9L), legacy);
    }

    @Test
    void catalogLookupRequestSobreviveAoRoundTrip() throws IOException {
        CatalogLookupRequest original = new CatalogLookupRequest(List.of("series-1", "series-2"));
        assertEquals(original, roundTripRequestBody(Commands.CATALOG_LOOKUP, original));
    }

    @Test
    void catalogLookupRequestComListaNulaVemVazia() throws IOException {
        CatalogLookupRequest original = new CatalogLookupRequest(null);
        CatalogLookupRequest roundTripped = roundTripRequestBody(Commands.CATALOG_LOOKUP, original);
        assertEquals(List.of(), roundTripped.seriesKeys());
        assertEquals(original, roundTripped);
    }

    @Test
    void catalogLookupResponseComPlacementsAtivoEMigrandoSobreviveAoRoundTrip() throws IOException {
        SeriesPlacement active = SeriesPlacement.active("node-a", 1_000L);
        SeriesPlacement migrating = SeriesPlacement.migrating(
                SeriesPlacement.active("node-b", 1_000L), "node-c", "migration-1", 2_000L);
        CatalogLookupResponse original =
                CatalogLookupResponse.ok(Map.of("series-1", active, "series-2", migrating));
        assertEquals(original, roundTripResponseBody(Commands.CATALOG_LOOKUP, original));
    }

    @Test
    void catalogLookupResponseNotLeaderComHintSobreviveAoRoundTrip() throws IOException {
        CatalogLookupResponse original = CatalogLookupResponse.notLeader("storage-1");
        CatalogLookupResponse roundTripped = roundTripResponseBody(Commands.CATALOG_LOOKUP, original);
        assertEquals(original, roundTripped);
        assertEquals("storage-1", roundTripped.leaderNodeId());
    }

    @Test
    void seriesExistsBatchRequestEResponseSobrevivemAoRoundTrip() throws IOException {
        SeriesExistsBatchRequest request = new SeriesExistsBatchRequest(List.of("series-1", "series-2", "series-3"));
        assertEquals(request, roundTripRequestBody(Commands.SERIES_EXISTS_BATCH, request));

        SeriesExistsBatchResponse response = SeriesExistsBatchResponse.ok(Set.of("series-1", "series-3"));
        assertEquals(response, roundTripResponseBody(Commands.SERIES_EXISTS_BATCH, response));
    }

    @Test
    void seriesExistsBatchResponseOkSemPresentNoJsonDesserializaComPresentNulo() throws IOException {
        SeriesExistsBatchResponse response = JacksonMessageCodec.createDefaultMapper()
                .readValue("{\"status\":\"OK\",\"message\":null}", SeriesExistsBatchResponse.class);

        assertEquals(SeriesStatus.OK, response.status());
        assertNull(response.present(), "sem o campo present no JSON, present() precisa continuar null — "
                + "nunca virar Set.of() (que o cliente confundiria com \"nenhuma chave presente\")");
    }

    @Test
    void openRequestComCreateIfMissingFalseSobreviveAoRoundTrip() throws IOException {
        SeriesPlacement placement = SeriesPlacement.active("node-a", 1_000L);
        OpenRequest original = new OpenRequest("series-1", "ds: [in_octets]", Map.of(), Durability.FSYNC,
                OnGeometryChange.MIGRATE, placement, false);
        OpenRequest roundTripped = roundTripRequestBody(Commands.OPEN, original);
        assertEquals(original, roundTripped);
        assertEquals(false, roundTripped.createIfMissingOrDefault());
    }

    @Test
    void seriesStatusResponseComConfirmacaoDeCreateIfMissingSobreviveAoRoundTrip() throws IOException {
        SeriesStatusResponse original = new SeriesStatusResponse(SeriesStatus.OK, "node-a", null, Boolean.TRUE);

        SeriesStatusResponse roundTripped = roundTripResponseBody(Commands.OPEN, original);

        assertEquals(original, roundTripped);
        assertEquals(Boolean.TRUE, roundTripped.createIfMissingHonored());
    }

    @Test
    void seriesStatusResponseSemConfirmacaoDesserializaComoNula() throws IOException {
        SeriesStatusResponse legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"status\":\"OK\",\"ownerNodeId\":\"node-a\"}", SeriesStatusResponse.class);

        assertEquals(SeriesStatus.OK, legacy.status());
        assertNull(legacy.createIfMissingHonored(), "resposta de storage anterior não traz a confirmação");
        assertNull(new SeriesStatusResponse(SeriesStatus.OK, "node-a", null).createIfMissingHonored());
    }

    @Test
    void openRequestSemCreateIfMissingDesserializaComoCriar() throws IOException {
        OpenRequest legacy = new ObjectMapper().readValue(
                "{\"seriesKey\":\"series-1\",\"yaml\":\"ds: [in_octets]\"}", OpenRequest.class);
        assertTrue(legacy.createIfMissingOrDefault());
    }

    // ------------------------------------------------------------------ OPEN por referência de definição (8.17)

    @Test
    void openRequestComDefinitionHashESemYamlSobreviveAoRoundTrip() throws IOException {
        String hash = "a".repeat(64);
        OpenRequest byRef = new OpenRequest("series-1", null, Map.of("iface", "eth0"), Durability.FSYNC,
                OnGeometryChange.MIGRATE, SeriesPlacement.active("node-a", 1_000L), null, 7L, hash);

        OpenRequest roundTripped = roundTripRequestBody(Commands.OPEN, byRef);

        assertEquals(byRef, roundTripped);
        assertNull(roundTripped.yaml());
        assertEquals(hash, roundTripped.definitionHash());
    }

    @Test
    void openRequestComYamlEHashSobreviveAoRoundTrip() throws IOException {
        OpenRequest withBoth = new OpenRequest("series-1", "ds: [in_octets]", Map.of(), null, null, null, null, null,
                "b".repeat(64));
        assertEquals(withBoth, roundTripRequestBody(Commands.OPEN, withBoth));
    }

    @Test
    void openRequestDaVersaoAnteriorChegaSemDefinitionHash() throws IOException {
        ObjectMapper mapper = JacksonMessageCodec.createDefaultMapper();
        String json816 = mapper.writeValueAsString(new OpenRequest816("series-1", "ds: [in_octets]", Map.of(), null,
                null, null, null, 3L));

        OpenRequest read = mapper.readValue(json816, OpenRequest.class);

        assertNull(read.definitionHash(), "cliente 8.16 não manda o hash");
        assertEquals("ds: [in_octets]", read.yaml());
        assertEquals(3L, read.writerEpoch());
        assertEquals(new OpenRequest("series-1", "ds: [in_octets]", Map.of(), null, null, null, null, 3L), read,
                "o construtor de compatibilidade de 8 argumentos equivale a definitionHash nulo");
    }

    @Test
    void openRequestDa817LidoPorRecordDa816IgnoraOHash() throws IOException {
        ObjectMapper mapper = JacksonMessageCodec.createDefaultMapper();
        String json817 = mapper.writeValueAsString(new OpenRequest("series-1", "ds: [in_octets]", Map.of(), null,
                null, null, null, 3L, "c".repeat(64)));
        assertTrue(json817.contains("definitionHash"));

        OpenRequest816 read = mapper.readValue(json817, OpenRequest816.class);

        assertEquals("ds: [in_octets]", read.yaml());
        assertEquals(3L, read.writerEpoch());
    }

    @Test
    void respostaDefinitionUnknownSobreviveAoRoundTrip() throws IOException {
        SeriesStatusResponse original = new SeriesStatusResponse(SeriesStatus.DEFINITION_UNKNOWN, "node-a",
                "definição desconhecida");
        assertEquals(original, roundTripResponseBody(Commands.OPEN, original));
        assertEquals(SeriesStatus.values().length - 1, SeriesStatus.DEFINITION_UNKNOWN.ordinal(),
                "valor novo no fim do enum");
    }

    /** Forma do {@code OpenRequest} da 8.16 (8 componentes), para a leitura cruzada de versões. */
    private record OpenRequest816(String seriesKey, String yaml, Map<String, String> tags, Durability durability,
            OnGeometryChange onGeometryChange, SeriesPlacement placementHint, Boolean createIfMissing,
            Long writerEpoch) {
    }
}
