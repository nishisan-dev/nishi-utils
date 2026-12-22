/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.map.NMapConfig;
import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.map.MapReplicationCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCommand;
import dev.nishisan.utils.ngrid.queue.QueueClusterService;
import dev.nishisan.utils.ngrid.queue.QueueReplicationCommand;
import dev.nishisan.utils.queue.NQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — pista de aplicação com a fila e o mapa de verdade, quando o armazenamento não volta sozinho.
 *
 * <p>Um arquivo fechado ou um mapa parado por falha de checkpoint não se curam repetindo: a operação continua sendo
 * repetida, para não ser pulada, e o log diz que é preciso reiniciar o nó. Um mapa destruído é outro caso: não há mais o
 * que gravar, e a operação que chega depois tem de terminar com erro em vez de parar o tópico.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class LeaderApplyRealStorageTest {

    private static final String QUEUE_TOPIC = "queue:orders";
    private static final String MAP_TOPIC = "map:catalog";

    @TempDir
    Path data;

    @Test
    void filaComArquivoFechadoParaOTopicoEOLogDizQueNaoVolta() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60));
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            QueueClusterService<String> orders = new QueueClusterService<>(
                    Files.createDirectories(data.resolve("queues")), "orders", node.manager,
                    NQueue.Options.defaults().withMemoryBuffer(false));
            offer(node, "a").get(10, TimeUnit.SECONDS);
            orders.close();

            CompletableFuture<ReplicationResult> stuck = offer(node, "b");

            TopicHoldTestSupport.awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_APPLY_LANE_STALLED topic="
                    + QUEUE_TOPIC + " seq=2 role=leader reason=io-error-permanent"), 10_000,
                    "o log deve dizer que repetir não adianta");
            assertThrows(LeaderSyncingException.class, () -> offer(node, "refused"));
            assertFalse(stuck.isDone(), "a operação não é pulada nem dada como aplicada");
            assertEquals(1L, node.frontier(QUEUE_TOPIC));
            assertTrue(node.lane(QUEUE_TOPIC).hasPending());
        }
    }

    @Test
    void mapaParadoPorCheckpointSoLiberaOTopicoQuandoEDestruidoNoNo() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60));
                TopicHoldTestSupport.LogCapture log = TopicHoldTestSupport.LogCapture.attach()) {
            MapClusterService<String, String> catalog = failStoppedMap(node);

            CompletableFuture<ReplicationResult> stuck = put(node, "k2");
            TopicHoldTestSupport.awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_APPLY_LANE_STALLED topic="
                    + MAP_TOPIC + " seq=2 role=leader reason=io-error-permanent"), 10_000,
                    "o log deve dizer que repetir não adianta");
            assertFalse(stuck.isDone());

            catalog.destroy();

            assertEndsAsClosed(stuck);
            TopicHoldTestSupport.awaitCondition(() -> !node.lane(MAP_TOPIC).hasPending(), 10_000,
                    "o tópico não fica parado por um mapa que não existe mais");
        }
    }

    @Test
    void escritaDepoisDeDestruirUmMapaQueTinhaFalhadoTerminaComErro() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60))) {
            MapClusterService<String, String> catalog = failStoppedMap(node);

            CompletableFuture<ReplicationResult> destroyed = destroy(node);
            CompletableFuture<ReplicationResult> late = put(node, "k2");

            destroyed.get(10, TimeUnit.SECONDS);
            assertEquals(Optional.empty(), catalog.get("k1"));
            assertFalse(Files.exists(data.resolve("maps").resolve("catalog")), "os arquivos saíram do disco");
            assertEndsAsClosed(late);
            destroy(node).get(10, TimeUnit.SECONDS); // repetir o DESTROY não falha nem para o tópico
        }
    }

    @Test
    void escritaDepoisDeDestruirUmMapaSaudavelTerminaComErro() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60))) {
            newMap(node, NMapConfig.defaults(NMapPersistenceMode.ASYNC_NO_FSYNC));
            put(node, "k1").get(10, TimeUnit.SECONDS);

            CompletableFuture<ReplicationResult> destroyed = destroy(node);
            CompletableFuture<ReplicationResult> late = put(node, "k2");

            destroyed.get(10, TimeUnit.SECONDS);
            assertEndsAsClosed(late);
            destroy(node).get(10, TimeUnit.SECONDS);
        }
    }

    /** Um mapa com {@code k1} cuja persistência parou porque o checkpoint não pôde ser gravado. */
    private MapClusterService<String, String> failStoppedMap(LeaderApplyTestNode node) throws Exception {
        // O temporário do snapshot é um diretório: a gravação falha, e um diretório vazio ainda pode ser apagado.
        Files.createDirectories(data.resolve("maps").resolve("catalog").resolve("snapshot.dat.tmp"));
        MapClusterService<String, String> catalog = newMap(node, NMapConfig.builder()
                .mode(NMapPersistenceMode.ASYNC_NO_FSYNC).snapshotIntervalOperations(1)
                .batchTimeout(Duration.ofMillis(10)).build());
        put(node, "k1").get(10, TimeUnit.SECONDS);
        TopicHoldTestSupport.awaitCondition(() -> !catalog.isHealthy(), 10_000, "o checkpoint deve falhar");
        return catalog;
    }

    private MapClusterService<String, String> newMap(LeaderApplyTestNode node, NMapConfig config) {
        return new MapClusterService<>(node.manager, MAP_TOPIC, data.resolve("maps"), "catalog", config);
    }

    private static void assertEndsAsClosed(CompletableFuture<ReplicationResult> write) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> write.get(10, TimeUnit.SECONDS));
        assertEquals("Map persistence is closed", failure.getCause().getMessage());
    }

    private static CompletableFuture<ReplicationResult> offer(LeaderApplyTestNode node, String value) {
        return node.manager.replicate(QUEUE_TOPIC, QueueReplicationCommand.offer(value));
    }

    private static CompletableFuture<ReplicationResult> put(LeaderApplyTestNode node, String key) {
        return node.manager.replicate(MAP_TOPIC, MapReplicationCodec.encode(MapReplicationCommand.put(key, "v")));
    }

    private static CompletableFuture<ReplicationResult> destroy(LeaderApplyTestNode node) {
        return node.manager.replicate(MAP_TOPIC, MapReplicationCodec.encode(MapReplicationCommand.destroy()));
    }
}
