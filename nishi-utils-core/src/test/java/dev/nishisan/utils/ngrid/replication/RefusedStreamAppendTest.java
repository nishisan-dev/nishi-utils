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

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Recusa de escrita do op-log vista pelo {@link ReplicationManager}: quem chama recebe a falha, a escrita não
 * é aplicada e a sequência dela fica livre para a seguinte, sem buraco no que os seguidores buscam. O
 * comportamento já existia: estes testes só protegem contra regressão.
 */
class RefusedStreamAppendTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-leader");
    private static final NodeId FOLLOWER = NodeId.of("mmm-follower");

    @TempDir
    Path tempDir;

    private ScheduledExecutorService scheduler;

    @BeforeEach
    void setUp() {
        scheduler = Executors.newScheduledThreadPool(2);
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdownNow();
    }

    @ParameterizedTest(name = "o corte também falha={0}")
    @ValueSource(booleans = {false, true})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Escrita recusada pelo op-log falha para quem chama e devolve a sequência")
    void escritaRecusadaDevolveASequencia(boolean cutFails) throws Exception {
        List<String> applied = new CopyOnWriteArrayList<>();
        ScriptedTransport transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1), List.of());
        try (ClusterCoordinator coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(5),
                        Duration.ofSeconds(60), 1, null).withPairMode(true),
                scheduler);
                ReplicationManager manager = new ReplicationManager(transport, coordinator,
                        ReplicationConfig.builder(1)
                                .strictConsistency(false)
                                .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                                .operationTimeout(Duration.ofSeconds(5))
                                .dataDirectory(tempDir)
                                .build())) {
            manager.registerHandler(TOPIC, (operationId, payload) -> applied.add(text(payload)));
            manager.start();
            coordinator.start();
            awaitCondition(() -> coordinator.isLeader() && !manager.isLeaderSyncing(), 15_000,
                    "o nó deve liderar com o drain-gate liberado");
            write(manager, "first");
            FailingFile file = replaceOpLogFile(manager);

            for (int attempt = 1; attempt <= 2; attempt++) {
                file.failNextWrite = true;
                file.failTruncate = cutFails;
                ExecutionException refusal = assertThrows(ExecutionException.class, () -> write(manager, "refused"));
                assertTrue(refusal.getCause().getMessage()
                                .startsWith("RELAY_STREAM op-log append failed (seq 2, topic " + TOPIC + ")"),
                        "tentativa " + attempt + ": " + refusal.getCause());
            }
            file.failNextWrite = false;
            file.failTruncate = false;
            write(manager, "second");

            assertEquals(List.of("first", "second"), applied);
            RelayStreamBatchPayload batch = fetchFromStart(transport);
            List<RelayEntry> entries = batch.frames().stream().map(RelayEntryCodec::decode).toList();
            assertEquals(List.of(1L, 2L), entries.stream().map(RelayEntry::sequence).toList());
            assertEquals(List.of("first", "second"),
                    entries.stream().map(entry -> text(entry.payloadBytes())).toList());
            assertEquals(2L, batch.leaderHighWatermark());
            assertFalse(batch.needSnapshot());
        }
    }

    private static void write(ReplicationManager manager, String value) throws Exception {
        manager.replicate(TOPIC, value.getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
    }

    private static String text(Object payload) {
        return new String((byte[]) payload, StandardCharsets.UTF_8);
    }

    private static RelayStreamBatchPayload fetchFromStart(ScriptedTransport transport) throws InterruptedException {
        transport.clearSent();
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_FETCH, "stream", FOLLOWER, LOCAL,
                new RelayStreamFetchPayload(TOPIC, 1L, 16)));
        awaitCondition(() -> !transport.sentOfType(MessageType.RELAY_STREAM_BATCH).isEmpty(), 5_000,
                "o líder não respondeu o RELAY_STREAM_FETCH");
        return transport.sentOfType(MessageType.RELAY_STREAM_BATCH).get(0).payload(RelayStreamBatchPayload.class);
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        fail(message);
    }

    /** Troca o arquivo do segmento ativo do tópico, sem gancho em produção. */
    private FailingFile replaceOpLogFile(ReplicationManager manager) throws Exception {
        Object store = field(ReplicationManager.class, "resendLogStore").get(manager);
        ResendLog log = ((ResendLogStore) store).logFor(TOPIC);
        Object segment = field(ResendLog.class, "active").get(log);
        Field raf = field(segment.getClass(), "raf");
        RandomAccessFile original = (RandomAccessFile) raf.get(segment);
        Path topicDir = tempDir.resolve("resend-log").resolve(ResendLogStore.dirName(TOPIC));
        FailingFile file;
        try (Stream<Path> segments = Files.list(topicDir)) {
            file = new FailingFile(segments.findFirst().orElseThrow());
        }
        file.seek(original.getFilePointer());
        raf.set(segment, file);
        original.close();
        return file;
    }

    private static Field field(Class<?> owner, String name) throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    /** Arquivo de segmento que, quando pedido, falha no meio da próxima gravação ou no corte. */
    private static final class FailingFile extends RandomAccessFile {

        private volatile boolean failNextWrite;
        private volatile boolean failTruncate;

        FailingFile(Path file) throws IOException {
            super(file.toFile(), "rw");
        }

        @Override
        public void write(byte[] bytes) throws IOException {
            if (failNextWrite) {
                failNextWrite = false;
                super.write(bytes, 0, bytes.length / 2);
                throw new IOException("falha simulada na gravação");
            }
            super.write(bytes);
        }

        @Override
        public void setLength(long newLength) throws IOException {
            if (failTruncate) {
                throw new IOException("falha simulada no corte");
            }
            super.setLength(newLength);
        }
    }
}
