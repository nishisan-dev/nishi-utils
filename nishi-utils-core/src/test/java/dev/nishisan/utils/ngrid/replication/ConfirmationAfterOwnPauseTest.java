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

import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.OperationStatus;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.INTERVAL_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.TIMEOUT_MS;
import static dev.nishisan.utils.ngrid.replication.CoordinatorHarness.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Escrita aceita antes da parada do nó e confirmada só depois de ele acordar (8.16.0): quem chamou não pode receber a
 * confirmação, porque o substituto pode nunca ter visto a escrita. Só a resposta muda; a operação já está numerada e
 * aplicada, e continua contada, ou seria aplicada de novo.
 */
@Timeout(60)
class ConfirmationAfterOwnPauseTest {

    private static final NodeInfo LOCAL = new NodeInfo(NodeId.of("confirm-local"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo SUBSTITUTE = new NodeInfo(NodeId.of("confirm-substitute"), "127.0.0.1", 2, Set.of(), 50);
    private static final NodeInfo THIRD = new NodeInfo(NodeId.of("confirm-third"), "127.0.0.1", 3, Set.of(), 10);
    private static final String TOPIC = "map:confirm";
    private static final int HEALTHY_WRITES = 2_000;

    @TempDir
    Path directory;

    private CoordinatorHarness node;
    private ReplicationManager manager;
    private final List<Object> applied = new CopyOnWriteArrayList<>();
    private final CountDownLatch applying = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws Exception {
        node = new CoordinatorHarness(LOCAL, false, Duration.ofSeconds(30), SUBSTITUTE, THIRD);
        manager = new ReplicationManager(node.transport, node.coordinator,
                ReplicationConfig.builder(1).strictConsistency(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(20))
                        .affinityHandbackMode(true)
                        .handoverCooldown(Duration.ofSeconds(60))
                        .dataDirectory(directory).build());
        manager.registerHandler(TOPIC, new ReplicationHandler() {
            @Override
            public void apply(UUID operationId, Object payload) throws Exception {
                if ("presa".equals(payload)) {
                    applying.countDown();
                    release.await();
                }
                applied.add(payload);
            }

            @Override
            public byte[] encodePayload(Object payload) {
                return payload.toString().getBytes(StandardCharsets.UTF_8);
            }
        });
        manager.start();
        node.start();
        node.say(SUBSTITUTE, false, 0L, 1L);
        node.say(THIRD, false, 0L, 1L);
        node.awaitServing(manager, "deve liderar e servir");
    }

    @AfterEach
    void tearDown() throws Exception {
        release.countDown();
        manager.close();
        node.close();
    }

    @Test
    void escritaPresaNaParadaNaoEConfirmadaEOMesmoNoSegueSemBuraco() throws Exception {
        writeAcrossAPause();
        await(() -> !node.coordinator.isLeader(), "deve descer ao acordar");
        node.awaitServing(manager, "sem substituto, volta a liderar");
        assertEquals(OperationStatus.COMMITTED,
                manager.replicate(TOPIC, "seguinte").get(5, TimeUnit.SECONDS).status());
        assertEquals(List.of("presa", "seguinte"), applied, "cada operação aplicada uma vez, em ordem");
        assertEquals(2L, manager.getLastAppliedSequence(), "a operação não confirmada ocupa a sequência dela");
    }

    @Test
    void escritaPresaNaParadaNaoEAplicadaDeNovoPorQuemVoltaComoSeguidor() throws Exception {
        writeAcrossAPause();
        node.say(SUBSTITUTE, true, 1L, node.coordinator.getLeaderEpoch() + 1L);
        await(() -> node.coordinator.leaderInfo().map(NodeInfo::nodeId).filter(SUBSTITUTE.nodeId()::equals).isPresent(),
                "deve seguir o substituto");
        node.transport.clearSent();
        await(() -> !fetchedFrom().isEmpty(), "deve buscar a continuação no substituto");
        assertEquals(Set.of(2L), Set.copyOf(fetchedFrom()), "a operação já aplicada não é pedida de novo");
        assertEquals(List.of("presa"), applied);
    }

    @Test
    void liderSaudavelNaoTemConfirmacaoRecusada() throws Exception {
        List<CompletableFuture<ReplicationResult>> writes = new ArrayList<>();
        for (int write = 0; write < HEALTHY_WRITES; write++) {
            writes.add(manager.replicate(TOPIC, "w" + write));
        }
        for (CompletableFuture<ReplicationResult> write : writes) {
            assertEquals(OperationStatus.COMMITTED, write.get(20, TimeUnit.SECONDS).status());
        }
    }

    // ------------------------------------------------------------------ apoio

    /** A escrita é aceita antes da parada e termina de ser aplicada depois dela, antes de o nó descer. */
    private void writeAcrossAPause() throws Exception {
        CompletableFuture<ReplicationResult> write = manager.replicate(TOPIC, "presa");
        assertTrue(applying.await(5, TimeUnit.SECONDS), "a aplicação deve ter começado");
        try (AutoCloseable ignored = node.stall()) {
            Thread.sleep(TIMEOUT_MS + 2L * INTERVAL_MS);
            assertFalse(write.isDone());
            assertTrue(node.coordinator.isLeader(), "ainda não percebeu a parada");
            release.countDown();
            ExecutionException refused = assertThrows(ExecutionException.class, () -> write.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, refused.getCause());
            // Ainda parado: ninguém mais mexe na operação. Pendente no registro, ela nunca mais seria descartada dele.
            await(() -> manager.getReplicationLogSize(TOPIC) == 1, "a operação não confirmada continua no índice");
            await(() -> loggedStatuses().equals(List.of(OperationStatus.COMMITTED)), "e é encerrada no registro");
        }
    }

    private List<OperationStatus> loggedStatuses() {
        try {
            Field field = ReplicationManager.class.getDeclaredField("log");
            field.setAccessible(true);
            return ((Map<?, ?>) field.get(manager)).values().stream()
                    .map(record -> ((ReplicatedRecord) record).status()).toList();
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private List<Long> fetchedFrom() {
        return node.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).stream()
                .map(message -> message.payload(RelayStreamFetchPayload.class))
                .filter(fetch -> TOPIC.equals(fetch.topic()))
                .map(RelayStreamFetchPayload::fromSequence)
                .toList();
    }
}
