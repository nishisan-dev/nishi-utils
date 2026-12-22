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
import dev.nishisan.utils.ngrid.cluster.coordination.LeaseExpiredException;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.OperationStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 — uma escrita que passou nas conferências não é ultrapassada por uma troca de papel.
 *
 * <p>Entre as conferências de {@code replicate} e a gravação no op-log, a escrita não aparecia em lugar nenhum. O nó
 * podia ser rebaixado, congelar para o handback ou instalar um snapshot nesse intervalo, sem saber dela, e ela entrava
 * no op-log depois. Agora ela reserva lugar na pista do tópico e confere tudo de novo: ou ela vê a mudança e é
 * recusada, ou quem mudou o estado vê a reserva e espera.
 *
 * <p>Cada teste para a escrita num ponto de {@link ReplicationManager.WriteStage}. {@code CHECKED}: a mudança vem antes
 * da reserva. {@code ACCEPTED}: a reserva vem antes da mudança.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class WriteReservationTest {

    private static final String TOPIC = "map:catalog";
    private static final String OTHER = "map:other";
    /** Tempo dado a quem não esperasse a escrita parada; só o defeito o consome de outro modo. */
    private static final long OVERTAKE_MS = 500L;

    @TempDir
    Path data;

    @AfterEach
    void clearHook() {
        ReplicationManager.AT_WRITE_STAGE_FOR_TEST = null;
    }

    // ---- handback ----

    @Test
    void congelamentoAntesDaReservaRecusaAEscrita() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.startWithHandback(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite late = parkAfterFirstWrite(node, ReplicationManager.WriteStage.CHECKED)) {
            node.connectRivalBehind();
            node.requestHandbackUntilFrozen();
            awaitGrant(node);

            late.assertRefused(LeaderSyncingException.class, "frozen");
            assertEquals(Map.of(TOPIC, 1L), grantedFrontiers(node));
            assertEquals(1L, node.snapshotLabel(TOPIC), "nada entra acima da fronteira concedida");
            assertNothingLeft(node);
        }
    }

    @Test
    void handbackEsperaAEscritaQueReservouAntesDoCongelamento() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.startWithHandback(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite accepted = parkAfterFirstWrite(node, ReplicationManager.WriteStage.ACCEPTED)) {
            node.connectRivalBehind();
            node.requestHandbackUntilFrozen();

            assertDoesNotHappen(() -> !node.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(),
                    "a concessão espera a escrita que já passou nas conferências");
            accepted.resume().get(10, TimeUnit.SECONDS);
            awaitGrant(node);

            assertEquals(Map.of(TOPIC, 2L), grantedFrontiers(node), "a fronteira concedida inclui a escrita");
            assertEquals(List.of("first", "late"), node.handler(TOPIC).applied);
            assertNothingLeft(node);
        }
    }

    // ---- rebaixamento e relay ----

    @Test
    void rebaixamentoAntesDaReservaRecusaAEscrita() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite late = parkAfterFirstWrite(node, ReplicationManager.WriteStage.CHECKED)) {
            node.demote();
            node.deliverRivalFrames(TOPIC, 2, 3, "r");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 3L, 10_000,
                    "sem reserva, a escrita parada não segura o relay");

            late.assertRefused(IllegalStateException.class, "initiated by the leader");
            node.deliverRivalFrames(TOPIC, 4, 4, "r");
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 4L, 10_000, "o relay segue");
            assertEquals(List.of("first", "r2", "r3", "r4"), node.handler(TOPIC).applied);
            assertNothingLeft(node);
        }
    }

    @Test
    void relayEsperaAEscritaQueReservouAntesDoRebaixamento() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC, OTHER);
                ParkedWrite accepted = parkAfterFirstWrite(node, ReplicationManager.WriteStage.ACCEPTED)) {
            node.demote();
            node.transport.clearSent();
            node.deliverRivalFrames(TOPIC, 2, 3, "r");
            node.deliverRivalFrames(OTHER, 1, 3, "o");
            TopicHoldTestSupport.awaitCondition(() -> node.handler(OTHER).applied.size() == 3, 10_000,
                    "o outro tópico segue o líder novo");

            assertDoesNotHappen(() -> node.handler(TOPIC).applied.size() > 1 || node.fetches(TOPIC) > 0,
                    "o relay do tópico espera a escrita que já passou nas conferências");
            accepted.resume().get(10, TimeUnit.SECONDS);

            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 3L, 10_000, "o relay volta a andar");
            assertEquals(List.of("first", "late", "r3"), node.handler(TOPIC).applied);
            assertNothingLeft(node);
        }
    }

    // ---- snapshot ----

    @Test
    void snapshotInstaladoAntesDaReservaRecusaAEscrita() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite late = parkAfterFirstWrite(node, ReplicationManager.WriteStage.CHECKED)) {
            node.demote();
            serveSnapshot(node);
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 10L, 10_000, "o snapshot instala");

            late.assertRefused(IllegalStateException.class, "initiated by the leader");
            assertEquals(List.of("s1"), node.handler(TOPIC).applied);
            assertEquals(10L, node.frontier(TOPIC));
            assertNothingLeft(node);
        }
    }

    @Test
    void snapshotEsperaAEscritaQueReservouAntesDoRebaixamento() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite accepted = parkAfterFirstWrite(node, ReplicationManager.WriteStage.ACCEPTED)) {
            node.demote();
            serveSnapshot(node);

            assertDoesNotHappen(() -> !node.handler(TOPIC).applied.equals(List.of("first")),
                    "o snapshot espera a escrita que já passou nas conferências");
            accepted.resume(); // aplicada antes do snapshot ou descartada por ele: as duas ordens são válidas
            TopicHoldTestSupport.awaitCondition(() -> node.frontier(TOPIC) == 10L, 10_000, "o snapshot instala");

            TopicHoldTestSupport.awaitCondition(() -> {
                node.deliverRivalFrames(TOPIC, 11, 11, "r");
                return node.frontier(TOPIC) == 11L;
            }, 10_000, "o tópico segue a partir do rótulo");
            assertEquals(List.of("s1", "r11"), node.handler(TOPIC).applied, "a escrita não cai sobre o snapshot");
            assertNothingLeft(node);
        }
    }

    // ---- ida e volta da liderança ----

    @Test
    void liderancaPerdidaERecuperadaAntesDaReservaRecusaAEscrita() throws Exception {
        assertRoundTripRefuses(ReplicationManager.WriteStage.CHECKED);
    }

    @Test
    void liderancaPerdidaERecuperadaDepoisDaReservaRecusaAEscrita() throws Exception {
        assertRoundTripRefuses(ReplicationManager.WriteStage.RESERVED);
    }

    private void assertRoundTripRefuses(ReplicationManager.WriteStage stage) throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
                ParkedWrite late = parkAfterFirstWrite(node, stage)) {
            node.demote();
            node.promoteAgain();
            TopicHoldTestSupport.awaitCondition(() -> !node.manager.isLeaderSyncing(), 20_000,
                    "o nó volta a aceitar escritas, mesmo com uma reserva parada");

            late.assertRefused(LeaderSyncingException.class, "Leadership changed");
            node.write(TOPIC, "after").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("first", "after"), node.handler(TOPIC).applied);
            assertEquals(2L, node.frontier(TOPIC), "a recusa não consome sequência");
            assertNothingLeft(node);
        }
    }

    // ---- cada conferência é repetida ----

    @Test
    void cadaSinalLigadoDepoisDaReservaRecusaAEscrita() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), true,
                builder -> builder.leaderPauseOnJoin(true).leaderPauseOnReclaim(true), TOPIC)) {
            node.write(TOPIC, "first").get(10, TimeUnit.SECONDS);

            assertRefusedWhileOn(node, "leaderSyncing", "Leader is syncing");
            assertRefusedWhileOn(node, "joinQuiescing", "joining follower");
            assertRefusedWhileOn(node, "reclaimQuiescing", "affinity handoff");
            assertRefusedWhileOn(node, "handoverFreezing", "frozen");

            Field lease = field(ClusterCoordinator.class, "leaseExpiresAt");
            atStage(ReplicationManager.WriteStage.RESERVED, () -> set(lease, node.coordinator, Instant.MIN));
            assertThrows(LeaseExpiredException.class, () -> node.write(TOPIC, "refused"));
            set(lease, node.coordinator, Instant.now().plusSeconds(60));
            assertNothingLeft(node);

            ReplicationManager.AT_WRITE_STAGE_FOR_TEST = null;
            assertEquals(List.of("first"), node.handler(TOPIC).applied);
            assertEquals(1L, node.frontier(TOPIC));
        }
    }

    /** Liga o sinal entre a reserva e a segunda conferência, na própria thread de quem escreve. */
    private static void assertRefusedWhileOn(LeaderApplyTestNode node, String signal, String reason) throws Exception {
        AtomicBoolean flag = (AtomicBoolean) field(ReplicationManager.class, signal).get(node.manager);
        atStage(ReplicationManager.WriteStage.RESERVED, () -> flag.set(true));
        LeaderSyncingException refused = assertThrows(LeaderSyncingException.class,
                () -> node.write(TOPIC, "refused"), signal);
        flag.set(false);
        assertTrue(refused.getMessage().contains(reason), refused.getMessage());
        assertNothingLeft(node);
    }

    // ---- a reserva é devolvida em toda saída ----

    @Test
    void falhaAntesDaPistaDevolveAReserva() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            assertThrows(IllegalArgumentException.class, () -> node.write("map:unknown", "refused"));
            assertNull(node.lane("map:unknown"), "tópico sem handler não ganha pista");

            for (ReplicationManager.WriteStage stage : List.of(ReplicationManager.WriteStage.RESERVED,
                    ReplicationManager.WriteStage.ACCEPTED)) {
                atStage(stage, () -> {
                    throw new StackOverflowError("injetado");
                });
                assertThrows(StackOverflowError.class, () -> node.write(TOPIC, "refused"));
                assertNothingLeft(node);
            }
            ReplicationManager.AT_WRITE_STAGE_FOR_TEST = null;

            node.handler(TOPIC).onEncode = () -> {
                throw new IllegalStateException("op-log recusado pelo teste");
            };
            CompletableFuture<ReplicationResult> refused = node.write(TOPIC, "refused");
            assertThrows(ExecutionException.class, () -> refused.get(10, TimeUnit.SECONDS));
            node.handler(TOPIC).onEncode = null;
            assertNothingLeft(node);

            node.write(TOPIC, "accepted").get(10, TimeUnit.SECONDS);
            assertEquals(List.of("accepted"), node.handler(TOPIC).applied);
            assertEquals(1L, node.frontier(TOPIC));
        }
    }

    @Test
    void escritaInterrompidaUsaAReservaENaoADeixaParaTras() throws Exception {
        try (LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC)) {
            atStage(ReplicationManager.WriteStage.RESERVED, () -> Thread.currentThread().interrupt());
            CompletableFuture<CompletableFuture<ReplicationResult>> call = CompletableFuture.supplyAsync(
                    () -> node.write(TOPIC, "interrupted"), task -> Thread.ofPlatform().start(task));

            // A interrupção de quem escreve não recusa a escrita nem alcança a pista.
            call.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
            assertEquals(List.of("interrupted"), node.handler(TOPIC).applied);
            assertNothingLeft(node);
        }
    }

    @Test
    void paradaEsperaAReservaERecusaAEscrita() throws Exception {
        LeaderApplyTestNode node = LeaderApplyTestNode.start(data, Duration.ofSeconds(60), TOPIC);
        try (ParkedWrite late = parkAfterFirstWrite(node, ReplicationManager.WriteStage.RESERVED)) {
            CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> {
                try {
                    node.manager.close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }, task -> Thread.ofPlatform().start(task));
            Field stopped = field(ReplicationManager.class, "stopped");
            TopicHoldTestSupport.awaitCondition(() -> Boolean.TRUE.equals(get(stopped, node.manager)), 10_000,
                    "a parada deve começar");

            late.assertRefused(IllegalStateException.class, "shutting down");
            closing.get(30, TimeUnit.SECONDS);
            assertEquals(List.of("first"), node.handler(TOPIC).applied);
            assertFalse(node.lane(TOPIC).hasPending());
            assertFalse(RelayStore.isUncleanRestart(data.resolve("relay")), "nada ficou por aplicar: parada limpa");
        } finally {
            node.close();
        }
    }

    // ---- apoio ----

    /** Escreve {@code first} até o fim e para a escrita {@code late} no ponto dado. */
    private static ParkedWrite parkAfterFirstWrite(LeaderApplyTestNode node, ReplicationManager.WriteStage stage)
            throws Exception {
        node.write(TOPIC, "first").get(10, TimeUnit.SECONDS);
        return new ParkedWrite(node, stage);
    }

    /** Uma escrita parada num ponto de {@code replicate}, na thread dela. */
    private static final class ParkedWrite implements AutoCloseable {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch resumed = new CountDownLatch(1);
        private final CompletableFuture<CompletableFuture<ReplicationResult>> call = new CompletableFuture<>();

        private ParkedWrite(LeaderApplyTestNode node, ReplicationManager.WriteStage stage)
                throws InterruptedException {
            Thread writer = Thread.ofPlatform().unstarted(() -> {
                try {
                    call.complete(node.write(TOPIC, "late"));
                } catch (Throwable error) {
                    call.completeExceptionally(error);
                }
            });
            ReplicationManager.AT_WRITE_STAGE_FOR_TEST = current -> {
                if (current == stage && Thread.currentThread() == writer) {
                    reached.countDown();
                    try {
                        resumed.await();
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            };
            writer.start();
            assertTrue(reached.await(10, TimeUnit.SECONDS), "a escrita deve chegar a " + stage);
        }

        /** Solta a escrita, que tem de ser aceita, e devolve o futuro dela. */
        CompletableFuture<ReplicationResult> resume() throws Exception {
            resumed.countDown();
            return call.get(10, TimeUnit.SECONDS);
        }

        /** Solta a escrita, que tem de ser recusada por este motivo. */
        void assertRefused(Class<? extends Throwable> type, String reason) {
            resumed.countDown();
            ExecutionException refused = assertThrows(ExecutionException.class, () -> call.get(10, TimeUnit.SECONDS));
            assertInstanceOf(type, refused.getCause());
            assertTrue(String.valueOf(refused.getCause().getMessage()).contains(reason),
                    String.valueOf(refused.getCause()));
        }

        @Override
        public void close() {
            resumed.countDown();
        }
    }

    /** Nada da escrita recusada, nem a reserva, pode ficar para trás. */
    private static void assertNothingLeft(LeaderApplyTestNode node) throws Exception {
        TopicHoldTestSupport.awaitCondition(() -> !node.lane(TOPIC).hasPending(), 10_000, "a reserva é devolvida");
        assertEquals(0, node.manager.getPendingOperationsCount());
        assertFalse(node.hasTrackedApplies());
        Map<?, ?> log = (Map<?, ?>) field(ReplicationManager.class, "log").get(node.manager);
        assertTrue(log.values().stream().map(ReplicatedRecord.class::cast)
                .noneMatch(record -> record.status() == OperationStatus.PENDING), "nenhum registro pendente");
    }

    private static void serveSnapshot(LeaderApplyTestNode node) throws InterruptedException {
        node.deliverNeedSnapshot(TOPIC);
        TopicHoldTestSupport.serveSyncRequest(node.transport, LeaderApplyTestNode.RIVAL, TOPIC, 1, 10L,
                List.of("s1"));
    }

    private static void awaitGrant(LeaderApplyTestNode node) throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> !node.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(),
                10_000, "o handback deve ser concedido");
    }

    private static Map<String, Long> grantedFrontiers(LeaderApplyTestNode node) {
        return node.transport.sentOfType(MessageType.HANDBACK_GRANT).get(0).payload(HandbackGrantPayload.class)
                .frozenByTopic();
    }

    private static void assertDoesNotHappen(BooleanSupplier event, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(OVERTAKE_MS);
        while (System.nanoTime() < deadline) {
            assertFalse(event.getAsBoolean(), message);
            Thread.sleep(10);
        }
    }

    private static void atStage(ReplicationManager.WriteStage stage, Runnable action) {
        ReplicationManager.AT_WRITE_STAGE_FOR_TEST = current -> {
            if (current == stage) {
                action.run();
            }
        };
    }

    private static Field field(Class<?> owner, String name) throws NoSuchFieldException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static Object get(Field field, Object target) {
        try {
            return field.get(target);
        } catch (IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }

    private static void set(Field field, Object target, Object value) {
        try {
            field.set(target, value);
        } catch (IllegalAccessException e) {
            throw new AssertionError(e);
        }
    }
}
