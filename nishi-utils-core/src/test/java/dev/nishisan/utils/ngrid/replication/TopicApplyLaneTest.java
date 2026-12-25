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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedChannelException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Suspensão e descarte da pista, usados pela instalação de snapshot, reserva e troca da thread, sem nó. */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class TopicApplyLaneTest {

    private final TopicApplyLane lane = new TopicApplyLane("map:catalog");
    /** Sequências na ordem em que o {@code apply} terminou bem. */
    private final List<Long> appliedOrder = new CopyOnWriteArrayList<>();

    @AfterEach
    void shutdown() {
        lane.shutdownNow();
    }

    @Test
    void operacaoDescartadaEntreDuasTentativasNaoRodaMais() throws Exception {
        RecordingOperation failing = new RecordingOperation(1L);
        failing.failure = new IOException("disco fora");
        failing.release = new CountDownLatch(1);
        RecordingOperation behind = new RecordingOperation(2L);
        submit(failing);
        submit(behind); // antes da primeira falha, que passa a recusar operações novas
        failing.release.countDown();
        assertTrue(failing.twoAttempts.await(10, TimeUnit.SECONDS));

        TopicHoldTestSupport.awaitCondition(lane::suspend, 10_000, "a pista fica ociosa entre duas tentativas");
        int attempts = failing.attempts.get();
        assertEquals(2, lane.discardPending());
        assertFalse(lane.hasPending());
        failing.failure = null;
        lane.resume();

        RecordingOperation next = new RecordingOperation(3L);
        submit(next);
        assertTrue(next.ended.await(10, TimeUnit.SECONDS));
        // A pista tem uma thread só: se a operação antiga ainda fosse rodar, rodaria antes desta.
        assertEquals(attempts, failing.attempts.get());
        assertEquals(List.of("discarded"), failing.outcomes);
        assertEquals(List.of("discarded"), behind.outcomes);
        assertEquals(List.of("applied"), next.outcomes);
    }

    @Test
    void suspensaoSoDependeDaTentativaEmCursoENaoDaFila() throws Exception {
        RecordingOperation running = new RecordingOperation(1L);
        running.release = new CountDownLatch(1);
        RecordingOperation behind = new RecordingOperation(2L);
        submit(running);
        submit(behind);
        assertTrue(running.entered.await(10, TimeUnit.SECONDS));

        assertFalse(lane.suspend(), "a tentativa em curso não pode ser atropelada");
        assertThrows(IllegalStateException.class, lane::discardPending, "com uma tentativa em curso não há descarte");
        running.release.countDown();

        TopicHoldTestSupport.awaitCondition(lane::suspend, 10_000, "a pista fica ociosa quando a tentativa termina");
        assertEquals(List.of("applied"), running.outcomes);
        assertEquals(0, behind.attempts.get(), "a fila não passa na frente de quem pediu a suspensão");
        assertEquals(1, lane.discardPending());
        assertEquals(List.of("discarded"), behind.outcomes);
    }

    @Test
    void pistaDerrubadaEnquantoSuspensaNaoAplicaNemFicaPresa() throws Exception {
        assertTrue(lane.suspend());
        RecordingOperation held = new RecordingOperation(1L);
        submit(held);
        awaitHeldBySuspension(1L);

        lane.shutdownNow();

        assertTrue(lane.awaitTermination(deadline(10_000)), "ninguém mais vai retomar a pista");
        assertEquals(0, held.attempts.get());
        assertEquals(List.of("discarded"), held.outcomes);
    }

    @Test
    void pistaSuspensaNaoComecaOperacaoNovaAteSerRetomada() throws Exception {
        assertTrue(lane.suspend());
        RecordingOperation waiting = new RecordingOperation(1L);
        submit(waiting);
        assertTrue(lane.hasPending());
        awaitHeldBySuspension(1L);
        assertEquals(0, waiting.attempts.get());

        lane.resume();

        assertTrue(waiting.ended.await(10, TimeUnit.SECONDS));
        assertEquals(List.of("applied"), waiting.outcomes);
    }

    @Test
    void reservaContaComoPendenteAteSerUsadaOuDevolvida() throws Exception {
        TopicApplyLane.Reservation returned = lane.reserve();
        assertTrue(lane.hasPending());
        assertFalse(lane.suspend(), "a suspensão espera a escrita que já reservou");
        returned.close();
        returned.close();
        assertTrue(lane.suspend());
        lane.resume();
        assertFalse(lane.hasPending(), "devolver duas vezes não conta duas vezes");

        RecordingOperation operation = new RecordingOperation(1L);
        try (TopicApplyLane.Reservation used = lane.reserve()) {
            assertTrue(used.enqueue(operation));
        }
        assertTrue(operation.ended.await(10, TimeUnit.SECONDS));
        lane.close();
        assertTrue(lane.awaitDrained(deadline(10_000)));
        assertFalse(lane.hasPending());
    }

    @Test
    void pistaFechadaAindaAplicaQuemReservouAntes() throws Exception {
        RecordingOperation operation = new RecordingOperation(1L);
        try (TopicApplyLane.Reservation reservation = lane.reserve()) {
            lane.close();
            assertEquals(TopicApplyLane.Admission.CLOSED, lane.reserve().admission());
            assertFalse(lane.awaitDrained(deadline(0)), "o fechamento espera a reserva");
            assertTrue(reservation.enqueue(operation));
        }
        assertTrue(lane.awaitDrained(deadline(10_000)));
        assertEquals(List.of("applied"), operation.outcomes);
    }

    @Test
    void pistaDerrubadaRecusaAOperacaoComReserva() throws Exception {
        RecordingOperation operation = new RecordingOperation(1L);
        try (TopicApplyLane.Reservation reservation = lane.reserve()) {
            lane.shutdownNow();
            assertTrue(lane.awaitTermination(deadline(10_000)), "a reserva não segura a thread de uma pista derrubada");
            assertFalse(reservation.enqueue(operation));
        }
        assertFalse(lane.hasPending());
        assertEquals(List.of(), operation.outcomes);
    }

    @Test
    void reservaOcupaLugarNaFila() {
        int limit = TopicApplyLane.maxQueued;
        TopicApplyLane.maxQueued = 1;
        try (TopicApplyLane.Reservation first = lane.reserve()) {
            assertEquals(TopicApplyLane.Admission.ACCEPTED, first.admission());
            TopicApplyLane.Reservation refused = lane.reserve();
            assertEquals(TopicApplyLane.Admission.FULL, refused.admission());
            refused.close();
            assertEquals(TopicApplyLane.Admission.FULL, lane.reserve().admission(),
                    "fechar uma recusa não libera o lugar de outra escrita");
        } finally {
            TopicApplyLane.maxQueued = limit;
        }
    }

    @Test
    void threadQueMorreERefeitaSemReaplicarOQueJaFoiAplicado() throws Exception {
        try (ApplyLaneThreadKiller killer = ApplyLaneThreadKiller.attach()) {
            RecordingOperation reportFails = new RecordingOperation(1L);
            reportFails.release = new CountDownLatch(1);
            reportFails.brokenReport = true;
            submit(reportFails);
            submit(new RecordingOperation(2L));
            reportFails.release.countDown();
            killer.awaitThreadDeath("map:catalog");
            assertEquals(List.of(1L), appliedOrder);
            assertTrue(lane.hasPending(), "a operação que esperava continua na fila");

            RecordingOperation next = new RecordingOperation(3L);
            submit(next); // a escrita seguinte refaz a thread

            assertTrue(next.ended.await(10, TimeUnit.SECONDS));
            assertEquals(List.of(1L, 2L, 3L), appliedOrder, "nem pulada nem aplicada duas vezes");
            assertTrue(killer.logged("NGRID_APPLY_LANE_THREAD_DIED topic=map:catalog unfinishedSeq=-1"));
            assertTrue(killer.logged("NGRID_APPLY_LANE_THREAD_RESTARTED topic=map:catalog"));
        }
    }

    @Test
    void operacaoSemResultadoVoltaPrimeiroNaThreadNova() throws Exception {
        try (ApplyLaneThreadKiller killer = ApplyLaneThreadKiller.attach()) {
            RecordingOperation cutShort = new RecordingOperation(1L);
            cutShort.release = new CountDownLatch(1);
            cutShort.failure = ApplyLaneThreadKiller.unclassifiable();
            submit(cutShort);
            submit(new RecordingOperation(2L));
            cutShort.release.countDown();
            killer.awaitThreadDeath("map:catalog");
            assertEquals(List.of(), appliedOrder);
            assertTrue(killer.logged("NGRID_APPLY_LANE_THREAD_DIED topic=map:catalog unfinishedSeq=1"));
            assertTrue(lane.suspend(), "uma thread morta não conta como tentativa em curso");
            lane.resume();

            cutShort.failure = null;
            lane.revive();

            TopicHoldTestSupport.awaitCondition(() -> !lane.hasPending(), 10_000, "a fila anda até o fim");
            assertEquals(List.of(1L, 2L), appliedOrder);
            assertEquals(2, cutShort.attempts.get());
            assertEquals(List.of("applied"), cutShort.outcomes);
        }
    }

    @Test
    void pistaDerrubadaComAThreadMortaDescartaOQueSobrou() throws Exception {
        try (ApplyLaneThreadKiller killer = ApplyLaneThreadKiller.attach()) {
            RecordingOperation cutShort = new RecordingOperation(1L);
            cutShort.failure = ApplyLaneThreadKiller.unclassifiable();
            submit(cutShort);
            killer.awaitThreadDeath("map:catalog");

            lane.shutdownNow();

            assertEquals(List.of("discarded"), cutShort.outcomes);
            assertFalse(lane.hasPending());
            lane.revive();
            assertTrue(lane.awaitTermination(deadline(10_000)), "uma pista derrubada não ganha outra thread");
        }
    }

    @Test
    void recusaDeEscritaNaoEErroDeDiscoMasDiscoEmbrulhadoContinuaSendo() {
        IOException disk = new IOException("No space left on device");
        assertTrue(TopicApplyLane.isStorageFailure(disk));
        assertTrue(TopicApplyLane.isStorageFailure(new UncheckedIOException(disk)));
        assertTrue(TopicApplyLane.isStorageFailure(new ExecutionException(new IllegalStateException("map", disk))));

        LeaderSyncingException refusal = new LeaderSyncingException("write rejected", disk);
        assertFalse(TopicApplyLane.isStorageFailure(refusal));
        assertFalse(TopicApplyLane.isStorageFailure(new IllegalStateException("handler", refusal)));
        assertFalse(TopicApplyLane.isStorageFailure(new IOException("handler", refusal)));
    }

    @Test
    void soAFalhaQueNaoSeCuraRepetindoEPermanente() {
        IOException stopped = new IOException("checkpoint");
        IllegalStateException first = new IllegalStateException("fail-stopped", stopped);
        assertFalse(TopicApplyLane.isPermanent(first, null), "a primeira falha ainda pode ser passageira");
        assertTrue(TopicApplyLane.isPermanent(new IllegalStateException("fail-stopped", stopped), first),
                "um erro novo com a mesma causa: o armazenamento nem foi tentado");
        assertFalse(TopicApplyLane.isPermanent(new IllegalStateException("x", new IOException("checkpoint")), first),
                "a causa é outra: o armazenamento foi tentado de novo");
        assertTrue(TopicApplyLane.isPermanent(new IllegalStateException(new ClosedChannelException()), null));
        assertTrue(TopicApplyLane.isPermanent(new IllegalStateException(new EOFException()), null));
        assertFalse(TopicApplyLane.isPermanent(new IOException("No space left on device"), null));
    }

    private void submit(RecordingOperation operation) {
        try (TopicApplyLane.Reservation reservation = lane.reserve()) {
            assertEquals(TopicApplyLane.Admission.ACCEPTED, reservation.admission());
            assertTrue(reservation.enqueue(operation));
        }
    }

    /**
     * Espera a thread da pista pegar a operação e parar por causa da suspensão. A partir daí ela só anda se alguém a
     * acordar, então a ausência de tentativas é um fato e não depende de quanto o teste espera.
     */
    private void awaitHeldBySuspension(long sequence) throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> lane.status().runningSequence() == sequence
                && Thread.getAllStackTraces().keySet().stream()
                        .anyMatch(thread -> thread.getName().equals("ngrid-apply-map:catalog")
                                && thread.getState() == Thread.State.WAITING), 10_000,
                "a pista deve parar com a operação na mão");
    }

    private static long deadline(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private final class RecordingOperation implements TopicApplyLane.Operation {
        private final long sequence;
        private final AtomicInteger attempts = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch twoAttempts = new CountDownLatch(2);
        private final CountDownLatch ended = new CountDownLatch(1);
        private final List<String> outcomes = new CopyOnWriteArrayList<>();
        private volatile CountDownLatch release;
        private volatile IOException failure;
        /** Faz os dois avisos do fim da operação falharem, depois de ela já ter sido aplicada. */
        private volatile boolean brokenReport;

        private RecordingOperation(long sequence) {
            this.sequence = sequence;
        }

        @Override
        public long sequence() {
            return sequence;
        }

        @Override
        public void apply() throws Exception {
            attempts.incrementAndGet();
            entered.countDown();
            twoAttempts.countDown();
            CountDownLatch gate = release;
            if (gate != null) {
                gate.await();
            }
            IOException error = failure;
            if (error != null) {
                throw error;
            }
            appliedOrder.add(sequence);
        }

        @Override
        public void applied() {
            failReport();
            end("applied");
        }

        @Override
        public void failed(Throwable error) {
            failReport();
            end("failed");
        }

        private void failReport() {
            if (brokenReport) {
                throw new IllegalStateException("aviso quebrado pelo teste");
            }
        }

        @Override
        public void discarded() {
            end("discarded");
        }

        private void end(String outcome) {
            outcomes.add(outcome);
            ended.countDown();
        }
    }
}
