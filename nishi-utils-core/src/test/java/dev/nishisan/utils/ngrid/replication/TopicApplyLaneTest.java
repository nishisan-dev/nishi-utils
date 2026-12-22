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

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Suspensão e descarte da pista, usados pela instalação de snapshot, sem nó nem transporte. */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class TopicApplyLaneTest {

    private final TopicApplyLane lane = new TopicApplyLane("map:catalog");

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

        assertTrue(lane.suspend(deadline(10_000)));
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
    void suspensaoEsperaATentativaEmCursoEDesisteNoPrazo() throws Exception {
        RecordingOperation running = new RecordingOperation(1L);
        running.release = new CountDownLatch(1);
        submit(running);
        assertTrue(running.entered.await(10, TimeUnit.SECONDS));

        assertFalse(lane.suspend(deadline(50)), "a tentativa em curso não pode ser atropelada");
        assertThrows(IllegalStateException.class, lane::discardPending, "sem suspensão não há descarte");
        running.release.countDown();

        assertTrue(running.ended.await(10, TimeUnit.SECONDS), "a pista segue depois da desistência");
        assertEquals(List.of("applied"), running.outcomes);
    }

    @Test
    void pistaSuspensaNaoComecaOperacaoNovaAteSerRetomada() throws Exception {
        assertTrue(lane.suspend(deadline(10_000)));
        RecordingOperation waiting = new RecordingOperation(1L);
        submit(waiting);
        assertTrue(lane.hasPending());
        assertFalse(waiting.entered.await(200, TimeUnit.MILLISECONDS));

        lane.resume();

        assertTrue(waiting.ended.await(10, TimeUnit.SECONDS));
        assertEquals(List.of("applied"), waiting.outcomes);
    }

    @Test
    void reservaContaComoPendenteAteSerUsadaOuDevolvida() throws Exception {
        TopicApplyLane.Reservation returned = lane.reserve();
        assertTrue(lane.hasPending());
        assertFalse(lane.suspend(deadline(50)), "a suspensão espera a escrita que já reservou");
        returned.close();
        returned.close();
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
            assertFalse(lane.awaitDrained(deadline(50)), "o fechamento espera a reserva");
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

    private void submit(RecordingOperation operation) {
        try (TopicApplyLane.Reservation reservation = lane.reserve()) {
            assertEquals(TopicApplyLane.Admission.ACCEPTED, reservation.admission());
            assertTrue(reservation.enqueue(operation));
        }
    }

    private static long deadline(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static final class RecordingOperation implements TopicApplyLane.Operation {
        private final long sequence;
        private final AtomicInteger attempts = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch twoAttempts = new CountDownLatch(2);
        private final CountDownLatch ended = new CountDownLatch(1);
        private final List<String> outcomes = new CopyOnWriteArrayList<>();
        private volatile CountDownLatch release;
        private volatile IOException failure;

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
        }

        @Override
        public void applied() {
            end("applied");
        }

        @Override
        public void failed(Throwable error) {
            end("failed");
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
