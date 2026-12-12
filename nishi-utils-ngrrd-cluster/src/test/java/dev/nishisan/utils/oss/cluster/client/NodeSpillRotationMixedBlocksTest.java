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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regra do teto do spill durante a rotação com blocos mistos: o segmento antigo tem muitos blocos de uma amostra, em
 * que o registro do NQueue ({@link NodeSpill#NQUEUE_RECORD_BYTES}) pesa mais que o bloco, e a rotação admite blocos
 * grandes na cauda dele. O teto é o exato da conferência do início da rotação, e o produtor tenta admitir sem parar,
 * então é o teto que segura as admissões.
 *
 * <p>A cada passo da rotação, conferido na thread do spill depois das medições, {@code físico + vivo com os registros
 * + reserva} fica dentro do teto; no fim, {@code físico + vivo com os registros} também (a regra fora da rotação).
 * A compactação fica desligada, para o físico medido ser o dos segmentos.</p>
 */
class NodeSpillRotationMixedBlocksTest {

    private static final long ROUTE_X = 1L;
    private static final long ROUTE_Y = 2L;
    private static final long ROUTE_BIG = 3L;
    private static final int OLD_BLOCKS = 1_000;
    private static final int MAX_ADMITTED = 400;
    private static final long WAIT_SECONDS = 60L;

    @TempDir
    Path tempDir;

    @Test
    void rotacaoComBlocosPequenosNoAntigoEAdmissoesDeTrezentosBytesRespeitaOTetoComRegistros() throws Exception {
        rotateWithBigAdmissions(300);
    }

    @Test
    void rotacaoComBlocosPequenosNoAntigoEAdmissoesDeTresMilBytesRespeitaOTetoComRegistros() throws Exception {
        rotateWithBigAdmissions(3_000);
    }

    private void rotateWithBigAdmissions(int bigKeyLength) throws Exception {
        ReentrantLock lock = new ReentrantLock();
        Condition spaceAvailable = lock.newCondition();
        RotationSink sink = new RotationSink();
        NodeSpill spill = new NodeSpill("storage-a", tempDir.resolve("spill-a"), lock, spaceAvailable, 1, 10L,
                Clock.systemUTC(), SpillSizing.REAL_DISK, sink, false);
        sink.spill = spill;
        spill.start();
        Thread producer = null;
        try {
            // Nó parado: blocos de uma amostra, um em cada dez de x (que vai ter outro dono) e o resto de y.
            lock.lock();
            try {
                for (int i = 0; i < OLD_BLOCKS; i++) {
                    Sample sample = i % 10 == 0 ? sample("x", ROUTE_X, i) : sample("y", ROUTE_Y, i);
                    while (!spill.acceptsLocked()) {
                        assertTrue(spaceAvailable.await(WAIT_SECONDS, TimeUnit.SECONDS), "spill sem espaço");
                    }
                    spill.addLocked(sample);
                }
            } finally {
                lock.unlock();
            }
            assertTrue(sink.allWritten(OLD_BLOCKS, WAIT_SECONDS), "blocos pequenos gravados no disco");

            // Teto exato da conferência do início da rotação.
            long live = spill.liveBytes();
            long reserve = 2L * ((long) Math.ceil(live * NodeSpill.COPY_FACTOR)
                    + NodeSpill.RECORD_OVERHEAD_BYTES * spill.liveBlocks());
            sink.ceiling = spill.physicalBytes() + spill.recordedLiveBytes() + reserve + NodeSpill.NEW_SEGMENT_BYTES;
            sink.redirected = true;
            String bigKey = "b".repeat(bigKeyLength);
            producer = Thread.ofPlatform().name("spill-rotation-producer").start(
                    () -> produce(spill, lock, spaceAvailable, sink, bigKey));
            lock.lock();
            try {
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }

            assertTrue(sink.rotated.await(WAIT_SECONDS, TimeUnit.SECONDS), "rotação concluída");
            producer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            String detail = " (teto=" + sink.ceiling + " B, passos=" + sink.rotatingSteps.get() + ", admitidas="
                    + sink.admitted.get() + ")";
            assertTrue(sink.bindingSeen, "o teto não chegou a segurar as admissões durante a rotação" + detail);
            assertTrue(sink.admitted.get() > 0L, "nenhuma admissão durante a rotação" + detail);
            assertTrue(sink.maxExcess.get() <= 0L, "físico + vivo com registros + reserva passou do teto em "
                    + sink.maxExcess.get() + " B durante a rotação" + detail);
            assertTrue(sink.endExcess.get() <= 0L, "físico + vivo com registros passou do teto em "
                    + sink.endExcess.get() + " B no fim da rotação" + detail);
            assertEquals(0L, spill.reserveViolations(), "invariante da reserva violado" + detail);
        } finally {
            sink.stopProducer = true;
            if (producer != null) {
                producer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
            }
            spill.stop(5_000L);
        }
    }

    /** Admite blocos grandes enquanto a rotação não termina, esperando o espaço que o teto liberar. */
    private static void produce(NodeSpill spill, ReentrantLock lock, Condition spaceAvailable, RotationSink sink,
            String bigKey) {
        long seq = 0L;
        while (!sink.stopProducer && spill.rotations() == 0L && seq < MAX_ADMITTED) {
            lock.lock();
            try {
                if (spill.acceptsLocked()) {
                    spill.addLocked(sample(bigKey, ROUTE_BIG, seq++));
                    if (spill.isRotating()) {
                        sink.admitted.incrementAndGet();
                    }
                } else {
                    spaceAvailable.await(20, TimeUnit.MILLISECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                lock.unlock();
            }
        }
    }

    private static Sample sample(String key, long routeId, long seq) {
        return new Sample(new SeriesWrite(key, "in", 1_000L + seq, seq, "g-" + routeId), 0L, routeId, seq);
    }

    /**
     * Lado do dispatcher de um nó parado: com {@code redirected}, x tem outro dono, que aceita tudo; o resto fica no
     * spill. Confere a regra do teto depois de cada passo da thread do spill.
     */
    private static final class RotationSink implements NodeSpill.Sink {
        final AtomicLong samplesWritten = new AtomicLong();
        final AtomicLong rotatingSteps = new AtomicLong();
        final AtomicLong admitted = new AtomicLong();
        final AtomicLong maxExcess = new AtomicLong(Long.MIN_VALUE);
        final AtomicLong endExcess = new AtomicLong(Long.MIN_VALUE);
        final CountDownLatch rotated = new CountDownLatch(1);
        volatile NodeSpill spill;
        volatile boolean redirected;
        volatile boolean stopProducer;
        volatile boolean bindingSeen;
        volatile long ceiling = Long.MAX_VALUE / 4;

        boolean allWritten(long expected, long seconds) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            while (samplesWritten.get() < expected) {
                if (System.nanoTime() > deadline) {
                    return false;
                }
                Thread.sleep(10L);
            }
            return true;
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            if (redirected && sample.routeId() == ROUTE_X) {
                return NodeSpill.Outcome.DELIVERED;
            }
            return onlyRedirected ? NodeSpill.Outcome.KEPT : NodeSpill.Outcome.WAIT;
        }

        @Override
        public boolean refillable() {
            return false;
        }

        @Override
        public Collection<Long> redirectedRoutes() {
            return redirected ? List.of(ROUTE_X) : List.of();
        }

        @Override
        public void lost(Map<Long, NodeSpill.SequenceRanges> lostByRoute) {
        }

        @Override
        public long ceilingBytes() {
            return ceiling;
        }

        @Override
        public boolean totalAllows(long incomingBytes) {
            return true;
        }

        @Override
        public void blockWritten(long bytes, long samples) {
            samplesWritten.addAndGet(samples);
        }

        @Override
        public void afterProgress() {
            // Na thread do spill, depois do passo inteiro (medições e reserva já atualizadas).
            NodeSpill current = spill;
            if (current == null) {
                return;
            }
            if (current.isRotating()) {
                rotatingSteps.incrementAndGet();
                long used = current.physicalBytes() + current.recordedLiveBytes() + current.rotationReserve();
                maxExcess.accumulateAndGet(used - ceiling, Math::max);
                if (current.isFull()) {
                    bindingSeen = true;
                }
            } else if (current.rotations() >= 1L && rotated.getCount() > 0L) {
                endExcess.set(current.physicalBytes() + current.recordedLiveBytes() - ceiling);
                rotated.countDown();
            }
        }
    }
}
