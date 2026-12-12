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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Invariante da reserva da rotação do spill com a compactação do NQueue em curso. A compactação roda na thread
 * {@code nqueue-compaction-worker}: copia o trecho vivo do segmento para {@code data.log.compacting} e, sob o lock
 * da fila, troca {@code data.log} pela cópia. Se a medição do diretório pega a cópia e a troca acontece antes da
 * conferência, a conferência não vê mais o arquivo da compactação e conta a cópia transitória como violação.
 *
 * <p>O gancho na sonda de disco reproduz essa intercalação sem depender de tempo: na primeira medição da rotação
 * depois de uma leitura do segmento antigo, cria a cópia com o tamanho exato que a compactação copiaria
 * ({@code produtor − consumidor} do {@code queue.meta}), mede e apaga a cópia antes de devolver a medição. O
 * {@code data.log} antigo fica no lugar, que é o estado sem compactação, em que o invariante vale (ver
 * {@code WriteDispatcherSpillTest#invarianteDaReservaValeACadaPassoSemCompactacao}). A compactação real dos
 * segmentos fica desligada.</p>
 *
 * <p>O teto dos cenários é o exato da conferência do início da rotação: físico, vivo com os registros do NQueue
 * ({@link NodeSpill#recordedLiveBytes}), reserva e os arquivos fixos do segmento novo
 * ({@link NodeSpill#NEW_SEGMENT_BYTES}), que a rotação abre depois de conferir.</p>
 */
class NodeSpillReserveCompactionTest {

    private static final long ROUTE_X = 1L;
    private static final long ROUTE_Y = 2L;
    private static final int BLOCKS = 40;
    private static final long WAIT_SECONDS = 30L;

    @TempDir
    Path tempDir;

    @Test
    void copiaDaCompactacaoQueTerminaEntreAMedicaoEAConferenciaNaoViolaAReserva() throws Exception {
        rotate(true, NodeSpill.NEW_SEGMENT_BYTES, true);
    }

    /**
     * Controle: o mesmo cenário sem a cópia da compactação não viola a reserva, com o teto exato da conferência do
     * início da rotação (reserva mais os arquivos fixos do segmento novo).
     */
    @Test
    void semCopiaDaCompactacaoARotacaoNaoViolaAReserva() throws Exception {
        rotate(false, NodeSpill.NEW_SEGMENT_BYTES, true);
    }

    /**
     * Teto que comporta a reserva, mas não os arquivos fixos do segmento novo ({@code queue.meta}), que a rotação
     * abre depois de conferir a reserva: a rotação fica adiada, em vez de começar e passar do teto.
     */
    @Test
    void tetoSemEspacoParaOSegmentoNovoAdiaARotacaoSemViolarAReserva() throws Exception {
        rotate(false, 0L, false);
    }

    private void rotate(boolean withCopy, long slack, boolean fits) throws Exception {
        SevereLog severe = new SevereLog(Logger.getLogger(NodeSpill.class.getName()));
        CompactionWindowDisk disk = new CompactionWindowDisk();
        StoppedNodeSink sink = new StoppedNodeSink(2L * BLOCKS);
        ReentrantLock lock = new ReentrantLock();
        Condition spaceAvailable = lock.newCondition();
        NodeSpill spill = new NodeSpill("storage-a", tempDir.resolve("spill-a"), lock, spaceAvailable, 2, 10L,
                Clock.systemUTC(), disk, sink, false);
        disk.spill = spill;
        sink.spill = spill;
        spill.start();
        try {
            // Nó parado: x e y vão para o disco em blocos de 2 amostras.
            lock.lock();
            try {
                for (int i = 0; i < BLOCKS; i++) {
                    for (Sample sample : List.of(sample("x", ROUTE_X, i), sample("y", ROUTE_Y, i))) {
                        while (!spill.acceptsLocked()) {
                            assertTrue(spaceAvailable.await(WAIT_SECONDS, TimeUnit.SECONDS), "spill sem espaço");
                        }
                        spill.addLocked(sample);
                    }
                }
            } finally {
                lock.unlock();
            }
            assertTrue(sink.allWritten.await(WAIT_SECONDS, TimeUnit.SECONDS), "x e y gravados no disco");
            assertEquals(BLOCKS, spill.blocksWritten());

            // Teto justo para a reserva da rotação (físico + vivo + 2·L_antigo, com o vivo contado com os registros
            // do NQueue), e x passa a ter outro dono.
            long live = spill.liveBytes();
            long reserve = 2L * ((long) Math.ceil(live * NodeSpill.COPY_FACTOR)
                    + NodeSpill.RECORD_OVERHEAD_BYTES * BLOCKS);
            sink.ceiling = spill.physicalBytes() + spill.recordedLiveBytes() + reserve + slack;
            disk.armed = withCopy;
            sink.redirected = true;
            lock.lock();
            try {
                spill.signalWorkLocked();
            } finally {
                lock.unlock();
            }

            if (!fits) {
                assertTrue(sink.settled.await(WAIT_SECONDS, TimeUnit.SECONDS), "rotação adiada ou concluída");
                assertEquals(0L, spill.reserveViolations(), "rotação começou sem espaço para o segmento novo (teto="
                        + sink.ceiling + " B)" + severe.text());
                assertEquals(0L, spill.rotations(), "rotação concluída sem espaço para o segmento novo");
                assertFalse(spill.isRotating(), "rotação começou sem espaço para o segmento novo");
                assertEquals(1L, spill.rotationDeferred(), "rotação adiada");
                return;
            }
            assertTrue(sink.rotated.await(WAIT_SECONDS, TimeUnit.SECONDS), "rotação concluída");
            assertEquals(withCopy, disk.copyBytes.get() > 0L, "a medição pegou a cópia da compactação");
            assertEquals(BLOCKS, sink.xDelivered.get(), "x entregue ao dono novo pela rotação");
            assertEquals(0L, spill.reserveViolations(), "cópia transitória da compactação contada como violação"
                    + " (cópia=" + disk.copyBytes.get() + " B, medição=" + disk.measured.get() + " B, teto="
                    + sink.ceiling + " B)" + severe.text());
        } finally {
            spill.stop(5_000L);
            severe.logger.removeHandler(severe);
        }
    }

    /** Mensagens SEVERE do spill, para a asserção (o surefire manda o console para arquivo). */
    private static final class SevereLog extends Handler {
        final Logger logger;
        final List<String> messages = new CopyOnWriteArrayList<>();

        SevereLog(Logger logger) {
            this.logger = logger;
            logger.addHandler(this);
        }

        String text() {
            return messages.isEmpty() ? "" : " " + messages;
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                messages.add(record.getMessage());
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    }

    private static Sample sample(String key, long routeId, long seq) {
        return new Sample(new SeriesWrite(key, "in", 1_000L + seq, seq, "g-" + key), 0L, routeId, seq);
    }

    /**
     * Sonda de disco real com a janela da compactação: na primeira medição da rotação depois de uma leitura do
     * segmento antigo, a cópia existe durante a medição e some antes da conferência.
     */
    private static final class CompactionWindowDisk implements SpillSizing.Disk {
        volatile NodeSpill spill;
        volatile boolean armed;
        final AtomicLong copyBytes = new AtomicLong();
        final AtomicLong measured = new AtomicLong();

        @Override
        public SpillSizing.Usage directoryUsage(Path dir) throws IOException {
            NodeSpill current = spill;
            if (armed && copyBytes.get() == 0L && current != null && current.isRotating()) {
                Path old = dir.resolve("seg-0");
                long copy = liveRegion(old.resolve("queue.meta"));
                if (copy > 0L) {
                    Path compacting = old.resolve("data.log.compacting");
                    // Fase 1 da compactação: a cópia do trecho vivo do segmento antigo.
                    Files.write(compacting, new byte[(int) copy]);
                    try {
                        SpillSizing.Usage usage = SpillSizing.REAL_DISK.directoryUsage(dir);
                        copyBytes.set(copy);
                        measured.set(usage.bytes());
                        return usage;
                    } finally {
                        // Fase 2: a troca de data.log pela cópia termina antes da conferência.
                        Files.delete(compacting);
                    }
                }
            }
            return SpillSizing.REAL_DISK.directoryUsage(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return 100L << 30;
        }

        /** {@code produtor − consumidor} do {@code queue.meta}, só depois da primeira leitura do segmento. */
        private static long liveRegion(Path meta) throws IOException {
            ByteBuffer buf = ByteBuffer.wrap(Files.readAllBytes(meta));
            long consumer = buf.getLong(Integer.BYTES + Short.BYTES);
            long producer = buf.getLong(Integer.BYTES + Short.BYTES + Long.BYTES);
            return consumer > 0L ? producer - consumer : 0L;
        }
    }

    /**
     * Lado do dispatcher de um nó parado (memória acima da metade): sem reabastecimento; com {@code redirected}, x tem
     * outro dono, que aceita tudo, e y continua sendo deste nó.
     */
    private static final class StoppedNodeSink implements NodeSpill.Sink {
        final long expectedSamples;
        final AtomicLong samplesWritten = new AtomicLong();
        final AtomicLong xDelivered = new AtomicLong();
        final CountDownLatch allWritten = new CountDownLatch(1);
        final CountDownLatch rotated = new CountDownLatch(1);
        final CountDownLatch settled = new CountDownLatch(1);
        volatile NodeSpill spill;
        volatile boolean redirected;
        volatile long ceiling = Long.MAX_VALUE / 4;

        StoppedNodeSink(long expectedSamples) {
            this.expectedSamples = expectedSamples;
        }

        @Override
        public NodeSpill.Outcome drain(Sample sample, boolean onlyRedirected) {
            if (redirected && sample.routeId() == ROUTE_X) {
                xDelivered.incrementAndGet();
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
            // Depois do passo inteiro (medições já feitas), não no meio da gravação.
            if (samplesWritten.get() >= expectedSamples) {
                allWritten.countDown();
            }
            NodeSpill current = spill;
            if (current != null && current.rotations() >= 1L) {
                rotated.countDown();
            }
            if (current != null && (current.rotations() >= 1L || current.rotationDeferred() >= 1L)) {
                settled.countDown();
            }
        }
    }
}
