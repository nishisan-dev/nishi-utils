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

import dev.nishisan.utils.oss.cluster.client.WriteDispatcher.Pending;
import dev.nishisan.utils.oss.cluster.client.WriteDispatcher.PendingWrites;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Composição do lote em {@link PendingWrites}: o caminho rápido de {@code pollFirst} (séries de epoch único fora do
 * mapa do lote, retirada pela cabeça de {@code ready}) monta lotes idênticos, em composição e ordem, aos da
 * implementação anterior ({@link LegacyPendingWrites}, cópia só de teste), e a D31 (o lote nunca mistura epochs de
 * uma série) continua valendo quando um segundo epoch da série chega com amostras do primeiro ainda na fila.
 */
class WriteDispatcherPendingWritesTest {

    private static final String DS = "in_octets";
    private static final String GEN = "g1";

    // ------------------------------------------------------------------ equivalência com a implementação anterior

    @Test
    void comUmEpochPorSerieOLoteDoCaminhoRapidoEIdenticoAoDaImplementacaoAnterior() {
        for (int seed = 0; seed < 300; seed++) {
            Random random = new Random(seed);
            PendingWrites current = new PendingWrites();
            LegacyPendingWrites legacy = new LegacyPendingWrites();
            int seriesCount = 1 + random.nextInt(40);
            long[] epochs = new long[seriesCount];
            for (int s = 0; s < seriesCount; s++) {
                epochs[s] = random.nextInt(3) == 0 ? 0L : 1L + random.nextInt(9);
            }
            long ts = 0;
            long now = 0;
            for (int op = 0; op < 400; op++) {
                int choice = random.nextInt(10);
                if (choice < 6) {
                    int s = random.nextInt(seriesCount);
                    SeriesWrite write = write("s" + s, ++ts);
                    current.addLast(write, epochs[s]);
                    legacy.addLast(write, epochs[s]);
                } else {
                    int max = 1 + random.nextInt(64);
                    List<Pending> expected = takeBatch(legacy, max, now);
                    assertEquals(expected, takeBatch(current, max, now), "seed=" + seed + " op=" + op);
                }
                assertEquals(legacy.size(), current.size());
            }
            drainAndCompare(current, legacy, 1 + random.nextInt(64), now, "seed=" + seed);
        }
    }

    @Test
    void comEpochsMistosRequeueEPausasOLoteEIdenticoAoDaImplementacaoAnterior() {
        for (int seed = 0; seed < 500; seed++) {
            Random random = new Random(seed);
            PendingWrites current = new PendingWrites();
            LegacyPendingWrites legacy = new LegacyPendingWrites();
            int seriesCount = 1 + random.nextInt(12);
            long ts = 0;
            long now = 0;
            for (int op = 0; op < 300; op++) {
                int choice = random.nextInt(20);
                if (choice < 11) {
                    String key = "s" + random.nextInt(seriesCount);
                    long epoch = new long[] {0L, 5L, 7L, 9L}[random.nextInt(4)];
                    SeriesWrite write = write(key, ++ts);
                    current.addLast(write, epoch);
                    legacy.addLast(write, epoch);
                } else if (choice < 15) {
                    int max = 1 + random.nextInt(24);
                    List<Pending> expected = takeBatch(legacy, max, now);
                    List<Pending> actual = takeBatch(current, max, now);
                    assertEquals(expected, actual, "seed=" + seed + " op=" + op);
                    assertOneEpochPerSeries(actual, "seed=" + seed + " op=" + op);
                    if (random.nextInt(3) == 0) {
                        // Falha de transporte: o lote volta à frente, na ordem (requeueFront).
                        for (int i = actual.size() - 1; i >= 0; i--) {
                            current.addFirst(actual.get(i));
                            legacy.addFirst(actual.get(i));
                        }
                    }
                } else if (choice < 17) {
                    String key = "s" + random.nextInt(seriesCount);
                    long until = now + random.nextInt(5);
                    current.defer(key, until);
                    legacy.defer(key, until);
                } else {
                    now += random.nextInt(3);
                }
                assertEquals(legacy.size(), current.size());
            }
            drainAndCompare(current, legacy, 1 + random.nextInt(24), now + 10, "seed=" + seed);
        }
    }

    // ------------------------------------------------------------------ D31 na transição para o segundo epoch

    @Test
    void segundoEpochQueChegaComAmostrasDoPrimeiroNaFilaNaoEntraNoMesmoLote() {
        PendingWrites queue = new PendingWrites();
        queue.addLast(write("s", 1), 5L);
        queue.addLast(write("s", 2), 5L);
        queue.addLast(write("s", 3), 5L);
        queue.addLast(write("t", 11), 0L);
        queue.addLast(write("t", 12), 0L);
        queue.addLast(write("t", 13), 0L);

        // Primeiro lote com a série ainda de epoch único: caminho rápido.
        assertEquals(List.of(pending("s", 1, 5L), pending("t", 11, 0L)), takeBatch(queue, 2, 0L));

        // open(7) com s2 e s3 (epoch 5) ainda na fila.
        queue.addLast(write("s", 4), 7L);
        queue.addLast(write("s", 5), 7L);

        assertEquals(List.of(pending("s", 2, 5L), pending("t", 12, 0L), pending("s", 3, 5L), pending("t", 13, 0L)),
                takeBatch(queue, 100, 0L), "só o epoch da cabeça da série no lote, na ordem");
        assertEquals(List.of(pending("s", 4, 7L), pending("s", 5, 7L)), takeBatch(queue, 100, 0L));
        assertEquals(List.of(), takeBatch(queue, 100, 0L));
        assertEquals(0, queue.size());
    }

    @Test
    void loteReenfileiradoAFrenteDeUmEpochNovoNaoSeMisturaComEle() {
        PendingWrites queue = new PendingWrites();
        queue.addLast(write("s", 1), 5L);
        queue.addLast(write("s", 2), 5L);
        List<Pending> inFlight = takeBatch(queue, 100, 0L);
        assertEquals(List.of(pending("s", 1, 5L), pending("s", 2, 5L)), inFlight);

        // Com o lote em voo, a série passa a 7; o envio falha e o lote volta à frente.
        queue.addLast(write("s", 3), 7L);
        queue.addLast(write("u", 21), 0L);
        for (int i = inFlight.size() - 1; i >= 0; i--) {
            queue.addFirst(inFlight.get(i));
        }

        assertEquals(List.of(pending("s", 1, 5L), pending("u", 21, 0L), pending("s", 2, 5L)),
                takeBatch(queue, 100, 0L));
        assertEquals(List.of(pending("s", 3, 7L)), takeBatch(queue, 100, 0L));
    }

    @Test
    void serieComTresEpochsNaFilaSaiUmEpochPorLoteEmOrdem() {
        PendingWrites queue = new PendingWrites();
        queue.addLast(write("s", 1), 0L);
        queue.addLast(write("s", 2), 5L);
        queue.addLast(write("s", 3), 5L);
        queue.addLast(write("s", 4), 9L);

        assertEquals(List.of(pending("s", 1, 0L)), takeBatch(queue, 100, 0L));
        assertEquals(List.of(pending("s", 2, 5L), pending("s", 3, 5L)), takeBatch(queue, 100, 0L));
        assertEquals(List.of(pending("s", 4, 9L)), takeBatch(queue, 100, 0L));
        assertEquals(0, queue.size());
    }

    @Test
    void serieDeEpochUnicoSeguidaDeSerieComDoisEpochsLevaSoOPrimeiroEpochDaSegunda() {
        PendingWrites queue = new PendingWrites();
        queue.addLast(write("a", 1), 5L);
        queue.addLast(write("b", 11), 5L);
        queue.addLast(write("b", 12), 7L);
        queue.addLast(write("b", 13), 7L);

        assertEquals(List.of(pending("a", 1, 5L), pending("b", 11, 5L)), takeBatch(queue, 100, 0L),
                "o epoch 7 de b fica para o lote seguinte");
        assertEquals(List.of(pending("b", 12, 7L), pending("b", 13, 7L)), takeBatch(queue, 100, 0L));
        assertEquals(0, queue.size());
    }

    // ------------------------------------------------------------------ apoio

    private static SeriesWrite write(String key, long ts) {
        return new SeriesWrite(key, DS, ts, ts, GEN);
    }

    private static Pending pending(String key, long ts, long epoch) {
        return new Pending(write(key, ts), epoch);
    }

    /** Como {@code WriteDispatcher.takeBatch}, sem o filtro de rota: um mapa do lote por lote. */
    private static List<Pending> takeBatch(PendingWrites queue, int max, long now) {
        int n = Math.min(max, queue.size());
        List<Pending> batch = new ArrayList<>(n);
        Map<String, Long> batchEpochs = new HashMap<>();
        for (int i = 0; i < n; i++) {
            Pending pending = queue.pollFirst(now, batchEpochs);
            if (pending == null) {
                break;
            }
            batch.add(pending);
        }
        return batch;
    }

    private static List<Pending> takeBatch(LegacyPendingWrites queue, int max, long now) {
        int n = Math.min(max, queue.size());
        List<Pending> batch = new ArrayList<>(n);
        Map<String, Long> batchEpochs = new HashMap<>();
        for (int i = 0; i < n; i++) {
            Pending pending = queue.pollFirst(now, batchEpochs);
            if (pending == null) {
                break;
            }
            batch.add(pending);
        }
        return batch;
    }

    private static void drainAndCompare(PendingWrites current, LegacyPendingWrites legacy, int max, long now,
            String context) {
        for (int round = 0; legacy.size() > 0; round++) {
            List<Pending> expected = takeBatch(legacy, max, now);
            List<Pending> actual = takeBatch(current, max, now);
            assertEquals(expected, actual, context + " dreno=" + round);
            assertOneEpochPerSeries(actual, context + " dreno=" + round);
            if (expected.isEmpty()) {
                break;
            }
        }
        assertEquals(legacy.size(), current.size(), context);
    }

    private static void assertOneEpochPerSeries(List<Pending> batch, String context) {
        Map<String, Long> epochs = new HashMap<>();
        for (Pending pending : batch) {
            Long previous = epochs.putIfAbsent(pending.write().seriesKey(), pending.epoch());
            if (previous != null) {
                assertEquals(previous.longValue(), pending.epoch(), context + " D31: lote misturou epochs " + batch);
            }
        }
    }

    /**
     * Cópia de {@code PendingWrites}/{@code SeriesQueue} como estavam antes do caminho rápido (todas as séries do
     * lote registradas no mapa e varredura de {@code ready} por iterador), só com as operações que o teste usa.
     */
    private static final class LegacyPendingWrites {
        private final Map<String, LegacySeriesQueue> series = new HashMap<>();
        private final LinkedHashSet<String> ready = new LinkedHashSet<>();
        private final Map<String, Delay> paused = new HashMap<>();
        private final PriorityQueue<Delay> wakeups = new PriorityQueue<>(Comparator.comparingLong(Delay::until));
        private int size;

        private static final class Delay {
            private final String key;
            private final long until;

            private Delay(String key, long until) {
                this.key = key;
                this.until = until;
            }

            String key() { return key; }
            long until() { return until; }
        }

        int size() { return size; }
        void addLast(SeriesWrite write, long epoch) { add(write, epoch, false); }
        void addFirst(Pending pending) { add(pending.write(), pending.epoch(), true); }
        private void add(SeriesWrite write, long epoch, boolean first) {
            series.computeIfAbsent(write.seriesKey(), ignored -> new LegacySeriesQueue()).add(write, epoch, first);
            size++;
            if (!paused.containsKey(write.seriesKey())) { ready.add(write.seriesKey()); }
        }
        Pending pollFirst(long now, Map<String, Long> batchEpochs) {
            while (!wakeups.isEmpty() && wakeups.peek().until() <= now) {
                Delay delay = wakeups.remove();
                if (paused.remove(delay.key(), delay) && series.containsKey(delay.key())) {
                    ready.add(delay.key());
                }
            }
            String key = null;
            for (Iterator<String> it = ready.iterator(); it.hasNext(); ) {
                String candidate = it.next();
                Long batchEpoch = batchEpochs.get(candidate);
                if (batchEpoch == null || batchEpoch == series.get(candidate).headEpoch()) {
                    it.remove();
                    key = candidate;
                    break;
                }
            }
            if (key == null) { return null; }
            LegacySeriesQueue queue = series.get(key);
            Pending pending = queue.pollFirst();
            size--;
            if (queue.isEmpty()) { series.remove(key); } else { ready.add(key); }
            batchEpochs.putIfAbsent(key, pending.epoch());
            return pending;
        }
        void defer(String key, long until) {
            Delay old = paused.put(key, new Delay(key, until));
            if (old != null) { wakeups.remove(old); }
            wakeups.add(paused.get(key));
            ready.remove(key);
        }
    }

    private static final class LegacySeriesQueue {
        private final ArrayDeque<SeriesWrite> writes = new ArrayDeque<>();
        private long headEpoch;
        private long headCount;
        private ArrayDeque<long[]> rest;

        void add(SeriesWrite write, long epoch, boolean first) {
            if (writes.isEmpty()) {
                headEpoch = epoch;
                headCount = 1L;
                writes.addLast(write);
                return;
            }
            if (first) {
                writes.addFirst(write);
                if (headEpoch == epoch) {
                    headCount++;
                } else {
                    restRuns().addFirst(new long[] {headEpoch, headCount});
                    headEpoch = epoch;
                    headCount = 1L;
                }
                return;
            }
            writes.addLast(write);
            long[] tail = rest == null ? null : rest.peekLast();
            if (tail == null && headEpoch == epoch) {
                headCount++;
            } else if (tail != null && tail[0] == epoch) {
                tail[1]++;
            } else {
                restRuns().addLast(new long[] {epoch, 1L});
            }
        }

        private ArrayDeque<long[]> restRuns() {
            if (rest == null) {
                rest = new ArrayDeque<>(2);
            }
            return rest;
        }

        long headEpoch() { return headEpoch; }

        Pending pollFirst() {
            long epoch = headEpoch;
            if (--headCount == 0 && rest != null) {
                long[] next = rest.pollFirst();
                headEpoch = next[0];
                headCount = next[1];
                if (rest.isEmpty()) {
                    rest = null;
                }
            }
            return new Pending(writes.removeFirst(), epoch);
        }

        boolean isEmpty() { return writes.isEmpty(); }
    }
}
