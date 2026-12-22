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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Storage nodes falsos com a cerca de §3.3.1 por série ({@link #stored}): OPEN e {@code WRITE_BATCH} com epoch
 * menor recebem {@code FENCED}; maior adota. Um nó em {@link #legacy} imita a 8.15 (ignora o epoch e não ecoa);
 * {@link #down} falha o transporte; {@link #wrongOwner} redireciona todo lote do nó; {@link #errorNext} responde
 * {@code ERROR} às próximas séries de lote; {@link #openHold} segura o próximo {@code OPEN}. Não é uma classe de teste.
 */
final class FencingNodes {
    record Batch(String node, WriteBatchRequest request, WriteBatchResponse response) {
        List<Long> timestamps() {
            return request.writes().stream().map(SeriesWrite::tsEpochMs).toList();
        }
    }

    record Accepted(String node, String key, long ts, long epoch) { }

    final Map<String, Long> stored = new ConcurrentHashMap<>();
    final Set<String> legacy = ConcurrentHashMap.newKeySet();
    final Set<String> down = ConcurrentHashMap.newKeySet();
    final Map<String, String> wrongOwner = new ConcurrentHashMap<>();
    final List<OpenRequest> opens = new CopyOnWriteArrayList<>();
    final List<Batch> batches = new CopyOnWriteArrayList<>();
    final List<Accepted> accepted = new CopyOnWriteArrayList<>();
    /** Quantas séries dos próximos lotes recebem {@code ERROR} (falha do dono sem relação com a cerca). */
    final AtomicInteger errorNext = new AtomicInteger();
    /** Se não nulo, o próximo {@code OPEN} espera este latch (uma vez); {@link #openHeld} avisa a chegada. */
    volatile CountDownLatch openHold;
    final CountDownLatch openHeld = new CountDownLatch(1);
    volatile RecordingClusterRpc rpc;
    private volatile CountDownLatch gate;
    private volatile CountDownLatch gateEntered;
    private final List<CountDownLatch> gates = new CopyOnWriteArrayList<>();
    private final Map<String, CountDownLatch> nodeGates = new ConcurrentHashMap<>();

    /** Segura a resposta de todo {@code WRITE_BATCH} enviado a {@code node} até o latch devolvido abrir. */
    CountDownLatch holdBatchesTo(String node) {
        CountDownLatch latch = new CountDownLatch(1);
        gates.add(latch);
        nodeGates.put(node, latch);
        return latch;
    }

    /** Segura o próximo {@code WRITE_BATCH} até o latch devolvido abrir. */
    CountDownLatch holdNextBatch() {
        CountDownLatch latch = new CountDownLatch(1);
        gateEntered = new CountDownLatch(1);
        gates.add(latch);
        gate = latch;
        return latch;
    }

    void awaitHeld() {
        try {
            assertTrue(gateEntered.await(20, TimeUnit.SECONDS), "lote segurado não chegou");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    void releaseAll() {
        gates.forEach(CountDownLatch::countDown);
    }

    int calls() {
        return rpc.calls().size();
    }

    List<Batch> batchesTo(String node) {
        return batches.stream().filter(batch -> batch.node().equals(node)).toList();
    }

    List<OpenRequest> opensOf(String key) {
        return opens.stream().filter(open -> open.seriesKey().equals(key)).toList();
    }

    /** Epoch de cada amostra aceita da série, por timestamp. */
    Map<Long, Long> acceptedEpochs(String key) {
        Map<Long, Long> out = new LinkedHashMap<>();
        for (Accepted sample : accepted) {
            if (sample.key().equals(key)) {
                out.put(sample.ts(), sample.epoch());
            }
        }
        return out;
    }

    Object respond(NodeId target, String command, Object body) {
        String node = target.value();
        if (down.contains(node)) {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "nó fora do ar: " + node);
        }
        return switch (command) {
            case Commands.OPEN -> open(node, (OpenRequest) body);
            case Commands.WRITE_BATCH -> writeBatch(node, (WriteBatchRequest) body);
            default -> new SeriesStatusResponse(SeriesStatus.OK, node, null);
        };
    }

    private SeriesStatusResponse open(String node, OpenRequest request) {
        CountDownLatch hold = openHold;
        if (hold != null) {
            openHold = null;
            openHeld.countDown();
            try {
                hold.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        opens.add(request);
        Boolean readOnlyHonored = Boolean.FALSE.equals(request.createIfMissing()) ? Boolean.TRUE : null;
        Long epoch = request.writerEpoch();
        if (legacy.contains(node) || epoch == null || epoch <= 0) {
            return new SeriesStatusResponse(SeriesStatus.OK, node, null, readOnlyHonored);
        }
        long current = stored.getOrDefault(request.seriesKey(), 0L);
        if (epoch < current) {
            return new SeriesStatusResponse(SeriesStatus.FENCED, node, "FENCED série=" + request.seriesKey()
                    + " epoch=" + epoch + " atual=" + current, null, null, current);
        }
        stored.merge(request.seriesKey(), epoch, Math::max);
        return new SeriesStatusResponse(SeriesStatus.OK, node, null, readOnlyHonored, Boolean.TRUE, epoch);
    }

    private static void awaitGate(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private WriteBatchResponse writeBatch(String node, WriteBatchRequest request) {
        CountDownLatch held = gate;
        if (held != null) {
            gate = null;
            gateEntered.countDown();
            awaitGate(held);
        }
        CountDownLatch nodeGate = nodeGates.get(node);
        if (nodeGate != null) {
            awaitGate(nodeGate);
        }
        Map<String, SeriesStatus> status = new LinkedHashMap<>();
        Map<String, String> owners = new LinkedHashMap<>();
        Map<String, String> errors = new LinkedHashMap<>();
        String hint = wrongOwner.get(node);
        boolean old = legacy.contains(node);
        Map<String, Long> epochs = request.writerEpochs();
        Map<String, List<SeriesWrite>> bySeries = new LinkedHashMap<>();
        request.writes().forEach(w -> bySeries.computeIfAbsent(w.seriesKey(), k -> new ArrayList<>()).add(w));
        for (Map.Entry<String, List<SeriesWrite>> entry : bySeries.entrySet()) {
            String key = entry.getKey();
            if (hint != null) {
                status.put(key, SeriesStatus.WRONG_OWNER);
                owners.put(key, hint);
                continue;
            }
            if (errorNext.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                status.put(key, SeriesStatus.ERROR);
                errors.put(key, "falha simulada do dono em " + key);
                continue;
            }
            long epoch = epochs == null ? 0L : epochs.getOrDefault(key, 0L);
            long current = stored.getOrDefault(key, 0L);
            if (!old && epoch < current) {
                status.put(key, SeriesStatus.FENCED);
                errors.put(key, "FENCED série=" + key + " epoch=" + epoch + " atual=" + current);
                continue;
            }
            if (!old) {
                stored.merge(key, epoch, Math::max);
            }
            for (SeriesWrite write : entry.getValue()) {
                accepted.add(new Accepted(node, key, write.tsEpochMs(), epoch));
            }
            status.put(key, SeriesStatus.OK);
        }
        WriteBatchResponse response = new WriteBatchResponse(status, owners, errors,
                !old && epochs != null ? Boolean.TRUE : null);
        batches.add(new Batch(node, request, response));
        return response;
    }
}
