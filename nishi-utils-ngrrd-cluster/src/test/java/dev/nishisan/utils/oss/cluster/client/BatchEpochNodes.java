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
import dev.nishisan.utils.oss.cluster.protocol.Commands;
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

/**
 * Storage nodes falsos para a forma compacta da época no {@code WRITE_BATCH} (8.17, §8): cada nó responde como uma
 * versão ({@link Version}), com a cerca de §3.3.1 por série em {@link #stored} e a política {@code REJECT} para escrita
 * sem época em série cercada. O status local de cada nó, como o dispatcher o vê, fica em {@link #advertisedAt}
 * ({@code reportedAtEpochMs} quando anuncia {@code write.fencing.batchEpoch}; ausente = não anuncia). Não é uma classe
 * de teste.
 */
final class BatchEpochNodes {

    /** Versão simulada do nó. */
    enum Version {
        /** 8.17 com a cerca ligada: lê {@code batchWriterEpoch} e ecoa as duas confirmações. */
        V817,
        /** 8.17 com a cerca desligada: lê {@code batchWriterEpoch} (eco de leitura), aceita tudo, sem eco da cerca. */
        V817_UNFENCED,
        /** 8.16: ignora {@code batchWriterEpoch}; época só do mapa, e série fora dele é escrita sem época. */
        V816
    }

    record Batch(String node, WriteBatchRequest request, WriteBatchResponse response) {
        List<String> seriesKeys() {
            return request.writes().stream().map(SeriesWrite::seriesKey).distinct().toList();
        }
    }

    record Accepted(String node, String key, long ts, long epoch) { }

    final Map<String, Version> versions = new ConcurrentHashMap<>();
    final Map<String, Long> stored = new ConcurrentHashMap<>();
    final Map<String, Long> advertisedAt = new ConcurrentHashMap<>();
    /** Séries que recebem {@code ERROR} uma vez, no próximo lote em que aparecerem. */
    final Set<String> errorOnce = ConcurrentHashMap.newKeySet();
    final List<Batch> batches = new CopyOnWriteArrayList<>();
    final List<Accepted> accepted = new CopyOnWriteArrayList<>();

    /** Consulta local de capacidade que o dispatcher recebe. */
    WriteDispatcher.BatchEpochSupport support() {
        return node -> advertisedAt.getOrDefault(node, -1L);
    }

    List<Batch> batchesTo(String node) {
        return batches.stream().filter(batch -> batch.node().equals(node)).toList();
    }

    /** Quantas amostras da série o dono aceitou (com reenvios). */
    long acceptedCount(String key) {
        return accepted.stream().filter(sample -> sample.key().equals(key)).count();
    }

    Object respond(NodeId target, String command, Object body) {
        String node = target.value();
        if (Commands.WRITE_BATCH.equals(command)) {
            return writeBatch(node, (WriteBatchRequest) body);
        }
        return new SeriesStatusResponse(SeriesStatus.OK, node, null);
    }

    private WriteBatchResponse writeBatch(String node, WriteBatchRequest request) {
        Version version = versions.getOrDefault(node, Version.V817);
        boolean readsDefault = version != Version.V816;
        Map<String, Long> epochs = request.writerEpochs();
        long batchEpoch = readsDefault && request.batchWriterEpoch() != null
                ? Math.max(0L, request.batchWriterEpoch()) : 0L;
        Map<String, SeriesStatus> status = new LinkedHashMap<>();
        Map<String, String> errors = new LinkedHashMap<>();
        Map<String, List<SeriesWrite>> bySeries = new LinkedHashMap<>();
        request.writes().forEach(w -> bySeries.computeIfAbsent(w.seriesKey(), k -> new ArrayList<>()).add(w));
        for (Map.Entry<String, List<SeriesWrite>> entry : bySeries.entrySet()) {
            String key = entry.getKey();
            if (errorOnce.remove(key)) {
                status.put(key, SeriesStatus.ERROR);
                errors.put(key, "falha simulada do dono em " + key);
                continue;
            }
            long epoch = epochs == null ? batchEpoch : epochs.getOrDefault(key, batchEpoch);
            if (version != Version.V817_UNFENCED) {
                long current = stored.getOrDefault(key, 0L);
                if (epoch < current) {
                    status.put(key, SeriesStatus.FENCED);
                    errors.put(key, "FENCED série=" + key + " epoch=" + epoch + " atual=" + current);
                    continue;
                }
                if (epoch > 0) {
                    stored.merge(key, epoch, Math::max);
                }
            }
            for (SeriesWrite write : entry.getValue()) {
                accepted.add(new Accepted(node, key, write.tsEpochMs(), epoch));
            }
            status.put(key, SeriesStatus.OK);
        }
        boolean knowsFencing = epochs != null || (readsDefault && request.batchWriterEpoch() != null);
        Boolean fencingEcho = version != Version.V817_UNFENCED && knowsFencing ? Boolean.TRUE : null;
        Boolean readEcho = readsDefault && request.batchWriterEpoch() != null ? Boolean.TRUE : null;
        WriteBatchResponse response = new WriteBatchResponse(status, Map.of(), errors, fencingEcho, readEcho);
        batches.add(new Batch(node, request, response));
        return response;
    }
}
