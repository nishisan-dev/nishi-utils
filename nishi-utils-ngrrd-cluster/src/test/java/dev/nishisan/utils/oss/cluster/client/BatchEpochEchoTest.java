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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Eco da forma compacta no cliente (8.17, §8.3, D11 e D25): sem {@code batchWriterEpochHonored}, as séries da época
 * padrão que voltaram {@code OK} ou {@code FENCED} são reenviadas uma vez na forma da 8.16, sem marcar rota como
 * cercada nem terminal; as do mapa de exceções e os demais status seguem o tratamento normal; o nó fica na forma
 * antiga até um status local mais novo que a marcação; o eco de leitura sem o eco da cerca (nó 8.17 com a cerca
 * desligada) não gera reenvio; e {@code requireFencing} continua olhando só {@code writerEpochsHonored}.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class BatchEpochEchoTest {

    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final String A = "storage-a";
    private static final String GEN = "g1";
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5),
            Duration.ofMillis(40));

    private final BatchEpochNodes nodes = new BatchEpochNodes();
    /** Um escritor por série: cada uma tem a própria época. */
    private final Map<String, FakeWriterContext> writers = new ConcurrentHashMap<>();
    private final List<NgrrdClusterException> terminals = new CopyOnWriteArrayList<>();
    private WriteDispatcher dispatcher;
    private WriteDispatcherSpillTest.CapturedLog log;
    private long ts = 1L;

    @AfterEach
    void tearDown() {
        if (log != null) {
            log.close();
        }
        if (dispatcher != null) {
            dispatcher.close(Duration.ofSeconds(2));
        }
    }

    @Test
    void semEcoReenviaNaFormaAntigaSoAsSeriesDaEpocaPadraoUmaVezSemCercarNemTornarTerminal() {
        newDispatcher();
        nodes.versions.put(A, BatchEpochNodes.Version.V816);
        nodes.advertisedAt.put(A, 100L); // status local velho: o nó já voltou para a 8.16
        nodes.stored.put("k2", 5L);
        open("k1", 5L);
        open("k2", 5L);
        open("k3", 7L);
        writeAll("k1", "k2", "k3");

        dispatcher.flushNodeSync(A, AWAIT);

        List<BatchEpochNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(2, batches.size(), "o lote compacto e um reenvio: " + batches);
        WriteBatchResponse first = batches.get(0).response();
        assertEquals(5L, batches.get(0).request().batchWriterEpoch());
        assertNull(first.batchWriterEpochHonored());
        assertEquals(Boolean.TRUE, first.writerEpochsHonored(), "o nó 8.16 diz que honrou a cerca");
        assertEquals(SeriesStatus.OK, first.statusBySeries().get("k1"), "aceita sem época: OK que não vale");
        assertEquals(SeriesStatus.FENCED, first.statusBySeries().get("k2"), "recusa sem época: FENCED que não vale");

        WriteBatchRequest resend = batches.get(1).request();
        assertNull(resend.batchWriterEpoch(), "reenvio na forma da 8.16");
        assertEquals(Map.of("k1", 5L, "k2", 5L), resend.writerEpochs());
        assertEquals(Set.of("k1", "k2"), Set.copyOf(batches.get(1).seriesKeys()), "só as séries da época padrão");
        assertEquals(SeriesStatus.OK, batches.get(1).response().statusBySeries().get("k2"));

        assertEquals(2L, nodes.acceptedCount("k1"), "a duplicata cai na política de amostra atrasada");
        assertEquals(1L, nodes.acceptedCount("k2"));
        assertEquals(1L, nodes.acceptedCount("k3"));
        assertEquals(0L, dispatcher.fenced(), "o FENCED sem eco não cercou a rota");
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(3L, dispatcher.samplesSent());
        assertEquals(0, dispatcher.unfencedSeries(), "o OK sem eco não marcou nada: o reenvio confirmou a cerca");
        assertTrue(terminals.isEmpty(), "nenhuma rota terminal: " + terminals);
        assertEquals(1L, dispatcher.batchEpochFallbacks());
        assertEquals(1L, log.count("NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED nó=" + A + " lote=3 reenviadas=2"));

        // Uma vez por lote: com o nó marcado, o lote seguinte já sai na forma da 8.16 e nada é reenviado.
        writeAll("k1", "k2", "k3");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(3, nodes.batchesTo(A).size());
        WriteBatchRequest next = nodes.batchesTo(A).get(2).request();
        assertNull(next.batchWriterEpoch());
        assertEquals(Map.of("k1", 5L, "k2", 5L, "k3", 7L), next.writerEpochs());
        assertEquals(1L, dispatcher.batchEpochFallbacks());
    }

    @Test
    void semEcoSoOkEFencedDaEpocaPadraoVoltamParaAFilaEOsDemaisStatusSeguemOApplyStatus() {
        newDispatcher();
        nodes.versions.put(A, BatchEpochNodes.Version.V816);
        nodes.advertisedAt.put(A, 100L);
        nodes.stored.put("k2", 5L);
        nodes.errorOnce.add("k3");
        open("k1", 5L);
        open("k2", 5L);
        open("k3", 5L);
        writeAll("k1", "k2", "k3");

        flushExpectingFailure("falha simulada do dono em k3", 2, 3L);

        List<BatchEpochNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(2, batches.size(), "" + batches);
        assertEquals(SeriesStatus.ERROR, batches.get(0).response().statusBySeries().get("k3"));
        assertEquals(Set.of("k1", "k2"), Set.copyOf(batches.get(1).seriesKeys()),
                "ERROR não depende da época: segue o applyStatus e não é reenviado");
        assertEquals(1L, dispatcher.samplesFailed(), "a amostra de k3 falhou pelo caminho normal");
        assertEquals(2L, dispatcher.samplesSent());
        assertEquals(0L, nodes.acceptedCount("k3"));
        assertEquals(1L, dispatcher.batchEpochFallbacks());
    }

    @Test
    void seriesComEpocaNoMapaDeExcecoesNaoSaoReenviadas() {
        newDispatcher();
        nodes.versions.put(A, BatchEpochNodes.Version.V816);
        nodes.advertisedAt.put(A, 100L);
        nodes.stored.put("k3", 9L);
        open("k1", 5L);
        open("k2", 5L);
        open("k3", 7L);
        open("k4", 8L);
        writeAll("k1", "k2", "k3", "k4");

        flushExpectingFailure("FENCED série=k3", 2, 4L);

        List<BatchEpochNodes.Batch> batches = nodes.batchesTo(A);
        assertEquals(2, batches.size(), "" + batches);
        assertEquals(Map.of("k3", 7L, "k4", 8L), batches.get(0).request().writerEpochs());
        assertEquals(Set.of("k1", "k2"), Set.copyOf(batches.get(1).seriesKeys()));
        // O nó 8.16 leu a época certa das exceções: o FENCED de k3 vale e a rota fica terminal.
        assertEquals(1L, dispatcher.fenced());
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.FENCED, terminals.get(0).code());
        assertEquals(1L, nodes.acceptedCount("k4"), "OK da exceção vale como está");
        assertEquals(0, dispatcher.unfencedSeries());
    }

    @Test
    void oNoVoltaAFormaCompactaSoComStatusMaisNovoQueAMarcacao() {
        newDispatcher();
        nodes.versions.put(A, BatchEpochNodes.Version.V816);
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        open("k2", 5L);
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(1L, dispatcher.batchEpochFallbacks());

        // Status republicado com o mesmo reportedAtEpochMs: continua na forma antiga.
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertNull(last().request().batchWriterEpoch());

        // Status mais novo, mas o nó ainda é 8.16: nova tentativa compacta, novo reenvio, sem novo WARN no minuto.
        nodes.advertisedAt.put(A, 150L);
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(2L, dispatcher.batchEpochFallbacks());
        assertEquals(1L, log.count("NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED"), "no máximo um WARN por nó por minuto");

        // O nó sobe para a 8.17, mas o status local ainda é o da marcação: forma antiga.
        nodes.versions.put(A, BatchEpochNodes.Version.V817);
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertNull(last().request().batchWriterEpoch());

        // Status sem a capacidade: forma antiga.
        nodes.advertisedAt.remove(A);
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertNull(last().request().batchWriterEpoch());

        // Status mais novo que a marcação e com a capacidade: volta à forma compacta.
        nodes.advertisedAt.put(A, 200L);
        int before = nodes.batchesTo(A).size();
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(before + 1, nodes.batchesTo(A).size(), "sem reenvio");
        assertEquals(5L, last().request().batchWriterEpoch());
        assertEquals(Map.of(), last().request().writerEpochs());
        assertEquals(Boolean.TRUE, last().response().batchWriterEpochHonored());
        assertEquals(2L, dispatcher.batchEpochFallbacks());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void noComACercaDesligadaEcoaALeituraSemOEcoDaCercaENaoGeraReenvio() {
        newDispatcher();
        nodes.versions.put(A, BatchEpochNodes.Version.V817_UNFENCED);
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        open("k2", 5L);
        writeAll("k1", "k2");

        dispatcher.flushNodeSync(A, AWAIT);

        assertEquals(1, nodes.batchesTo(A).size(), "sem reenvio");
        WriteBatchResponse response = last().response();
        assertEquals(Boolean.TRUE, response.batchWriterEpochHonored());
        assertNull(response.writerEpochsHonored());
        assertEquals(0L, dispatcher.batchEpochFallbacks());
        assertEquals(0L, log.count("NGRRD_WRITER_BATCH_EPOCH_UNCONFIRMED"));
        assertEquals(2, dispatcher.unfencedSeries(), "caminho da 8.16 para série não cercada");
        assertEquals(1L, log.count("NGRRD_WRITER_UNFENCED"));
        assertEquals(2L, dispatcher.samplesSent());

        // Sem marcação: o lote seguinte continua compacto (nenhum laço de alternância).
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(2, nodes.batchesTo(A).size());
        assertEquals(5L, last().request().batchWriterEpoch());
    }

    @Test
    void loteCompactoComOsDoisEcosValeComoHoje() {
        newDispatcher();
        nodes.advertisedAt.put(A, 100L);
        nodes.stored.put("k2", 9L);
        open("k1", 5L);
        open("k2", 5L);
        writeAll("k1", "k2");

        flushExpectingFailure("FENCED série=k2", 1, 2L);

        assertEquals(1, nodes.batchesTo(A).size());
        assertEquals(1L, dispatcher.fenced(), "o FENCED com o eco de leitura vale");
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.FENCED, terminals.get(0).code());
        assertEquals(0, dispatcher.unfencedSeries(), "o OK com os dois ecos confirma a cerca");
        assertEquals(0L, dispatcher.batchEpochFallbacks());
    }

    @Test
    void requireFencingComFormaCompactaENoComACercaDesligadaTornaARotaTerminalSemReenvio() {
        newDispatcher();
        dispatcher.fencingPolicy(true, WriteDispatcher.FencingSupport.ANY);
        nodes.versions.put(A, BatchEpochNodes.Version.V817_UNFENCED);
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        writeAll("k1");

        dispatcher.flushNodeSync(A, AWAIT);

        assertEquals(1, nodes.batchesTo(A).size());
        assertEquals(0L, dispatcher.batchEpochFallbacks());
        Await.untilTrue("aviso de série terminal", AWAIT, () -> !terminals.isEmpty());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, terminals.get(0).code());
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, assertThrows(NgrrdClusterException.class,
                () -> writeAll("k1")).code());
    }

    @Test
    void requireFencingComFormaCompactaENo816NaoFicaTerminalPelaFaltaDoEco() {
        newDispatcher();
        dispatcher.fencingPolicy(true, WriteDispatcher.FencingSupport.ANY);
        nodes.versions.put(A, BatchEpochNodes.Version.V816);
        nodes.advertisedAt.put(A, 100L);
        open("k1", 5L);
        open("k2", 5L);
        writeAll("k1", "k2");

        dispatcher.flushNodeSync(A, AWAIT);

        assertEquals(2, nodes.batchesTo(A).size(), "compacto e reenvio na forma da 8.16");
        assertEquals(Boolean.TRUE, last().response().writerEpochsHonored());
        assertEquals(0L, dispatcher.samplesFailed());
        assertTrue(terminals.isEmpty(), "" + terminals);
        assertEquals(0, dispatcher.unfencedSeries());
        writeAll("k1", "k2");
        dispatcher.flushNodeSync(A, AWAIT);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    // ------------------------------------------------------------------ apoio

    private void newDispatcher() {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(nodes::respond);
        dispatcher = new WriteDispatcher(rpc, new FixedPlacementLookup(A, GEN), RETRY, 100, Duration.ofMinutes(10),
                10_000, NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5),
                Clock.systemUTC(), null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.routeProbe(FakeWriterContext.recordingTerminals(terminals));
        dispatcher.batchEpochSupport(nodes.support());
        log = WriteDispatcherSpillTest.CapturedLog.on(WriteDispatcher.class);
    }

    /**
     * Barreira do nó que lança pela falha de uma série; espera depois os {@code batches} lotes e o desfecho das
     * {@code samples} amostras (enviadas mais falhadas), para as asserções não correrem com o reenvio.
     */
    private void flushExpectingFailure(String message, int batches, long samples) {
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> dispatcher.flushNodeSync(A, AWAIT));
        assertTrue(failure.getMessage().contains(message), failure.toString());
        Await.untilTrue("lotes e desfechos", AWAIT, () -> nodes.batchesTo(A).size() == batches
                && dispatcher.samplesSent() + dispatcher.samplesFailed() == samples);
    }

    private void open(String key, long epoch) {
        FakeWriterContext writer = writers.computeIfAbsent(key,
                ignored -> new FakeWriterContext().reopener(series -> false)).epoch(epoch);
        dispatcher.beginGeneration(key, GEN, A, writer, epoch);
    }

    private void writeAll(String... keys) {
        for (String key : keys) {
            dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, GEN), writers.get(key));
            ts++;
        }
    }

    private BatchEpochNodes.Batch last() {
        List<BatchEpochNodes.Batch> batches = nodes.batchesTo(A);
        return batches.get(batches.size() - 1);
    }
}
