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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Admissão de votantes do registrador de época pelo líder (8.16.0, A1 e A4). */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochAdmissionTest extends WriterEpochLeaderFixture {

    @Test
    void anunciarOProviderNaoBastaOLiderAdmiteDepoisDePropagarOTeto() {
        Node leader = leader(A);
        report(leader, A, withProvider(), null);
        assertTrue(admitted(A), "primeira admissão: o próprio líder, maioria de V = {A}");
        voters.states.get(A).sync(500);
        WriterEpochState lagging = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 7);
        voters.states.put(B, lagging);

        report(leader, B, withProvider(), null);

        assertTrue(admitted(B));
        assertEquals(500, lagging.ceiling(), "o candidato recebe o teto da maioria antes de votar");
    }

    @Test
    void tetoReportadoQueCaiRebaixaEReadmiteSemRepetirEpoca() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leader = leader(A);
        registerAll(leader);
        acquire(leader, history, 10);
        report(leader, B, withProvider(), voters.states.get(B).ceiling());
        long beforeBackup = voters.states.get(B).ceiling();
        crash(T);
        acquire(leader, history, 10);

        // Volume de B restaurado de um backup anterior: o teto reportado cai.
        WriterEpochState restored = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, beforeBackup - 5);
        voters.states.put(B, restored);
        List<String> severe = captureSevere(() -> report(leader, B, withProvider(), restored.ceiling()));

        assertTrue(severe.stream().anyMatch(line -> line.startsWith("NGRRD_WRITER_EPOCH_CEILING_REGRESSED node=" + B)),
                String.valueOf(severe));
        assertTrue(admitted(B), "readmitido na mesma rodada de report");
        assertTrue(restored.ceiling() >= history.maxValue(), "a readmissão propaga o teto da maioria");
        crash(C);
        restart(T, voters.states.get(T).ceiling());
        acquire(leader, history, 10);
        history.assertLinearizable();
    }

    @Test
    void restartDeUmNoComOutroForaMantemOProviderAtendendo() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leader = leader(A);
        for (String id : List.of(A, B, C)) {
            report(leader, id, withProvider(), null);
        }
        acquire(leader, history, 5);
        crash(C);
        // B reinicia com o próprio volume: continua admitido e vota sem novo bootstrap nem nova admissão.
        long ceiling = voters.states.get(B).ceiling();
        restart(B, ceiling);
        report(leader, B, withProvider(), ceiling);
        assertTrue(admitted(B));

        long started = System.nanoTime();
        history.record(() -> leader.allocator().acquire("p", TIMEOUT));
        assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(1), "sem espera por bootstrap");
        history.assertLinearizable();
    }

    @Test
    void admissaoConcorrenteComAcquireEForgetNaoRepeteEpoca() throws Exception {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leader = leader(A);
        for (String id : List.of(A, B, C)) {
            report(leader, id, withProvider(), null);
        }
        voters.states.put(T, WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 1));
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<?>> callers = new ArrayList<>();
        for (int t = 0; t < 6; t++) {
            callers.add(pool.submit(() -> {
                for (int i = 0; i < 30; i++) {
                    try {
                        history.record(() -> leader.allocator().acquire("p", TIMEOUT));
                    } catch (NgrrdClusterException e) {
                        // Rodadas que disputam o lock com a admissão e o forget podem expirar; não entram no histórico.
                    }
                }
                return null;
            }));
        }
        report(leader, T, withProvider(), null);
        crash(C);
        forget(leader, C);
        for (Future<?> caller : callers) {
            caller.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertTrue(admitted(T));
        assertTrue(catalog.nodeStatusLocal(C).isEmpty());
        assertTrue(history.size() > 0);
        acquire(leader, history, 5);
        history.assertLinearizable();
    }

    @Test
    void pendenteAlcancavelDaTimeoutEInalcancavelDaUnsupportedComMotivo() {
        Node leader = leader(A);
        report(leader, A, withProvider(), null);
        // B e C desta versão ainda sem teto (não anunciam o provider): pendentes alcançáveis.
        for (String id : List.of(B, C)) {
            voters.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
            report(leader, id, StorageCapabilities.ALL, null);
        }
        NgrrdClusterException pending = assertThrows(NgrrdClusterException.class,
                () -> leader.allocator().acquire("p", TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, pending.code(), pending.getMessage());

        crash(C);
        NgrrdClusterException unreachable = assertThrows(NgrrdClusterException.class,
                () -> leader.allocator().acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unreachable.code(), unreachable.getMessage());
        assertTrue(unreachable.getMessage().contains("votante pendente inalcançável: [" + C + "]; esqueça o nó ou suba-o"),
                unreachable.getMessage());
    }

    // ------------------------------------------------------------------------------------------------ apoio

    private boolean admitted(String nodeId) {
        return catalog.nodeStatusLocal(nodeId).map(status -> status.writerEpochVoter()).orElse(false);
    }

    private static Set<String> withProvider() {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        return capabilities;
    }

    private void report(Node leader, String nodeId, Set<String> capabilities, Long ceiling) {
        AdminNodeStatusResponse response = (AdminNodeStatusResponse) leader.handler().handle(
                Commands.NODE_STATUS_REPORT, new NodeStatusReport(nodeId, 0, 0, 0, 1_000L, DistributionMode.COUNT,
                        1.0, 0, capabilities, null, 0, 0, null, ceiling), NodeId.of(nodeId));
        assertEquals(SeriesStatus.OK, response.status(), response.message());
    }

    /** Roda {@code action} capturando as mensagens SEVERE do merge de status. */
    private static List<String> captureSevere(Runnable action) {
        Logger logger = Logger.getLogger(NodeStatusReport.class.getName());
        List<String> lines = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(handler);
        try {
            action.run();
        } finally {
            logger.removeHandler(handler);
        }
        assertFalse(lines.isEmpty(), "nenhuma mensagem do merge");
        return lines;
    }
}
