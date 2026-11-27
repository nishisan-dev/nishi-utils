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
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import dev.nishisan.utils.oss.cluster.protocol.AdminNodeStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusReport;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Primeira admissão de votantes do registrador de época (8.16.0, F1 e F2): sem nenhum admitido em {@code V}, todos
 * os candidatos precisam estar alcançáveis; depois de alocações (algum teto maior que zero), o líder lê todos os nós
 * de {@code V} antes de admitir, com {@code SEVERE NGRRD_WRITER_EPOCH_ADMIT_FIRST motivo=rebaixamentoEmMassa}.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochFirstAdmissionTest extends WriterEpochLeaderFixture {

    private static final String U = "storage-u";
    private static final String MASS_DEMOTION = "NGRRD_WRITER_EPOCH_ADMIT_FIRST motivo=rebaixamentoEmMassa";

    @BeforeEach
    void addU() {
        voters.states.put(U, WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 0));
        leadership.reachable.add(U);
    }

    @Test
    void primeiraAdmissaoComCandidatoInalcancavelRespondeUnsupportedComOPendente() {
        // V = {A, B, C} desta versão, todos com o provider e nenhum admitido; C está fora do ar.
        for (String id : List.of(A, B, C)) {
            put(id, withProvider(), null, null);
        }
        crash(C);
        Node leader = leader(A);

        NgrrdClusterException unreachable = assertThrows(NgrrdClusterException.class,
                () -> leader.allocator().acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unreachable.code(), unreachable.getMessage());
        assertTrue(unreachable.getMessage().contains("votante pendente inalcançável: [" + C
                + "]; esqueça o nó ou suba-o"), unreachable.getMessage());

        // Com C de volta, a primeira formação (todos os tetos em 0) segue como antes: sem o SEVERE.
        restart(C, 0);
        NgrrdClusterException pending = assertThrows(NgrrdClusterException.class,
                () -> leader.allocator().acquire("p", TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, pending.code(), "admissão possível no próximo report: retentável");
        List<LogRecord> logs = capture(WriterEpochAllocator.class, () -> report(leader, A, withProvider(), 0L));
        assertTrue(logs.stream().noneMatch(log -> log.getMessage().startsWith(MASS_DEMOTION)), messages(logs));
        assertTrue(admitted(A) && admitted(B) && admitted(C));
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        acquire(leader, history, 3);
        history.assertLinearizable();
    }

    /**
     * Sequência completa do rollback para a 8.15 (P2): sem a leitura de todo {@code V}, o líder C admitiria só
     * {C, T, U} com o teto 5 e repetiria as épocas 6..15 já emitidas pela maioria {A, B}.
     */
    @Test
    void rollbackParaA815NaoRepeteEpocaNaPrimeiraAdmissaoDoLiderNovo() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        long issued = formFiveAndRollBack(history);
        Node c = leader(C);

        List<LogRecord> logs = capture(WriterEpochAllocator.class,
                () -> report(c, C, withProvider(), voters.states.get(C).ceiling()));

        assertTrue(logs.stream().anyMatch(log -> log.getLevel() == Level.SEVERE
                && log.getMessage().startsWith(MASS_DEMOTION)), messages(logs));
        for (String id : List.of(C, T, U)) {
            assertTrue(admitted(id), id);
            assertTrue(voters.states.get(id).ceiling() >= issued, id + " recebe o teto de A e B antes de votar");
        }
        acquire(c, history, 10);
        history.assertLinearizable();
    }

    @Test
    void rollbackParaA815ComUmNoDeVForaRespondeUnsupportedComOPendente() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        long issued = formFiveAndRollBack(history);
        crash(A);
        Node c = leader(C);

        report(c, C, withProvider(), voters.states.get(C).ceiling());

        assertFalse(admitted(C), "sem ler A, não admite");
        NgrrdClusterException unreachable = assertThrows(NgrrdClusterException.class,
                () -> c.allocator().acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unreachable.code(), unreachable.getMessage());
        assertTrue(unreachable.getMessage().contains("votante pendente inalcançável: [" + A
                + "]; esqueça o nó ou suba-o"), unreachable.getMessage());

        // A volta com o próprio volume: a primeira admissão lê os 15 dele.
        restart(A, voters.states.get(A).ceiling());
        report(c, C, withProvider(), voters.states.get(C).ceiling());
        assertTrue(admitted(C) && voters.states.get(C).ceiling() >= issued);
        acquire(c, history, 5);
        history.assertLinearizable();
    }

    @Test
    void restauracaoEmMassaDeBackupAdmiteComSevereEAlocaAcimaDoPiso() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node before = leader(A);
        for (String id : List.of(A, B, C)) {
            report(before, id, withProvider(), null);
        }
        acquire(before, history, 10);

        // ngrrd.nodes e volumes restaurados de um backup anterior às admissões e às alocações.
        for (String id : List.of(A, B, C)) {
            voters.states.put(id, WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, 4));
            put(id, withProvider(), null, 4L);
        }
        Clock later = Clock.fixed(Instant.ofEpochSecond(1_000), ZoneOffset.UTC);
        Node restored = leader(A, () -> true, later, UnaryOperator.identity());

        List<LogRecord> logs = capture(WriterEpochAllocator.class, () -> report(restored, A, withProvider(), 4L));

        assertTrue(logs.stream().anyMatch(log -> log.getLevel() == Level.SEVERE
                && log.getMessage().startsWith(MASS_DEMOTION)), messages(logs));
        assertTrue(admitted(A) && admitted(B) && admitted(C));
        long floor = later.millis() * WriterEpochAllocator.TIME_FLOOR_MULTIPLIER;
        for (int i = 0; i < 5; i++) {
            long value = history.record(() -> restored.allocator().acquire("p", TIMEOUT));
            assertTrue(value >= floor, "acima do piso de tempo: " + value);
        }
        history.assertLinearizable();
    }

    // ------------------------------------------------------------------------------------------------ apoio

    /**
     * V = {A, B, C, T, U}, todos admitidos; T e U esquecidos; A e B aceitam até 15 com C parado em 5; um líder
     * 8.15 apaga os campos da 8.16; A e B deixam de anunciar o provider; T e U voltam com os volumes antigos pelo
     * caminho antigo do reporter (registro sem passar pelo alocador).
     *
     * @return o maior valor emitido
     */
    private long formFiveAndRollBack(WriterEpochFixtures.History history) {
        Node a = leader(A);
        for (String id : List.of(A, B, C, T, U)) {
            report(a, id, withProvider(), null);
        }
        for (String id : List.of(A, B, C, T, U)) {
            assertTrue(admitted(id), id);
        }
        acquire(a, history, 3);
        crash(T);
        crash(U);
        forget(a, T);
        forget(a, U);
        acquire(a, history, 2);
        voters.down.add(C);
        acquire(a, history, 10);
        voters.down.remove(C);
        long issued = history.maxValue();
        assertEquals(15, issued);
        assertTrue(voters.states.get(C).ceiling() < issued, "C ficou para trás");

        Set<String> legacy = new HashSet<>(StorageCapabilities.ALL);
        legacy.remove(StorageCapabilities.WRITER_EPOCH_ACQUIRE);
        for (String id : List.of(A, B, C)) {
            StorageNodeStatus erased = catalog.nodeStatusLocal(id).orElseThrow()
                    .withWriterEpochVoterSince(null).withWriterEpochCeiling(null);
            catalog.putNodeStatus(erased);
        }
        for (String id : List.of(A, B)) {
            put(id, legacy, null, null);
        }
        for (String id : List.of(T, U)) {
            restart(id, voters.states.get(id).ceiling());
            put(id, withProvider(), null, voters.states.get(id).ceiling());
        }
        return issued;
    }

    /** Grava o status direto no catálogo, sem o handler (líder de outra versão ou caminho antigo do reporter). */
    private void put(String nodeId, Set<String> capabilities, Long voterSince, Long ceiling) {
        StorageNodeStatus status = new NodeStatusReport(nodeId, 0, 0, 0, 1_000L, DistributionMode.COUNT, 1.0, 0,
                capabilities, null, 0, 0, null, ceiling).mergeInto(Optional.empty());
        catalog.putNodeStatus(status.withWriterEpochVoterSince(voterSince));
    }

    private void report(Node leader, String nodeId, Set<String> capabilities, Long ceiling) {
        AdminNodeStatusResponse response = (AdminNodeStatusResponse) leader.handler().handle(
                Commands.NODE_STATUS_REPORT, new NodeStatusReport(nodeId, 0, 0, 0, 1_000L, DistributionMode.COUNT,
                        1.0, 0, capabilities, null, 0, 0, null, ceiling), NodeId.of(nodeId));
        assertEquals(SeriesStatus.OK, response.status(), response.message());
    }

    private boolean admitted(String nodeId) {
        return catalog.nodeStatusLocal(nodeId).map(StorageNodeStatus::writerEpochVoter).orElse(false);
    }

    private static Set<String> withProvider() {
        Set<String> capabilities = new HashSet<>(StorageCapabilities.ALL);
        capabilities.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        return capabilities;
    }

    /** Roda {@code action} capturando os registros de log de {@code source}. */
    static List<LogRecord> capture(Class<?> source, Runnable action) {
        Logger logger = Logger.getLogger(source.getName());
        List<LogRecord> records = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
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
        return records;
    }

    static String messages(List<LogRecord> records) {
        return String.join("\n", records.stream().map(log -> log.getLevel() + " " + log.getMessage()).toList());
    }
}
