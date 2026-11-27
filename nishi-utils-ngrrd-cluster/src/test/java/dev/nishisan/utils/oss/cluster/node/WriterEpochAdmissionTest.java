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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.LogRecord;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Admissão de votantes do registrador de época pelo líder (8.16.0, A1, A4, F3 e F4). */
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
        List<LogRecord> logs = WriterEpochFirstAdmissionTest.capture(NodeStatusReport.class,
                () -> report(leader, B, withProvider(), restored.ceiling()));

        assertTrue(logs.stream().anyMatch(log -> log.getLevel() == Level.SEVERE
                && log.getMessage().startsWith("NGRRD_WRITER_EPOCH_CEILING_REGRESSED node=" + B)
                && log.getMessage().contains("motivo=volumeRestaurado")), WriterEpochFirstAdmissionTest.messages(logs));
        assertTrue(admitted(B), "readmitido na mesma rodada de report");
        assertTrue(restored.ceiling() >= history.maxValue(), "a readmissão propaga o teto da maioria");
        crash(C);
        restart(T, voters.states.get(T).ceiling());
        acquire(leader, history, 10);
        history.assertLinearizable();
    }

    @Test
    void tetoQueCaiPorReparoDeBootstrapRebaixaComWarningSemSevere() {
        WriterEpochFixtures.History history = new WriterEpochFixtures.History();
        Node leader = leader(A);
        for (String id : List.of(A, B, C)) {
            report(leader, id, withProvider(), null);
        }
        acquire(leader, history, 5);
        // B aceita um PROMISE que a maioria não aceitou e reporta o teto mais alto.
        long majorityCeiling = voters.states.get(A).ceiling();
        voters.states.get(B).promise(majorityCeiling + 1, majorityCeiling + 50);
        report(leader, B, withProvider(), voters.states.get(B).ceiling());

        // O arquivo de B se corrompe; o bootstrap pelo quórum o repara com o teto da maioria, abaixo do último.
        WriterEpochState repaired = WriterEpochFixtures.memoryState(WriterEpochState.Kind.READY, majorityCeiling);
        voters.states.put(B, repaired);
        Set<String> capabilities = withProvider();
        capabilities.add(StorageCapabilities.WRITER_EPOCH_REPAIRED);
        List<LogRecord> logs = WriterEpochFirstAdmissionTest.capture(NodeStatusReport.class,
                () -> report(leader, B, capabilities, repaired.ceiling()));

        assertTrue(logs.stream().anyMatch(log -> log.getLevel() == Level.WARNING
                && log.getMessage().startsWith("NGRRD_WRITER_EPOCH_CEILING_REGRESSED node=" + B)
                && log.getMessage().contains("motivo=reparoPorBootstrap")), WriterEpochFirstAdmissionTest.messages(logs));
        assertTrue(logs.stream().noneMatch(log -> log.getLevel() == Level.SEVERE),
                WriterEpochFirstAdmissionTest.messages(logs));
        assertTrue(admitted(B), "rebaixado e readmitido na mesma rodada de report");
        acquire(leader, history, 5);
        history.assertLinearizable();
    }

    @Test
    void falhaInesperadaNaAdmissaoNaoQuebraOReportETentaDeNovoNoProximo() {
        AtomicBoolean failing = new AtomicBoolean(true);
        Node leader = leader(A, () -> true, FROZEN, membership -> failingCandidate(membership, failing));

        report(leader, A, withProvider(), 0L);

        assertTrue(catalog.nodeStatusLocal(A).isPresent(), "o report foi mesclado");
        assertFalse(admitted(A), "admissão adiada");
        failing.set(false);
        report(leader, A, withProvider(), 0L);
        assertTrue(admitted(A), "admitido no report seguinte");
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

    /**
     * Membership que falha com {@link IllegalStateException} em {@code candidate} enquanto {@code failing}: uma
     * falha inesperada no meio da admissão (como a gravação do status no catálogo).
     */
    private static WriterEpochAllocator.Membership failingCandidate(WriterEpochAllocator.Membership delegate,
            AtomicBoolean failing) {
        return (WriterEpochAllocator.Membership) Proxy.newProxyInstance(
                WriterEpochAllocator.Membership.class.getClassLoader(),
                new Class<?>[] {WriterEpochAllocator.Membership.class}, (proxy, method, args) -> {
                    if (failing.get() && method.getName().equals("candidate")) {
                        throw new IllegalStateException("falha simulada na admissão");
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
