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
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeLeader;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeNodes;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.Gate;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.LeaderAnswer;
import dev.nishisan.utils.oss.cluster.client.WriteDispatcher.FencingAnswer;
import dev.nishisan.utils.oss.cluster.client.WriteDispatcher.OwnerRoundTiming;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.A;
import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.B;
import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.placement;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Escritas pendentes num nó que não responde: rodadas de consulta ao líder, movimento com e sem lote em voo, volta
 * atrás do líder, spill e fechamento. Em todos os casos, sem perda, sem repetição e na ordem.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class WriteDispatcherUnreachableOwnerTest {

    private static final Duration AWAIT = Duration.ofSeconds(30);
    private static final String X = "series-x";
    private static final String Y = "series-y";
    private static final String GENERATION = "g";
    private static final String MOVED = "NGRRD_CLIENT_OWNER_MOVED";
    private static final String MOVE_REFUSED = "NGRRD_CLIENT_OWNER_MOVE_REFUSED";
    private static final RetryPolicy RETRY =
            new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40));
    /** Rodadas a cada 50 ms, sem atraso na primeira; o episódio abre na segunda falha seguida. */
    private static final OwnerRoundTiming FAST = new OwnerRoundTiming(0L, 0L, 50L, 200L, 300L);
    /** Só o fechamento ou um estouro de prazo abrem o episódio. */
    private static final OwnerRoundTiming NEVER_BY_COUNT =
            new OwnerRoundTiming(600_000L, 600_000L, 50L, 200L, 300L);

    @TempDir
    Path tempDir;

    private final FakeNodes nodes = new FakeNodes();
    private final FakeLeader leader = new FakeLeader();
    private final MoveLogs logs = new MoveLogs();
    private WriteDispatcher dispatcher;

    @BeforeEach
    void setUp() {
        logs.logger.addHandler(logs);
    }

    @AfterEach
    void tearDown() {
        logs.logger.removeHandler(logs);
        if (dispatcher != null) {
            long orderViolations = dispatcher.spillOrderViolations();
            long ceilingViolations = dispatcher.spillCeilingViolations();
            dispatcher.close(Duration.ofSeconds(1));
            assertEquals(0L, orderViolations, "invariante de ordem do spill violado");
            assertEquals(0L, ceilingViolations, "uso do spill acima do teto");
        }
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, BufferFullPolicy policy,
            WriteFailureReporting reporting, RetryPolicy retry, Function<String, Boolean> reopener, long spillMaxBytes) {
        RecordingClusterRpc rpc = new RecordingClusterRpc(NodeId.of("client-under-test"));
        rpc.respondByTarget(nodes::respond);
        WriteDispatcher.SpillSettings spill = policy != BufferFullPolicy.SPILL ? null
                : new WriteDispatcher.SpillSettings(tempDir.resolve("spill"), spillMaxBytes, 1L << 30,
                        Duration.ofMinutes(15), SpillSizing.REAL_DISK);
        dispatcher = new WriteDispatcher(rpc, leader, retry, batch, Duration.ofMillis(10),
                new BufferLimit.Samples(capacity), policy, Duration.ofSeconds(20), reopener, (key, owner) -> { },
                Clock.systemUTC(), null, null, reporting, 4, spill);
        dispatcher.ownerRoundTimingForTest(FAST);
        return dispatcher;
    }

    private WriteDispatcher newDispatcher(long capacity, int batch, BufferFullPolicy policy) {
        return newDispatcher(capacity, batch, policy, WriteFailureReporting.BARRIER, RETRY, key -> true, 64L << 20);
    }

    private WriteDispatcher newDispatcher() {
        return newDispatcher(1_000, 100, BufferFullPolicy.BLOCK);
    }

    private void open(String... keys) {
        for (String key : keys) {
            dispatcher.beginGeneration(key, GENERATION, A);
        }
    }

    private void write(String key, long fromTs, long toTsInclusive) {
        for (long ts = fromTs; ts <= toTsInclusive; ts++) {
            dispatcher.enqueue(A, new SeriesWrite(key, "in", ts, ts, GENERATION));
        }
    }

    private static List<Long> range(long from, long toInclusive) {
        return LongStream.rangeClosed(from, toInclusive).boxed().toList();
    }

    private void awaitDelivered(String node, String key, long from, long toInclusive) {
        List<Long> expected = range(from, toInclusive);
        Await.untilTrue(key + " " + from + ".." + toInclusive + " em " + node, AWAIT,
                () -> nodes.delivered(node, key).size() >= expected.size());
        assertEquals(expected, nodes.delivered(node, key));
    }

    /** Espera mais {@code count} consultas completas ao líder, com a regra corrente. */
    private void awaitMoreLookups(int count) {
        // A consulta em andamento pode ter lido a regra anterior: só as seguintes contam.
        int target = leader.lookups.get() + count + 1;
        Await.untilTrue("mais " + count + " consultas ao líder", AWAIT, () -> leader.lookups.get() >= target);
    }

    private void leaderFails() {
        leader.rule = key -> {
            throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
        };
    }

    /** X com um lote em voo em A ({@code ts=1}) e mais duas amostras no buffer, com A já inalcançável. */
    private Gate unreachableWithBatchInFlight() throws InterruptedException {
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        open(X);
        Gate gate = nodes.holdNext(A);
        write(X, 1, 1);
        gate.awaitEntered();
        gate.open();
        Await.untilTrue("A inalcançável", AWAIT, () -> dispatcher.reachability().unreachable(A));
        Gate held = nodes.holdNext(A);
        held.awaitEntered();
        write(X, 2, 3);
        return held;
    }

    // ------------------------------------------------------------------ movimento, com e sem lote em voo

    @Test
    void serieDeNoInalcancavelSegueParaODonoInformadoPeloLider() {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X, Y);
        write(X, 1, 50);
        write(Y, 1, 50);

        awaitDelivered(B, X, 1, 50);
        awaitDelivered(B, Y, 1, 50);
        dispatcher.flushAllSync();
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(100L, dispatcher.samplesSent());
    }

    @Test
    void estouroDePrazoAbreOEpisodioNaPrimeiraFalha() {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(new OwnerRoundTiming(600_000L, 0L, 50L, 200L, 300L));
        nodes.down.put(A, ErrorCode.TIMEOUT);
        leader.owner(B);
        open(X);
        write(X, 1, 3);

        awaitDelivered(B, X, 1, 3);
    }

    @Test
    void falhaCurtaSemEstouroDePrazoNaoConsultaOLider() {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(NEVER_BY_COUNT);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X);
        write(X, 1, 3);
        Await.untilTrue("várias falhas em A", AWAIT, () -> nodes.calls(A) >= 10);
        assertEquals(0, leader.lookups.get());

        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 3);
        assertTrue(nodes.delivered(B, X).isEmpty());
    }

    @Test
    void movimentoComLoteEmVooEsperaAFalhaEMantemAOrdem() throws Exception {
        newDispatcher();
        Gate held = unreachableWithBatchInFlight();
        leader.owner(B);
        Await.untilTrue("movimento anotado", AWAIT, () -> B.equals(dispatcher.notedOwner(A, X)));
        awaitMoreLookups(2);
        assertTrue(nodes.delivered(B, X).isEmpty(), "com o lote em voo, nada sai do lugar");
        assertEquals(0L, logs.series(MOVED), "anotado ainda não é movimento");

        held.open();
        awaitDelivered(B, X, 1, 3);
        Await.untilTrue("movimento efetivo no log", AWAIT, () -> logs.series(MOVED) == 1L);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @ParameterizedTest
    @EnumSource(value = SeriesStatus.class, names = {"OK", "MIGRATING", "NOT_OPEN"})
    void movimentoAnotadoEDescartadoSeONoResponde(SeriesStatus answer) throws Exception {
        newDispatcher();
        Gate held = unreachableWithBatchInFlight();
        leader.owner(B);
        awaitMoreLookups(2);
        // Com o movimento já anotado, nenhuma resposta nova: só a anotação poderia levar a série para B.
        leaderFails();
        awaitMoreLookups(1);

        nodes.script(A, X, answer);
        nodes.down.remove(A);
        held.open();

        awaitDelivered(A, X, 1, 3);
        write(X, 4, 6);
        awaitDelivered(A, X, 1, 6);
        assertTrue(nodes.delivered(B, X).isEmpty(), "vale a resposta de A");
        assertFalse(dispatcher.reachability().unreachable(A));
    }

    @Test
    void donoDescobertoPorLeituraComLoteEmVooSoMoveDepoisDaFalha() throws Exception {
        newDispatcher();
        leaderFails();
        Gate held = unreachableWithBatchInFlight();
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        assertEquals(B, dispatcher.notedOwner(A, X));
        assertTrue(nodes.delivered(B, X).isEmpty(), "com o lote em voo, nada sai do lugar");

        held.open();
        awaitDelivered(B, X, 1, 3);
    }

    /** O lote preso em A torna visível o que cada aviso decidiu: o movimento fica anotado, ou não. */
    @Test
    void openAceitoEmOutroNoLevaAsEscritasPendentes() throws Exception {
        newDispatcher();
        leaderFails();
        Gate held = unreachableWithBatchInFlight();
        OwnerReachability reachability = dispatcher.reachability();
        long ask = reachability.nextAsk();
        reachability.opened(X, "outra-geracao", B, ask);
        assertNull(dispatcher.notedOwner(A, X), "outra geração não move");
        reachability.leaderConfirmed(X, "outra-geracao", B, ask);
        assertNull(dispatcher.notedOwner(A, X), "nem com a palavra do líder");

        reachability.opened(X, GENERATION, B, ask);
        assertEquals(B, dispatcher.notedOwner(A, X));
        held.open();
        awaitDelivered(B, X, 1, 3);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void respostaNulaOuFalhaInesperadaNoEnvioDevolveOLote(boolean nullReply) {
        newDispatcher(1_000, 2, BufferFullPolicy.BLOCK);
        nodes.broken.put(A, nullReply ? FakeNodes.NULL_REPLY : new IllegalStateException("simulado"));
        leader.owner(A);
        open(X);
        write(X, 1, 7);
        Await.untilTrue("várias falhas em A", AWAIT, () -> nodes.calls(A) >= 5);
        assertEquals(0L, dispatcher.samplesFailed());

        leader.owner(B);
        awaitDelivered(B, X, 1, 7);
        dispatcher.flushAllSync();
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(7L, dispatcher.samplesSent());
    }

    // ------------------------------------------------------------------ o líder volta atrás

    @Test
    void liderVoltaAtrasComASerieForaDeVoo() {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X);
        write(X, 1, 5);
        Await.untilTrue("série em B, que também não responde", AWAIT, () -> dispatcher.reachability().unreachable(B));

        leader.owner(A);
        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 5);
        write(X, 6, 8);
        awaitDelivered(A, X, 1, 8);
        assertTrue(nodes.delivered(B, X).isEmpty());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void liderVoltaAtrasComLoteEmVooNoDonoNovo() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X);
        write(X, 1, 1);
        Await.untilTrue("série em B, que também não responde", AWAIT, () -> dispatcher.reachability().unreachable(B));
        Gate held = nodes.holdNext(B);
        held.awaitEntered();
        write(X, 2, 3);

        leader.owner(A);
        nodes.down.remove(A);
        Await.untilTrue("volta anotada", AWAIT, () -> A.equals(dispatcher.notedOwner(B, X)));
        assertTrue(nodes.delivered(A, X).isEmpty(), "com o lote em voo em B, nada sai do lugar");

        held.open();
        awaitDelivered(A, X, 1, 3);
        assertTrue(nodes.delivered(B, X).isEmpty());
    }

    @Test
    void movimentoAnotadoECanceladoPelaRespostaMaisNovaComODonoAtual() throws Exception {
        newDispatcher();
        leaderFails();
        Gate held = unreachableWithBatchInFlight();
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        reachability.leaderConfirmed(X, GENERATION, A, reachability.nextAsk());

        int callsBefore = nodes.calls(A);
        held.open();
        Await.untilTrue("X segue tentando em A", AWAIT, () -> nodes.calls(A) >= callsBefore + 3);
        assertTrue(nodes.delivered(B, X).isEmpty(), "a resposta mais nova cancelou o movimento");
        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 3);
    }

    /** A resposta mais nova não tem dono ativo, vinda do handle ou de uma rodada: não move, mas cancela o anotado. */
    @ParameterizedTest
    @CsvSource({"MIGRATING, false", "ABSENT, false", "MIGRATING, true", "ABSENT, true"})
    void movimentoAnotadoECanceladoPelaRespostaMaisNovaSemDonoAtivo(NoMove answer, boolean byRound) throws Exception {
        newDispatcher();
        leaderFails();
        Gate held = unreachableWithBatchInFlight();
        boolean migrating = answer == NoMove.MIGRATING;
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        assertEquals(B, dispatcher.notedOwner(A, X));
        if (byRound) {
            leader.rule = key -> migrating ? placement(A, PlacementState.MIGRATING) : null;
            awaitMoreLookups(2);
        } else {
            reachability.leaderWithoutOwner(X, GENERATION, reachability.nextAsk());
        }

        int callsBefore = nodes.calls(A);
        held.open();
        Await.untilTrue("X segue tentando em A", AWAIT, () -> nodes.calls(A) >= callsBefore + 3);
        assertTrue(nodes.delivered(B, X).isEmpty(), "a resposta mais nova cancelou o movimento");
        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 3);
    }

    /**
     * A página sobre A está presa quando um handle leva X para B, com a resposta de uma consulta anterior. A da página é
     * mais nova e diz A: vale contra o dono atual, que já é B, e não contra o nó perguntado.
     */
    @Test
    void respostaDaPaginaValeContraODonoAtualDaRota() throws Exception {
        newDispatcher();
        OwnerReachability reachability = dispatcher.reachability();
        long older = reachability.nextAsk();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        Gate page = leader.holdNext();
        open(X);
        write(X, 1, 3);
        page.awaitEntered();
        Gate atB = nodes.holdNext(B);
        reachability.leaderConfirmed(X, GENERATION, B, older);
        atB.awaitEntered();

        page.open();
        Await.untilTrue("volta a A anotada", AWAIT, () -> A.equals(dispatcher.notedOwner(B, X)));
        nodes.down.remove(A);
        atB.open();
        awaitDelivered(A, X, 1, 3);
        assertTrue(nodes.delivered(B, X).isEmpty());
    }

    /** Duas consultas sobrepostas, respondidas fora de ordem, com a série fora de voo e com lote em voo. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void respostaAntigaNaoSobrepoeAMaisNova(boolean inFlight) throws Exception {
        newDispatcher();
        leaderFails();
        Gate held = null;
        if (inFlight) {
            held = unreachableWithBatchInFlight();
        } else {
            // Sem envio possível: a série fica pronta em A, com o nó em backoff.
            nodes.down.put(A, ErrorCode.REMOTE_ERROR);
            open(X);
            write(X, 1, 3);
        }
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        OwnerReachability reachability = dispatcher.reachability();
        long older = reachability.nextAsk();
        long newer = reachability.nextAsk();
        reachability.leaderConfirmed(X, GENERATION, B, newer);
        reachability.leaderConfirmed(X, GENERATION, A, older);
        if (held != null) {
            held.open();
        }
        // A consulta antiga apontava A: se valesse, a série ficaria (ou voltaria) lá.
        Await.untilTrue("X tentando em B", AWAIT, () -> nodes.calls(B) >= 2);
        nodes.down.remove(A);
        nodes.down.remove(B);
        awaitDelivered(B, X, 1, 3);
        assertTrue(nodes.delivered(A, X).isEmpty());
    }

    /** A consulta de desempate de uma dica contraditória demora, e um handle traz antes a resposta de uma mais nova. */
    @Test
    void respostaAntigaDoDesempateNaoSobrepoeAMaisNova() throws Exception {
        String c = "storage-c";
        newDispatcher();
        nodes.script(A, X, SeriesStatus.WRONG_OWNER);
        nodes.hint.put(A, A);
        leader.owner(c);
        Gate tieBreak = leader.holdNext();
        open(X);
        write(X, 1, 1);
        tieBreak.awaitEntered();
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, A, reachability.nextAsk());

        tieBreak.open();
        awaitDelivered(A, X, 1, 1);
        assertEquals(0, nodes.calls(c));
    }

    @Test
    void idaEVoltaComSpillMantemContagemEOrdem() {
        newDispatcher(20, 5, BufferFullPolicy.SPILL);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        open(X, Y);
        for (long ts = 1; ts <= 150; ts++) {
            write(X, ts, ts);
            write(Y, ts, ts);
        }
        for (int trip = 0; trip < 3; trip++) {
            leader.owner(B);
            int inB = nodes.calls(B);
            Await.untilTrue("ida a B", AWAIT, () -> nodes.calls(B) > inB);
            write(X, 151 + trip * 10L, 160 + trip * 10L);
            Await.untilTrue("B inalcançável", AWAIT, () -> dispatcher.reachability().unreachable(B));
            leader.owner(A);
            int inA = nodes.calls(A);
            Await.untilTrue("volta a A", AWAIT, () -> nodes.calls(A) > inA);
        }
        leader.owner(B);
        nodes.down.remove(B);
        awaitDelivered(B, X, 1, 180);
        awaitDelivered(B, Y, 1, 150);
        dispatcher.flushAllSync();
        assertEquals(0L, dispatcher.samplesFailed());
        assertEquals(330L, dispatcher.samplesSent());
        assertTrue(nodes.delivered(A, X).isEmpty());
    }

    /** O ritmo das rodadas limita a ida e volta: um líder que alterna a cada resposta não gera um laço rápido. */
    @Test
    void liderAlternandoNaoGeraLacoRapido() throws Exception {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(new OwnerRoundTiming(0L, 0L, 400L, 800L, 800L));
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        AtomicInteger answers = new AtomicInteger();
        leader.rule = key -> placement(answers.getAndIncrement() % 2 == 0 ? B : A, PlacementState.ACTIVE);
        open(X);
        write(X, 1, 5);
        Thread.sleep(2_000L);
        int lookups = leader.lookups.get();
        // Cada nó tem o próprio episódio, e as rodadas de um mesmo nó ficam a pelo menos 400 ms uma da outra.
        assertTrue(lookups >= 2 && lookups <= 20, "consultas em 2 s: " + lookups);

        leader.owner(B);
        nodes.down.remove(B);
        Await.untilTrue("entregue uma vez", AWAIT, () -> nodes.delivered(B, X).size() == 5);
        assertEquals(range(1, 5), nodes.delivered(B, X));
    }

    /** Dica de nó, e não do líder: B recém-promovido, com a réplica atrasada, aponta A. A série não volta. */
    @Test
    void dicaDeReplicaAtrasadaDoDonoNovoNaoLevaASerieDeVolta() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        nodes.hint.put(B, A);
        nodes.script(B, X, SeriesStatus.WRONG_OWNER, SeriesStatus.WRONG_OWNER, SeriesStatus.WRONG_OWNER);
        Gate atB = nodes.holdNext(B);
        open(X);
        write(X, 1, 3);
        atB.awaitEntered();
        int callsToA = nodes.calls(A);
        atB.open();

        awaitDelivered(B, X, 1, 3);
        assertEquals(callsToA, nodes.calls(A), "a série não voltou a A");
        assertTrue(dispatcher.ownerLookups() >= 1, "a dica contraditória é conferida no líder");
    }

    /**
     * Como o anterior, com o líder fora do ar em cada consulta: vale o dono que ele já confirmou, e não a dica. Também
     * se chegar atrasada a resposta sem dono de uma consulta anterior à que o confirmou.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void comOLiderForaADicaDeReplicaNaoVenceODonoConfirmado(boolean staleAnswer) throws Exception {
        newDispatcher();
        long older = dispatcher.reachability().nextAsk();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        nodes.hint.put(B, A);
        nodes.script(B, X, SeriesStatus.WRONG_OWNER, SeriesStatus.WRONG_OWNER, SeriesStatus.WRONG_OWNER);
        Gate atB = nodes.holdNext(B);
        open(X);
        write(X, 1, 3);
        atB.awaitEntered();
        leaderFails();
        if (staleAnswer) {
            dispatcher.reachability().leaderWithoutOwner(X, GENERATION, older);
        }
        int callsToA = nodes.calls(A);
        long lookups = dispatcher.ownerLookups();
        atB.open();

        awaitDelivered(B, X, 1, 3);
        assertEquals(callsToA, nodes.calls(A), "a série não voltou a A");
        assertTrue(dispatcher.ownerLookups() >= lookups + 3, "cada contradição consulta de novo");
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Aqui a dica estava certa: o líder moveu a série para A, e só se sabe disso quando ele volta a responder. */
    @Test
    void comOLiderDeVoltaASerieSegueParaODonoQueEleMoveu() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        nodes.hint.put(B, A);
        SeriesStatus[] refusals = new SeriesStatus[10_000];
        Arrays.fill(refusals, SeriesStatus.WRONG_OWNER);
        nodes.script(B, X, refusals);
        Gate atB = nodes.holdNext(B);
        open(X);
        write(X, 1, 3);
        atB.awaitEntered();
        leaderFails();
        nodes.down.remove(A);
        long lookups = dispatcher.ownerLookups();
        atB.open();
        Await.untilTrue("consultas repetidas sem resposta", AWAIT, () -> dispatcher.ownerLookups() >= lookups + 3);
        assertTrue(nodes.delivered(A, X).isEmpty(), "sem a palavra do líder, a série fica em B");

        leader.owner(A);
        awaitDelivered(A, X, 1, 3);
        assertTrue(nodes.delivered(B, X).isEmpty());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * O líder confirma A, a série migra e vira para B, e o líder cai: a dica de B dada por A, que foi a origem, vale.
     * A migração aparece na resposta do líder a uma segunda consulta ou na resposta do próprio nó.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void origemQueMigrouNaoPrendeASerieComOLiderFora(boolean migratingByNode) {
        newDispatcher();
        nodes.hint.put(A, A);
        nodes.script(A, X, SeriesStatus.WRONG_OWNER,
                migratingByNode ? SeriesStatus.MIGRATING : SeriesStatus.WRONG_OWNER, SeriesStatus.WRONG_OWNER);
        AtomicInteger answers = new AtomicInteger();
        leader.rule = key -> {
            int answer = answers.incrementAndGet();
            if (answer > (migratingByNode ? 1 : 2)) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
            }
            if (migratingByNode || answer == 2) {
                // A próxima resposta de A já é a de depois da virada.
                nodes.hint.put(A, B);
            }
            return placement(A, answer == 1 ? PlacementState.ACTIVE : PlacementState.MIGRATING);
        };
        open(X);
        write(X, 1, 3);

        Await.untilTrue("entregue", AWAIT, () -> dispatcher.samplesSent() == 3L);
        assertEquals(range(1, 3), nodes.delivered(B, X));
        assertTrue(nodes.delivered(A, X).isEmpty(), "com A fixado, a dica dele seria tomada por contraditória");
    }

    // ------------------------------------------------------------------ reabertura em curso (M2)

    @Test
    void serieComReaberturaPresaNoNoAntigoTambemSegue() throws Exception {
        CountDownLatch reopens = new CountDownLatch(4);
        Gate stuck = new Gate();
        newDispatcher(1_000, 100, BufferFullPolicy.BLOCK, WriteFailureReporting.BARRIER, RETRY, key -> {
            reopens.countDown();
            stuck.pass();
            return false;
        }, 0L);
        List<String> keys = IntStream.range(0, 4).mapToObj(i -> "stuck-" + i).toList();
        for (String key : keys) {
            nodes.script(A, key, SeriesStatus.NOT_OPEN);
            open(key);
            write(key, 1, 2);
        }
        assertTrue(reopens.await(30, TimeUnit.SECONDS), "as quatro reaberturas ocupam o pool");
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        // Uma quinta série, sem reabertura, faz A falhar e abre o episódio.
        open(X);
        write(X, 1, 2);

        awaitDelivered(B, X, 1, 2);
        for (String key : keys) {
            Await.untilTrue(key + " em B com a reabertura ainda presa", AWAIT,
                    () -> !nodes.delivered(B, key).isEmpty());
        }
        stuck.open();
        for (String key : keys) {
            write(key, 3, 4);
            Await.untilTrue(key + " completa", AWAIT, () -> nodes.delivered(B, key).contains(4L));
            assertEquals(range(1, 4), nodes.delivered(B, key));
        }
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** A série saiu de A com a reabertura em curso e voltou: o fim atrasado da reabertura não a pausa de novo. */
    @Test
    void fimAtrasadoDaReaberturaNaoMexeNaSerieQueSaiuEVoltou() throws Exception {
        Gate stuck = new Gate();
        CountDownLatch finished = new CountDownLatch(1);
        // Backoff longo: uma pausa indevida seguraria a série por muito mais do que o prazo do teste.
        newDispatcher(1_000, 1, BufferFullPolicy.BLOCK, WriteFailureReporting.BARRIER,
                new RetryPolicy(Duration.ofSeconds(60), Duration.ofSeconds(25), Duration.ofSeconds(25)), key -> {
                    stuck.pass();
                    finished.countDown();
                    return false;
                }, 0L);
        nodes.script(A, X, SeriesStatus.NOT_OPEN);
        open(X);
        write(X, 1, 1);
        stuck.awaitEntered();
        // A reabertura começa com a resposta do lote ainda sendo aplicada: um movimento anotado aí seria descartado.
        Await.untilTrue("resposta de A aplicada", AWAIT, () -> !dispatcher.batchInFlight(A));
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        awaitDelivered(B, X, 1, 1);
        // Pelo mesmo motivo: a resposta de B ainda pode estar sendo aplicada.
        Await.untilTrue("resposta de B aplicada", AWAIT, () -> !dispatcher.batchInFlight(B));
        reachability.leaderConfirmed(X, GENERATION, A, reachability.nextAsk());

        Gate held = nodes.holdNext(A);
        write(X, 2, 2);
        held.awaitEntered();
        write(X, 3, 3);
        stuck.open();
        assertTrue(finished.await(30, TimeUnit.SECONDS));
        Await.untilTrue("fim da reabertura aplicado", AWAIT, () -> dispatcher.activeReopens() == 0);
        held.open();
        Await.untilTrue("X segue em A sem a pausa da reabertura antiga", Duration.ofSeconds(8),
                () -> nodes.delivered(A, X).size() == 2);
        assertEquals(range(2, 3), nodes.delivered(A, X));
    }

    // ------------------------------------------------------------------ o que conta como pendência (M4)

    @Test
    void serieSoNoSpillDoNoForaDoArTambemSegue() throws Exception {
        newDispatcher(10, 5, BufferFullPolicy.SPILL);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.rule = key -> placement(key.equals(X) ? B : A, PlacementState.ACTIVE);
        open(X, Y);
        // Y enche a memória de A; X só entra no spill.
        write(Y, 1, 40);
        write(X, 1, 60);
        write(Y, 41, 60);

        awaitDelivered(B, X, 1, 60);
        assertTrue(nodes.delivered(B, Y).isEmpty());
        nodes.down.remove(A);
        awaitDelivered(A, Y, 1, 60);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void escritorEsperandoVagaSemAmostraNoNoTambemSegue() throws Exception {
        newDispatcher(4, 2, BufferFullPolicy.BLOCK);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X, Y);
        write(Y, 1, 1);
        Await.untilTrue("A inalcançável", AWAIT, () -> dispatcher.reachability().unreachable(A));
        // Com o lote de Y preso, nenhuma vaga abre em A: a memória fica cheia só de Y, e X nunca entra nela.
        Gate held = nodes.holdNext(A);
        held.awaitEntered();
        write(Y, 2, 5);
        Thread writer = Thread.ofPlatform().daemon().start(() -> write(X, 1, 20));
        awaitMoreLookups(2);
        assertFalse(dispatcher.hasPendingWrites(X), "nenhuma amostra de X admitida: ela só existe no escritor");

        leader.rule = key -> placement(key.equals(X) ? B : A, PlacementState.ACTIVE);
        awaitDelivered(B, X, 1, 20);
        writer.join(AWAIT.toMillis());
        assertFalse(writer.isAlive());
        assertTrue(nodes.delivered(B, Y).isEmpty());
        nodes.down.remove(A);
        held.open();
        awaitDelivered(A, Y, 1, 5);
    }

    @Test
    void escritorBloqueadoComASerieInteiraMudandoDeDonoTermina() throws Exception {
        newDispatcher(4, 2, BufferFullPolicy.BLOCK);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X);
        Thread writer = Thread.ofPlatform().daemon().start(() -> write(X, 1, 500));
        Await.untilTrue("memória de A cheia", AWAIT, () -> dispatcher.bufferedSamples().getOrDefault(A, 0L) >= 4L);
        leader.owner(B);

        writer.join(AWAIT.toMillis());
        assertFalse(writer.isAlive());
        awaitDelivered(B, X, 1, 500);
    }

    /** O nó sai de vez com o spill cheio, e o dono novo cai no meio da passagem. */
    @Test
    void spillCheioDeNoQueSaiuDeVezPassaParaODonoNovoMesmoQueEleCaia() throws Exception {
        newDispatcher(10, 5, BufferFullPolicy.SPILL, WriteFailureReporting.BARRIER, RETRY, key -> true, 32L * 1024L);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X, Y);
        Thread writer = Thread.ofPlatform().daemon().start(() -> {
            for (long ts = 1; ts <= 1_500; ts++) {
                write(X, ts, ts);
                write(Y, ts, ts);
            }
        });
        Await.untilTrue("spill cheio", AWAIT, () -> {
            var metrics = dispatcher.bufferMetrics().get(A);
            return metrics != null && metrics.spillFullEpisodes() >= 1;
        });
        // Preso no primeiro lote que chega a B: ele cai com a passagem garantidamente pela metade.
        Gate atB = nodes.holdNext(B);
        leader.owner(B);
        atB.awaitEntered();
        nodes.down.put(B, ErrorCode.REMOTE_ERROR);
        atB.open();
        Await.untilTrue("B inalcançável", AWAIT, () -> dispatcher.reachability().unreachable(B));
        nodes.down.remove(B);

        writer.join(60_000L);
        assertFalse(writer.isAlive());
        awaitDelivered(B, X, 1, 1_500);
        awaitDelivered(B, Y, 1, 1_500);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    // ------------------------------------------------------------------ fechamento (M5)

    @Test
    void fechamentoConsultaNaPrimeiraFalhaELevaTudoAoDonoNovo() {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(NEVER_BY_COUNT);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X, Y);
        write(X, 1, 30);
        write(Y, 1, 30);
        Await.untilTrue("A já falhou", AWAIT, () -> nodes.calls(A) >= 1);

        long startedAt = System.nanoTime();
        dispatcher.beginClosing(Duration.ofSeconds(20));
        // O flush de cada handle espera antes de o dispatcher fechar.
        dispatcher.flushSeriesSync(X, A, Duration.ofSeconds(20));
        dispatcher.flushSeriesSync(Y, A, Duration.ofSeconds(20));
        dispatcher.close(Duration.ofSeconds(20));

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        assertTrue(elapsedMs < 10_000L, "fechou em " + elapsedMs + " ms");
        assertEquals(range(1, 30), nodes.delivered(B, X));
        assertEquals(range(1, 30), nodes.delivered(B, Y));
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /**
     * O nó já falhou e o envio seguinte está preso: o sinal de fechamento consulta o líder na hora, sem esperar outra
     * falha, e a série fora do lote em voo segue logo.
     */
    @Test
    void sinalDeFechamentoConsultaSemEsperarOutraFalha() throws Exception {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(NEVER_BY_COUNT);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X, Y);
        write(X, 1, 1);
        // A segunda chamada só sai depois de a falha da primeira ter sido contada.
        Await.untilTrue("A já falhou", AWAIT, () -> nodes.calls(A) >= 2);
        Gate held = nodes.holdNext(A);
        held.awaitEntered();
        write(Y, 1, 3);
        assertEquals(0, leader.lookups.get());

        dispatcher.beginClosing(Duration.ofSeconds(60));

        awaitDelivered(B, Y, 1, 3);
        assertTrue(nodes.delivered(B, X).isEmpty(), "com o lote em voo, nada sai do lugar");
        held.open();
        awaitDelivered(B, X, 1, 1);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Sem o sinal antecipado do cliente, o próprio fechamento do dispatcher abre o episódio na primeira falha. */
    @Test
    void fechamentoDiretoDoDispatcherTambemConsulta() {
        newDispatcher();
        dispatcher.ownerRoundTimingForTest(NEVER_BY_COUNT);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X);
        write(X, 1, 30);
        Await.untilTrue("A já falhou", AWAIT, () -> nodes.calls(A) >= 1);

        dispatcher.close(Duration.ofSeconds(10));

        assertEquals(range(1, 30), nodes.delivered(B, X));
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void fechamentoComSpillDoNoForaDoArEntregaAoDonoNovo() {
        newDispatcher(10, 5, BufferFullPolicy.SPILL);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X, Y);
        write(X, 1, 100);
        write(Y, 1, 100);
        leader.owner(B);

        dispatcher.close(Duration.ofSeconds(20));

        assertEquals(range(1, 100), nodes.delivered(B, X));
        assertEquals(range(1, 100), nodes.delivered(B, Y));
        assertEquals(0L, dispatcher.samplesFailed());
    }

    @Test
    void fechamentoComConsultaPresaNaoPassaDoOrcamento() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        Gate stuck = leader.holdNext();
        open(X);
        write(X, 1, 3);
        stuck.awaitEntered();

        long startedAt = System.nanoTime();
        dispatcher.close(Duration.ofSeconds(1));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        assertTrue(elapsedMs < 8_000L, "fechou em " + elapsedMs + " ms");
        assertEquals(3L, dispatcher.samplesFailed(), "o que ficou retido é contado");
        stuck.open();
    }

    /**
     * O envio preso é interrompido no fim do orçamento e devolve o lote, na hora ou um pouco depois, a tempo de entrar
     * na conta que o fechamento deixa pronta ao voltar.
     */
    @ParameterizedTest
    @ValueSource(longs = {0L, 300L})
    void loteInterrompidoPeloFechamentoEContadoComoFalha(long afterInterruptMs) throws Exception {
        newDispatcher(1_000, 1, BufferFullPolicy.BLOCK);
        open(X);
        Gate stuck = nodes.holdNextReturningAfterInterrupt(A, afterInterruptMs);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        write(X, 1, 3);
        stuck.awaitEntered();

        dispatcher.close(Duration.ofMillis(100));

        assertEquals(3L, dispatcher.samplesFailed());
    }

    /** O envio ignora a interrupção e só falha depois do descarte final: as amostras dele não somem da conta. */
    @Test
    void loteQueVoltaDepoisDoDescarteFinalEContadoComoFalha() throws Exception {
        newDispatcher(1_000, 1, BufferFullPolicy.BLOCK);
        open(X);
        Gate stuck = nodes.holdNextIgnoringInterrupts(A);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        write(X, 1, 3);
        stuck.awaitEntered();

        dispatcher.close(Duration.ofMillis(100));
        assertEquals(2L, dispatcher.samplesFailed(), "só as que estavam no buffer");

        stuck.open();
        Await.untilTrue("a do lote em voo também conta", AWAIT, () -> dispatcher.samplesFailed() == 3L);
    }

    // ------------------------------------------------------------------ respostas que não movem

    private enum NoMove { SAME_OWNER, ABSENT, MIGRATING, NO_LEADER, UNSUPPORTED_LEADER, UNEXPECTED_FAILURE }

    @ParameterizedTest
    @EnumSource(NoMove.class)
    void semOutroDonoAtivoASerieFicaRetidaENaoSePerde(NoMove answer) {
        newDispatcher();
        LeaderAnswer rule = switch (answer) {
            case SAME_OWNER -> key -> placement(A, PlacementState.ACTIVE);
            case ABSENT -> key -> null;
            case MIGRATING -> key -> placement(A, PlacementState.MIGRATING);
            case NO_LEADER -> key -> {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
            };
            case UNSUPPORTED_LEADER -> key -> {
                throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "sem catalog.lookup");
            };
            case UNEXPECTED_FAILURE -> key -> {
                throw new IllegalStateException("falha inesperada");
            };
        };
        leader.rule = rule;
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        open(X);
        write(X, 1, 5);
        awaitMoreLookups(2);
        assertEquals(0L, dispatcher.samplesFailed());
        assertTrue(nodes.delivered(B, X).isEmpty());

        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 5);
        assertTrue(nodes.delivered(B, X).isEmpty());
    }

    @Test
    void migracaoEmCursoSoMoveDepoisDeConcluida() {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.rule = key -> placement(A, PlacementState.MIGRATING);
        open(X);
        write(X, 1, 5);
        awaitMoreLookups(3);
        assertTrue(nodes.delivered(B, X).isEmpty(), "MIGRATING não move");

        leader.owner(B);
        awaitDelivered(B, X, 1, 5);
    }

    @Test
    void noQueVoltaDuranteAConsultaMantemASerie() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        Gate lookup = leader.holdNext();
        open(X);
        write(X, 1, 3);
        lookup.awaitEntered();
        nodes.down.remove(A);
        awaitDelivered(A, X, 1, 3);
        // O episódio termina no fim da aplicação da resposta, e não na entrega.
        Await.untilTrue("A respondeu", AWAIT, () -> !dispatcher.reachability().unreachable(A));

        leader.owner(B);
        lookup.open();
        Await.untilTrue("consulta respondida", AWAIT, () -> leader.lookups.get() >= 1);
        Await.untilTrue("rodada terminada", AWAIT, () -> !dispatcher.ownerRoundActive());
        write(X, 4, 5);
        awaitDelivered(A, X, 1, 5);
        assertTrue(nodes.delivered(B, X).isEmpty(), "resposta de um episódio que já terminou");
    }

    @Test
    void trocaDeGeracaoDuranteAConsultaNaoMoveAGeracaoNova() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        Gate lookup = leader.holdNext();
        open(X);
        write(X, 1, 3);
        lookup.awaitEntered();
        dispatcher.beginGeneration(X, "g2", A);
        assertEquals(3L, dispatcher.samplesFailed(), "as da geração anterior terminam na troca");
        dispatcher.enqueue(A, new SeriesWrite(X, "in", 10L, 10d, "g2"));
        int before = leader.lookups.get();
        // A consulta presa responde B para a rota antiga; as seguintes voltam a responder A.
        leader.rule = key -> placement(leader.lookups.get() == before ? B : A, PlacementState.ACTIVE);
        lookup.open();
        Await.untilTrue("consulta seguinte", AWAIT, () -> leader.lookups.get() >= before + 2);
        assertTrue(nodes.delivered(B, X).isEmpty());

        nodes.down.remove(A);
        Await.untilTrue("geração nova em A", AWAIT, () -> nodes.delivered(A, X).equals(List.of(10L)));
    }

    /**
     * Série apagada e recriada em B com amostras da geração antiga presas em A: elas seguem para B com a geração delas,
     * B as recusa e contam como falha. Nenhuma entra na série nova.
     */
    @Test
    void amostrasDaGeracaoAntigaNaoEntramNaSerieRecriadaEmOutroNo() {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.generations.put(B + "/" + X, "g2");
        leader.rule = key -> placement(B, PlacementState.ACTIVE, "g2");
        open(X);
        write(X, 1, 3);

        Await.untilTrue("as da geração antiga falham", AWAIT, () -> dispatcher.samplesFailed() == 3L);
        assertTrue(nodes.delivered(B, X).isEmpty());
        NgrrdClusterException deleted = assertThrows(NgrrdClusterException.class, () -> write(X, 4, 4));
        assertEquals(ErrorCode.SERIES_DELETED, deleted.code());

        dispatcher.beginGeneration(X, "g2", B);
        dispatcher.enqueue(B, new SeriesWrite(X, "in", 10L, 10d, "g2"));
        Await.untilTrue("geração nova em B", AWAIT, () -> !nodes.delivered(B, X).isEmpty());
        assertEquals(List.of(10L), nodes.delivered(B, X));
        assertEquals(3L, dispatcher.samplesFailed());
    }

    @Test
    void ultimoHolderSaiDuranteAConsultaEARotaTermina() throws Exception {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        Gate lookup = leader.holdNext();
        Object holder = new Object();
        dispatcher.beginGeneration(X, GENERATION, A, holder);
        write(X, 1, 3);
        lookup.awaitEntered();
        dispatcher.endGeneration(X, GENERATION, holder);
        leader.owner(B);
        lookup.open();

        awaitDelivered(B, X, 1, 3);
        Await.untilTrue("rota fora do mapa", AWAIT, () -> !dispatcher.hasRoute(X));
        assertEquals(0L, dispatcher.samplesFailed());
    }

    // ------------------------------------------------------------------ cerca por escritor (M6)

    @Test
    void destinoSemCercaMoveSoASerieSemEpoca() {
        newDispatcher();
        dispatcher.fencingPolicy(false, nodeId -> nodeId.equals(B)
                ? new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, B + " não anuncia write.fencing") : null);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X);
        dispatcher.beginGeneration(Y, GENERATION, A, new Object(), 5L);
        write(X, 1, 3);
        write(Y, 1, 3);
        leader.owner(B);

        awaitDelivered(B, X, 1, 3);
        Await.untilTrue("o backlog de Y falha no cliente", AWAIT, () -> dispatcher.samplesFailed() == 3L);
        NgrrdClusterException refused = assertThrows(NgrrdClusterException.class, () -> write(Y, 4, 4));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, refused.code());
        assertTrue(nodes.delivered(B, Y).isEmpty());
        Await.untilTrue("log do movimento e da recusa", AWAIT,
                () -> logs.series(MOVED) >= 1L && logs.series(MOVE_REFUSED) >= 1L);
        assertEquals(1L, logs.series(MOVED), "a recusada não conta como movida");
        assertEquals(1L, logs.series(MOVE_REFUSED));
    }

    /** A conferência presa não segura quem avisou, e o movimento sai quando ela termina. */
    @Test
    void conferenciaDaCercaNaoSeguraQuemAvisouODonoNovo() throws Exception {
        newDispatcher();
        leaderFails();
        Gate check = new Gate();
        dispatcher.fencingPolicy(false, nodeId -> {
            check.pass();
            return null;
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        dispatcher.beginGeneration(X, GENERATION, A, new Object(), 5L);
        write(X, 1, 3);
        OwnerReachability reachability = dispatcher.reachability();

        long startedAt = System.nanoTime();
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        assertTrue(elapsedMs < 2_000L, "voltou em " + elapsedMs + " ms");
        check.awaitEntered();
        assertTrue(nodes.delivered(B, X).isEmpty(), "sem a conferência, a série com época não sai do lugar");

        check.open();
        awaitDelivered(B, X, 1, 3);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Com o destino preso, as leituras de muitas séries dividem uma conferência só, e todas as séries saem depois. */
    @Test
    void conferenciasDaCercaNaoSeAcumulamComODestinoPreso() throws Exception {
        newDispatcher();
        leaderFails();
        Gate check = new Gate();
        AtomicInteger checks = new AtomicInteger();
        dispatcher.fencingPolicy(false, nodeId -> {
            checks.incrementAndGet();
            check.pass();
            return null;
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            String key = "epoch-" + i;
            keys.add(key);
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
            write(key, 1, 3);
        }
        OwnerReachability reachability = dispatcher.reachability();

        for (int round = 0; round < 2; round++) {
            for (String key : keys) {
                reachability.leaderConfirmed(key, GENERATION, B, reachability.nextAsk());
            }
        }
        check.awaitEntered();
        assertEquals(1, checks.get(), "uma conferência por destino, por mais leituras que cheguem");

        check.open();
        for (String key : keys) {
            awaitDelivered(B, key, 1, 3);
        }
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** A série que entra numa conferência em curso recebe a recusa dela; a sem época segue sem conferência. */
    @Test
    void recusaDaConferenciaCompartilhadaValeParaTodasAsSeriesComEpoca() throws Exception {
        newDispatcher();
        leaderFails();
        Gate check = new Gate();
        dispatcher.fencingPolicy(false, nodeId -> {
            check.pass();
            return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, nodeId + " não anuncia write.fencing");
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        for (String key : List.of(X, Y)) {
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
            write(key, 1, 1);
        }
        OwnerReachability reachability = dispatcher.reachability();

        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        check.awaitEntered();
        reachability.leaderConfirmed(Y, GENERATION, B, reachability.nextAsk());
        check.open();

        Await.untilTrue("as duas recusadas", AWAIT, () -> dispatcher.samplesFailed() == 2L);
        assertTrue(nodes.delivered(B, X).isEmpty());
        assertTrue(nodes.delivered(B, Y).isEmpty());
    }

    /** Conferências da cerca com o prazo recebido em cada uma; respondem {@link #answer}, depois de {@link #gate}. */
    private static final class RecordingFencing implements WriteDispatcher.FencingSupport {
        private final List<Duration> budgets = new CopyOnWriteArrayList<>();
        private volatile FencingAnswer answer = FencingAnswer.ADVERTISED;
        private volatile Gate gate;

        @Override
        public NgrrdClusterException refusal(String nodeId) {
            throw new AssertionError("toda conferência tem prazo");
        }

        @Override
        public FencingAnswer check(String nodeId, Duration maxWait) {
            budgets.add(maxWait);
            Gate held = gate;
            if (held != null) {
                held.pass();
            }
            return answer;
        }
    }

    @Test
    void conferenciaCompartilhadaTemPrazoFixoEODoFechamento() {
        newDispatcher();
        leaderFails();
        RecordingFencing fencing = new RecordingFencing();
        dispatcher.fencingPolicy(false, fencing);
        for (String key : List.of(X, Y)) {
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
        }
        OwnerReachability reachability = dispatcher.reachability();

        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        Await.untilTrue("primeira conferência", AWAIT, () -> fencing.budgets.size() == 1);
        assertEquals(WriteDispatcher.OWNER_LOOKUP_MAX_WAIT, fencing.budgets.get(0));

        dispatcher.beginClosing(Duration.ofMillis(300));
        reachability.leaderConfirmed(Y, GENERATION, "storage-c", reachability.nextAsk());
        Await.untilTrue("segunda conferência", AWAIT, () -> fencing.budgets.size() == 2);
        assertTrue(fencing.budgets.get(1).toMillis() <= 300L, "restava do fechamento: " + fencing.budgets.get(1));
    }

    /**
     * A conferência iniciada por uma página de prazo curto (1 s) tem o teto fixo, e não o dela: a série de um handle que
     * entra depois divide a mesma conferência sem herdar aquele prazo, e as duas saem.
     */
    @Test
    void serieQueEntraNumaConferenciaEmCursoNaoHerdaOPrazoDeQuemAIniciou() throws Exception {
        newDispatcher(1_000, 100, BufferFullPolicy.BLOCK, WriteFailureReporting.BARRIER,
                new RetryPolicy(Duration.ofSeconds(1), Duration.ofMillis(5), Duration.ofMillis(40)), key -> true, 0L);
        RecordingFencing fencing = new RecordingFencing();
        Gate check = new Gate();
        fencing.gate = check;
        dispatcher.fencingPolicy(false, fencing);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        AtomicInteger answers = new AtomicInteger();
        leader.rule = key -> {
            if (answers.incrementAndGet() > 1) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
            }
            return placement(B, PlacementState.ACTIVE);
        };
        for (String key : List.of(X, Y)) {
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
        }
        write(X, 1, 3);
        check.awaitEntered();
        write(Y, 1, 3);
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(Y, GENERATION, B, reachability.nextAsk());

        check.open();
        awaitDelivered(B, X, 1, 3);
        awaitDelivered(B, Y, 1, 3);
        assertEquals(List.of(WriteDispatcher.OWNER_LOOKUP_MAX_WAIT), fencing.budgets);
    }

    /** "Desconhecido" não vale para a série seguinte, que confere de novo; "anuncia" vale, por 2 s. */
    @Test
    void conferenciaCompartilhadaSoMemorizaACapacidadeConfirmada() {
        newDispatcher();
        leaderFails();
        AtomicLong nanos = new AtomicLong();
        dispatcher.fencingNanosForTest(nanos::get);
        RecordingFencing fencing = new RecordingFencing();
        fencing.answer = FencingAnswer.UNKNOWN;
        dispatcher.fencingPolicy(false, fencing);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        String z = "series-z";
        String w = "series-w";
        for (String key : List.of(X, Y, z, w)) {
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
            write(key, 1, 3);
        }
        OwnerReachability reachability = dispatcher.reachability();

        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        awaitDelivered(B, X, 1, 3);
        fencing.answer = FencingAnswer.ADVERTISED;
        reachability.leaderConfirmed(Y, GENERATION, B, reachability.nextAsk());
        awaitDelivered(B, Y, 1, 3);
        assertEquals(2, fencing.budgets.size(), "o desconhecido de X não respondeu por Y");
        reachability.leaderConfirmed(z, GENERATION, B, reachability.nextAsk());
        awaitDelivered(B, z, 1, 3);
        assertEquals(2, fencing.budgets.size(), "a capacidade confirmada foi memorizada");
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(WriteDispatcher.FENCING_CHECK_TTL_MS));
        reachability.leaderConfirmed(w, GENERATION, B, reachability.nextAsk());
        awaitDelivered(B, w, 1, 3);
        assertEquals(3, fencing.budgets.size(), "fim da validade");
    }

    /** O "desconhecido" que um redirecionamento memorizou vale só para outros redirecionamentos. */
    @Test
    void desconhecidoDeUmRedirecionamentoNaoValeParaAConferenciaCompartilhada() {
        newDispatcher();
        leaderFails();
        dispatcher.fencingNanosForTest(() -> 0L);
        RecordingFencing fencing = new RecordingFencing();
        fencing.answer = FencingAnswer.UNKNOWN;
        dispatcher.fencingPolicy(false, fencing);
        nodes.script(A, X, SeriesStatus.WRONG_OWNER);
        nodes.hint.put(A, B);
        for (String key : List.of(X, Y)) {
            dispatcher.beginGeneration(key, GENERATION, A, new Object(), 5L);
        }
        write(X, 1, 1);
        awaitDelivered(B, X, 1, 1);
        assertEquals(1, fencing.budgets.size(), "o redirecionamento conferiu");

        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        write(Y, 1, 3);
        fencing.answer = FencingAnswer.refused(
                new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, B + " não anuncia write.fencing"));
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(Y, GENERATION, B, reachability.nextAsk());

        Await.untilTrue("Y recusada", AWAIT, () -> dispatcher.samplesFailed() == 3L);
        assertEquals(2, fencing.budgets.size());
        assertTrue(nodes.delivered(B, Y).isEmpty());
    }

    /**
     * Com um lote preso em A, o movimento para C já está anotado quando a resposta mais nova (B) espera a conferência da
     * cerca. A conferência pode terminar antes ou depois do lote; nos dois casos tudo acaba em B, na ordem.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void respostaMaisNovaEsperandoAConferenciaVenceOMovimentoAnotado(boolean checkedBeforeBatchEnds) throws Exception {
        String c = "storage-c";
        newDispatcher();
        leaderFails();
        Gate check = new Gate();
        dispatcher.fencingPolicy(false, nodeId -> {
            if (nodeId.equals(B)) {
                check.pass();
            }
            return null;
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(c, ErrorCode.REMOTE_ERROR);
        dispatcher.beginGeneration(X, GENERATION, A, new Object(), 5L);
        Gate held = nodes.holdNext(A);
        write(X, 1, 1);
        held.awaitEntered();
        write(X, 2, 3);
        OwnerReachability reachability = dispatcher.reachability();
        reachability.leaderConfirmed(X, GENERATION, c, reachability.nextAsk());
        Await.untilTrue("movimento para C anotado", AWAIT, () -> c.equals(dispatcher.notedOwner(A, X)));
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        check.awaitEntered();

        if (checkedBeforeBatchEnds) {
            check.open();
            Await.untilTrue("movimento para B anotado", AWAIT, () -> B.equals(dispatcher.notedOwner(A, X)));
            held.open();
        } else {
            held.open();
            Await.untilTrue("a série passou por C", AWAIT, () -> nodes.calls(c) >= 1);
        }
        write(X, 4, 5);
        check.open();

        awaitDelivered(B, X, 1, 5);
        assertEquals(checkedBeforeBatchEnds, nodes.calls(c) == 0);
        assertTrue(nodes.delivered(A, X).isEmpty());
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Respostas da mesma série, em qualquer ordem de chegada, à espera da mesma conferência: vale a mais nova. */
    @Test
    void naMesmaConferenciaValeARespostaMaisNovaDaSerie() throws Exception {
        newDispatcher();
        leaderFails();
        Gate check = new Gate();
        dispatcher.fencingPolicy(false, nodeId -> {
            check.pass();
            return null;
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        dispatcher.beginGeneration(X, GENERATION, A, new Object(), 5L);
        write(X, 1, 3);
        OwnerReachability reachability = dispatcher.reachability();
        long first = reachability.nextAsk();
        long older = reachability.nextAsk();
        reachability.leaderConfirmed(X, GENERATION, B, first);
        check.awaitEntered();
        // A resposta do meio confirma A: as de B anteriores a ela já não valem.
        reachability.leaderConfirmed(X, GENERATION, A, reachability.nextAsk());
        reachability.leaderConfirmed(X, GENERATION, B, reachability.nextAsk());
        reachability.leaderConfirmed(X, GENERATION, B, older);

        check.open();
        awaitDelivered(B, X, 1, 3);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Séries que chegam uma após a outra, muitas delas no instante em que uma conferência termina: todas saem. */
    @Test
    void serieQueChegaNoFimDeUmaConferenciaNaoFicaParaTras() {
        newDispatcher();
        leaderFails();
        RecordingFencing fencing = new RecordingFencing();
        // Sem capacidade confirmada, nada é memorizado: cada série entra na conferência em curso ou inicia outra.
        fencing.answer = FencingAnswer.UNKNOWN;
        dispatcher.fencingPolicy(false, fencing);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        int series = 500;
        for (int i = 0; i < series; i++) {
            dispatcher.beginGeneration("s-" + i, GENERATION, A, new Object(), 5L);
            write("s-" + i, 1, 1);
        }
        OwnerReachability reachability = dispatcher.reachability();
        for (int i = 0; i < series; i++) {
            reachability.leaderConfirmed("s-" + i, GENERATION, B, reachability.nextAsk());
        }

        Await.untilTrue("todas em B", AWAIT, () -> dispatcher.samplesSent() == series);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Enquanto a resposta do nó que voltou é aplicada, ele ainda conta como inalcançável; depois, não. */
    @Test
    void episodioSoTerminaComOLoteAplicado() throws Exception {
        newDispatcher();
        List<Boolean> unreachableWhileApplying = new CopyOnWriteArrayList<>();
        dispatcher.seriesSucceededListener(
                key -> unreachableWhileApplying.add(dispatcher.reachability().unreachable(A)));
        Gate held = unreachableWithBatchInFlight();
        nodes.down.remove(A);
        held.open();

        awaitDelivered(A, X, 1, 3);
        Await.untilTrue("fim do episódio", AWAIT, () -> !dispatcher.reachability().unreachable(A));
        assertTrue(unreachableWhileApplying.getFirst());
    }

    /** A rodada é uma só para todos os nós: a conferência presa do dono novo de A não atrasa as séries de C. */
    @Test
    void conferenciaPresaDeUmDestinoNaoSeguraARodadaDosOutrosNos() throws Exception {
        String c = "storage-c";
        String d = "storage-d";
        newDispatcher();
        Gate check = new Gate();
        dispatcher.fencingPolicy(false, nodeId -> {
            if (nodeId.equals(B)) {
                check.pass();
            }
            return null;
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        nodes.down.put(c, ErrorCode.REMOTE_ERROR);
        leader.rule = key -> placement(key.equals(X) ? B : d, PlacementState.ACTIVE);
        dispatcher.beginGeneration(X, GENERATION, A, new Object(), 5L);
        write(X, 1, 3);
        check.awaitEntered();

        dispatcher.beginGeneration(Y, GENERATION, c, new Object(), 5L);
        dispatcher.enqueue(c, new SeriesWrite(Y, "in", 1L, 1d, GENERATION));
        awaitDelivered(d, Y, 1, 1);
        assertTrue(nodes.delivered(B, X).isEmpty(), "a conferência de B segue presa");

        check.open();
        awaitDelivered(B, X, 1, 3);
        assertEquals(0L, dispatcher.samplesFailed());
    }

    /** Um número limitado de consultas prévias ao mesmo tempo por nó, somados todos os handles do cliente. */
    @Test
    void consultaPreviaDosHandlesELimitadaPorNo() {
        newDispatcher();
        leaderFails();
        OwnerReachability reachability = dispatcher.reachability();
        assertFalse(reachability.claimAsk(A), "nó sem buffer");
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        open(X);
        write(X, 1, 3);
        Await.untilTrue("A inalcançável", AWAIT, () -> reachability.unreachable(A));

        for (int i = 0; i < 8; i++) {
            assertTrue(reachability.claimAsk(A), "consulta simultânea " + i);
        }
        assertFalse(reachability.claimAsk(A), "sem vaga, seja qual for o handle");
        assertFalse(reachability.claimAsk(B), "B responde");
        reachability.releaseAsk(A);
        assertTrue(reachability.claimAsk(A), "a vaga devolvida vale na hora");
        assertFalse(reachability.claimAsk(A));
    }

    @Test
    void conferenciaDaCercaEUmaPorDestinoPorPagina() {
        newDispatcher();
        AtomicInteger checks = new AtomicInteger();
        dispatcher.fencingPolicy(false, nodeId -> {
            checks.incrementAndGet();
            return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, nodeId + " não anuncia write.fencing");
        });
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        for (int i = 0; i < 50; i++) {
            dispatcher.beginGeneration("epoch-" + i, GENERATION, A, new Object(), 5L);
            write("epoch-" + i, 1, 1);
        }
        leader.owner(B);
        Await.untilTrue("todas recusadas", AWAIT, () -> dispatcher.samplesFailed() == 50L);
        // A recusa nunca é memorizada: sem o cache por página, seriam 50 conferências.
        assertTrue(checks.get() <= 10, "conferências: " + checks.get());
    }

    // ------------------------------------------------------------------ páginas, rodízio, barreiras e marcas

    @Test
    void todasAsSeriesSaoPerguntadasMesmoAlemDoTetoDaRodada() {
        int series = 12_500;
        newDispatcher(1_000_000, 1_000, BufferFullPolicy.BLOCK);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        for (int i = 0; i < series; i++) {
            open("s-" + i);
            write("s-" + i, 1, 1);
        }
        Await.untilTrue("todas perguntadas", AWAIT, () -> leader.asked.size() == series);
        assertTrue(leader.largestPage.get() <= WriteDispatcher.MAX_OWNER_ROUND_PAGE);

        leader.owner(B);
        Await.untilTrue("todas em B", AWAIT, () -> dispatcher.samplesSent() == series);
        assertEquals(0L, dispatcher.samplesFailed());
        assertTrue(nodes.delivered(A, "s-0").isEmpty());
    }

    /** Uma volta por todas as séries leva mais que o intervalo de cada uma: as já perguntadas não passam à frente. */
    @Test
    void rodizioNaoDeixaSerieSemPergunta() {
        int series = 100;
        newDispatcher();
        dispatcher.ownerRoundPageSize(1);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        for (int i = 0; i < series; i++) {
            open("s-" + i);
            write("s-" + i, 1, 1);
        }

        Await.untilTrue("todas perguntadas", AWAIT, () -> leader.asked.size() == series);
    }

    @Test
    void paginaRespeitaOLoteDeConsultaDoCliente() {
        newDispatcher();
        dispatcher.ownerRoundPageSize(7);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        for (int i = 0; i < 100; i++) {
            open("s-" + i);
            write("s-" + i, 1, 1);
        }
        Await.untilTrue("todas em B", AWAIT, () -> dispatcher.samplesSent() == 100L);
        assertTrue(leader.largestPage.get() <= 7, "maior página: " + leader.largestPage.get());
    }

    @Test
    void marcaConcluiDepoisDoMovimento() throws Exception {
        newDispatcher(1_000, 100, BufferFullPolicy.BLOCK, WriteFailureReporting.MARKS, RETRY, key -> true, 0L);
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(A);
        open(X, Y);
        write(X, 1, 10);
        WriteMark first = dispatcher.mark();
        write(Y, 1, 10);
        WriteMark second = dispatcher.mark();
        awaitMoreLookups(1);
        assertFalse(first.isDone());

        leader.owner(B);
        Await.untilTrue("marcas concluídas", AWAIT, () -> first.isDone() && second.isDone());
        assertEquals(0L, first.result().orElseThrow().samplesFailed());
        assertEquals(0L, second.result().orElseThrow().samplesFailed());
        assertEquals(range(1, 10), nodes.delivered(B, X));
        assertEquals(range(1, 10), nodes.delivered(B, Y));
    }

    @Test
    void episodioTerminaQuandoNaoRestaPendenciaParaONo() {
        newDispatcher();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        leader.owner(B);
        open(X);
        write(X, 1, 3);
        awaitDelivered(B, X, 1, 3);
        Await.untilTrue("A deixa de contar como inalcançável", AWAIT,
                () -> !dispatcher.reachability().unreachable(A));
        int lookups = leader.lookups.get();
        write(X, 4, 6);
        awaitDelivered(B, X, 1, 6);
        assertEquals(lookups, leader.lookups.get(), "sem pendência em A, nenhuma consulta nova");
    }

    /** A pausa só é desfeita por quem a criou: por identidade, e não pela chave. */
    @Test
    void pausaDeUmaSerieEReconhecidaPorIdentidade() {
        WriteDispatcher.PendingWrites writes = new WriteDispatcher.PendingWrites();
        var first = writes.pause(X, Long.MAX_VALUE);
        assertTrue(writes.isPausedBy(X, first));
        var second = writes.pause(X, Long.MAX_VALUE);
        assertFalse(writes.isPausedBy(X, first));
        assertTrue(writes.isPausedBy(X, second));
        writes.extract(X);
        assertFalse(writes.isPausedBy(X, second));
        assertFalse(writes.isPausedBy(X, null));
    }

    /** Soma o {@code séries=} dos marcadores de movimento do dispatcher. */
    private static final class MoveLogs extends Handler {
        private static final Pattern SERIES = Pattern.compile("^(NGRRD_CLIENT_OWNER_\\w+) .*séries=(\\d+)");

        private final Logger logger = Logger.getLogger(WriteDispatcher.class.getName());
        private final Map<String, Long> seriesByMarker = new ConcurrentHashMap<>();

        long series(String marker) {
            return seriesByMarker.getOrDefault(marker, 0L);
        }

        @Override
        public void publish(LogRecord record) {
            Matcher matcher = SERIES.matcher(String.valueOf(record.getMessage()));
            if (matcher.find()) {
                seriesByMarker.merge(matcher.group(1), Long.parseLong(matcher.group(2)), Long::sum);
            }
        }

        @Override
        public void flush() {
            // Nada em buffer.
        }

        @Override
        public void close() {
            // Nada a liberar.
        }
    }
}
