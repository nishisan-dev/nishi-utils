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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.node.WriterEpochFixtures.FakeVoters;
import dev.nishisan.utils.oss.cluster.node.WriterEpochFixtures.History;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Alocador de época do líder (8.16.0, §3.3.6, §12.1 "Época (nó)"). O relógio fica parado na época Unix, o que
 * zera o piso de tempo: a garantia testada aqui é só a do protocolo, sem a ajuda do piso.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class WriterEpochAllocatorTest {

    private static final Clock FROZEN = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    private final List<WriterEpochAllocator> allocators = new ArrayList<>();

    @AfterEach
    void tearDown() {
        allocators.forEach(WriterEpochAllocator::close);
    }

    private WriterEpochAllocator allocator(FakeVoters voters, Set<String> registered) {
        return allocator(voters, () -> registered);
    }

    private WriterEpochAllocator allocator(FakeVoters voters, java.util.function.Supplier<Set<String>> registered) {
        WriterEpochAllocator allocator = new WriterEpochAllocator(voters,
                WriterEpochFixtures.membership(registered, voters), FROZEN, TIMEOUT);
        allocators.add(allocator);
        return allocator;
    }

    @Test
    void commitEmGrupoDevolveValoresDistintosECrescentesEmPoucasRodadas() throws Exception {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        voters.maxDelayMicros = 3_000;
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "c"));
        History history = new History();
        int callers = 32;
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < callers; i++) {
            futures.add(pool.submit(() -> {
                start.await();
                return history.record(() -> allocator.acquire("p", TIMEOUT));
            }));
        }
        start.countDown();
        for (Future<?> future : futures) {
            future.get(30, TimeUnit.SECONDS);
        }
        pool.shutdown();

        assertEquals(callers, history.size());
        history.assertLinearizable();
        long rounds = allocator.metrics().get("writerEpoch.rounds");
        assertTrue(rounds < callers, "commit em grupo: " + rounds + " rodadas para " + callers + " pedidos");
        assertEquals(callers, allocator.metrics().get("writerEpoch.acquired"));
    }

    @Test
    void recusaCorrigeMaxSeenERepeteARodada() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        WriterEpochAllocator first = allocator(voters, Set.of("a", "b", "c"));
        WriterEpochAllocator second = allocator(voters, Set.of("a", "b", "c"));

        long v1 = first.acquire("p", TIMEOUT);
        long v2 = second.acquire("p", TIMEOUT);
        long v3 = second.acquire("p", TIMEOUT);
        // first já leu a maioria e não relê (V igual, mesma liderança): propõe acima do seu maxSeen e é recusado.
        long v4 = first.acquire("p", TIMEOUT);

        assertTrue(v1 < v2 && v2 < v3 && v3 < v4, v1 + " " + v2 + " " + v3 + " " + v4);
        assertEquals(1L, first.metrics().get("writerEpoch.rejectedRounds"));
        assertEquals(3L, first.metrics().get("writerEpoch.rounds"), "1 rodada na primeira chamada e 2 na última");
    }

    @Test
    void semMaioriaRespondeTimeout() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "c"));
        long before = allocator.acquire("p", TIMEOUT);
        voters.down.addAll(Set.of("b", "c"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> allocator.acquire("p", TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertEquals(1L, allocator.metrics().get("writerEpoch.timeouts"));

        voters.down.clear();
        assertTrue(allocator.acquire("p", TIMEOUT) > before);
    }

    @Test
    void votantesAbaixoDaMaioriaDeVRespondemUnsupported() {
        // V tem 5 nós; 3 com arquivo corrompido (ou ainda na 8.15) não votam, mas contam no denominador.
        FakeVoters voters = FakeVoters.ready("a", "b");
        voters.states.put("c", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        voters.states.put("d", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "c", "d", "e"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> allocator.acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertEquals(0L, voters.promises.get(), "nenhum PROMISE com votantes abaixo da maioria");
    }

    @Test
    void tetoCorrompidoSemParesExplicaOUnsupported() {
        FakeVoters voters = new FakeVoters();
        voters.states.put("solo", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        WriterEpochAllocator single = allocator(voters, Set.of("solo"));

        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, () -> single.acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code());
        assertTrue(failure.getMessage().contains("teto de época corrompido, sem pares para bootstrap"),
                failure.getMessage());
        assertTrue(failure.getMessage().contains("solo"), failure.getMessage());

        // V de 4 com 2 válidos, 1 corrompido e 1 novo sem arquivo: nenhum dos dois pode entrar, ausência estável.
        FakeVoters four = FakeVoters.ready("a", "b");
        four.states.put("c", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        four.states.put("x", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        NgrrdClusterException stuck = assertThrows(NgrrdClusterException.class,
                () -> allocator(four, Set.of("a", "b", "c", "x")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, stuck.code());
        assertTrue(stuck.getMessage().contains("teto de época corrompido, sem pares para bootstrap: [c]"),
                stuck.getMessage());
    }

    @Test
    void votantesAindaEmBootstrapRespondemTimeoutRetentavel() {
        // Cluster novo: ninguém tem arquivo ainda; a falta de votantes é transitória.
        FakeVoters voters = new FakeVoters();
        for (String node : List.of("a", "b", "c")) {
            voters.states.put(node, WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        }
        NgrrdClusterException pending = assertThrows(NgrrdClusterException.class,
                () -> allocator(voters, Set.of("a", "b", "c")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, pending.code(), pending.getMessage());

        // Um pendente fora do ar não termina o bootstrap (falta par para a visão completa): ausência estável,
        // nunca um TIMEOUT que se repetiria para sempre.
        voters.down.add("c");
        NgrrdClusterException unreachable = assertThrows(NgrrdClusterException.class,
                () -> allocator(voters, Set.of("a", "b", "c")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unreachable.code(), unreachable.getMessage());
        assertTrue(unreachable.getMessage().contains("votante pendente inalcançável: [c]; esqueça o nó ou suba-o"),
                unreachable.getMessage());
        voters.down.clear();
        NgrrdClusterException back = assertThrows(NgrrdClusterException.class,
                () -> allocator(voters, Set.of("a", "b", "c")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, back.code(), "de volta à malha, o bootstrap pode terminar: " + back.getMessage());

        // |V| = 2: um votante e o outro nó em bootstrap pelo quórum; fora do ar, a ausência é estável.
        FakeVoters pair = FakeVoters.ready("a");
        pair.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        assertEquals(ErrorCode.TIMEOUT, assertThrows(NgrrdClusterException.class,
                () -> allocator(pair, Set.of("a", "b")).acquire("p", TIMEOUT)).code());
        pair.down.add("b");
        NgrrdClusterException pairStuck = assertThrows(NgrrdClusterException.class,
                () -> allocator(pair, Set.of("a", "b")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, pairStuck.code());
        assertTrue(pairStuck.getMessage().contains(StorageCapabilities.WRITER_EPOCH_CORRUPT_REASON),
                pairStuck.getMessage());

        // Um nó de versão anterior em V (sem estado aqui: não é pendente) torna a ausência estável.
        FakeVoters upgrade = new FakeVoters();
        upgrade.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        upgrade.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        NgrrdClusterException stable = assertThrows(NgrrdClusterException.class,
                () -> allocator(upgrade, Set.of("a", "b", "old")).acquire("p", TIMEOUT));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, stable.code(), stable.getMessage());
    }

    @Test
    void releMaioriaQuandoVMudaOuALiderancaTroca() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c", "d");
        Set<String> registered = new CopyOnWriteArraySet<>(List.of("a", "b", "c"));
        WriterEpochAllocator allocator = allocator(voters, () -> Set.copyOf(registered));

        allocator.acquire("p", TIMEOUT);
        long readsAfterFirst = voters.reads.get();
        assertTrue(readsAfterFirst >= 2, "primeira rodada lê a maioria");
        allocator.acquire("p", TIMEOUT);
        assertEquals(readsAfterFirst, voters.reads.get(), "V igual: sem releitura");

        registered.add("d");
        allocator.acquire("p", TIMEOUT);
        long readsAfterJoin = voters.reads.get();
        assertTrue(readsAfterJoin > readsAfterFirst, "V mudou: releitura de maioria");

        allocator.onLeadershipChanged();
        allocator.acquire("p", TIMEOUT);
        assertTrue(voters.reads.get() > readsAfterJoin, "liderança nova: releitura de maioria");
    }

    @Test
    void quedaEntreAGravacaoEARespostaNuncaFazOValorReaparecer() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        WriterEpochAllocator leader = allocator(voters, Set.of("a", "b", "c"));
        leader.acquire("p", TIMEOUT);
        // Todos gravam o intervalo e as respostas se perdem: o líder não devolve nada.
        voters.dropReplyAfterApply.addAll(Set.of("a", "b", "c"));
        assertThrows(NgrrdClusterException.class, () -> leader.acquire("p", TIMEOUT));
        long lostRangeEnd = voters.state("a").ceiling();
        voters.dropReplyAfterApply.clear();

        WriterEpochAllocator nextLeader = allocator(voters, Set.of("a", "b", "c"));
        assertTrue(nextLeader.acquire("p", TIMEOUT) > lostRangeEnd, "o próximo líder propõe acima do intervalo perdido");
        assertTrue(leader.acquire("p", TIMEOUT) > lostRangeEnd, "o mesmo líder também");
    }

    @Test
    void restartDeTodosOsNosSemPisoDeTempoContinuaMonotonico() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        WriterEpochAllocator before = allocator(voters, Set.of("a", "b", "c"));
        long last = 0;
        for (int i = 0; i < 10; i++) {
            last = before.acquire("p", TIMEOUT);
        }
        before.close();

        WriterEpochAllocator after = allocator(voters, Set.of("a", "b", "c"));
        assertTrue(after.acquire("p", TIMEOUT) > last);
    }

    @Test
    void doisAlocadoresConcorrentesComCommitEmGrupoEFalhasNuncaRepetemValor() throws Exception {
        int[][] shapes = {{3, 0}, {3, 1}, {5, 0}, {5, 2}, {4, 1}};
        for (int[] shape : shapes) {
            int nodes = shape[0];
            String[] ids = new String[nodes];
            for (int i = 0; i < nodes; i++) {
                ids[i] = "n" + i;
            }
            FakeVoters voters = FakeVoters.ready(ids);
            voters.lossProbability = 0.05;
            voters.maxDelayMicros = 400;
            for (int i = 0; i < shape[1]; i++) {
                voters.dropReplyAfterApply.add(ids[i]);
            }
            Set<String> registered = Set.of(ids);
            History history = new History();
            AtomicInteger failures = new AtomicInteger();
            List<WriterEpochAllocator> leaders = List.of(allocator(voters, registered), allocator(voters, registered));
            runConcurrently(leaders, 4, 30, history, failures, () -> { });

            history.assertLinearizable();
            assertTrue(history.size() > 48, "progresso com " + nodes + " nós e " + shape[1]
                    + " respostas perdidas: " + history.size() + " sucessos, " + failures.get() + " falhas");
        }
    }

    @Test
    void forgetEmClusterConvergidoConcluiPeloSync() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c", "d");
        for (String node : List.of("a", "b", "c", "d")) {
            voters.state(node).sync(500);
        }
        Set<String> registered = new CopyOnWriteArraySet<>(List.of("a", "b", "c", "d"));
        WriterEpochAllocator allocator = allocator(voters, () -> Set.copyOf(registered));
        voters.down.add("d");

        AtomicBoolean removed = new AtomicBoolean();
        String result = allocator.forget("d", () -> {
            removed.set(registered.remove("d"));
            return "ok";
        }, TIMEOUT);

        assertEquals("ok", result);
        assertTrue(removed.get());
        assertTrue(voters.syncs.get() >= 2, "SYNC à maioria de V'");
        assertTrue(allocator.acquire("p", TIMEOUT) > 500);
    }

    @Test
    void forgetSemMaioriaNaoTiraONoDoCatalogo() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c", "d");
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "c", "d"));
        // V' = {a, b, c} exige 2 tetos lidos; só a responde.
        voters.down.addAll(Set.of("b", "c", "d"));

        AtomicBoolean ran = new AtomicBoolean();
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> allocator.forget("d", () -> {
                    ran.set(true);
                    return null;
                }, TIMEOUT));
        assertEquals(ErrorCode.TIMEOUT, failure.code());
        assertFalse(ran.get(), "o nó só sai do catálogo depois do SYNC");
    }

    @Test
    void votanteQueReiniciaCorrompidoOuSemArquivoFechaOAtalhoDoForget() {
        for (WriterEpochState.Kind restartedAs : List.of(WriterEpochState.Kind.CORRUPT, WriterEpochState.Kind.ABSENT)) {
            // "a" anunciou o provider (campo pegajoso) e reiniciou sem teto válido: hoje ninguém vota.
            FakeVoters voters = new FakeVoters();
            voters.states.put("a", WriterEpochFixtures.memoryState(restartedAs, 0));
            voters.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
            voters.everVoted.add("a");
            WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "t"));

            AtomicBoolean ran = new AtomicBoolean();
            assertThrows(NgrrdClusterException.class, () -> allocator.forget("t", () -> {
                ran.set(true);
                return null;
            }, TIMEOUT), "reiniciado como " + restartedAs);
            assertFalse(ran.get(), "caminho estrito, sem atalho: reiniciado como " + restartedAs);
        }
    }

    @Test
    void forgetComOUnicoVotanteInalcancavelSegueOCaminhoEstrito() {
        FakeVoters voters = FakeVoters.ready("a");
        voters.states.put("b", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        voters.down.add("a");
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "t"));

        AtomicBoolean ran = new AtomicBoolean();
        assertThrows(NgrrdClusterException.class, () -> allocator.forget("t", () -> {
            ran.set(true);
            return null;
        }, TIMEOUT));
        assertFalse(ran.get());
    }

    @Test
    void forgetLeAMaioriaDeVLinhaParaQualquerAlvo() {
        // V = {a, b, c, x}: a e b válidos, c corrompido (já votou), x novo sem arquivo (nunca votou). Os dois
        // forgets concluem lendo a maioria de V' (2 de 3), sem bifurcação por "já votou".
        FakeVoters voters = FakeVoters.ready("a", "b");
        voters.state("a").sync(900);
        voters.states.put("c", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        voters.states.put("x", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        voters.everVoted.add("c");
        Set<String> registered = new CopyOnWriteArraySet<>(List.of("a", "b", "c", "x"));
        WriterEpochAllocator allocator = allocator(voters, () -> Set.copyOf(registered));

        assertTrue(allocator.forget("x", () -> registered.remove("x"), TIMEOUT));
        assertEquals(900, voters.state("b").ceiling(), "SYNC do teto à maioria de V'");
        assertTrue(allocator.forget("c", () -> registered.remove("c"), TIMEOUT));
        assertEquals(Set.of("a", "b"), Set.copyOf(registered));
    }

    @Test
    void forgetDeVotanteMortoEmVDeQuatroComDoisValidosConcluiSemRepetirEpoca() {
        // Todos votam; os intervalos aceitos podem estar numa maioria que inclui t. Depois t morre e c perde o
        // teto (corrompido): dos 3 restantes, só a e b têm teto válido. maj(V') = 2 basta (prova no Javadoc).
        FakeVoters voters = FakeVoters.ready("a", "b", "c", "t");
        Set<String> registered = new CopyOnWriteArraySet<>(List.of("a", "b", "c", "t"));
        WriterEpochAllocator before = allocator(voters, () -> Set.copyOf(registered));
        History history = new History();
        for (int i = 0; i < 20; i++) {
            history.record(() -> before.acquire("p", TIMEOUT));
        }
        voters.down.add("t");
        voters.states.put("c", WriterEpochFixtures.memoryState(WriterEpochState.Kind.CORRUPT, 0));
        voters.everVoted.addAll(Set.of("a", "b", "c", "t"));

        WriterEpochAllocator leader = allocator(voters, () -> Set.copyOf(registered));
        assertTrue(leader.forget("t", () -> registered.remove("t"), TIMEOUT));
        for (int i = 0; i < 20; i++) {
            history.record(() -> leader.acquire("p", TIMEOUT));
        }
        history.assertLinearizable();
        assertEquals(40, history.size());
    }

    @Test
    void forgetDoUnicoNoMantemOComportamento() {
        // Único nó, que já votou: V' vazio não tem maioria a ler, o forget falha.
        FakeVoters voted = FakeVoters.ready("t");
        voted.down.add("t");
        AtomicBoolean ran = new AtomicBoolean();
        assertThrows(NgrrdClusterException.class, () -> allocator(voted, Set.of("t")).forget("t", () -> {
            ran.set(true);
            return null;
        }, TIMEOUT));
        assertFalse(ran.get());

        // Único nó, que nunca votou: atalho, o registrador nunca foi usado.
        FakeVoters never = new FakeVoters();
        never.states.put("t", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        assertEquals("ok", allocator(never, Set.of("t")).forget("t", () -> "ok", TIMEOUT));
    }

    @Test
    void forgetSemNenhumVotanteRodaDireto() {
        FakeVoters voters = new FakeVoters();
        voters.states.put("a", WriterEpochFixtures.memoryState(WriterEpochState.Kind.ABSENT, 0));
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b"));

        assertEquals("ok", allocator.forget("b", () -> "ok", TIMEOUT));
        assertEquals(0L, voters.reads.get() + voters.syncs.get());
    }

    @Test
    void forgetConcorrenteComAcquireEmRajadaNaoRepeteNemSaiDeOrdem() throws Exception {
        FakeVoters voters = FakeVoters.ready("a", "b", "c", "d", "e");
        voters.maxDelayMicros = 300;
        voters.down.add("e");
        Set<String> registered = new CopyOnWriteArraySet<>(List.of("a", "b", "c", "d", "e"));
        WriterEpochAllocator leader = allocator(voters, () -> Set.copyOf(registered));
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        AtomicBoolean forgot = new AtomicBoolean();

        runConcurrently(List.of(leader), 8, 40, history, failures, () -> {
            leader.forget("e", () -> registered.remove("e"), Duration.ofSeconds(10));
            forgot.set(true);
        });

        assertTrue(forgot.get());
        assertEquals(new TreeSet<>(List.of("a", "b", "c", "d")), new TreeSet<>(registered));
        history.assertLinearizable();
        assertEquals(8 * 40, history.size() + failures.get());
        assertTrue(history.size() > 8 * 40 / 2, "a maioria das chamadas conclui: " + history.size());
    }

    @Test
    void lockDoAlocadorEJusto() throws Exception {
        java.lang.reflect.Field field = WriterEpochAllocator.class.getDeclaredField("lock");
        field.setAccessible(true);
        FakeVoters voters = FakeVoters.ready("a");
        assertTrue(((java.util.concurrent.locks.ReentrantLock) field.get(allocator(voters, Set.of("a")))).isFair());
    }

    @Test
    void escopoNaoSeparaContadores() {
        FakeVoters voters = FakeVoters.ready("a", "b", "c");
        WriterEpochAllocator allocator = allocator(voters, Set.of("a", "b", "c"));
        long x = allocator.acquire("partição-1", TIMEOUT);
        long y = allocator.acquire("partição-2", TIMEOUT);
        long z = allocator.acquire("partição-1", TIMEOUT);
        assertTrue(x < y && y < z);
    }

    @Test
    void pisoDeTempoPartePertoDeNowVezesMil() {
        FakeVoters voters = FakeVoters.ready("a");
        Clock clock = Clock.fixed(Instant.ofEpochMilli(1_700_000_000_000L), ZoneOffset.UTC);
        WriterEpochAllocator allocator = new WriterEpochAllocator(voters,
                WriterEpochFixtures.membership(() -> Set.of("a"), voters), clock, TIMEOUT);
        allocators.add(allocator);
        assertEquals(1_700_000_000_000_000L, allocator.acquire("p", TIMEOUT));
        assertEquals(1_700_000_000_000_001L, allocator.acquire("p", TIMEOUT));
    }

    /**
     * {@code threads} chamadores por alocador, cada um com {@code calls} chamadas, e {@code concurrently} rodando
     * no meio; falhas contadas, sucessos no histórico.
     */
    private static void runConcurrently(List<WriterEpochAllocator> leaders, int threads, int calls, History history,
            AtomicInteger failures, ThrowingRunnable concurrently) throws Exception {
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        CountDownLatch start = new CountDownLatch(1);
        AtomicLong done = new AtomicLong();
        List<Future<?>> futures = new ArrayList<>();
        for (WriterEpochAllocator leader : leaders) {
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < calls; i++) {
                        try {
                            history.record(() -> leader.acquire("p", TIMEOUT));
                        } catch (NgrrdClusterException e) {
                            failures.incrementAndGet();
                        }
                        done.incrementAndGet();
                    }
                    return null;
                }));
            }
        }
        start.countDown();
        // A ação concorrente roda com a rajada já em curso.
        while (done.get() < (long) leaders.size() * threads * calls / 4) {
            Thread.sleep(1);
        }
        concurrently.run();
        for (Future<?> future : futures) {
            future.get(60, TimeUnit.SECONDS);
        }
        pool.shutdown();
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
