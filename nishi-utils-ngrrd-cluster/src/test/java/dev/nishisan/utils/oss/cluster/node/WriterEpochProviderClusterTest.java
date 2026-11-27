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
import dev.nishisan.utils.oss.cluster.NgrrdClusterTestHarness;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.WriterEpochFixtures.History;
import dev.nishisan.utils.oss.cluster.node.WriterEpochFixtures.Op;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcquireResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Registrador de época do escritor num cluster real em processo (8.16.0, §12.2 cenário 7, R-E0): storage nodes
 * reais com handshake, gossip e eleição. Cada cenário com injeção de falhas verifica a linearizabilidade sobre o
 * histórico inteiro de chamadas: valores distintos e, para quaisquer duas chamadas em que uma terminou antes de a
 * outra começar, a segunda recebeu valor maior.
 *
 * <p>As chamadas vêm de clientes ({@link NgrrdClusterClient#acquireWriterEpoch}) e, para variar a origem, do
 * protocolo direto de storage nodes ({@code WRITER_EPOCH_ACQUIRE}).</p>
 *
 * <p>As partições são simuladas nos pedidos do registrador ({@link WriterEpochAllocator.Hooks#beforePeerCall}),
 * não no transporte do NGrid: a liderança não muda por causa delas, e é isso que permite exercitar um líder sem
 * maioria de votantes. "Dois líderes" são o líder real e um alocador montado à parte num seguidor, sobre os mesmos
 * votantes: o registrador não confia na liderança do NGrid, então os dois disputam de verdade.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS)
class WriterEpochProviderClusterTest {

    private static final Duration AWAIT = Duration.ofSeconds(150);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration ACQUIRE_BUDGET = Duration.ofSeconds(60);

    private NgrrdClusterTestHarness harness;
    private final List<WriterEpochAllocator> rogues = new ArrayList<>();
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

    @AfterEach
    void tearDown() {
        rogues.forEach(WriterEpochAllocator::close);
        pool.shutdownNow();
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void aquisicoesParalelasEDoisLideresSimultaneosNuncaRepetemValor(@TempDir Path base) throws Exception {
        startCluster(base, 3);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        History history = new History();

        // Milhares de chamadas de dois clientes em paralelo, pela API pública.
        AtomicInteger failures = new AtomicInteger();
        NgrrdClusterClient first = connectClient(ACQUIRE_BUDGET);
        NgrrdClusterClient second = connectClient(ACQUIRE_BUDGET);
        burst(List.of(() -> first.acquireWriterEpoch("partição-1"), () -> second.acquireWriterEpoch("partição-2")), 8,
                150, history, failures, null);
        assertEquals(0, failures.get());
        assertEquals(2 * 8 * 150, history.size());
        history.assertLinearizable();

        // O mesmo pelo protocolo, de dois storage nodes diferentes.
        burst(List.of(() -> acquireVia(followers.get(0)), () -> acquireVia(followers.get(1))), 8, 50, history,
                failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
        var leaderMetrics = leader.writerEpochHandler().allocator().metrics();
        assertTrue(leaderMetrics.get("writerEpoch.rounds") < leaderMetrics.get("writerEpoch.acquired"),
                "commit em grupo no líder: " + leaderMetrics);

        // Dois líderes simultâneos, os dois com commit em grupo (k > 1), sobre os mesmos votantes.
        WriterEpochAllocator rogue = rogueOn(followers.get(0));
        burst(List.of(() -> acquireVia(followers.get(1)), () -> retrying(() -> rogue.acquire("rebelde", REQUEST_TIMEOUT))),
                6, 100, history, failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
        assertTrue(rogue.metrics().get("writerEpoch.rounds") < rogue.metrics().get("writerEpoch.acquired"),
                "commit em grupo no segundo líder: " + rogue.metrics());
    }

    @Test
    void particaoDeMinoriaETrocaDeLiderNoMeioDoIncremento(@TempDir Path base) throws Exception {
        startCluster(base, 3);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        NgrrdStorageNode b = followers.get(0);
        NgrrdStorageNode c = followers.get(1);
        NgrrdClusterClient patient = connectClient(Duration.ofSeconds(120));
        NgrrdClusterClient impatient = connectClient(Duration.ofSeconds(8));
        History history = new History();
        AtomicInteger failures = new AtomicInteger();

        // Um votante isolado: o líder segue com a maioria.
        isolate(leader, Set.of(c.nodeId()));
        burst(List.of(() -> acquireVia(b)), 4, 30, history, failures, null);
        assertEquals(0, failures.get());

        // O líder isolado dos dois votantes (minoria): sem maioria, TIMEOUT. O lado majoritário segue alocando.
        isolate(leader, Set.of(b.nodeId(), c.nodeId()));
        isolate(b, Set.of(leader.nodeId()));
        NgrrdClusterException noMajority = assertThrows(NgrrdClusterException.class,
                () -> acquireVia(b, Duration.ofSeconds(8)));
        assertEquals(ErrorCode.TIMEOUT, noMajority.code(), noMajority.getMessage());
        NgrrdClusterException clientTimeout = assertThrows(NgrrdClusterException.class,
                () -> impatient.acquireWriterEpoch("partição-isolada"));
        assertEquals(ErrorCode.TIMEOUT, clientTimeout.code(), clientTimeout.getMessage());
        WriterEpochAllocator majoritySide = rogueOn(b);
        burst(List.of(() -> retrying(() -> majoritySide.acquire("maioria", REQUEST_TIMEOUT))), 4, 10, history,
                failures, null);
        assertEquals(0, failures.get());
        heal(leader);
        heal(b);
        majoritySide.close();
        // O líder volta a alcançar a maioria e é corrigido pela recusa dos votantes que subiram no outro lado.
        burst(List.of(() -> acquireVia(b)), 4, 10, history, failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();

        // Troca de líder entre o PROMISE aceito pela maioria e a resposta.
        AtomicBoolean armed = new AtomicBoolean(true);
        CountDownLatch reached = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicLong reservedStart = new AtomicLong();
        AtomicLong reservedEnd = new AtomicLong();
        WriterEpochAllocator.Hooks pauseAfterQuorum = new WriterEpochAllocator.Hooks() {
            @Override
            public void afterPromiseQuorum(long rangeStart, long rangeEnd) {
                if (!armed.compareAndSet(true, false)) {
                    return;
                }
                reservedStart.set(rangeStart);
                reservedEnd.set(rangeEnd);
                reached.countDown();
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("líder fechado durante a pausa", e);
                }
            }
        };
        harness.nodes().forEach(node -> node.writerEpochHandler().hooks(pauseAfterQuorum));
        long maxBeforeCrash = history.maxValue();
        Future<Long> pending = pool.submit(() -> history.record(() -> patient.acquireWriterEpoch("partição-pendente")));
        assertTrue(reached.await(30, TimeUnit.SECONDS), "o líder chegou à pausa depois da maioria");
        leader.close();
        release.countDown();
        long retried = pending.get(150, TimeUnit.SECONDS);
        assertTrue(retried > reservedEnd.get(), "o pedido pendente retenta e recebe um valor novo: " + retried
                + " reservado=[" + reservedStart.get() + ", " + reservedEnd.get() + "]");
        assertTrue(retried > maxBeforeCrash);
        burst(List.of(() -> acquireVia(b), () -> patient.acquireWriterEpoch("depois-da-troca")), 4, 20, history,
                failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
        for (Op op : history.snapshot()) {
            assertFalse(op.value() >= reservedStart.get() && op.value() <= reservedEnd.get(),
                    "o valor reservado pelo líder que caiu nunca é devolvido: " + op);
        }
    }

    @Test
    void perdaDoArquivoNumNoERestartDeTodosOsNos(@TempDir Path base) throws Exception {
        startCluster(base, 3);
        NgrrdStorageNode leader = harness.leaderNode();
        NgrrdClusterClient client = connectClient(Duration.ofSeconds(120));
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> acquireVia(leader), () -> client.acquireWriterEpoch("antes")), 4, 20, history, failures,
                null);

        // Perda do arquivo de teto num nó (minoria): sem efeito.
        int lostIndex = harness.nodes().indexOf(followersOf(leader).get(0));
        Path lostFile = stateFile(harness.nodes().get(lostIndex));
        long beforeLoss = history.maxValue();
        harness.stopStorageNode(lostIndex);
        Files.delete(lostFile);
        NgrrdStorageNode recovered = harness.startStorageNode(lostIndex);
        burst(List.of(() -> acquireVia(leader)), 4, 10, history, failures, null);
        awaitTrue("bootstrap do nó sem arquivo", () -> recovered.writerEpochHandler().state().isReady());
        assertTrue(recovered.writerEpochHandler().state().ceiling() >= beforeLoss,
                "o nó volta com o teto da maioria: " + recovered.writerEpochHandler().state().ceiling());
        awaitProviders(allIds());
        burst(List.of(() -> acquireVia(recovered), () -> acquireVia(leader)), 4, 10, history, failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();

        // Restart de todos os nós: para todos e só então sobe todos.
        long lastBefore = history.maxValue();
        for (int i = 0; i < harness.nodes().size(); i++) {
            harness.stopStorageNode(i);
        }
        for (int i = 0; i < harness.nodes().size(); i++) {
            harness.startStorageNode(i);
        }
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        awaitProviders(allIds());
        long first = history.record(() -> client.acquireWriterEpoch("depois-do-restart"));
        assertTrue(first > lastBefore, "a primeira época depois do restart é maior que a última de antes");
        burst(List.of(() -> acquireVia(harness.nodes().get(1))), 4, 10, history, failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
    }

    @Test
    void forgetConcorrenteComRajadaEEntradaDeNoNovo(@TempDir Path base) throws Exception {
        startCluster(base, 4);
        NgrrdClusterClient admin = connectClient(ACQUIRE_BUDGET);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        NgrrdStorageNode gone = followers.get(0);
        List<NgrrdStorageNode> alive = harness.nodes().stream().filter(node -> node != gone).toList();
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> acquireVia(leader)), 4, 10, history, failures, null);

        gone.close();
        List<AdminForgetResponse> forgot = new ArrayList<>();
        burst(List.of(() -> acquireVia(alive.get(1)), () -> admin.acquireWriterEpoch("rajada")), 6, 60, history,
                failures, () -> forgot.add(forgetWhenAccepted(admin, gone.nodeId())));
        assertEquals(0, failures.get());
        assertEquals(SeriesStatus.OK, forgot.get(0).status(), String.valueOf(forgot.get(0)));
        awaitTrue("forget de " + gone.nodeId() + " no catálogo do líder",
                () -> leader.catalog().nodeStatusLocal(gone.nodeId()).isEmpty());
        history.assertLinearizable();

        // Entrada de um nó novo, seguida de alocação.
        long beforeJoin = history.maxValue();
        NgrrdStorageNode fresh = harness.addStorageNode(builder -> builder.requestTimeout(REQUEST_TIMEOUT));
        awaitTrue("bootstrap do nó novo", () -> fresh.writerEpochHandler().state().isReady());
        assertTrue(fresh.writerEpochHandler().state().ceiling() >= beforeJoin);
        Set<String> expected = alive.stream().map(NgrrdStorageNode::nodeId).collect(Collectors.toSet());
        expected.add(fresh.nodeId());
        awaitProviders(expected);
        burst(List.of(() -> acquireVia(fresh), () -> acquireVia(leader)), 4, 20, history, failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
    }

    @Test
    void corrupcaoEmMinoriaEEntradaDeNoNovoDuranteParticaoNaoRepetemValor(@TempDir Path base) throws Exception {
        startCluster(base, 3);
        NgrrdStorageNode leader = harness.leaderNode();
        NgrrdStorageNode b = followersOf(leader).get(0);
        int corruptIndex = harness.nodes().indexOf(followersOf(leader).get(1));
        NgrrdClusterClient client = connectClient(ACQUIRE_BUDGET);
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> acquireVia(leader)), 4, 10, history, failures, null);

        Path corruptFile = stateFile(harness.nodes().get(corruptIndex));
        harness.stopStorageNode(corruptIndex);
        byte[] bytes = Files.readAllBytes(corruptFile);
        bytes[6] ^= 0x5A;
        Files.write(corruptFile, bytes);
        NgrrdStorageNode corrupt = harness.startStorageNode(corruptIndex);
        assertEquals(WriterEpochState.Kind.CORRUPT, corrupt.writerEpochHandler().state().kind());

        // Partição: {líder, b} | {corrompido, novo}.
        String freshId = "storage-" + harness.nodes().size();
        isolate(leader, Set.of(corrupt.nodeId(), freshId));
        isolate(b, Set.of(corrupt.nodeId(), freshId));
        isolate(corrupt, Set.of(leader.nodeId(), b.nodeId()));
        NgrrdStorageNode fresh = harness.addStorageNode(builder -> builder.requestTimeout(REQUEST_TIMEOUT));
        assertEquals(freshId, fresh.nodeId());
        isolate(fresh, Set.of(leader.nodeId(), b.nodeId()));
        // Com o nó novo registrado, V tem 4 nós e só 2 votam (o corrompido e o novo estão fora): sem maioria
        // possível, o cliente recebe UNSUPPORTED_BY_NODE.
        awaitTrue("líder vê o nó novo registrado", () -> leader.catalog().nodeStatusLocal(freshId).isPresent());
        NgrrdClusterException unsupported = assertThrows(NgrrdClusterException.class,
                () -> client.acquireWriterEpoch("partição"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, unsupported.code(), unsupported.getMessage());

        // Durante a partição o lado do líder aloca enquanto V permitir; o lado do nó novo nunca reúne maioria.
        AtomicInteger partitionFailures = new AtomicInteger();
        burst(List.of(() -> acquireVia(b, Duration.ofSeconds(5))), 4, 10, history, partitionFailures, null);
        WriterEpochAllocator minority = rogueOn(fresh);
        for (int i = 0; i < 5; i++) {
            NgrrdClusterException refused = assertThrows(NgrrdClusterException.class,
                    () -> minority.acquire("minoria", REQUEST_TIMEOUT));
            assertTrue(refused.code() == ErrorCode.TIMEOUT || refused.code() == ErrorCode.UNSUPPORTED_BY_NODE,
                    refused.getMessage());
        }
        Thread.sleep(3_000L);
        assertFalse(corrupt.writerEpochHandler().state().isReady(), "sem os pares, o corrompido fica fora");
        assertFalse(fresh.writerEpochHandler().state().isReady(), "sem maioria, o nó novo fica fora");

        long beforeHeal = history.maxValue();
        harness.nodes().forEach(WriterEpochProviderClusterTest::heal);
        awaitTrue("bootstrap do corrompido e do novo depois da partição", () ->
                corrupt.writerEpochHandler().state().isReady() && fresh.writerEpochHandler().state().isReady());
        assertTrue(corrupt.writerEpochHandler().state().ceiling() >= beforeHeal, "o corrompido não volta a 0");
        assertTrue(fresh.writerEpochHandler().state().ceiling() >= beforeHeal);
        awaitProviders(allIds());
        burst(List.of(() -> acquireVia(fresh), () -> client.acquireWriterEpoch("depois-da-particao")), 4, 20, history,
                failures, null);
        assertEquals(0, failures.get());
        history.assertLinearizable();
    }

    // ------------------------------------------------------------------------------------------------ apoio

    private void startCluster(Path base, int nodes) throws IOException {
        harness = NgrrdClusterTestHarness.start(base, nodes, builder -> builder.requestTimeout(REQUEST_TIMEOUT));
        harness.awaitLeader();
        harness.awaitNodeStatuses(nodes);
        awaitProviders(allIds());
    }

    /** Cliente com {@code retryTimeout} explícito (o prazo total de {@code acquireWriterEpoch}). */
    private NgrrdClusterClient connectClient(Duration retryTimeout) {
        return harness.connectClient(builder -> builder
                .requestTimeout(REQUEST_TIMEOUT)
                .retryTimeout(retryTimeout)
                .closeTimeout(Duration.ofSeconds(10)));
    }

    private Set<String> allIds() {
        return harness.nodes().stream().map(NgrrdStorageNode::nodeId).collect(Collectors.toSet());
    }

    private List<NgrrdStorageNode> followersOf(NgrrdStorageNode leader) {
        return harness.nodes().stream().filter(node -> node != leader).toList();
    }

    /** Espera o líder ver {@code ids} anunciando {@code writer.epoch.provider}. */
    private void awaitProviders(Set<String> ids) {
        awaitTrue("líder vê " + ids + " anunciando " + StorageCapabilities.WRITER_EPOCH_PROVIDER, () -> {
            Optional<NgrrdStorageNode> leader = harness.nodes().stream().filter(NgrrdStorageNode::isLeader).findFirst();
            if (leader.isEmpty()) {
                return false;
            }
            Set<String> advertising = leader.get().catalog().nodesLocal().stream()
                    .filter(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_PROVIDER))
                    .map(StorageNodeStatus::nodeId)
                    .collect(Collectors.toSet());
            return advertising.containsAll(ids);
        });
    }

    private static Path stateFile(NgrrdStorageNode node) {
        return node.config().volumeDir().resolve(node.config().volumeName()).resolve(WriterEpochState.FILE_NAME);
    }

    /** Alocador montado à parte em {@code node}, sobre os mesmos votantes do líder real. */
    private WriterEpochAllocator rogueOn(NgrrdStorageNode node) {
        WriterEpochRequestHandler handler = node.writerEpochHandler();
        WriterEpochAllocator rogue = new WriterEpochAllocator(handler.peers(),
                WriterEpochRequestHandler.membership(node.catalog(), NodeId.of(node.nodeId()), handler.state(),
                        () -> true), Clock.systemUTC(), REQUEST_TIMEOUT);
        rogues.add(rogue);
        return rogue;
    }

    /** Os pedidos de {@code node} ao registrador deixam de alcançar {@code unreachable}. */
    private static void isolate(NgrrdStorageNode node, Set<String> unreachable) {
        Set<String> blocked = Set.copyOf(unreachable);
        node.writerEpochHandler().hooks(new WriterEpochAllocator.Hooks() {
            @Override
            public void beforePeerCall(String command, String target) {
                if (blocked.contains(target)) {
                    throw new IllegalStateException("partição simulada: " + node.nodeId() + " -> " + target);
                }
            }
        });
    }

    private static void heal(NgrrdStorageNode node) {
        node.writerEpochHandler().hooks(null);
    }

    private static long acquireVia(NgrrdStorageNode via) {
        return acquireVia(via, ACQUIRE_BUDGET);
    }

    /**
     * {@code WRITER_EPOCH_ACQUIRE} ao líder pelo transporte de {@code via}, com retentativa de {@code NOT_LEADER},
     * {@code TIMEOUT} e falha de transporte até {@code budget}; {@code UNSUPPORTED_BY_NODE} propaga na hora.
     */
    private static long acquireVia(NgrrdStorageNode via, Duration budget) {
        long deadline = System.nanoTime() + budget.toNanos();
        NodeId hint = null;
        String last = "sem líder";
        while (System.nanoTime() < deadline) {
            NodeId leader = hint != null ? hint : via.rpc().leaderId().orElse(null);
            hint = null;
            if (leader == null) {
                pause();
                continue;
            }
            WriterEpochAcquireResponse response;
            try {
                response = via.rpc().call(leader, Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("teste"),
                        WriterEpochAcquireResponse.class, REQUEST_TIMEOUT);
            } catch (NgrrdClusterException e) {
                last = e.getMessage();
                pause();
                continue;
            }
            if (response.status() == SeriesStatus.OK) {
                return response.epoch();
            }
            if (response.status() == SeriesStatus.NOT_LEADER) {
                hint = response.leaderNodeId() != null ? NodeId.of(response.leaderNodeId()) : null;
                pause();
                continue;
            }
            if (response.errorCode() == ErrorCode.UNSUPPORTED_BY_NODE) {
                throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, response.message());
            }
            last = response.errorCode() + ": " + response.message();
            pause();
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "acquire via " + via.nodeId() + " sem sucesso: " + last);
    }

    /** Repete {@code call} enquanto falhar com {@code TIMEOUT}, até {@link #ACQUIRE_BUDGET}. */
    private static long retrying(Supplier<Long> call) {
        long deadline = System.nanoTime() + ACQUIRE_BUDGET.toNanos();
        for (;;) {
            try {
                return call.get();
            } catch (NgrrdClusterException e) {
                if (e.code() != ErrorCode.TIMEOUT || System.nanoTime() >= deadline) {
                    throw e;
                }
                pause();
            }
        }
    }

    private static void pause() {
        try {
            Thread.sleep(50L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido", e);
        }
    }

    /**
     * {@code threadsPerSource} chamadores por fonte, cada um com {@code calls} chamadas registradas em
     * {@code history}. {@code during}, se houver, roda com a rajada já em curso.
     */
    private void burst(List<Supplier<Long>> sources, int threadsPerSource, int calls, History history,
            AtomicInteger failures, ThrowingRunnable during) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        AtomicLong done = new AtomicLong();
        List<Future<?>> futures = new ArrayList<>();
        for (Supplier<Long> source : sources) {
            for (int t = 0; t < threadsPerSource; t++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < calls; i++) {
                        try {
                            history.record(source);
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
        if (during != null) {
            long total = (long) sources.size() * threadsPerSource * calls;
            while (done.get() < total / 4) {
                Thread.sleep(5L);
            }
            during.run();
        }
        for (Future<?> future : futures) {
            future.get(300, TimeUnit.SECONDS);
        }
    }

    /** O LEAVE do nó parado chega antes ou depois do comando: repete enquanto o líder recusar. */
    private static AdminForgetResponse forgetWhenAccepted(NgrrdClusterClient client, String nodeId)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT.toMillis();
        NgrrdClusterException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                return client.forgetNode(nodeId);
            } catch (NgrrdClusterException e) {
                last = e;
                Thread.sleep(500);
            }
        }
        throw new AssertionError("forget-node nunca foi aceito: " + (last != null ? last.getMessage() : "?"), last);
    }

    private static void awaitTrue(String description, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + AWAIT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrompido aguardando: " + description);
            }
        }
        fail("Condição não satisfeita a tempo (" + AWAIT + "): " + description);
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
