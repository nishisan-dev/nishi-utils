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
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResponse;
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
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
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
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Registrador de época do escritor num cluster real em processo (8.16.0, desenho T14 rev. 2.2, §10-7): storage nodes
 * reais com handshake, gossip e eleição, e a configuração de votantes formada pelo {@code writer-epoch-init} no
 * início de cada cenário. Cada cenário com injeção de falhas verifica a linearizabilidade sobre o histórico inteiro
 * de chamadas: valores distintos e, para quaisquer duas chamadas em que uma terminou antes de a outra começar, a
 * segunda recebeu valor maior.
 *
 * <p>As chamadas vêm de clientes ({@link NgrrdClusterClient#acquireWriterEpoch}) e, para variar a origem, do
 * protocolo direto de storage nodes ({@code WRITER_EPOCH_ACQUIRE}). As partições são simuladas nos pedidos do
 * registrador ({@link WriterEpochRequestHandler.PeerHooks}), não no transporte do NGrid: a liderança não muda por
 * causa delas. "Dois líderes" são o líder real e um alocador avulso num seguidor, sobre os mesmos nós e com o relógio
 * parado: o registrador não confia na liderança do NGrid, então os dois disputam de verdade.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS)
class WriterEpochProviderClusterTest {

    private static final Duration AWAIT = Duration.ofSeconds(150);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration ACQUIRE_BUDGET = Duration.ofSeconds(60);
    private static final Clock FROZEN = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);

    private NgrrdClusterTestHarness harness;
    private NgrrdClusterClient admin;
    private final List<WriterEpochAllocator> rogues = new ArrayList<>();
    private final ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
    /** Mensagens das chamadas que falharam nas rajadas (diagnóstico nas asserções de "0 falhas"). */
    private final List<String> failureMessages = new java.util.concurrent.CopyOnWriteArrayList<>();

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
        startCluster(base, 3, true);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        History history = new History();

        // Milhares de chamadas de dois clientes em paralelo, pela API pública.
        AtomicInteger failures = new AtomicInteger();
        NgrrdClusterClient first = connectClient(ACQUIRE_BUDGET);
        NgrrdClusterClient second = connectClient(ACQUIRE_BUDGET);
        burst(List.of(() -> first.acquireWriterEpoch("partição-1"), () -> second.acquireWriterEpoch("partição-2")), 8,
                150, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        assertEquals(2 * 8 * 150, history.size());
        history.assertLinearizable();

        // O mesmo pelo protocolo, de dois storage nodes diferentes.
        burst(List.of(() -> acquireVia(followers.get(0)), () -> acquireVia(followers.get(1))), 8, 50, history,
                failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
        var leaderMetrics = leader.writerEpochHandler().allocator().metrics();
        assertTrue(leaderMetrics.get("writerEpoch.rounds") < leaderMetrics.get("writerEpoch.acquired"),
                "commit em grupo no líder: " + leaderMetrics);

        // Dois líderes simultâneos, os dois com commit em grupo (k > 1), sobre os mesmos nós.
        WriterEpochAllocator rogue = rogueOn(followers.get(0));
        burst(List.of(() -> acquireVia(followers.get(1)),
                () -> retrying(() -> rogue.acquire("rebelde", REQUEST_TIMEOUT))), 6, 100, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
        assertTrue(rogue.metrics().get("writerEpoch.rounds") < rogue.metrics().get("writerEpoch.acquired"),
                "commit em grupo no segundo líder: " + rogue.metrics());
        System.out.println("WRITER_EPOCH_CLUSTER disputa líder=" + leader.writerEpochHandler().allocator().metrics()
                + " segundo=" + rogue.metrics());
    }

    @Test
    void particaoDeMinoriaETrocaDeLiderNoMeioDoIncremento(@TempDir Path base) throws Exception {
        startCluster(base, 3, true);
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
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());

        // O líder isolado dos dois votantes (minoria): sem maioria, TIMEOUT; depois de K ondas seguidas sem resposta
        // a falta vira estável (UNSUPPORTED_BY_NODE com a ação). O lado majoritário segue alocando.
        isolate(leader, Set.of(b.nodeId(), c.nodeId()));
        isolate(b, Set.of(leader.nodeId()));
        assertNoMajority(assertThrows(NgrrdClusterException.class, () -> acquireVia(b, Duration.ofSeconds(8))));
        assertNoMajority(assertThrows(NgrrdClusterException.class,
                () -> impatient.acquireWriterEpoch("partição-isolada")));
        WriterEpochAllocator majoritySide = rogueOn(b);
        burst(List.of(() -> retrying(() -> majoritySide.acquire("maioria", REQUEST_TIMEOUT))), 4, 10, history,
                failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        heal(leader);
        heal(b);
        majoritySide.close();
        // O líder volta a alcançar a maioria e é corrigido pela recusa dos votantes que subiram no outro lado.
        burst(List.of(() -> acquireVia(b)), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();

        // Troca de líder entre o PROMISE aceito pela maioria e a resposta.
        AtomicBoolean armed = new AtomicBoolean(true);
        CountDownLatch reached = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicLong reservedStart = new AtomicLong();
        AtomicLong reservedEnd = new AtomicLong();
        WriterEpochLeader.Hooks pauseAfterQuorum = new WriterEpochLeader.Hooks() {
            @Override
            public void afterPromiseQuorum(long start, long end, Set<String> acceptedBy) {
                if (!armed.compareAndSet(true, false)) {
                    return;
                }
                reservedStart.set(start);
                reservedEnd.set(end);
                reached.countDown();
                try {
                    release.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("líder fechado durante a pausa", e);
                }
            }
        };
        harness.nodes().forEach(node -> node.writerEpochHandler().allocator().hooks(pauseAfterQuorum));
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
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
        for (long value : history.values()) {
            assertFalse(value >= reservedStart.get() && value <= reservedEnd.get(),
                    "o valor reservado pelo líder que caiu nunca é devolvido: " + value);
        }
    }

    @Test
    void perdaDoArquivoNumNoAdmitReparaERestartDeTodosOsNos(@TempDir Path base) throws Exception {
        startCluster(base, 3, true);
        NgrrdStorageNode leader = harness.leaderNode();
        NgrrdClusterClient client = connectClient(Duration.ofSeconds(120));
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> acquireVia(leader), () -> client.acquireWriterEpoch("antes")), 4, 20, history, failures,
                null);

        // Perda do arquivo num nó (minoria): encarnação nova, fora até o admit; a maioria segue alocando.
        int lostIndex = harness.nodes().indexOf(followersOf(leader).get(0));
        String lostId = harness.nodes().get(lostIndex).nodeId();
        NgrrdStorageNode recovered = harness.restartStorageNode(lostIndex,
                config -> deleteQuietly(config.volumeDir().resolve(config.volumeName())
                        .resolve(WriterEpochState.FILE_NAME)), lookup -> lookup);
        assertEquals(0L, recovered.writerEpochHandler().state().register().mv(), "arquivo novo: sem configuração");
        burst(List.of(() -> acquireVia(harness.leaderNode())), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        awaitTrue("status do admin lista " + lostId + " pendente de admit",
                () -> pendingAdmitQuietly().contains(lostId));

        // writer-epoch-admit repara o nó (reencarnação: decide do slot seguinte).
        AdminWriterEpochResponse admitted = admitWhenAccepted(lostId);
        assertEquals("admitido", admitted.action(), String.valueOf(admitted));
        assertTrue(recovered.writerEpochHandler().state().register().committed());
        awaitProviders(allIds());
        burst(List.of(() -> acquireVia(recovered), () -> acquireVia(harness.leaderNode())), 4, 10, history, failures,
                null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();

        // Restart de todos os nós: para todos e só então sobe todos; a configuração vive nos arquivos.
        long lastBefore = history.maxValue();
        for (int i = 0; i < harness.nodes().size(); i++) {
            harness.stopStorageNode(i);
        }
        for (int i = 0; i < harness.nodes().size(); i++) {
            harness.startStorageNode(i);
        }
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        long first = history.record(() -> client.acquireWriterEpoch("depois-do-restart"));
        assertTrue(first > lastBefore, "a primeira época depois do restart é maior que a última de antes");
        burst(List.of(() -> acquireVia(harness.nodes().get(1))), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
    }

    @Test
    void restartDeUmNoComOutroForaMantemOProviderAtendendo(@TempDir Path base) throws Exception {
        startCluster(base, 3, true);
        NgrrdClusterClient client = connectClient(ACQUIRE_BUDGET);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        int downIndex = harness.nodes().indexOf(followers.get(0));
        int restartIndex = harness.nodes().indexOf(followers.get(1));
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> client.acquireWriterEpoch("antes")), 4, 10, history, failures, null);

        // Um nó fora e outro reiniciando com o próprio volume: o reiniciado mantém a encarnação e a configuração, e
        // o provider atende com 2 de 3 sem admit.
        long incarnation = harness.nodes().get(restartIndex).writerEpochHandler().state().register().incarnation();
        harness.stopStorageNode(downIndex);
        harness.stopStorageNode(restartIndex);
        NgrrdStorageNode restarted = harness.startStorageNode(restartIndex);
        assertEquals(incarnation, restarted.writerEpochHandler().state().register().incarnation());
        assertTrue(restarted.writerEpochHandler().state().register().committed());
        burst(List.of(() -> client.acquireWriterEpoch("com-um-fora")), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
    }

    @Test
    void forgetConcorrenteComRajadaEAdmitDeNoNovo(@TempDir Path base) throws Exception {
        startCluster(base, 4, true);
        NgrrdStorageNode leader = harness.leaderNode();
        List<NgrrdStorageNode> followers = followersOf(leader);
        NgrrdStorageNode gone = followers.get(0);
        List<NgrrdStorageNode> alive = harness.nodes().stream().filter(node -> node != gone).toList();
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> acquireVia(leader)), 4, 10, history, failures, null);

        // forget de um votante parado durante a rajada: decide C_s ∖ {gone} com a maioria dos 4 (3 vivos).
        gone.close();
        List<AdminForgetResponse> forgot = new ArrayList<>();
        burst(List.of(() -> acquireVia(alive.get(1)), () -> admin.acquireWriterEpoch("rajada")), 6, 60, history,
                failures, () -> forgot.add(forgetWhenAccepted(gone.nodeId())));
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        assertEquals(SeriesStatus.OK, forgot.get(0).status(), String.valueOf(forgot.get(0)));
        awaitTrue("forget de " + gone.nodeId() + " no catálogo do líder",
                () -> leader.catalog().nodeStatusLocal(gone.nodeId()).isEmpty());
        assertFalse(leader.writerEpochHandler().state().register().voters().containsKey(gone.nodeId()),
                "o votante esquecido saiu da configuração");
        history.assertLinearizable();

        // Entrada de um nó novo: fora da configuração até o writer-epoch-admit.
        NgrrdStorageNode fresh = harness.addStorageNode(builder -> builder.requestTimeout(REQUEST_TIMEOUT));
        awaitTrue("líder vê " + fresh.nodeId() + " com writer.epoch.acquire", () -> leader.catalog()
                .nodeStatusLocal(fresh.nodeId())
                .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_ACQUIRE)).orElse(false));
        assertEquals(0L, fresh.writerEpochHandler().state().register().mv());
        AdminWriterEpochResponse admitted = admitWhenAccepted(fresh.nodeId());
        assertEquals("admitido", admitted.action(), String.valueOf(admitted));
        Set<String> expected = alive.stream().map(NgrrdStorageNode::nodeId).collect(Collectors.toSet());
        expected.add(fresh.nodeId());
        assertEquals(expected, admitted.voters().keySet());
        burst(List.of(() -> acquireVia(fresh), () -> acquireVia(leader)), 4, 20, history, failures, null);
        // Um membro que não recebeu o SYNC do decide a tempo (o decide vale com a maioria) fica atrasado com a mesma
        // encarnação; a alocação só o reinstala quando ele faz falta à maioria, e o writer-epoch-admit dele faz o SYNC
        // na hora (ação "sync"). Para os demais o admit é no-op ("jaMembro").
        awaitTrue(() -> "líder vê " + expected + " anunciando " + StorageCapabilities.WRITER_EPOCH_PROVIDER + "; "
                + providerDiagnostics(expected), () -> {
            Set<String> missing = new HashSet<>(expected);
            missing.removeAll(providers());
            for (String node : missing) {
                String action = admitWhenAccepted(node).action();
                assertTrue(Set.of("sync", "jaMembro").contains(action), node + ": " + action);
            }
            return missing.isEmpty();
        });
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
    }

    @Test
    void semInitAAquisicaoPedeOInitEResetComInitNovoComecaAcimaDoTetoPreservado(@TempDir Path base)
            throws Exception {
        startCluster(base, 3, false);
        NgrrdClusterClient client = connectClient(Duration.ofSeconds(20));
        NgrrdClusterException before = assertThrows(NgrrdClusterException.class,
                () -> client.acquireWriterEpoch("antes-do-init"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, before.code(), before.getMessage());
        assertTrue(before.getMessage().contains("writer-epoch-init"), before.getMessage());

        initAll();
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> client.acquireWriterEpoch("depois-do-init")), 4, 20, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());

        // Init duplicado: recusado com o comando de saída.
        NgrrdClusterException duplicate = assertThrows(NgrrdClusterException.class,
                () -> admin.writerEpochInit(allIds(), Set.of()));
        assertTrue(duplicate.getMessage().contains("writer-epoch-reset"), duplicate.getMessage());

        // reset de todos: o registrador volta a "não inicializado"; o init novo começa acima do teto preservado.
        AdminWriterEpochResponse reset = admin.writerEpochReset(allIds());
        assertEquals(new HashSet<>(allIds()), new HashSet<>(reset.nodes()));
        NgrrdClusterException afterReset = assertThrows(NgrrdClusterException.class,
                () -> client.acquireWriterEpoch("depois-do-reset"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, afterReset.code(), afterReset.getMessage());
        long lastBefore = history.maxValue();
        initAll();
        long first = history.record(() -> client.acquireWriterEpoch("depois-do-init-novo"));
        assertTrue(first > lastBefore, "época da linhagem nova acima da antiga: " + first + " <= " + lastBefore);
        history.assertLinearizable();
    }

    @Test
    void arquivoCorrompidoEmMinoriaMarcaOStatusEOAdmitReincorpora(@TempDir Path base) throws Exception {
        startCluster(base, 3, true);
        NgrrdStorageNode leader = harness.leaderNode();
        NgrrdClusterClient client = connectClient(ACQUIRE_BUDGET);
        History history = new History();
        AtomicInteger failures = new AtomicInteger();
        burst(List.of(() -> client.acquireWriterEpoch("antes")), 4, 10, history, failures, null);

        int corruptIndex = harness.nodes().indexOf(followersOf(leader).get(0));
        String corruptId = harness.nodes().get(corruptIndex).nodeId();
        NgrrdStorageNode corrupt = harness.restartStorageNode(corruptIndex, config -> {
            Path file = config.volumeDir().resolve(config.volumeName()).resolve(WriterEpochState.FILE_NAME);
            try {
                byte[] bytes = Files.readAllBytes(file);
                bytes[bytes.length / 2] ^= 0x5A;
                Files.write(file, bytes);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }, lookup -> lookup);
        assertTrue(corrupt.writerEpochHandler().state().register().corruptOrigin());
        awaitTrue("líder vê " + corruptId + " com " + StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT,
                () -> harness.leaderNode().catalog().nodeStatusLocal(corruptId)
                        .map(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT))
                        .orElse(false));
        burst(List.of(() -> client.acquireWriterEpoch("com-corrompido")), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());

        AdminWriterEpochResponse admitted = admitWhenAccepted(corruptId);
        assertEquals("admitido", admitted.action(), String.valueOf(admitted));
        burst(List.of(() -> acquireVia(corrupt)), 4, 10, history, failures, null);
        assertEquals(0, failures.get(), () -> "falhas: " + failureMessages.stream().limit(5).toList());
        history.assertLinearizable();
    }

    // ------------------------------------------------------------------------------------------------ apoio

    /** Sem maioria: {@code TIMEOUT} transitório ou, depois de K ondas sem resposta, a falta estável com a ação. */
    private static void assertNoMajority(NgrrdClusterException failure) {
        if (failure.code() == ErrorCode.TIMEOUT) {
            return;
        }
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, failure.code(), failure.getMessage());
        // Sem maioria possível, forget-node não decide: a saída é subir os nós em silêncio.
        assertTrue(failure.getMessage().contains("sem resposta em") && failure.getMessage().contains("saída: suba"),
                failure.getMessage());
    }

    private void startCluster(Path base, int nodes, boolean init) throws IOException {
        harness = NgrrdClusterTestHarness.start(base, nodes, builder -> builder.requestTimeout(REQUEST_TIMEOUT));
        harness.awaitLeader();
        harness.awaitNodeStatuses(nodes);
        admin = connectClient(ACQUIRE_BUDGET);
        if (init) {
            initAll();
        }
    }

    /** {@code writer-epoch-init --expect <todos>}, repetindo enquanto o líder ainda não vê todos os nós. */
    private void initAll() {
        Set<String> all = allIds();
        long deadline = System.nanoTime() + AWAIT.toNanos();
        for (;;) {
            try {
                AdminWriterEpochResponse response = admin.writerEpochInit(all, Set.of());
                assertEquals(all, response.voters().keySet());
                break;
            } catch (NgrrdClusterException e) {
                boolean transientRefusal = e.code() == ErrorCode.TIMEOUT || e.code() == ErrorCode.NO_LEADER
                        || e.getMessage().contains("inalcançável") || e.getMessage().contains("versão anterior")
                        || e.getMessage().contains("não formou na cerca");
                if (System.nanoTime() >= deadline || !transientRefusal) {
                    throw e;
                }
                pause(500);
            }
        }
        awaitProviders(all);
    }

    /** {@code writer-epoch-admit}, repetindo enquanto o líder ainda não vê o nó (catálogo, malha ou capacidade). */
    private AdminWriterEpochResponse admitWhenAccepted(String nodeId) {
        long deadline = System.nanoTime() + AWAIT.toNanos();
        for (;;) {
            try {
                return admin.writerEpochAdmit(nodeId, false);
            } catch (NgrrdClusterException e) {
                if (System.nanoTime() >= deadline) {
                    throw e;
                }
                pause(500);
            }
        }
    }

    /** Pendentes de admit no status do admin; vazio se o status falhar agora. */
    private List<String> pendingAdmitQuietly() {
        try {
            return admin.clusterStatus().writerEpochPendingAdmit();
        } catch (NgrrdClusterException e) {
            return List.of();
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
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

    /** Espera o líder ver {@code ids} anunciando {@code writer.epoch.provider} e marcados como votantes no espelho. */
    private void awaitProviders(Set<String> ids) {
        awaitTrue(() -> "líder vê " + ids + " anunciando " + StorageCapabilities.WRITER_EPOCH_PROVIDER + "; "
                + providerDiagnostics(ids), () -> providers().containsAll(ids));
    }

    /** Para a mensagem de falha: capacidade e marca de votante no catálogo do líder e o registrador de cada nó. */
    private String providerDiagnostics(Set<String> ids) {
        Optional<NgrrdStorageNode> leader = harness.nodes().stream().filter(NgrrdStorageNode::isLeader).findFirst();
        StringBuilder out = new StringBuilder("líder=" + leader.map(NgrrdStorageNode::nodeId).orElse("-"));
        for (String id : new java.util.TreeSet<>(ids)) {
            Optional<StorageNodeStatus> status = leader.flatMap(node -> node.catalog().nodeStatusLocal(id));
            Optional<NgrrdStorageNode> node = harness.nodes().stream().filter(n -> n.nodeId().equals(id)).findFirst();
            out.append(" | ").append(id).append(": provider=")
                    .append(status.map(s -> s.advertises(StorageCapabilities.WRITER_EPOCH_PROVIDER)).orElse(null))
                    .append(" votante=").append(status.map(StorageNodeStatus::writerEpochVoter).orElse(null))
                    .append(" reg=").append(node.map(n -> n.writerEpochHandler().state().register().toString())
                            .orElse("-"));
        }
        return out.toString();
    }

    /** Nós que o líder vê anunciando {@code writer.epoch.provider} e marcados como votantes no espelho. */
    private Set<String> providers() {
        Optional<NgrrdStorageNode> leader = harness.nodes().stream().filter(NgrrdStorageNode::isLeader).findFirst();
        if (leader.isEmpty()) {
            return Set.of();
        }
        return leader.get().catalog().nodesLocal().stream()
                .filter(status -> status.advertises(StorageCapabilities.WRITER_EPOCH_PROVIDER)
                        && status.writerEpochVoter())
                .map(StorageNodeStatus::nodeId)
                .collect(Collectors.toSet());
    }

    /** Alocador avulso em {@code node} com o relógio parado, sobre os mesmos nós do líder real. */
    private WriterEpochAllocator rogueOn(NgrrdStorageNode node) {
        PlacementRequestHandler.LeaderView everyone = new PlacementRequestHandler.LeaderView() {
            @Override
            public boolean isLeader() {
                return true;
            }

            @Override
            public Optional<String> leaderId() {
                return Optional.of(node.nodeId());
            }

            @Override
            public Set<String> reachableNodeIds() {
                return node.catalog().nodesLocal().stream().map(StorageNodeStatus::nodeId)
                        .collect(Collectors.toUnmodifiableSet());
            }
        };
        WriterEpochLeader.Environment environment = WriterEpochRequestHandler.environment(node.nodeId(),
                node.catalog(), LeaderStatusWriter.of(node.node()), everyone::reachableNodeIds, everyone, () -> true,
                FROZEN, REQUEST_TIMEOUT);
        WriterEpochAllocator rogue = node.writerEpochHandler().detachedAllocator(environment);
        rogues.add(rogue);
        return rogue;
    }

    /** Os pedidos de {@code node} ao registrador deixam de alcançar {@code unreachable}. */
    private static void isolate(NgrrdStorageNode node, Set<String> unreachable) {
        Set<String> blocked = Set.copyOf(unreachable);
        node.writerEpochHandler().peerHooks(new WriterEpochRequestHandler.PeerHooks() {
            @Override
            public void beforePeerCall(String command, String target) {
                if (blocked.contains(target)) {
                    throw new IllegalStateException("partição simulada: " + node.nodeId() + " -> " + target);
                }
            }
        });
    }

    private static void heal(NgrrdStorageNode node) {
        node.writerEpochHandler().peerHooks(null);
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
                pause(50);
                continue;
            }
            WriterEpochAcquireResponse response;
            try {
                response = via.rpc().call(leader, Commands.WRITER_EPOCH_ACQUIRE, new WriterEpochAcquireRequest("teste"),
                        WriterEpochAcquireResponse.class, REQUEST_TIMEOUT);
            } catch (NgrrdClusterException e) {
                last = e.getMessage();
                pause(50);
                continue;
            }
            if (response.status() == SeriesStatus.OK) {
                return response.epoch();
            }
            if (response.status() == SeriesStatus.NOT_LEADER) {
                hint = response.leaderNodeId() != null ? NodeId.of(response.leaderNodeId()) : null;
                pause(50);
                continue;
            }
            if (response.errorCode() == ErrorCode.UNSUPPORTED_BY_NODE) {
                throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, response.message());
            }
            last = response.errorCode() + ": " + response.message();
            pause(50);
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
                pause(50);
            }
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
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
                            failureMessages.add(e.code() + ": " + e.getMessage());
                            System.out.println("WRITER_EPOCH_CLUSTER falha " + e.code() + ": " + e.getMessage());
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
    private AdminForgetResponse forgetWhenAccepted(String nodeId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT.toMillis();
        String last = "?";
        while (System.currentTimeMillis() < deadline) {
            try {
                AdminForgetResponse response = admin.forgetNode(nodeId);
                if (response.status() == SeriesStatus.OK) {
                    return response;
                }
                last = String.valueOf(response);
            } catch (NgrrdClusterException e) {
                last = e.getMessage();
            }
            Thread.sleep(500);
        }
        throw new AssertionError("forget-node nunca foi aceito: " + last);
    }

    private static void awaitTrue(String description, BooleanSupplier condition) {
        awaitTrue(() -> description, condition);
    }

    /** Como {@link #awaitTrue(String, BooleanSupplier)}, com a descrição montada só na falha (diagnóstico). */
    private static void awaitTrue(Supplier<String> description, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + AWAIT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrompido aguardando: " + description.get());
            }
        }
        fail("Condição não satisfeita a tempo (" + AWAIT + "): " + description.get());
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** Histórico de chamadas com início, fim e valor, para a verificação de linearizabilidade. */
    static final class History {
        private record Op(long startNanos, long endNanos, long value) {
        }

        private final ReentrantLock lock = new ReentrantLock();
        private final List<Op> ops = new ArrayList<>();

        long record(Supplier<Long> call) {
            long start = System.nanoTime();
            long value = call.get();
            long end = System.nanoTime();
            lock.lock();
            try {
                ops.add(new Op(start, end, value));
            } finally {
                lock.unlock();
            }
            return value;
        }

        private List<Op> snapshot() {
            lock.lock();
            try {
                return List.copyOf(ops);
            } finally {
                lock.unlock();
            }
        }

        int size() {
            return snapshot().size();
        }

        long maxValue() {
            return snapshot().stream().mapToLong(Op::value).max().orElse(0L);
        }

        List<Long> values() {
            return snapshot().stream().map(Op::value).toList();
        }

        /** Valores distintos e, se {@code a} terminou antes de {@code b} começar, {@code a.value < b.value}. */
        void assertLinearizable() {
            List<Op> all = snapshot();
            Set<Long> distinct = new HashSet<>();
            for (Op op : all) {
                assertTrue(distinct.add(op.value()), "época repetida: " + op.value());
            }
            List<Op> byEnd = new ArrayList<>(all);
            byEnd.sort(Comparator.comparingLong(Op::endNanos));
            long[] ends = byEnd.stream().mapToLong(Op::endNanos).toArray();
            long[] prefixMax = new long[byEnd.size()];
            long max = Long.MIN_VALUE;
            for (int i = 0; i < byEnd.size(); i++) {
                max = Math.max(max, byEnd.get(i).value());
                prefixMax[i] = max;
            }
            for (Op op : all) {
                // última chamada que terminou estritamente antes de op começar
                int before = Arrays.binarySearch(ends, op.startNanos());
                before = before >= 0 ? before - 1 : -before - 2;
                while (before >= 0 && ends[before] >= op.startNanos()) {
                    before--;
                }
                if (before >= 0) {
                    assertTrue(prefixMax[before] < op.value(), "ordem de tempo real violada: " + op.value()
                            + " pedido depois de uma chamada que devolveu " + prefixMax[before]);
                }
            }
        }
    }
}
