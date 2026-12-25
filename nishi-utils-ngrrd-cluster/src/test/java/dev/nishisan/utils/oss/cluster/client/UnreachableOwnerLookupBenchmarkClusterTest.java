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

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.NgrrdClusterTestHarness;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.NodeTestHooks;
import dev.nishisan.utils.oss.cluster.node.StorageRequestHandler;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import java.util.logging.Level;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Medição, desligada por padrão, das consultas que os clientes fazem ao líder ({@code ngrrd.catalog.lookup}) quando
 * um storage node fica inalcançável ou volta sem conhecer as próprias séries. Imprime uma linha
 * {@code LEADER_LOOKUP_COST} por cenário e não tem asserção de tempo.
 *
 * <pre>
 * mvn -pl nishi-utils-ngrrd-cluster test -Pngrrd-cluster -Dtest=UnreachableOwnerLookupBenchmarkClusterTest \
 *     -Dngrrd.leaderLookup.benchmark=true -Dngrrd.leaderLookup.series=2000 -Dngrrd.leaderLookup.repetitions=1
 * </pre>
 *
 * <p>Fases, cada uma com 1 e 4 clientes (cada cliente tem as próprias séries):</p>
 * <ul>
 *   <li>{@code capacity}: só a consulta, com uma chave por pedido e com lotes, para saber quanto o líder atende;</li>
 *   <li>{@code pool}: o pool de reabertura do cliente ({@code reopenParallelism}) de verdade. O dono está vivo, mas
 *       responde {@code WRONG_OWNER} sem dono na primeira escrita de cada série, como um nó que voltou com a réplica
 *       do catálogo vazia. É o único caminho de escrita que reabre a série, e portanto pergunta ao líder;</li>
 *   <li>{@code write}: escrita em handles abertos com o dono morto, sem nenhuma ajuda do teste;</li>
 *   <li>{@code reopen}: o dono está morto e o teste chama a reabertura do handle, a mesma que o pool chama, com N
 *       threads;</li>
 *   <li>{@code open} e {@code read}: 64 threads da aplicação abrindo e lendo séries do dono morto;</li>
 *   <li>{@code return}: o dono morto volta e as escritas retidas saem.</li>
 * </ul>
 *
 * <p>{@code placement=confirmed}: o líder ainda aponta o nó antigo. {@code placement=moved}: já aponta outro.</p>
 */
@EnabledIfSystemProperty(named = "ngrrd.leaderLookup.benchmark", matches = "true")
@Timeout(value = 115, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class UnreachableOwnerLookupBenchmarkClusterTest {

    private static final int SERIES_PER_CLIENT = Integer.getInteger("ngrrd.leaderLookup.series", 2_000);
    private static final int REPETITIONS = Integer.getInteger("ngrrd.leaderLookup.repetitions", 1);
    private static final int CLIENTS = 4;
    private static final int[] CLIENT_COUNTS = {1, CLIENTS};
    private static final int[] PARALLELISMS = {4, 16, 64};
    private static final int APPLICATION_THREADS = 64;
    private static final int SETUP_THREADS = 64;
    private static final int HEALTHY_WRITERS = 8;
    /** Curto de propósito: com o dono morto confirmado, cada reabertura ocupa a thread por este prazo. */
    private static final Duration RETRY_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration CONFIRMED_WINDOW = RETRY_TIMEOUT.multipliedBy(2).plusSeconds(2);
    private static final Duration WRITE_WINDOW = Duration.ofSeconds(10);
    private static final Duration CAPACITY_WINDOW = Duration.ofSeconds(5);
    private static final long DRAIN_LIMIT_NANOS = TimeUnit.MINUTES.toNanos(10);
    private static final long START = 1_747_339_200_000L;
    private static final ViewQuery QUERY = new ViewQuery(Duration.ofSeconds(8), 1, ConsolidationFunction.AVERAGE, 8);
    private static final String YAML = """
            apiVersion: ngrrd/v1
            kind: MetricSeriesDefinition
            metadata: {name: unreachable-owner-lookup}
            spec:
              time: {baseStepSec: 1}
              identity:
                seriesKeyTemplate: "sensor:{id}"
                tags: [{name: id}]
              dataSources:
                - {name: value, type: GAUGE, heartbeatSec: 10}
              archives:
                rras:
                  - {name: raw, stepSec: 1, rows: 16, cf: [AVERAGE], xff: 0.5}
              storage:
                backend: blob
                objectNaming: {scheme: deterministic, seriesPrefix: series, schemaPrefix: schema}
            """;
    /** Referência forte: sem ela o logger, e o nível posto nele, podem ser coletados. */
    private static final Logger CLUSTER_LOGGER = Logger.getLogger("dev.nishisan.utils.oss.cluster");

    /** Séries que cada nó finge não conhecer até a primeira consulta forte dele. */
    private final Map<String, Set<String>> unknownByNode = new ConcurrentHashMap<>();
    private final AtomicInteger sampleClock = new AtomicInteger();

    private NgrrdClusterTestHarness harness;
    private List<Group> groups;
    private int repetition;

    /** Clientes com o mesmo {@code reopenParallelism}, com os handles das séries deles já abertos. */
    private record Group(int parallelism, List<Member> members) {
        List<Member> first(int count) {
            return members.subList(0, count);
        }
    }

    /** Um cliente, as séries dele e as séries de controle, que ficam nos nós sãos. */
    private record Member(DefaultNgrrdClusterClient client, BoundedRouteCache cache, List<NgrrdHandle> handles,
            List<NgrrdHandle> healthy) {
    }

    /** Séries que um membro grava: as chaves e as tags {@code id}. */
    private static String id(int member, int index) {
        return "victim-" + member + "-" + index;
    }

    private static String key(int member, int index) {
        return "sensor:" + id(member, index);
    }

    @Test
    void medeAsConsultasAoLiderComODonoInalcancavel(@TempDir Path base) throws Exception {
        assertTrue(SERIES_PER_CLIENT > 0 && REPETITIONS > 0, "propriedades têm de ser positivas");
        Level previous = CLUSTER_LOGGER.getLevel();
        // Um aviso por série em retentativa inundaria a saída e entraria na conta.
        CLUSTER_LOGGER.setLevel(Level.SEVERE);
        try {
            for (repetition = 1; repetition <= REPETITIONS; repetition++) {
                measureOnce(base.resolve("repetition-" + repetition));
            }
        } finally {
            CLUSTER_LOGGER.setLevel(previous);
        }
    }

    private void measureOnce(Path base) throws Exception {
        try (NgrrdClusterTestHarness started = NgrrdClusterTestHarness.start(base, 3, builder -> builder
                .rebalanceEnabled(false).maxOpenHandles(100_000).handleIdleTtl(Duration.ofHours(6))
                .reconcileInterval(Duration.ofHours(6)).orphanGrace(Duration.ofHours(6)),
                index -> new MigrationCoordinator.MigrationHooks() { }, this::forgetfulLookup)) {
            harness = started;
            harness.awaitNodeStatuses(3);
            String leader = harness.leaderNode().nodeId();
            List<String> followers = harness.nodes().stream().map(NgrrdStorageNode::nodeId)
                    .filter(id -> !id.equals(leader)).toList();
            String victim = followers.get(0);
            String target = followers.get(1);
            setUp(victim, List.of(leader, target));

            measureCapacity();
            measurePool(victim, target);
            measureDeadOwner(victim, target);
        }
    }

    // ------------------------------------------------------------------ preparação

    private void setUp(String victim, List<String> healthyNodes) throws Exception {
        long started = System.nanoTime();
        groups = new ArrayList<>();
        for (int parallelism : PARALLELISMS) {
            List<Member> members = new ArrayList<>();
            for (int i = 0; i < CLIENTS; i++) {
                DefaultNgrrdClusterClient client = (DefaultNgrrdClusterClient) harness.connectClient(builder -> builder
                        .reopenParallelism(parallelism)
                        .requestTimeout(Duration.ofSeconds(5))
                        .retryTimeout(RETRY_TIMEOUT)
                        .closeTimeout(Duration.ofSeconds(60)));
                members.add(new Member(client, routeCacheOf(client), new ArrayList<>(), new ArrayList<>()));
            }
            groups.add(new Group(parallelism, members));
        }
        long now = System.currentTimeMillis();
        parallel(SETUP_THREADS, CLIENTS * SERIES_PER_CLIENT, i -> harness.leaderNode().catalog().putPlacement(
                key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT), SeriesPlacement.active(victim, now)));
        for (Group group : groups) {
            for (int m = 0; m < CLIENTS; m++) {
                int member = m;
                Member current = group.members().get(m);
                current.handles().addAll(openAll(current.client(), SERIES_PER_CLIENT, i -> id(member, i)));
                List<String> healthyIds = new ArrayList<>();
                for (int i = 0; i < HEALTHY_WRITERS; i++) {
                    String healthyId = "healthy-" + group.parallelism() + "-" + m + "-" + i;
                    healthyIds.add(healthyId);
                    harness.leaderNode().catalog().putPlacement("sensor:" + healthyId,
                            SeriesPlacement.active(healthyNodes.get(i % healthyNodes.size()), now));
                }
                current.healthy().addAll(openAll(current.client(), HEALTHY_WRITERS, healthyIds::get));
            }
        }
        System.out.println("LEADER_LOOKUP_SETUP rep=" + repetition + " clients=" + groups.size() * CLIENTS
                + " seriesPerClient=" + SERIES_PER_CLIENT + " processors=" + Runtime.getRuntime().availableProcessors()
                + " elapsedMs=" + millisSince(started));
    }

    private static List<NgrrdHandle> openAll(NgrrdClusterClient client, int count,
            java.util.function.IntFunction<String> ids) throws Exception {
        NgrrdHandle[] handles = new NgrrdHandle[count];
        parallel(SETUP_THREADS, count, i -> {
            for (int attempt = 1; handles[i] == null; attempt++) {
                try {
                    handles[i] = client.open(YAML, Map.of("id", ids.apply(i)));
                } catch (NgrrdClusterException e) {
                    if (attempt == 5) {
                        throw e;
                    }
                }
            }
        });
        return List.of(handles);
    }

    /** O cache de rotas do cliente, para pôr de volta nele a entrada velha que o cenário precisa. */
    private static BoundedRouteCache routeCacheOf(DefaultNgrrdClusterClient client) throws Exception {
        Field field = PlacementResolver.class.getDeclaredField("cache");
        field.setAccessible(true);
        return (BoundedRouteCache) field.get(client.resolver());
    }

    // ------------------------------------------------------------------ capacidade do líder

    private void measureCapacity() throws Exception {
        List<Member> all = groups.get(0).members();
        for (int clients : CLIENT_COUNTS) {
            for (int threads : PARALLELISMS) {
                capacity(all.subList(0, clients), threads, 1);
            }
            for (int batch : new int[]{100, 500, 2_000}) {
                capacity(all.subList(0, clients), 1, Math.min(batch, SERIES_PER_CLIENT));
            }
        }
    }

    private void capacity(List<Member> members, int threadsPerClient, int batch) throws Exception {
        Recorder latencies = new Recorder();
        AtomicBoolean stopped = new AtomicBoolean();
        int threads = members.size() * threadsPerClient;
        HealthyLoad healthy = HealthyLoad.start(members.get(0), sampleClock);
        long started = System.nanoTime();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int member = t % members.size();
                int offset = t * 31;
                futures.add(pool.submit(() -> {
                    for (int i = offset; !stopped.get(); i += batch) {
                        List<String> keys = new ArrayList<>(batch);
                        for (int k = 0; k < batch; k++) {
                            keys.add(key(member, (i + k) % SERIES_PER_CLIENT));
                        }
                        long t0 = System.nanoTime();
                        members.get(member).client().resolver().resolveExistingAtLeader(keys, RETRY_TIMEOUT);
                        latencies.add(System.nanoTime() - t0);
                    }
                }));
            }
            Thread.sleep(CAPACITY_WINDOW.toMillis());
            stopped.set(true);
            for (Future<?> future : futures) {
                future.get(1, TimeUnit.MINUTES);
            }
        } finally {
            pool.shutdownNow();
        }
        long elapsed = System.nanoTime() - started;
        long[] sorted = latencies.sorted();
        report("capacity", "none", members.size(), threadsPerClient, "batch=" + batch + " lookups=" + sorted.length
                + " lookupsPerSec=" + perSecond(sorted.length, elapsed)
                + " keysPerSec=" + perSecond((long) sorted.length * batch, elapsed)
                + " lookupP50Us=" + percentileMicros(sorted, 50) + " lookupP99Us=" + percentileMicros(sorted, 99)
                + healthy.stop());
    }

    // ------------------------------------------------------------------ pool de reabertura do cliente

    private void measurePool(String victim, String target) throws Exception {
        // Fora da medida: cria os arquivos no destino, que numa troca de dono de verdade já existem lá.
        pool(groups.get(0), CLIENTS, victim, target, false);
        pool(groups.get(0), CLIENTS, target, victim, false);
        for (Group group : groups) {
            baseline(group);
            for (int clients : CLIENT_COUNTS) {
                pool(group, clients, victim, target, true);
                pool(group, clients, target, target, true);
                pool(group, clients, target, victim, true);
                pool(group, clients, victim, victim, true);
            }
        }
    }

    /** Sem falha nenhuma: só as escritas de controle. */
    private void baseline(Group group) throws Exception {
        HealthyLoad healthy = HealthyLoad.start(group.members().get(0), sampleClock);
        Thread.sleep(WRITE_WINDOW.toMillis());
        report("baseline", "none", 1, group.parallelism(), healthy.stop().trim());
    }

    private void pool(Group group, int clients, String from, String to, boolean reported) throws Exception {
        List<Member> members = group.first(clients);
        if (!from.equals(to)) {
            movePlacements(clients, to, List.of(from, to));
        }
        // O nó perde os handles e, na primeira escrita de cada série, responde que não sabe de quem ela é.
        NgrrdStorageNode owner = node(from);
        parallel(SETUP_THREADS, clients * SERIES_PER_CLIENT,
                i -> owner.registry().close(key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT)));
        Set<String> unknown = unknownByNode.get(from);
        for (int i = 0; i < clients * SERIES_PER_CLIENT; i++) {
            unknown.add(key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT));
        }

        HealthyLoad healthy = HealthyLoad.start(members.get(0), sampleClock);
        Usage before = Usage.of(members);
        long started = System.nanoTime();
        writeOnce(members);
        drain(members);
        long elapsed = System.nanoTime() - started;
        Usage used = Usage.of(members).minus(before);
        String control = healthy.stop();
        int stillUnknown = unknown.size();
        unknown.clear();
        if (reported) {
            report("pool", from.equals(to) ? "confirmed" : "moved", clients, group.parallelism(),
                    used.describe(elapsed, clients * SERIES_PER_CLIENT) + latencyOf(members)
                            + " notAsked=" + stillUnknown + control);
        }
    }

    // ------------------------------------------------------------------ dono morto

    private void measureDeadOwner(String victim, String target) throws Exception {
        int victimIndex = harness.nodes().indexOf(node(victim));
        Map<String, SeriesPlacement> stale = new ConcurrentHashMap<>();
        for (int i = 0; i < CLIENTS * SERIES_PER_CLIENT; i++) {
            String key = key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT);
            stale.put(key, harness.leaderNode().catalog().placementLocal(key).orElseThrow());
        }
        NodeTestHooks.closeAbruptly(node(victim));
        for (Group group : groups) {
            for (Member member : group.members()) {
                NgrrdClusterTestHarness.awaitCondition("cliente vê a queda de " + victim, () -> member.client().node()
                        .coordinator().activeMembers().stream().noneMatch(m -> m.nodeId().value().equals(victim)));
            }
        }

        measureWrites("confirmed", stale);
        measureReopens("confirmed", stale);
        measureOpens("confirmed", stale);
        measureReads("confirmed");
        movePlacements(CLIENTS, target, List.of(target));
        measureWrites("moved", stale);
        measureReopens("moved", stale);
        measureOpens("moved", stale);
        measureReads("moved");
        measureReturn(victimIndex);
    }

    /** Uma amostra por série e uma janela de espera: o que o cliente faz sozinho com o dono morto. */
    private void measureWrites(String placement, Map<String, SeriesPlacement> stale) throws Exception {
        for (Group group : groups) {
            for (int clients : CLIENT_COUNTS) {
                List<Member> members = group.first(clients);
                members.forEach(member -> restoreStale(member, members.indexOf(member), stale));
                long pendingBefore = pending(members);
                HealthyLoad healthy = HealthyLoad.start(members.get(0), sampleClock);
                Usage before = Usage.of(members);
                long started = System.nanoTime();
                writeOnce(members);
                Thread.sleep(WRITE_WINDOW.toMillis());
                long elapsed = System.nanoTime() - started;
                Usage used = Usage.of(members).minus(before);
                String control = healthy.stop();
                long written = (long) clients * SERIES_PER_CLIENT;
                report("write", placement, clients, group.parallelism(),
                        used.describe(elapsed, clients * SERIES_PER_CLIENT) + " written=" + written + " delivered="
                                + (pendingBefore + written - pending(members)) + control);
            }
        }
    }

    /** A reabertura que o pool do cliente faria, com o dono já morto quando ela começa. */
    private void measureReopens(String placement, Map<String, SeriesPlacement> stale) throws Exception {
        List<Member> all = groups.get(0).members();
        for (int threads : PARALLELISMS) {
            for (int clients : CLIENT_COUNTS) {
                List<Member> members = all.subList(0, clients);
                members.forEach(member -> restoreStale(member, members.indexOf(member), stale));
                long pendingBefore = pending(members);
                String result = drive(members, threads, placement, (m, i) ->
                        ((RemoteSeriesHandle) members.get(m).handles().get(i)).reopen());
                report("reopen", placement, clients, threads, result + " pendingBefore=" + pendingBefore
                        + " pendingAfter=" + pending(members));
            }
        }
    }

    /** Aberturas somente leitura de séries que o cliente não tem abertas, com o dono velho no cache de rotas. */
    private void measureOpens(String placement, Map<String, SeriesPlacement> stale) throws Exception {
        List<Member> all = groups.get(1).members();
        for (int clients : CLIENT_COUNTS) {
            List<Member> members = all.subList(0, clients);
            for (int m = 0; m < clients; m++) {
                restoreStale(members.get(m), (m + 1) % CLIENTS, stale);
            }
            List<NgrrdHandle> opened = java.util.Collections.synchronizedList(new ArrayList<>());
            String result = drive(members, APPLICATION_THREADS, placement, (m, i) -> {
                opened.add(members.get(m).client().open(YAML, Map.of("id", id((m + 1) % CLIENTS, i)),
                        Ngrrd.OpenOptions.defaults().withCreateIfMissing(false)));
                return true;
            });
            parallel(SETUP_THREADS, opened.size(), i -> opened.get(i).close());
            report("open", placement, clients, APPLICATION_THREADS, result);
        }
    }

    /** Leituras em handles abertos antes da queda. */
    private void measureReads(String placement) throws Exception {
        List<Member> all = groups.get(1).members();
        for (int clients : CLIENT_COUNTS) {
            List<Member> members = all.subList(0, clients);
            report("read", placement, clients, APPLICATION_THREADS,
                    drive(members, APPLICATION_THREADS, "confirmed", (m, i) -> {
                        members.get(m).handles().get(i).read("value", QUERY, START + 1_000L);
                        return true;
                    }));
        }
    }

    /** O nó antigo volta, com o líder já apontando outro: as escritas retidas nele têm de sair. */
    private void measureReturn(int victimIndex) throws Exception {
        List<Member> all = new ArrayList<>();
        groups.forEach(group -> all.addAll(group.members()));
        long pendingBefore = pending(all);
        Usage before = Usage.of(all);
        harness.startStorageNode(victimIndex);
        long started = System.nanoTime();
        drain(all);
        long elapsed = System.nanoTime() - started;
        report("return", "moved", all.size(), 0, Usage.of(all).minus(before)
                .describe(elapsed, all.size() * SERIES_PER_CLIENT) + " pendingBefore=" + pendingBefore
                + " pendingAfter=" + pending(all));
    }

    @FunctionalInterface
    private interface SeriesAction {
        boolean run(int member, int index);
    }

    /**
     * Roda {@code action} em cada série com {@code threads} threads por cliente. Com {@code confirmed} cada ação espera
     * o prazo inteiro do cliente, então a medida é uma janela; senão, vai até a última série.
     */
    private String drive(List<Member> members, int threads, String placement, SeriesAction action) throws Exception {
        boolean windowed = placement.equals("confirmed");
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        Recorder latencies = new Recorder();
        HealthyLoad healthy = HealthyLoad.start(members.get(0), sampleClock);
        Usage before = Usage.of(members);
        List<ExecutorService> pools = new ArrayList<>();
        long started = System.nanoTime();
        long elapsed;
        Usage used;
        String control;
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int m = 0; m < members.size(); m++) {
                int member = m;
                ExecutorService pool = Executors.newFixedThreadPool(threads);
                pools.add(pool);
                for (int i = 0; i < SERIES_PER_CLIENT; i++) {
                    int index = i;
                    futures.add(pool.submit(() -> {
                        if (stopped.get()) {
                            return;
                        }
                        long t0 = System.nanoTime();
                        boolean done;
                        try {
                            done = action.run(member, index);
                        } catch (NgrrdClusterException e) {
                            done = false;
                        }
                        (done ? succeeded : failed).incrementAndGet();
                        latencies.add(System.nanoTime() - t0);
                    }));
                }
            }
            if (windowed) {
                Thread.sleep(CONFIRMED_WINDOW.toMillis());
            } else {
                for (Future<?> future : futures) {
                    future.get(20, TimeUnit.MINUTES);
                }
            }
            elapsed = System.nanoTime() - started;
            used = Usage.of(members).minus(before);
            control = healthy.stop();
            stopped.set(true);
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.MINUTES);
            }
        } finally {
            pools.forEach(ExecutorService::shutdownNow);
        }
        long[] sorted = latencies.sorted();
        return used.describe(elapsed, members.size() * SERIES_PER_CLIENT) + latencyOf(members) + " succeeded="
                + succeeded + " failed=" + failed + " actionP50Us=" + percentileMicros(sorted, 50) + " actionP99Us="
                + percentileMicros(sorted, 99) + control;
    }

    // ------------------------------------------------------------------ apoio

    /** Troca o dono no líder, mantendo a geração, e espera as réplicas dos nós de {@code replicas}. */
    private void movePlacements(int clients, String to, List<String> replicas) throws Exception {
        int count = clients * SERIES_PER_CLIENT;
        NgrrdStorageNode leader = harness.leaderNode();
        long now = System.currentTimeMillis();
        parallel(SETUP_THREADS, count, i -> {
            String key = key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT);
            SeriesPlacement current = leader.catalog().placementLocal(key).orElseThrow();
            leader.catalog().putPlacement(key, new SeriesPlacement(to, null, PlacementState.ACTIVE, null,
                    current.createdAtEpochMs(), Math.max(now, current.updatedAtEpochMs() + 1), current.geometryId(),
                    current.geometryConfirmed(), current.definitionName(), current.generationId(), null));
        });
        for (String replica : replicas) {
            NgrrdStorageNode node = node(replica);
            NgrrdClusterTestHarness.awaitCondition("réplica de " + replica + " vê o novo dono", () -> {
                for (int i = 0; i < count; i++) {
                    if (node.catalog().placementLocal(key(i / SERIES_PER_CLIENT, i % SERIES_PER_CLIENT))
                            .filter(placement -> placement.isOwnedBy(to)).isEmpty()) {
                        return false;
                    }
                }
                return true;
            });
        }
    }

    /** Devolve ao cache do cliente a entrada de antes da queda, para as séries de {@code seriesOwner}. */
    private static void restoreStale(Member member, int seriesOwner, Map<String, SeriesPlacement> stale) {
        for (int i = 0; i < SERIES_PER_CLIENT; i++) {
            String key = key(seriesOwner, i);
            member.cache().invalidate(key);
            member.cache().leaderAnswered(key, stale.get(key), member.cache().now());
        }
    }

    private NgrrdStorageNode node(String nodeId) {
        return harness.nodes().stream().filter(node -> node.nodeId().equals(nodeId)).findFirst().orElseThrow();
    }

    private void writeOnce(List<Member> members) {
        int tick = sampleClock.incrementAndGet();
        for (Member member : members) {
            for (NgrrdHandle handle : member.handles()) {
                handle.write("value", new Sample(START + tick * 1_000L, tick));
            }
        }
    }

    /** Espera todas as escritas de todos os clientes, cada um na própria thread. */
    private static void drain(List<Member> members) throws Exception {
        long deadline = System.nanoTime() + DRAIN_LIMIT_NANOS;
        parallel(members.size(), members.size(), m -> {
            for (;;) {
                try {
                    members.get(m).client().flushAll();
                    return;
                } catch (NgrrdClusterException e) {
                    if (System.nanoTime() > deadline) {
                        throw e;
                    }
                }
            }
        });
    }

    private static long pending(List<Member> members) {
        long pending = 0;
        for (Member member : members) {
            ClientMetricsSnapshot metrics = member.client().metrics();
            pending += metrics.samplesEnqueued() - metrics.samplesSent() - metrics.samplesFailed();
        }
        return pending;
    }

    /**
     * Latência da consulta segundo a métrica do cliente, que guarda as últimas 1024: só descreve o cenário se ele fez
     * ao menos isso por cliente. Mediana dos p50 e maior p99 entre os clientes.
     */
    private static String latencyOf(List<Member> members) {
        List<LatencySnapshot> snapshots = members.stream().map(member -> latency(member, Commands.CATALOG_LOOKUP))
                .toList();
        long[] p50 = snapshots.stream().mapToLong(LatencySnapshot::p50Micros).sorted().toArray();
        return " lookupP50Us=" + p50[p50.length / 2] + " lookupP99Us="
                + snapshots.stream().mapToLong(LatencySnapshot::p99Micros).max().orElse(0L);
    }

    private static LatencySnapshot latency(Member member, String command) {
        return member.client().metrics().rpcLatencyByCommand().getOrDefault(command, LatencySnapshot.EMPTY);
    }

    private void report(String phase, String placement, int clients, int parallelism, String values) {
        System.out.println("LEADER_LOOKUP_COST rep=" + repetition + " phase=" + phase + " placement=" + placement
                + " clients=" + clients + " parallelism=" + parallelism + " " + values);
    }

    private static String perSecond(long count, long nanos) {
        return String.format(Locale.ROOT, "%.1f", count * 1e9 / nanos);
    }

    private static long percentileMicros(long[] sortedNanos, int percentile) {
        if (sortedNanos.length == 0) {
            return 0L;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sortedNanos.length) - 1;
        return sortedNanos[Math.max(0, index)] / 1_000L;
    }

    private static long millisSince(long startedNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }

    private static void parallel(int threads, int count, IntConsumer action) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(pool.submit(() -> action.accept(index)));
            }
            for (Future<?> future : futures) {
                future.get(20, TimeUnit.MINUTES);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** Pedidos feitos por um conjunto de clientes: consultas ao líder e aberturas. */
    private record Usage(long lookups, long opens) {

        static Usage of(List<Member> members) {
            long lookups = 0;
            long opens = 0;
            for (Member member : members) {
                lookups += latency(member, Commands.CATALOG_LOOKUP).count();
                opens += latency(member, Commands.OPEN).count();
            }
            return new Usage(lookups, opens);
        }

        Usage minus(Usage before) {
            return new Usage(lookups - before.lookups, opens - before.opens);
        }

        String describe(long elapsedNanos, int series) {
            return "series=" + series + " elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(elapsedNanos) + " lookups="
                    + lookups + " lookupsPerSeries=" + String.format(Locale.ROOT, "%.3f", lookups / (double) series)
                    + " lookupsPerSec=" + perSecond(lookups, elapsedNanos) + " opens=" + opens;
        }
    }

    /** Durações em nanossegundos, gravadas por várias threads. */
    private static final class Recorder {
        private long[] values = new long[1_024];
        private int size;

        synchronized void add(long nanos) {
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = nanos;
        }

        synchronized long[] sorted() {
            long[] copy = Arrays.copyOf(values, size);
            Arrays.sort(copy);
            return copy;
        }
    }

    /**
     * Escritas de controle nas séries dos nós sãos, pelo mesmo cliente: cada thread grava uma amostra e espera a
     * confirmação dela com {@code flush()}, sem pausa.
     */
    private static final class HealthyLoad {
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final Recorder latencies = new Recorder();
        private final ExecutorService pool = Executors.newFixedThreadPool(HEALTHY_WRITERS);
        private final List<Future<?>> futures = new ArrayList<>();
        private final long started = System.nanoTime();

        static HealthyLoad start(Member member, AtomicInteger sampleClock) {
            HealthyLoad load = new HealthyLoad();
            for (NgrrdHandle handle : member.healthy()) {
                load.futures.add(load.pool.submit(() -> {
                    while (!load.stopped.get()) {
                        int tick = sampleClock.incrementAndGet();
                        long t0 = System.nanoTime();
                        handle.write("value", new Sample(START + tick * 1_000L, tick));
                        handle.flush();
                        load.latencies.add(System.nanoTime() - t0);
                    }
                }));
            }
            return load;
        }

        /** Para a carga e descreve a vazão e a latência dela. */
        String stop() throws Exception {
            stopped.set(true);
            long elapsed = System.nanoTime() - started;
            try {
                for (Future<?> future : futures) {
                    future.get(5, TimeUnit.MINUTES);
                }
            } finally {
                pool.shutdownNow();
            }
            long[] sorted = latencies.sorted();
            return " healthyPerSec=" + perSecond(sorted.length, elapsed) + " healthyP50Us="
                    + percentileMicros(sorted, 50) + " healthyP99Us=" + percentileMicros(sorted, 99);
        }
    }

    private java.util.function.UnaryOperator<StorageRequestHandler.PlacementLookup> forgetfulLookup(int index) {
        Set<String> unknown = ConcurrentHashMap.newKeySet();
        unknownByNode.put("storage-" + index, unknown);
        return real -> new ForgetfulLookup(real, unknown);
    }

    /**
     * O catálogo visto por um nó que ainda não conhece as séries de {@code unknown}: a primeira consulta forte de cada
     * uma também não a acha, e dali em diante a resposta é a verdadeira.
     */
    private record ForgetfulLookup(StorageRequestHandler.PlacementLookup real, Set<String> unknown)
            implements StorageRequestHandler.PlacementLookup {

        @Override
        public Optional<SeriesPlacement> placementLocal(String seriesKey) {
            return unknown.contains(seriesKey) ? Optional.empty() : real.placementLocal(seriesKey);
        }

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return unknown.remove(seriesKey) ? Optional.empty() : real.placementStrong(seriesKey);
        }

        @Override
        public Map<String, SeriesPlacement> placementsAtLeader(Collection<String> seriesKeys, Duration maxWait) {
            return real.placementsAtLeader(seriesKeys, maxWait);
        }

        @Override
        public boolean localIsAuthoritative() {
            return real.localIsAuthoritative();
        }

        @Override
        public boolean leaderKnown() {
            return real.leaderKnown();
        }
    }
}
