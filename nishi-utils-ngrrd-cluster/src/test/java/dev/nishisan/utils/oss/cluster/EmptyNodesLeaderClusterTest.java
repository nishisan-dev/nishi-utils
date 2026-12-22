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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.cluster.coordination.LeadershipListener;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.DeleteStatus;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Líder com {@code ngrrd.nodes} vazio enquanto outro nó tem o mapa preenchido: o estado não passa sozinho, a criação de
 * séries para, e a saída documentada é parar o líder de forma graciosa.
 *
 * <p>O estado é montado só com paradas limpas e com a remoção, no diretório temporário do teste, do que o NGrid guarda
 * desse mapa. São três papéis:</p>
 * <ul>
 *   <li>{@code holder}: tem o mapa preenchido, com o drain de {@code third};</li>
 *   <li>{@code oldLeader}: perde o mapa e lidera, por ter mais operações no catálogo que o {@code holder} tem ao todo
 *       em {@code ngrrd.nodes} (fronteiras incomparáveis, desempate pelo total);</li>
 *   <li>{@code third}: também perde o mapa, para não assumir no lugar do {@code oldLeader}.</li>
 * </ul>
 * <p>Sem prioridade configurada, o nó preferencial é o de maior {@code nodeId}. Os nós rodam na mesma JVM: cada linha
 * de log é atribuída ao nó pelo conteúdo.</p>
 */
@Timeout(value = 900, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class EmptyNodesLeaderClusterTest {

    private static final int STORAGE_NODE_COUNT = 3;
    private static final int SERIES_COUNT = 6;
    private static final int SETUP_SAMPLES = 3;
    private static final long BASE_STEP_MS = 300_000L;
    /** Operações do catálogo a mais que a fronteira de {@code ngrrd.nodes} no {@code holder}. */
    private static final long CATALOG_MARGIN = 500L;
    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(120);
    /** Cobre um handback negado ou abortado, com a espera de 60 s, e o seguinte. */
    private static final Duration RECLAIM_TIMEOUT = Duration.ofSeconds(240);
    private static final Duration STEADY_PERIOD = Duration.ofSeconds(10);
    private static final String NODES_TOPIC = MapClusterService.topicFor(CatalogService.NODES_MAP);
    private static final String CATALOG_TOPIC = MapClusterService.topicFor(CatalogService.CATALOG_MAP);
    private static final String MAP_COMPLETE = "mapa completo";
    private static final String LEADS_COMPLETE = "lidera com o mapa completo";
    private static final String LEADS_INCOMPLETE = "lidera com o mapa incompleto";

    private NgrrdClusterTestHarness harness;
    private final List<String> logLines = new CopyOnWriteArrayList<>();
    private final Logger logger = Logger.getLogger("dev.nishisan.utils");
    private final Handler capture = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = String.valueOf(record.getMessage());
            if (message.startsWith("NGRRD_NODES_CATCHUP_PENDING ") || message.startsWith("NGRRD_STATUS_REPORT_")
                    || message.startsWith("NGRID_LEADER_MISSING_TOPIC ")) {
                logLines.add(message);
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };

    @BeforeEach
    void setUp() {
        logger.addHandler(capture);
    }

    @AfterEach
    void tearDown() {
        logger.removeHandler(capture);
        if (harness != null) {
            harness.close();
        }
    }

    /** Os papéis de cada caso, pelo índice do nó no harness. */
    private record Roles(int holder, int oldLeader, int third) {
    }

    /**
     * O antigo líder é o preferencial: o {@code holder} assume quando ele para e, na volta, ele copia o mapa antes de
     * retomar a liderança.
     */
    @Test
    void pararOLiderResolveQuandoEleEONoPreferencial(@TempDir Path base) throws Exception {
        verifyExit(base, new Roles(0, 2, 1));
    }

    /**
     * O preferencial é o {@code holder}, que não retoma a liderança sozinho de um líder sem o mapa: assume quando o
     * antigo líder para, que volta como seguidor.
     */
    @Test
    void pararOLiderResolveQuandoEleNaoEONoPreferencial(@TempDir Path base) throws Exception {
        verifyExit(base, new Roles(2, 1, 0));
    }

    private void verifyExit(Path base, Roles roles) throws Exception {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        List<String> seriesKeys = formCluster(base, yaml, roles);
        buildEmptyLeader(base, roles, seriesKeys.getFirst());

        NgrrdStorageNode holder = node(roles.holder());
        NgrrdStorageNode oldLeader = node(roles.oldLeader());
        String thirdId = node(roles.third()).nodeId();
        long heldFrontier = frontier(holder, NODES_TOPIC);

        // Cliente que entra com o cluster nesse estado: a réplica dele de ngrrd.nodes também está vazia.
        NgrrdClusterClient client = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(15)));
        assertStopped(client, yaml, seriesKeys, oldLeader, holder);
        assertExistingSeriesKeepWorking(client, yaml, seriesKeys, SETUP_SAMPLES);
        assertSignals(roles, oldLeader.nodeId(), heldFrontier);

        // A saída. Antes, a conferência do guia: o nó que tem o mapa está em dia no catálogo.
        awaitTrue("o nó que tem o mapa em dia no catálogo",
                () -> frontier(holder, CATALOG_TOPIC) == frontier(oldLeader, CATALOG_TOPIC));
        assertEquals(oldLeader.nodeId(), harness.leaderNode().nodeId(), "o estado não passou sozinho");
        harness.stopStorageNode(roles.oldLeader());
        awaitTrue("o nó que tem o mapa assume", holder::isLeader);
        awaitTrue("o terceiro nó copia o mapa", () -> mapComplete(node(roles.third()), thirdId));
        assertTrue(mapComplete(holder, thirdId), "o drain continua gravado");

        ReturnWatch watch = new ReturnWatch(harness.startStorageNode(roles.oldLeader()), thirdId);
        try {
            NgrrdStorageNode returned = node(roles.oldLeader());
            awaitTrue("o antigo líder volta com o mapa completo", () -> watch.events.contains(MAP_COMPLETE));
            if (roles.oldLeader() > roles.holder()) {
                awaitTrue("o preferencial retoma a liderança", RECLAIM_TIMEOUT,
                        () -> returned.isLeader() && !holder.isLeader());
                awaitTrue("a retomada foi registrada", () -> watch.events.size() >= 2);
                assertEquals(List.of(MAP_COMPLETE, LEADS_COMPLETE), watch.events, "a ordem dos eventos na volta");
            } else {
                Thread.sleep(STEADY_PERIOD.toMillis());
                assertTrue(holder.isLeader(), "o antigo líder volta como seguidor");
                assertEquals(List.of(MAP_COMPLETE), watch.events, "a ordem dos eventos na volta");
            }
        } finally {
            watch.stop();
        }
        assertEquals(List.of(), watch.violations, "nunca lidera com o mapa incompleto");

        harness.awaitMeshStable();
        NgrrdHandle created = retry(() -> client.open(yaml, tags("nova", 0)));
        writeSample(created, 0);
        created.checkpoint();
        assertExistingSeriesKeepWorking(client, yaml, seriesKeys, SETUP_SAMPLES + 1);
        for (NgrrdStorageNode storage : harness.nodes()) {
            awaitTrue("mapa completo, com o drain, em " + storage.nodeId(), () -> mapComplete(storage, thirdId));
        }
        assertTrue(logLines.stream().anyMatch(line -> line.startsWith(
                "NGRRD_STATUS_REPORT_RESUMED nodeId=" + holder.nodeId() + " ")), logLines.toString());
    }

    // ---- montagem ----

    /** Cluster novo com séries e com o {@code third} em {@code DRAINED}; devolve as chaves das séries. */
    private List<String> formCluster(Path base, String yaml, Roles roles) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, STORAGE_NODE_COUNT, builder -> builder.rebalanceEnabled(false));
        harness.awaitNodeStatuses(STORAGE_NODE_COUNT);
        String thirdId = node(roles.third()).nodeId();
        Map<String, NgrrdHandle> handles = new LinkedHashMap<>();
        try (NgrrdClusterClient setup = harness.connectClient(builder -> builder
                .requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(30)))) {
            for (int i = 0; i < SERIES_COUNT; i++) {
                Map<String, String> tags = tags("antiga", i);
                NgrrdHandle handle = retry(() -> setup.open(yaml, tags));
                for (int sample = 0; sample < SETUP_SAMPLES; sample++) {
                    writeSample(handle, sample);
                }
                handle.checkpoint();
                handles.put(handle.seriesKey(), handle);
            }
            harness.awaitPlacements(SERIES_COUNT);
            long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
            while (!drainedEverywhere(thirdId)) {
                assertTrue(System.nanoTime() < deadline, thirdId + " não chegou a DRAINED");
                retry(() -> setup.drainNode(thirdId));
                Thread.sleep(2_000L);
            }
        }
        harness.awaitMeshStable();
        return List.copyOf(handles.keySet());
    }

    private boolean drainedEverywhere(String thirdId) {
        return harness.nodes().stream().allMatch(storage -> mapComplete(storage, thirdId)
                && storage.catalog().placementsLocal().values().stream()
                        .noneMatch(placement -> thirdId.equals(placement.ownerNodeId())));
    }

    /** Monta o estado e confere que ele está de pé e não passa sozinho durante {@link #STEADY_PERIOD}. */
    private void buildEmptyLeader(Path base, Roles roles, String seriesKey) throws Exception {
        long catalogOps = frontier(node(roles.holder()), NODES_TOPIC) + CATALOG_MARGIN;
        harness.stopStorageNode(roles.holder());
        // O oldLeader produz: o op-log dele tem de servir essas operações ao holder pelo stream, sem snapshot.
        NgrrdStorageNode producer = node(roles.oldLeader());
        awaitTrue(producer.nodeId() + " lidera sem o holder", () -> acceptsWrites(producer));
        SeriesPlacement placement = producer.catalog().placementLocal(seriesKey).orElseThrow();
        for (long op = 0; op < catalogOps; op++) {
            producer.catalog().putPlacement(seriesKey, placement);
        }
        harness.stopStorageNode(roles.third());
        harness.stopStorageNode(roles.oldLeader());
        forgetNodesMap(base, roles.third());
        forgetNodesMap(base, roles.oldLeader());

        NgrrdStorageNode holder = harness.startStorageNode(roles.holder());
        NgrrdStorageNode oldLeader = harness.startStorageNode(roles.oldLeader());
        // Produz assim que lidera: um líder que ainda não produziu cede a quem está à frente, e o holder passa a estar
        // assim que copia o catálogo.
        awaitTrue("montagem: " + oldLeader.nodeId() + " lidera e produz", () -> {
            assertFalse(holder.isLeader(), "montagem: o nó que tem o mapa não pode liderar");
            if (!oldLeader.isLeader()) {
                return false;
            }
            try {
                oldLeader.catalog().putPlacement(seriesKey, placement);
                return true;
            } catch (RuntimeException e) {
                return false; // ainda sem lease ou sincronizando
            }
        });
        harness.startStorageNode(roles.third());
        harness.awaitMeshStable();
        awaitTrue("montagem: o holder alcança o catálogo do líder",
                () -> frontier(holder, CATALOG_TOPIC) == frontier(oldLeader, CATALOG_TOPIC));
        awaitTrue("montagem: o holder segura ngrrd.nodes contra o líder", () -> holds(holder, oldLeader.nodeId()));
        long deadline = System.nanoTime() + STEADY_PERIOD.toNanos();
        while (System.nanoTime() < deadline) {
            assertTrue(oldLeader.isLeader(), "montagem: o líder não se manteve");
            assertTrue(oldLeader.catalog().nodesLocal().isEmpty(), "montagem: o mapa do líder não está vazio");
            assertEquals(STORAGE_NODE_COUNT, holder.catalog().nodesLocal().size(), "montagem: o holder perdeu o mapa");
            Thread.sleep(100L);
        }
    }

    private static boolean acceptsWrites(NgrrdStorageNode storage) {
        return storage.isLeader() && storage.node().coordinator().hasValidLease()
                && !storage.node().replicationManager().isLeaderSyncing();
    }

    private static boolean holds(NgrrdStorageNode storage, String leaderId) {
        ReplicationManager.TopicHoldStatus status =
                storage.node().replicationManager().getTopicHoldStatuses().get(NODES_TOPIC);
        return status != null && leaderId.equals(status.leaderId());
    }

    private static long frontier(NgrrdStorageNode storage, String topic) {
        return storage.node().replicationManager().appliedFrontiers().frontier(topic);
    }

    /**
     * Com o nó parado, apaga do diretório temporário tudo o que ele guarda de {@code ngrrd.nodes}: as posições em
     * {@code sequence-state.dat} (mapa serializado, com a chave do tópico e a do contador de produção), o relay, o
     * op-log e o mapa persistido. O resto, inclusive a marca de parada limpa, fica: o nó volta como quem nunca teve o
     * tópico, e não como quem perdeu o estado dele (que o deixaria inelegível).
     */
    private static void forgetNodesMap(Path base, int index) throws IOException, ClassNotFoundException {
        Path data = base.resolve("storage-" + index).resolve("data");
        Path replication = data.resolve("replication");
        Path sequenceState = replication.resolve("sequence-state.dat");
        Map<?, ?> state;
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(sequenceState))) {
            state = (Map<?, ?>) in.readObject();
        }
        assertTrue(state.remove(NODES_TOPIC) != null | state.remove("_topic:" + NODES_TOPIC) != null,
                "sem posição de " + NODES_TOPIC + " em " + state.keySet());
        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(sequenceState))) {
            out.writeObject(state);
        }
        String topicDir = NODES_TOPIC.replaceAll("[^a-zA-Z0-9._-]", "_") + "-"
                + Integer.toHexString(NODES_TOPIC.hashCode());
        deleteTree(replication.resolve("relay").resolve(topicDir));
        deleteTree(replication.resolve("resend-log").resolve(topicDir));
        Path map = data.resolve("maps").resolve(CatalogService.NODES_MAP);
        assertTrue(Files.isDirectory(map), "mapa persistido não encontrado: " + map);
        deleteTree(map);
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }

    // ---- verificações ----

    /** Criação, exclusão e comandos de administração parados, sem efeito nas séries nem no mapa preenchido. */
    private void assertStopped(NgrrdClusterClient client, String yaml, List<String> seriesKeys,
            NgrrdStorageNode oldLeader, NgrrdStorageNode holder) {
        NgrrdClusterException creation = assertThrows(NgrrdClusterException.class,
                () -> client.open(yaml, tags("recusada", 0)));
        assertEquals(ErrorCode.NO_STORAGE_NODE_AVAILABLE, creation.code(), creation.getMessage());
        assertTrue(creation.getMessage().contains("NGRRD_NODES_CATCHUP_PENDING no log do líder " + oldLeader.nodeId()),
                creation.getMessage());

        String target = seriesKeys.getFirst();
        DeleteResult deletion = client.deleteSeries(target, new DeletePrecondition(Long.MAX_VALUE));
        assertEquals(DeleteStatus.ERROR, deletion.status(), deletion.toString());
        assertTrue(oldLeader.catalog().placementLocal(target).filter(p -> p.deletion() == null).isPresent(),
                "a exclusão recusada não deixa reserva");

        for (Callable<StorageNodeStatus> command : List.<Callable<StorageNodeStatus>>of(
                () -> client.drainNode(holder.nodeId()), () -> client.activateNode(holder.nodeId()))) {
            NgrrdClusterException refused = assertThrows(NgrrdClusterException.class, command::call);
            assertTrue(refused.getMessage().contains("líder ainda sincronizando ngrrd.nodes"), refused.getMessage());
        }
        assertEquals(List.of(), client.clusterStatus().nodes(), "o status do cluster não lista nenhum nó");
        assertEquals(NodeState.ACTIVE, holder.catalog().nodeStatusLocal(holder.nodeId()).orElseThrow().state());
    }

    /** Escreve a amostra {@code sample} em cada série e confere que a leitura a alcança. */
    private void assertExistingSeriesKeepWorking(NgrrdClusterClient client, String yaml,
            List<String> seriesKeys, int sample) throws Exception {
        for (int i = 0; i < SERIES_COUNT; i++) {
            Map<String, String> tags = tags("antiga", i);
            NgrrdHandle handle = retry(() -> client.open(yaml, tags));
            assertTrue(seriesKeys.contains(handle.seriesKey()), handle.seriesKey());
            writeSample(handle, sample);
            handle.checkpoint();
            long previousTs = alignedBase(handle.seriesKey()) + (sample - 1) * BASE_STEP_MS;
            // Uma leitura vazia logo depois de uma reabertura é transitória: repete até a amostra nova aparecer.
            awaitTrue("a leitura de " + handle.seriesKey() + " alcança a amostra " + sample,
                    () -> lastReadTs(handle, previousTs + 3 * BASE_STEP_MS) > previousTs);
        }
    }

    /** Instante do último ponto com valor da série derivada, ou {@code -1}. */
    private static long lastReadTs(NgrrdHandle handle, long endExclusive) {
        ViewQuery query = new ViewQuery(Duration.ofDays(1), (int) (BASE_STEP_MS / 1_000L),
                ConsolidationFunction.AVERAGE, 500);
        try {
            SeriesResult result = handle.read("in_bps", query, endExclusive);
            return result.points().stream().filter(point -> !Double.isNaN(point.value()))
                    .mapToLong(point -> point.tsEpochMs()).max().orElse(-1L);
        } catch (NgrrdClusterException e) {
            return -1L;
        }
    }

    /** Cada sinal do guia, no nó certo. */
    private void assertSignals(Roles roles, String oldLeaderId, long heldFrontier) throws InterruptedException {
        awaitTrue("o líder avisa que a criação parou", () -> logged(
                "NGRRD_NODES_CATCHUP_PENDING criacao=parada lider=" + oldLeaderId + " "));
        for (int other : List.of(roles.holder(), roles.third())) {
            assertFalse(logged("NGRRD_NODES_CATCHUP_PENDING criacao=parada lider=" + node(other).nodeId() + " "),
                    logLines.toString());
        }
        // O terceiro nó também está sem o mapa e não tem o que segurar: a posição identifica o holder.
        awaitTrue("o nó que tem o mapa mostra o líder sem o tópico", () -> logLines.stream()
                .anyMatch(line -> line.startsWith("NGRID_LEADER_MISSING_TOPIC topic=" + NODES_TOPIC + " leader="
                        + oldLeaderId + " local=" + heldFrontier + " action=hold")));
        for (NgrrdStorageNode storage : harness.nodes()) {
            awaitTrue("relatório parado em " + storage.nodeId(),
                    () -> logged("NGRRD_STATUS_REPORT_STALLED nodeId=" + storage.nodeId() + " "));
        }
    }

    private boolean logged(String prefix) {
        return logLines.stream().anyMatch(line -> line.startsWith(prefix));
    }

    /** O mapa local tem os três nós, com o drain gravado antes. */
    private static boolean mapComplete(NgrrdStorageNode storage, String drainedId) {
        Set<String> known = storage.catalog().nodesLocal().stream().map(StorageNodeStatus::nodeId)
                .collect(Collectors.toSet());
        return known.size() == STORAGE_NODE_COUNT && storage.catalog().nodeStatusLocal(drainedId)
                .filter(status -> status.state() == NodeState.DRAINED).isPresent();
    }

    /**
     * Registra, na ordem, quando o nó que volta tem o mapa completo e quando ele lidera. A liderança é lida antes do
     * mapa: um "lidera incompleto" é sempre real. Entre duas leituras, o aviso de troca de líder do próprio nó confere
     * o mapa no instante da posse.
     */
    private static final class ReturnWatch {
        private final List<String> events = new CopyOnWriteArrayList<>();
        private final List<String> violations = new CopyOnWriteArrayList<>();
        private final NgrrdStorageNode returned;
        private final LeadershipListener listener;
        private final Thread sampler;
        private volatile boolean running = true;

        ReturnWatch(NgrrdStorageNode returned, String drainedId) {
            this.returned = returned;
            this.listener = newLeader -> {
                if (newLeader != null && returned.nodeId().equals(newLeader.value())
                        && !mapComplete(returned, drainedId)) {
                    violations.add("na posse: " + returned.catalog().nodesLocal());
                }
            };
            returned.node().coordinator().addLeadershipListener(listener);
            this.sampler = new Thread(() -> sample(drainedId), "return-watch");
            this.sampler.setDaemon(true);
            this.sampler.start();
        }

        private void sample(String drainedId) {
            boolean sawComplete = false;
            boolean sawLeading = false;
            while (running) {
                boolean leading = returned.isLeader();
                boolean complete = mapComplete(returned, drainedId);
                if (complete && !sawComplete) {
                    sawComplete = true;
                    events.add(MAP_COMPLETE);
                }
                if (leading && !complete) {
                    violations.add(LEADS_INCOMPLETE);
                }
                if (leading && !sawLeading) {
                    sawLeading = true;
                    events.add(complete ? LEADS_COMPLETE : LEADS_INCOMPLETE);
                }
                try {
                    Thread.sleep(2L);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }

        void stop() throws InterruptedException {
            running = false;
            sampler.join();
            returned.node().coordinator().removeLeadershipListener(listener);
        }
    }

    // ---- apoio ----

    private NgrrdStorageNode node(int index) {
        return harness.nodes().get(index);
    }

    private static Map<String, String> tags(String prefix, int index) {
        return Map.of("deviceId", prefix + index, "interfaceId", "eth0", "region", "br-sp", "vendor", "x",
                "role", "core");
    }

    private static long alignedBase(String seriesKey) {
        long base = 1_700_000_000_000L + Math.floorMod(seriesKey.hashCode(), 1_000) * BASE_STEP_MS;
        return base - (base % BASE_STEP_MS);
    }

    private static void writeSample(NgrrdHandle handle, int sample) {
        long ts = alignedBase(handle.seriesKey()) + sample * BASE_STEP_MS;
        handle.write("in_octets", new Sample(ts, 1_000d + sample * 1_000d));
        handle.write("out_octets", new Sample(ts, 500d + sample * 500d));
    }

    private static <T> T retry(Callable<T> action) throws Exception {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        for (;;) {
            try {
                return action.call();
            } catch (NgrrdClusterException e) {
                if (System.nanoTime() >= deadline) {
                    throw e;
                }
                Thread.sleep(200L);
            }
        }
    }

    private void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        awaitTrue(description, AWAIT_TIMEOUT, condition);
    }

    private void awaitTrue(String description, Duration timeout, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                fail(description + " (" + timeout + "); log: " + logLines);
            }
            Thread.sleep(20L);
        }
    }
}
