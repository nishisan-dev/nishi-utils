/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationHandler;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.BindException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Devolução normal com escrita contínua, em três nós reais no mesmo processo: o preferido volta, o interino congela,
 * concede e desce, e os escritores não param em momento nenhum. Toda escrita confirmada tem de estar nos três nós no
 * fim (8.16.0).
 *
 * <p>O defeito dependia de uma escrita cair na janela de poucos milissegundos em que o interino já aceitava escritas e
 * ainda liderava, ou já tinha passado pela conferência e ainda não estava publicada; a prova determinística está em
 * {@code HandbackWriteWindowTest}. O preferido só sai com os escritores parados e os nós iguais, para que nada além da
 * devolução possa perder uma escrita.
 */
class HandbackContinuousWritesClusterTest {

    private static final Logger LOGGER = Logger.getLogger(HandbackContinuousWritesClusterTest.class.getName());
    private static final String CATALOG = "catalog";
    /** Registrado depois do catálogo: na barreira dele, o handler do catálogo já existe. */
    private static final String TRAILING = "trailing";
    private static final int HANDBACKS = 3;
    private static final int LANES = 6;
    private static final int WRITES_BEFORE_RETURN = 100;
    /** Curto, para que haja sempre uma escrita chegando no instante em que o interino descongela e desce. */
    private static final long RETRY_NANOS = 50_000L;

    @TempDir
    Path directory;

    private final Map<NodeId, NGridNode> nodes = new ConcurrentHashMap<>();
    private final Map<String, String> confirmed = new ConcurrentHashMap<>();
    private final List<Thread> writers = new ArrayList<>();
    private volatile boolean writing;
    private Duration handoverDeadline = Duration.ofSeconds(120);
    /** Se presente, a instalação da cópia do catálogo no nó que subir depois espera por ela. */
    private volatile CountDownLatch installHold;
    private NodeInfo preferred;
    private NodeInfo interim;
    private NodeInfo third;

    @BeforeEach
    void setUp() throws IOException {
        try (ServerSocket a = openFreePort(); ServerSocket b = openFreePort(); ServerSocket c = openFreePort()) {
            preferred = new NodeInfo(NodeId.of("steady-preferred"), "127.0.0.1", a.getLocalPort(), Set.of(), 100);
            interim = new NodeInfo(NodeId.of("steady-interim"), "127.0.0.1", b.getLocalPort(), Set.of(), 50);
            third = new NodeInfo(NodeId.of("steady-third"), "127.0.0.1", c.getLocalPort(), Set.of(), 10);
        }
    }

    /**
     * Fora da faixa de portas efêmeras: enquanto um nó está fora, os outros dois insistem em conectar nele, e uma dessas
     * conexões podia tomar justamente a porta dele como origem e impedir a volta.
     */
    private static ServerSocket openFreePort() throws IOException {
        while (true) {
            int port = ThreadLocalRandom.current().nextInt(10_240, 32_000);
            try {
                return new ServerSocket(port, 1, InetAddress.getLoopbackAddress());
            } catch (BindException taken) {
                // tenta outra
            }
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        writing = false;
        if (installHold != null) {
            installHold.countDown();
        }
        for (Thread writer : writers) {
            writer.join(TimeUnit.SECONDS.toMillis(30));
        }
        for (NGridNode node : nodes.values()) {
            node.close();
        }
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void devolucaoComEscritaContinuaNaoPerdeEscritaConfirmada() throws Exception {
        for (NodeInfo info : List.of(preferred, interim, third)) {
            start(info);
        }
        awaitCondition(() -> leadsAlone(preferred), 60_000, "o preferido deve liderar");
        List<String> lost = new ArrayList<>();
        for (int handback = 1; handback <= HANDBACKS; handback++) {
            nodes.remove(preferred.nodeId()).close();
            awaitCondition(() -> isServing(interim), 60_000, "o interino deve assumir");
            int before = confirmed.size();
            startWriters("h" + handback);
            awaitCondition(() -> confirmed.size() >= before + WRITES_BEFORE_RETURN, 60_000, "o interino deve confirmar");

            start(preferred);
            awaitCondition(() -> leadsAlone(preferred), 120_000, "a devolução deve concluir");
            Thread.sleep(500);
            stopWriters();
            Map<String, List<String>> missing = awaitConfirmedEverywhere();
            LOGGER.info("HANDBACK_CONTINUOUS_WRITES handback=" + handback + " confirmed=" + (confirmed.size() - before)
                    + " missing=" + missing);
            if (!missing.isEmpty()) {
                lost.add("devolução " + handback + ": " + missing);
                missing.values().forEach(keys -> keys.forEach(confirmed::remove)); // cada devolução conta as suas
            }
        }
        assertEquals(List.of(), lost, "escritas confirmadas ausentes, por nó");
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void prazoEstouradoNaoPerdeEscritaConfirmadaEADevolucaoSeguinteConclui() throws Exception {
        handoverDeadline = Duration.ofSeconds(3);
        for (NodeInfo info : List.of(preferred, interim, third)) {
            start(info);
        }
        awaitCondition(() -> leadsAlone(preferred), 60_000, "o preferido deve liderar");
        nodes.remove(preferred.nodeId()).close();
        awaitCondition(() -> isServing(interim), 60_000, "o interino deve assumir");
        startWriters("overrun");
        awaitCondition(() -> confirmed.size() >= WRITES_BEFORE_RETURN, 60_000, "o interino deve confirmar");

        installHold = new CountDownLatch(1);
        start(preferred);
        NGridNode serving = nodes.get(interim.nodeId());
        awaitCondition(() -> serving.replicationManager().isHandoverFreezing(), 60_000, "a devolução deve começar");
        // A cópia não cabe no prazo: o interino volta a servir com o preferido ainda instalando.
        awaitCondition(() -> isServing(interim), 60_000, "o prazo deve estourar");
        int served = confirmed.size();
        awaitCondition(() -> confirmed.size() >= served + WRITES_BEFORE_RETURN, 60_000, "o interino deve voltar a confirmar");
        assertTrue(serving.coordinator().isLeader(), "o interino segue líder");

        // O preferido termina a cópia pelo caminho comum, e a devolução seguinte conclui.
        installHold.countDown();
        awaitCondition(() -> leadsAlone(preferred), 120_000, "a devolução seguinte deve concluir");
        Thread.sleep(500);
        stopWriters();
        assertEquals(Map.of(), awaitConfirmedEverywhere(), "escritas confirmadas ausentes, por nó");
    }

    /** Escritores em todos os nós, a maior parte no interino; os do preferido esperam ele voltar. */
    private void startWriters(String prefix) {
        writing = true;
        for (int lane = 0; lane < LANES; lane++) {
            NodeInfo target = lane == 0 ? preferred : lane == 1 ? third : interim;
            String lanePrefix = prefix + "-" + target.nodeId() + "-" + lane + "-";
            Thread writer = new Thread(() -> writeLoop(target.nodeId(), lanePrefix), "writer-" + lanePrefix);
            writer.setDaemon(true);
            writers.add(writer);
            writer.start();
        }
    }

    /** Uma chave por escrita; a chave recusada é tentada de novo logo depois. */
    private void writeLoop(NodeId target, String prefix) {
        long next = 0;
        try {
            while (writing) {
                NGridNode node = nodes.get(target);
                if (node != null && write(node, prefix + next)) {
                    next++;
                    Thread.sleep(1L);
                } else {
                    LockSupport.parkNanos(RETRY_NANOS);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean write(NGridNode node, String key) {
        try {
            catalog(node).put(key, "value-of-" + key);
            confirmed.put(key, "value-of-" + key);
            return true;
        } catch (RuntimeException e) {
            return false; // congelado, em troca de líder ou drenando: não foi confirmada
        }
    }

    private void stopWriters() throws InterruptedException {
        writing = false;
        for (Thread writer : writers) {
            writer.join(TimeUnit.SECONDS.toMillis(30));
            assertFalse(writer.isAlive(), "o escritor " + writer.getName() + " não terminou");
        }
        writers.clear();
    }

    /** Escritas confirmadas que continuam faltando em cada nó depois da espera de convergência. */
    private Map<String, List<String>> awaitConfirmedEverywhere() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        Map<String, List<String>> missing = missing();
        while (!missing.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50L);
            missing = missing();
        }
        return missing;
    }

    private Map<String, List<String>> missing() {
        Map<String, List<String>> missing = new TreeMap<>();
        nodes.forEach((nodeId, node) -> {
            DistributedMap<String, String> map = catalog(node);
            List<String> keys = confirmed.entrySet().stream()
                    .filter(e -> !map.getOptional(e.getKey(), Consistency.EVENTUAL).equals(Optional.of(e.getValue())))
                    .map(Map.Entry::getKey).sorted().toList();
            if (!keys.isEmpty()) {
                missing.put(nodeId.toString(), keys);
            }
        });
        return missing;
    }

    private void start(NodeInfo local) {
        NGridConfig.Builder builder = NGridConfig.builder(local)
                .dataDirectory(directory.resolve(local.nodeId().toString()))
                .replicationFactor(1)
                .replicationOperationTimeout(Duration.ofSeconds(5))
                .requestTimeout(Duration.ofSeconds(6))
                .heartbeatInterval(Duration.ofMillis(300))
                .minClusterSize(1)
                .bootDiscoveryWindow(Duration.ofSeconds(2))
                .affinityHandbackMode(true)
                .handoverMaxDuration(handoverDeadline)
                .handoverSnapshotTimeout(handoverDeadline)
                .handoverCooldown(Duration.ofSeconds(3));
        for (String map : List.of(CATALOG, TRAILING)) {
            builder.addMap(MapConfig.builder(map).persistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC).build());
        }
        for (NodeInfo peer : List.of(preferred, interim, third)) {
            if (!peer.equals(local)) {
                builder.addPeer(peer);
            }
        }
        CountDownLatch hold = installHold;
        AtomicReference<NGridNode> starting = new AtomicReference<>();
        NGridNode node = new NGridNode(builder.build(), map -> {
            if (hold != null && TRAILING.equals(map)) {
                holdCatalogInstall(starting.get(), hold);
            }
        });
        starting.set(node);
        node.start();
        nodes.put(local.nodeId(), node);
    }

    /** Troca o handler do catálogo por um que espera antes de gravar a cópia recebida. */
    @SuppressWarnings("unchecked")
    private static void holdCatalogInstall(NGridNode node, CountDownLatch hold) {
        try {
            Field field = ReplicationManager.class.getDeclaredField("handlers");
            field.setAccessible(true);
            Map<String, ReplicationHandler> handlers =
                    (Map<String, ReplicationHandler>) field.get(node.replicationManager());
            String topic = MapClusterService.TOPIC_PREFIX + CATALOG;
            ReplicationHandler delegate = Objects.requireNonNull(handlers.get(topic), topic);
            handlers.put(topic, (ReplicationHandler) Proxy.newProxyInstance(ReplicationHandler.class.getClassLoader(),
                    new Class<?>[] {ReplicationHandler.class}, (proxy, method, args) -> {
                        if ("onSnapshotInstalled".equals(method.getName())) {
                            assertTrue(hold.await(240, TimeUnit.SECONDS), "a instalação não foi solta");
                        }
                        try {
                            return method.invoke(delegate, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("cannot wrap the catalog handler", e);
        }
    }

    private boolean isServing(NodeInfo info) {
        NGridNode node = nodes.get(info.nodeId());
        return node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing()
                && !node.replicationManager().isHandoverFreezing();
    }

    /** O nó serve, sem devolução em curso, e os outros dois o seguem. */
    private boolean leadsAlone(NodeInfo leader) {
        return isServing(leader) && nodes.values().stream().allMatch(node ->
                !node.replicationManager().isHandbackInProgress()
                        && node.coordinator().leaderInfo().map(NodeInfo::nodeId).equals(Optional.of(leader.nodeId())));
    }

    private static DistributedMap<String, String> catalog(NGridNode node) {
        return node.getMap(CATALOG, String.class, String.class);
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String message) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(20L);
        }
    }
}
