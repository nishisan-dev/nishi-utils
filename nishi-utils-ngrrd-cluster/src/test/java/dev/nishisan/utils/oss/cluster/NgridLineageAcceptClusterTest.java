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

import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.NodeStatusReporter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 8.16.0: hold divergente de um tópico do NGrid resolvido pela CLI, de ponta a ponta com storage nodes reais.
 *
 * <p>Monta o estado "líder sem o tópico" de forma determinística, em duas malhas no mesmo processo:</p>
 * <ol>
 *   <li>malha 1: {@code lineage-x} (afinidade maior) lidera e grava três placements no catálogo;
 *       {@code lineage-b} os replica como seguidor e para de forma limpa;</li>
 *   <li>malha 2: {@code lineage-d} (afinidade maior, catálogo vazio) sobe sozinho, lidera e produz em
 *       {@code ngrrd.nodes}; {@code lineage-b} volta com os dados da malha 1 e segue {@code lineage-d}, que retém a
 *       liderança por já ter produzido. O catálogo de {@code lineage-b} fica segurado ({@code HELD}) contra um líder
 *       com fronteira 0 nele e, quando {@code lineage-d} grava no catálogo, divergente ({@code DIVERGED}).</li>
 * </ol>
 * <p>O operador vê o hold no {@code NGRRD_NODE_STATUS} de {@code lineage-b}, faz a prévia e confirma
 * {@code ngrid-accept-leader-lineage}; o catálogo de {@code lineage-b} passa a ser o do líder e a seguir as escritas
 * dele.</p>
 */
@Timeout(value = 300, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class NgridLineageAcceptClusterTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(120);
    private static final String CATALOG_TOPIC = MapClusterService.topicFor(CatalogService.CATALOG_MAP);
    private static final String HELD_NODE = "lineage-b";
    private static final String OLD_LEADER = "lineage-x";
    private static final String EMPTY_LEADER = "lineage-d";
    private static final List<String> OLD_KEYS = List.of("lineage-old-1", "lineage-old-2", "lineage-old-3");
    private static final Pattern LOCAL_POSITION = Pattern.compile("POSICAO LOCAL: (\\d+)");

    private NgrrdClusterTestHarness first;
    private NgrrdClusterTestHarness second;
    private final List<String> statusLines = new CopyOnWriteArrayList<>();
    private final Handler statusCapture = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = String.valueOf(record.getMessage());
            if (message.startsWith("NGRRD_NODE_STATUS nodeId=" + HELD_NODE + " ")) {
                statusLines.add(message);
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };

    @AfterEach
    void tearDown() {
        Logger.getLogger(NodeStatusReporter.class.getName()).removeHandler(statusCapture);
        if (second != null) {
            second.close();
        }
        if (first != null) {
            first.close();
        }
    }

    @Test
    void holdDivergenteResolvidoPelaCliPassaASeguirOLider(@TempDir Path base) throws Exception {
        Path firstBase = base.resolve("malha-1");
        first = NgrrdClusterTestHarness.start(firstBase, 2, (builder, index) -> builder
                .nodeId(index == 0 ? HELD_NODE : OLD_LEADER)
                .priority(index == 0 ? 0 : 10)
                .rebalanceEnabled(false));
        first.awaitNodeStatuses(2);
        NgrrdStorageNode oldLeader = first.leaderNode();
        assertEquals(OLD_LEADER, oldLeader.nodeId());
        long now = System.currentTimeMillis();
        for (String key : OLD_KEYS) {
            oldLeader.catalog().putPlacement(key, SeriesPlacement.active(OLD_LEADER, now));
        }
        NgrrdStorageNode heldInFirst = first.nodes().get(0);
        awaitTrue(HELD_NODE + " replica os placements da malha 1",
                () -> heldInFirst.catalog().placementsLocal().keySet().containsAll(OLD_KEYS));
        first.close();
        first = null;

        // Malha 2: o líder sobe sozinho, sem nada no catálogo, e produz em ngrrd.nodes antes de B voltar.
        second = NgrrdClusterTestHarness.start(base.resolve("malha-2"), 1, builder -> builder
                .nodeId(EMPTY_LEADER)
                .priority(10)
                .rebalanceEnabled(false));
        second.awaitNodeStatuses(1);
        NgrrdStorageNode leader = second.leaderNode();
        assertEquals(EMPTY_LEADER, leader.nodeId());
        assertTrue(leader.catalog().placementsLocal().isEmpty(), "o líder novo não tem nada do catálogo");
        Logger.getLogger(NodeStatusReporter.class.getName()).addHandler(statusCapture);
        NgrrdStorageNode held = second.addStorageNode(builder -> builder
                .nodeId(HELD_NODE)
                .priority(0)
                .rebalanceEnabled(false)
                .dataDir(firstBase.resolve("storage-0/data"))
                .volumeDir(firstBase.resolve("storage-0/volume")));
        second.awaitMeshStable();
        assertEquals(EMPTY_LEADER, second.leaderNode().nodeId(), "o líder que já produziu retém a liderança");

        // O líder mostra fronteira 0 no catálogo: hold, sem descartar nada.
        awaitTrue("catálogo de " + HELD_NODE + " segurado contra " + EMPTY_LEADER,
                () -> holdState(held) != null);
        assertTrue(held.catalog().placementsLocal().keySet().containsAll(OLD_KEYS), "o hold não descarta nada");

        // O líder produz no catálogo: as linhagens divergem.
        leader.catalog().putPlacement("lineage-new-1", SeriesPlacement.active(EMPTY_LEADER, System.currentTimeMillis()));
        // O líder já produziu e responde needSnapshot à busca acima da fronteira dele: a marca divergente tem de ser
        // a da prova forte, não ambígua (polling até a condição, sem espera fixa).
        awaitTrue("hold divergente e não ambíguo em " + HELD_NODE + " contra " + EMPTY_LEADER, () -> {
            ReplicationManager.TopicHoldStatus status = holdStatus(held);
            return status != null && status.state() == ReplicationManager.TopicHoldState.DIVERGED
                    && !status.ambiguous() && EMPTY_LEADER.equals(status.leaderId());
        });
        awaitTrue("NGRRD_NODE_STATUS de " + HELD_NODE + " com o hold divergente",
                () -> statusLines.stream().anyMatch(line -> line.contains(" ngridHoldDiverged=1 ")));
        assertTrue(held.catalog().placementsLocal().keySet().containsAll(OLD_KEYS),
                "o hold divergente não descarta nada");
        assertFalse(held.catalog().placementsLocal().containsKey("lineage-new-1"),
                "o hold divergente não ingere nada do líder");
        awaitTrue(HELD_NODE + " anuncia " + StorageCapabilities.NGRID_LINEAGE + " ao líder",
                () -> leader.catalog().nodeStatusLocal(HELD_NODE)
                        .map(status -> status.advertises(StorageCapabilities.NGRID_LINEAGE)).orElse(false));

        String seed = leader.config().host() + ":" + leader.config().port();
        NgrrdClusterAdminCli cli = new NgrrdClusterAdminCli();

        // O mesmo hold pela métrica do nó.
        Capture metrics = run(cli, "--seed", seed, "metrics", HELD_NODE);
        assertEquals(0, metrics.exitCode, metrics.err);
        assertTrue(metrics.out.contains("ngrid.topicsHoldDiverged: 1"), metrics.out);

        // Prévia com a posição errada: mostra a posição certa e recusa sem efeito.
        Capture wrong = run(cli, lineageArgs(seed, 0L));
        assertEquals(1, wrong.exitCode, wrong.out);
        assertTrue(wrong.err.contains("LOCAL_POSITION_MISMATCH"), wrong.err);
        Matcher matcher = LOCAL_POSITION.matcher(wrong.out);
        assertTrue(matcher.find(), wrong.out);
        long localPosition = Long.parseLong(matcher.group(1));
        assertTrue(localPosition >= OLD_KEYS.size(), wrong.out);

        Capture preview = run(cli, lineageArgs(seed, localPosition));
        assertEquals(0, preview.exitCode, preview.out + preview.err);
        assertTrue(preview.out.contains("ESTADO DO TOPICO: DIVERGED contra " + EMPTY_LEADER), preview.out);
        assertTrue(preview.out.contains("HWM DO LIDER: 1 "), preview.out);
        assertEquals(ReplicationManager.TopicHoldState.DIVERGED, holdState(held), "a prévia não executa nada");

        Capture accepted = run(cli, concat(lineageArgs(seed, localPosition), "--confirm", "--requested-by",
                "teste-de-cluster"));
        assertEquals(0, accepted.exitCode, accepted.out + accepted.err);
        assertTrue(accepted.out.contains("ACEITO: " + HELD_NODE), accepted.out);
        // Até a instalação, o tópico pode aparecer como ACCEPT_PENDING; nunca volta a HELD/DIVERGED.
        ReplicationManager.TopicHoldState afterAccept = holdState(held);
        assertTrue(afterAccept == null || afterAccept == ReplicationManager.TopicHoldState.ACCEPT_PENDING,
                "depois do aceite: " + afterAccept);

        // O nó instala o catálogo do líder e passa a seguir as escritas dele.
        awaitTrue(HELD_NODE + " instala o catálogo do líder", () -> holdState(held) == null
                && held.catalog().placementsLocal().keySet().equals(Set.of("lineage-new-1")));
        leader.catalog().putPlacement("lineage-new-2", SeriesPlacement.active(EMPTY_LEADER, System.currentTimeMillis()));
        awaitTrue(HELD_NODE + " segue as escritas do líder no catálogo",
                () -> held.catalog().placementsLocal().containsKey("lineage-new-2"));
        assertEquals(Map.of(), held.node().replicationManager().getTopicHoldStatuses());
        int linesBefore = statusLines.size();
        awaitTrue("NGRRD_NODE_STATUS de " + HELD_NODE + " sem hold depois da resolução",
                () -> statusLines.stream().skip(linesBefore)
                        .anyMatch(line -> line.endsWith(" ngridHeld=0 ngridHoldDiverged=0 ngridHandbackBlocked=0 ngridAcceptPending=0"
                                + " ngridBootstrapPending=0")));
    }

    private static ReplicationManager.TopicHoldStatus holdStatus(NgrrdStorageNode node) {
        return node.node().replicationManager().getTopicHoldStatuses().get(CATALOG_TOPIC);
    }

    private static ReplicationManager.TopicHoldState holdState(NgrrdStorageNode node) {
        ReplicationManager.TopicHoldStatus status = holdStatus(node);
        return status == null ? null : status.state();
    }

    private static String[] lineageArgs(String seed, long expectedLocal) {
        return new String[] {"--seed", seed, "ngrid-accept-leader-lineage", HELD_NODE, "--topic", CATALOG_TOPIC,
                "--expect-leader", EMPTY_LEADER, "--expect-local", String.valueOf(expectedLocal)};
    }

    private static String[] concat(String[] head, String... tail) {
        String[] all = Arrays.copyOf(head, head.length + tail.length);
        System.arraycopy(tail, 0, all, head.length, tail.length);
        return all;
    }

    private static Capture run(NgrrdClusterAdminCli cli, String... args) {
        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
                PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            exitCode = cli.run(args, out, err);
        }
        return new Capture(exitCode, outBytes.toString(StandardCharsets.UTF_8), errBytes.toString(StandardCharsets.UTF_8));
    }

    private record Capture(int exitCode, String out, String err) {
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200L);
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo (" + AWAIT_TIMEOUT + "): " + description);
        }
    }
}
