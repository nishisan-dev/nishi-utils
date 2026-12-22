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
import dev.nishisan.utils.ngrid.metrics.NGridOperationalSnapshot;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.cluster.NgrrdClusterTestHarness.ClientMember;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.client.ClientNodeAccess;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.17.0, T0 (spec §5.4): prova, com NGrid real no mesmo processo, que um membro que registra só
 * {@code ngrrd.nodes} (sem {@code ngrrd.catalog} nem {@code ngrrd.geometries}) não afeta o cluster.
 *
 * <p>O membro leve é o cliente transparente real ({@link #startMember}). A exceção é o caso do diretório de dados da
 * 8.16 sem limpeza, que usa o membro montado pelo harness ({@link NgrrdClusterTestHarness#startLightMember}). O
 * cliente 8.16, com réplica dos três mapas, também vem do harness
 * ({@link NgrrdClusterTestHarness#startClientMember}).</p>
 *
 * <p>Um caso por item de §5.4 (1 a 7), mais um caso extra do item 6 (diretório de dados da 8.16 sem limpeza). Os testes
 * de ausência de log leem os logs do NGrid por um {@link Handler} JUL em {@code dev.nishisan.utils.ngrid}.</p>
 */
@Timeout(value = 600, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class LightClientMembershipClusterTest {

    /** Quantidade de séries do item 2; a spec cita 50 mil, o padrão é pequeno para caber na cloud compartilhada. */
    private static final int BULK_SERIES = Integer.getInteger("lightClient.bulkSeries", 5_000);

    private static final String CATALOG_TOPIC = MapClusterService.topicFor(CatalogService.CATALOG_MAP);
    private static final String GEOMETRIES_TOPIC = MapClusterService.topicFor(CatalogService.GEOMETRIES_MAP);
    private static final String NODES_TOPIC = MapClusterService.topicFor(CatalogService.NODES_MAP);
    private static final Set<String> CATALOG_MAPS = Set.of(CatalogService.CATALOG_MAP, CatalogService.GEOMETRIES_MAP);
    private static final String FETCH_PREFIX = "ngrid-relay-fetch-";
    private static final String APPLY_PREFIX = "ngrid-relay-apply-";

    /** Marcas e alertas que um membro leve não pode provocar, em nenhum nó. */
    private static final List<String> FORBIDDEN_MARKS = List.of("NGRID_LEADER_MISSING_TOPIC",
            "NGRID_HANDBACK_BLOCKED", "TOPIC_HELD_AGAINST_LEADER", "TOPIC_HOLD_DIVERGED", "HANDBACK_BLOCKED");

    /** Folga do item 3: com o membro leve a troca de líder pode levar até {@code FACTOR x} o tempo sem ele + a folga. */
    private static final double HANDOVER_TIME_FACTOR = Double.parseDouble(
            System.getProperty("lightClient.handoverFactor", "3.0"));
    private static final Duration HANDOVER_TIME_SLACK = Duration.ofSeconds(
            Long.getLong("lightClient.handoverSlackSeconds", 30L));

    private static final Logger NGRID_LOGGER = Logger.getLogger("dev.nishisan.utils.ngrid");

    private NgrrdClusterTestHarness harness;
    private final List<AutoCloseable> extras = new ArrayList<>();
    private final List<String> forbiddenLines = new CopyOnWriteArrayList<>();
    private final List<String> severeLines = new CopyOnWriteArrayList<>();
    private final List<String> alerts = new CopyOnWriteArrayList<>();
    private final Handler logCapture = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = String.valueOf(record.getMessage());
            if (FORBIDDEN_MARKS.stream().anyMatch(message::contains)) {
                forbiddenLines.add(record.getLevel() + " " + message);
            }
            if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                severeLines.add(message);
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
    void attachLogCapture() {
        NGRID_LOGGER.addHandler(logCapture);
    }

    @AfterEach
    void tearDown() {
        NGRID_LOGGER.removeHandler(logCapture);
        for (int i = extras.size() - 1; i >= 0; i--) {
            try {
                extras.get(i).close();
            } catch (Exception ignored) {
                // melhor esforço: o teste já terminou e um close que falhe não deve mascarar o resultado.
            }
        }
        if (harness != null) {
            harness.close();
        }
    }

    // ── Item 1 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void membroLeveConectaDescobreLiderENosEEscreve(@TempDir Path base) throws Exception {
        startStorages(base, 3);
        CatalogLessMember light = startMember(harness, "light-1", base.resolve("light-1"));

        assertEquals(harness.leaderNode().nodeId(),
                light.node().coordinator().leaderInfo().orElseThrow().nodeId().value(),
                "o membro leve descobre o mesmo líder dos storages");
        NgrrdClusterTestHarness.awaitCondition("o membro leve enxerga os 3 storage nodes em ngrrd.nodes",
                () -> light.nodeStatusCount() == 3);

        long now = System.currentTimeMillis();
        for (int i = 0; i < 5; i++) {
            light.writeSample("l1-" + i, now + i, 100d + i);
        }
        // O catálogo do líder (e das réplicas dos storages) enxerga as séries criadas pelo membro leve.
        NgrrdClusterTestHarness.awaitCondition("os 5 placements criados pelo membro leve chegam a todos os storages", () ->
                harness.nodes().stream().allMatch(node -> node.catalog().placementsLocal().size() == 5));
        assertNoHeldTopics(everyNode(light));
        assertNoForbiddenSignals("item 1");
        assertNoSevere("item 1");
    }

    // ── Item 2 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void membroLeveNaoCriaLoopNemReplicaDoCatalogoQuandoOutroMembroCriaMuitasSeries(@TempDir Path base)
            throws Exception {
        startStorages(base, 3);
        CatalogLessMember light = startMember(harness, "light-2", base.resolve("light-2"));
        long lightDirBytesBefore = directoryBytes(base.resolve("light-2"));

        // Em processo único os loops de busca/aplicação (threads "ngrid-relay-*-<tópico>") só se distinguem pela
        // contagem: um por nó que registra o mapa. Os 3 storages registram o catálogo e o membro leve não.
        NgrrdClusterTestHarness.awaitCondition("3 loops de busca de " + CATALOG_TOPIC + " (só os storages)",
                () -> threadCount(FETCH_PREFIX + CATALOG_TOPIC) == 3);
        NgrrdClusterTestHarness.awaitCondition("3 loops de aplicação de " + CATALOG_TOPIC + " (só os storages)",
                () -> threadCount(APPLY_PREFIX + CATALOG_TOPIC) == 3);
        NgrrdClusterTestHarness.awaitCondition("4 loops de busca de " + NODES_TOPIC + " (3 storages + membro leve)",
                () -> threadCount(FETCH_PREFIX + NODES_TOPIC) == 4);
        NgrrdClusterTestHarness.awaitCondition("3 loops de busca de " + GEOMETRIES_TOPIC + " (só os storages)",
                () -> threadCount(FETCH_PREFIX + GEOMETRIES_TOPIC) == 3);

        // Um cliente 8.16, com réplica completa, entra; o líder cria as séries.
        ClientMember other = harness.startClientMember("full-2", base.resolve("full-2"), true);
        extras.add(other);
        NgrrdStorageNode leader = harness.leaderNode();
        long now = System.currentTimeMillis();
        assertTrue(BULK_SERIES > 0, "lightClient.bulkSeries tem de ser positivo; lido: " + BULK_SERIES);
        for (int i = 0; i < BULK_SERIES; i++) {
            leader.catalog().putPlacement("bulk:" + i, SeriesPlacement.active("storage-0", now));
        }
        NgrrdClusterTestHarness.awaitCondition(BULK_SERIES + " placements replicados em todos os storages", () ->
                harness.nodes().stream().allMatch(node -> node.catalog().placementsLocal().size() >= BULK_SERIES));
        // O catálogo de cada storage tem exatamente as séries pedidas: a quantidade lida da propriedade foi criada.
        for (NgrrdStorageNode node : harness.nodes()) {
            long bulk = node.catalog().placementsLocal().keySet().stream().filter(key -> key.startsWith("bulk:")).count();
            assertEquals(BULK_SERIES, bulk, "séries do item 2 no catálogo de um storage");
        }
        System.out.println("LIGHT_CLIENT_T0 item2 bulkSeries=" + BULK_SERIES + " catalogPlacements="
                + leader.catalog().placementsLocal().size());

        // Controle da contagem: o cliente completo que acabou de entrar registra o catálogo e ganha o seu loop; o
        // membro leve continua sem.
        NgrrdClusterTestHarness.awaitCondition("4 loops de busca do catálogo (3 storages + cliente completo)",
                () -> threadCount(FETCH_PREFIX + CATALOG_TOPIC) == 4);
        NgrrdClusterTestHarness.awaitCondition("5 loops de busca de " + NODES_TOPIC + " (3 storages + 2 clientes)",
                () -> threadCount(FETCH_PREFIX + NODES_TOPIC) == 5);

        // O estado do membro leve não cresce com o catálogo: nada de catálogo nem de geometrias em memória e em disco.
        assertNoCatalogReplica(light);
        assertEquals(List.of(), catalogRelatedPaths(light.dataDir()), "nenhum arquivo do catálogo no disco do membro leve");
        long growth = directoryBytes(light.dataDir()) - lightDirBytesBefore;
        assertTrue(growth < 4L * 1024 * 1024,
                "o disco do membro leve não acompanha o catálogo de " + BULK_SERIES + " séries (cresceu " + growth
                        + " bytes)");
        assertNoForbiddenSignals("item 2");
        assertNoSevere("item 2");
    }

    // ── Item 3 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void trocaDeLiderEHandbackTerminamNoMesmoTempoComESemMembroLeve(@TempDir Path base) throws Exception {
        Duration without = runLeaderCycle(base.resolve("sem"), false);
        harness.close();
        harness = null;
        Duration with = runLeaderCycle(base.resolve("com"), true);

        long limit = (long) (without.toMillis() * HANDOVER_TIME_FACTOR) + HANDOVER_TIME_SLACK.toMillis();
        System.out.println("LIGHT_CLIENT_T0 item3 semMembroLeveMs=" + without.toMillis()
                + " comMembroLeveMs=" + with.toMillis() + " limiteMs=" + limit);
        assertTrue(with.toMillis() <= limit, "queda do líder + handback com o membro leve (" + with.toMillis()
                + " ms) passou do limite (" + limit + " ms) sobre o tempo sem ele (" + without.toMillis() + " ms)");
        assertNoForbiddenSignals("item 3");
    }

    /** Derruba o storage preferido (líder), espera o failover, religa e espera o handback. Devolve o tempo total. */
    private Duration runLeaderCycle(Path base, boolean withMember) throws Exception {
        harness = NgrrdClusterTestHarness.start(base, 3, (builder, index) -> builder
                .priority(index == 0 ? 10 : 0)
                .rebalanceEnabled(false)
                .placementGraceAfterLeadership(Duration.ofMillis(500)));
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        NgrrdClusterTestHarness.awaitCondition("storage-0 (afinidade maior) lidera", () -> harness.nodes().get(0).isLeader());
        CatalogLessMember light = null;
        if (withMember) {
            light = startMember(harness, "light-3", base.resolve("light-3"));
            light.writeSample("l3-0", System.currentTimeMillis(), 1d);
        }
        harness.awaitMeshStable();
        watchAlerts(harness);

        long startNs = System.nanoTime();
        harness.stopStorageNode(0);
        NgrrdClusterTestHarness.awaitCondition("os dois sobreviventes concordam num novo líder", this::survivorsAgreeOnLeader);
        watch(harness.startStorageNode(0).node());
        NgrrdClusterTestHarness.awaitCondition("handback: storage-0 volta a liderar e a malha converge", () ->
                harness.nodes().get(0).isLeader() && harness.nodes().stream().allMatch(node ->
                        node.node().coordinator().leaderInfo().map(info -> info.nodeId().value())
                                .filter("storage-0"::equals).isPresent()));
        harness.awaitMeshStable();
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startNs);
        if (light != null) {
            assertEquals("storage-0", light.node().coordinator().leaderInfo().orElseThrow().nodeId().value(),
                    "o membro leve acompanha o handback");
            light.writeSample("l3-1", System.currentTimeMillis(), 2d);
            assertNoCatalogReplica(light);
        }
        assertNoForbiddenSignals(withMember ? "item 3 (com membro leve)" : "item 3 (sem membro leve)");
        forbiddenLines.clear();
        alerts.clear();
        assertNoHeldTopics(everyNode(light));
        System.out.println("LIGHT_CLIENT_T0 item3 withMember=" + withMember + " ciclo=" + elapsed.toMillis()
                + "ms severeNoCiclo=" + severeLines.stream().map(line -> line.substring(0, Math.min(90, line.length())))
                .distinct().toList());
        severeLines.clear();
        return elapsed;
    }

    private boolean survivorsAgreeOnLeader() {
        List<NgrrdStorageNode> survivors = harness.nodes().subList(1, 3);
        var first = survivors.get(0).node().coordinator().leaderInfo();
        return first.isPresent() && !"storage-0".equals(first.get().nodeId().value())
                && survivors.stream().allMatch(node -> first.equals(node.node().coordinator().leaderInfo()));
    }

    // ── Item 4 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void membroLeveNaoGeraMarcasNemAlertasDeTopicoRetidoEmNenhumNo(@TempDir Path base) throws Exception {
        startStorages(base, 3);
        CatalogLessMember light = startMember(harness, "light-4", base.resolve("light-4"));
        watchAlerts(harness);
        watch(light.node());

        long now = System.currentTimeMillis();
        for (int i = 0; i < 20; i++) {
            light.writeSample("l4-" + i, now + i, i);
        }
        NgrrdClusterTestHarness.awaitCondition("20 placements em todos os storages", () ->
                harness.nodes().stream().allMatch(node -> node.catalog().placementsLocal().size() == 20));

        assertNoHeldTopics(everyNode(light));
        assertNoForbiddenSignals("item 4");
        assertNoSevere("item 4");
    }

    // ── Item 5 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void semAOpcaoDePausaDoLiderOMembroLeveNaoPausaNemGeraSevere(@TempDir Path base) throws Exception {
        startStorages(base, 3);
        for (NgrrdStorageNode storage : harness.nodes()) {
            assertFalse(storage.node().config().leaderPauseOnJoin(),
                    "o storage do ngrrd não liga leaderPauseOnJoin: a 8.17 depende disso");
            assertFalse(storage.node().config().leaderPauseOnReclaim(),
                    "o storage do ngrrd não liga leaderPauseOnReclaim: a 8.17 depende disso");
        }
        CatalogLessMember light = startMember(harness, "light-5", base.resolve("light-5"));
        assertFalse(light.node().config().leaderPauseOnJoin());
        assertFalse(light.node().config().leaderPauseOnReclaim());

        // Sem a opção, ninguém agenda FOLLOWER_PROGRESS e o líder nunca pausa a produção pela entrada do membro leve:
        // as escritas seguintes ao join passam, e a entrada do membro nunca armou o gate.
        light.writeSample("l5-0", System.currentTimeMillis(), 1d);
        for (NgrrdStorageNode storage : harness.nodes()) {
            assertFalse(storage.node().replicationManager().isJoinQuiescing(), storage.nodeId() + " não pausa");
            assertFalse(storage.node().replicationManager().isReclaimQuiescing(), storage.nodeId() + " não pausa");
        }
        assertNoForbiddenSignals("item 5");
        assertNoSevere("item 5");
    }

    // ── Item 6 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void mapasEVetorDeFronteirasDoMembroLeveNaoTrazemOCatalogoNemSobreDataDirDaOitoDezesseis(@TempDir Path base)
            throws Exception {
        startStorages(base, 3);
        CatalogLessMember light = startMember(harness, "light-6a", base.resolve("light-6a"));
        long now = System.currentTimeMillis();
        for (int i = 0; i < 3; i++) {
            light.writeSample("l6-" + i, now + i, i);
        }
        assertNoCatalogReplica(light);

        // Cliente 8.16 (réplica completa) sobe, replica o catálogo e sai, deixando o dataDir com o estado dos tópicos.
        Path legacyDir = base.resolve("legacy-client");
        ClientMember legacy = harness.startClientMember("light-6b", legacyDir, true);
        extras.add(legacy);
        NgrrdClusterTestHarness.awaitCondition("o cliente 8.16 replica os 3 placements", () -> legacy.catalogReplicaSize() == 3);
        assertTrue(legacy.advertisedTopics().containsAll(Set.of(CATALOG_TOPIC, GEOMETRIES_TOPIC, NODES_TOPIC)));
        legacy.close();
        harness.awaitMeshStable();

        // Sobe o cliente 8.17 sobre esse dataDir limpo à mão: o connect não apaga o estado da 8.16.
        deleteRecursively(legacyDir);
        CatalogLessMember upgraded = startMember(harness, "light-6b", legacyDir);
        assertNoCatalogReplica(upgraded);
        upgraded.writeSample("l6-upgraded", System.currentTimeMillis(), 1d);
        assertNoCatalogReplica(upgraded); // depois de toda a operação a lista de mapas continua sem o catálogo
        assertNoForbiddenSignals("item 6");
        assertNoSevere("item 6");
    }

    @Test
    void dataDirDaOitoDezesseisSemLimpezaContinuaAnunciandoOTopicoDoCatalogo(@TempDir Path base) throws Exception {
        startStorages(base, 3);
        long now = System.currentTimeMillis();
        for (int i = 0; i < 3; i++) {
            harness.leaderNode().catalog().putPlacement("legacy:" + i, SeriesPlacement.active("storage-0", now));
        }
        Path legacyDir = base.resolve("legacy-client");
        ClientMember legacy = harness.startClientMember("light-6c", legacyDir, true);
        extras.add(legacy);
        NgrrdClusterTestHarness.awaitCondition("o cliente 8.16 replica os 3 placements", () -> legacy.catalogReplicaSize() == 3);
        legacy.close();
        harness.awaitMeshStable();

        // Registra o caso sem limpeza (§5.3): o tópico do catálogo continua no vetor mesmo sem handler. É o motivo de
        // limpar o estado do NGrid antes de iniciar o nó.
        ClientMember member = harness.startLightMember("light-6c", legacyDir);
        extras.add(member);
        CatalogLessMember upgraded = new HarnessMember(member);
        System.out.println("LIGHT_CLIENT_T0 item6 semLimpeza advertisedTopics=" + upgraded.advertisedTopics()
                + " mapNames=" + upgraded.mapNames());
        assertTrue(upgraded.mapNames().stream().noneMatch(CATALOG_MAPS::contains), "sem handler, sem mapa registrado");
        assertTrue(upgraded.advertisedTopics().contains(CATALOG_TOPIC),
                "sem limpeza, o vetor ainda traz o catálogo vindo do disco: " + upgraded.advertisedTopics());
    }

    // ── Item 7 ───────────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void membroLeveEClienteCompletoConvivemNoMesmoCluster(@TempDir Path base) throws Exception {
        startStorages(base, 3);
        RealMember light = startMember(harness, "light-7", base.resolve("light-7"));
        ClientMember full = harness.startClientMember("full-7", base.resolve("full-7"), true);
        extras.add(full);
        watchAlerts(harness);
        watch(light.node());
        watch(full.node());

        long now = System.currentTimeMillis();
        for (int i = 0; i < 5; i++) {
            light.writeSample("l7-" + i, now + i, i);
            full.writeSample("f7-" + i, now + i, i);
        }
        NgrrdClusterTestHarness.awaitCondition("10 placements em todos os storages", () ->
                harness.nodes().stream().allMatch(node -> node.catalog().placementsLocal().size() == 10));
        NgrrdClusterTestHarness.awaitCondition("a réplica do cliente completo recebe as 10 séries",
                () -> full.catalogReplicaSize() == 10);
        for (int i = 0; i < 5; i++) {
            assertTrue(light.client().exists(ClientMember.seriesKey("l7-" + i)));
            assertTrue(light.client().exists(ClientMember.seriesKey("f7-" + i)),
                    "o cliente sem réplica enxerga, pelo líder, a série criada pelo cliente completo");
        }
        assertNoCatalogReplica(light);
        assertNoHeldTopics(everyNode(light));
        assertNoForbiddenSignals("item 7");
        assertNoSevere("item 7");
    }

    // Observação sobre o item 5 com leaderPauseOnJoin ligado: um membro que não registra um dos mapas do líder é tratado
    // como atrasado (tópico ausente do vetor conta como fronteira 0) e o líder espera até joinQuiesceMaxDuration. Os
    // nós de storage não ligam essa opção (ver o caso do item 5 acima), então isso não é requisito da 8.17 e não é
    // afirmado aqui.

    // ── Apoio ────────────────────────────────────────────────────────────────────────────────────────────────

    private void startStorages(Path base, int count) throws IOException {
        harness = NgrrdClusterTestHarness.start(base, count, (builder, index) -> builder
                .rebalanceEnabled(false)
                .placementGraceAfterLeadership(Duration.ofMillis(500)));
        harness.awaitLeader();
        harness.awaitNodeStatuses(count);
        watchAlerts(harness);
    }

    /** Conecta o cliente transparente real com o id e o diretório de dados dados. */
    private RealMember startMember(NgrrdClusterTestHarness target, String clientId, Path dataDir)
            throws IOException {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        NgrrdClusterClient client = target.connectClient(builder -> builder.clientId(clientId).dataDir(dataDir)
                .requestTimeout(Duration.ofSeconds(10)));
        RealMember member = new RealMember(client, ClientNodeAccess.node(client), dataDir, yaml);
        extras.add(member);
        watch(member.node());
        return member;
    }

    private void watchAlerts(NgrrdClusterTestHarness target) {
        for (NgrrdStorageNode storage : target.nodes()) {
            watch(storage.node());
        }
    }

    private void watch(NGridNode node) {
        node.addAlertListener(alert -> alerts.add(node.config().local().nodeId().value() + ":" + alert.alertType()));
    }

    /**
     * Item 6: a lista de mapas do nó não traz o catálogo nem as geometrias (o nó sempre tem, além de
     * {@code ngrrd.nodes}, os mapas internos do NGrid) e o vetor de fronteiras que ele anuncia também não.
     */
    private static void assertNoCatalogReplica(CatalogLessMember member) {
        Set<String> maps = member.mapNames();
        Set<String> topics = member.advertisedTopics();
        assertTrue(maps.contains(CatalogService.NODES_MAP), member.nodeId() + " registra ngrrd.nodes: " + maps);
        assertTrue(maps.stream().noneMatch(CATALOG_MAPS::contains), member.nodeId() + " sem mapas do catálogo: " + maps);
        assertTrue(topics.stream().noneMatch(topic -> topic.contains("ngrrd.catalog")
                || topic.contains("ngrrd.geometries")), member.nodeId() + " anuncia fronteira do catálogo: " + topics);
    }

    private List<NGridNode> everyNode(CatalogLessMember light) {
        List<NGridNode> everyone = new ArrayList<>(harness.nodes().stream().map(NgrrdStorageNode::node).toList());
        if (light != null) {
            everyone.add(light.node());
        }
        return everyone;
    }

    /**
     * As três condições que viram alerta ({@code NGridAlertEngine.evaluateTopicHolds}) são campos deste snapshot:
     * afirmá-las em zero em todo nó é equivalente a afirmar a ausência dos alertas, sem depender do ciclo de 5 s do
     * motor.
     */
    private static void assertNoHeldTopics(List<NGridNode> nodes) {
        for (NGridNode node : nodes) {
            NGridOperationalSnapshot snapshot = node.operationalSnapshot();
            String id = snapshot.localNodeId();
            assertEquals(0, snapshot.topicsHeldAgainstLeader(), id + " não segura tópico contra o líder");
            assertEquals(0, snapshot.topicsHoldDiverged(), id + " não tem tópico retido divergente");
            assertFalse(snapshot.handbackBlocked(), id + " não tem handback bloqueado");
            assertTrue(node.replicationManager().getTopicHoldStatuses().isEmpty(),
                    id + " não tem tópico em hold: " + node.replicationManager().getTopicHoldStatuses());
            assertFalse(node.replicationManager().isHandbackBlocked(), id + " handback livre");
        }
    }

    private void assertNoForbiddenSignals(String item) {
        assertEquals(List.of(), forbiddenLines, item + ": marcas de tópico retido nos logs do NGrid");
        List<String> forbiddenAlerts = alerts.stream()
                .filter(alert -> FORBIDDEN_MARKS.stream().anyMatch(alert::contains)).toList();
        assertEquals(List.of(), forbiddenAlerts, item + ": alertas de tópico retido");
    }

    private void assertNoSevere(String item) {
        assertEquals(List.of(), severeLines, item + ": nenhum log SEVERE do NGrid");
    }

    private static long threadCount(String name) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.isAlive() && name.equals(thread.getName())).count();
    }

    private static List<String> catalogRelatedPaths(Path dir) throws IOException {
        try (Stream<Path> paths = Files.walk(dir)) {
            return paths.map(path -> dir.relativize(path).toString())
                    .filter(name -> name.contains("catalog") || name.contains("geometries"))
                    .sorted().collect(Collectors.toList());
        }
    }

    private static long directoryBytes(Path dir) throws IOException {
        try (Stream<Path> paths = Files.walk(dir)) {
            return paths.filter(Files::isRegularFile).mapToLong(path -> {
                try {
                    return Files.size(path);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }).sum();
        }
    }

    private static void deleteRecursively(Path dir) throws IOException {
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }

    /** Visão do membro sem catálogo que os testes usam, igual para o cliente real e para o montado pelo harness. */
    interface CatalogLessMember extends Closeable {

        NGridNode node();

        String nodeId();

        Set<String> mapNames();

        Set<String> advertisedTopics();

        Path dataDir();

        int nodeStatusCount();

        void writeSample(String deviceId, long tsEpochMs, double value);

        @Override
        void close();
    }

    /** O cliente transparente real, com o nó NGrid dele à vista. */
    private record RealMember(NgrrdClusterClient client, NGridNode node, Path dataDir, String yaml)
            implements CatalogLessMember {

        @Override
        public String nodeId() {
            return client.clientNodeId().value();
        }

        @Override
        public Set<String> mapNames() {
            return Set.copyOf(node.getMapNames());
        }

        @Override
        public Set<String> advertisedTopics() {
            return Set.copyOf(node.replicationManager().appliedFrontiers().byTopic().keySet());
        }

        @Override
        public int nodeStatusCount() {
            return node.getMap(CatalogService.NODES_MAP, String.class, StorageNodeStatus.class).values().size();
        }

        /** Abre, grava uma amostra e espera a confirmação do dono; repete até o cluster aceitar (troca de líder). */
        @Override
        public void writeSample(String deviceId, long tsEpochMs, double value) {
            Map<String, String> tags = Map.of("deviceId", deviceId, "interfaceId", "eth0", "region", "br-sp",
                    "vendor", "x", "role", "core");
            String[] lastError = {"nenhuma tentativa"};
            try {
                NgrrdClusterTestHarness.awaitCondition("escrita de " + deviceId + " por " + nodeId(), () -> {
                    try (NgrrdHandle handle = client.open(yaml, tags)) {
                        handle.write("in_octets", new Sample(tsEpochMs, value));
                        handle.flush();
                        return true;
                    } catch (NgrrdClusterException e) {
                        lastError[0] = e.toString();
                        return false;
                    }
                });
            } catch (AssertionError e) {
                throw new AssertionError(e.getMessage() + " (último erro: " + lastError[0] + ")", e);
            }
        }

        @Override
        public void close() {
            client.close();
        }
    }

    private record HarnessMember(ClientMember delegate) implements CatalogLessMember {

        @Override
        public NGridNode node() {
            return delegate.node();
        }

        @Override
        public String nodeId() {
            return delegate.nodeId();
        }

        @Override
        public Set<String> mapNames() {
            return delegate.mapNames();
        }

        @Override
        public Set<String> advertisedTopics() {
            return delegate.advertisedTopics();
        }

        @Override
        public Path dataDir() {
            return delegate.dataDir();
        }

        @Override
        public int nodeStatusCount() {
            return delegate.nodeStatusCount();
        }

        @Override
        public void writeSample(String deviceId, long tsEpochMs, double value) {
            delegate.writeSample(deviceId, tsEpochMs, value);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
