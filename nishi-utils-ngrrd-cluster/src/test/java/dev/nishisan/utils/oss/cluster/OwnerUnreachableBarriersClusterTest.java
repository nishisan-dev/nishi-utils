package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Barreiras do nó em que se apoia seguir para o dono novo quando o antigo está vivo e inalcançável só para um cliente.
 * O lote atrasado é injetado por RPC direto a um nó escolhido, a partir de um nó que não é nem a origem nem o destino.
 */
@Timeout(value = 900, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OwnerUnreachableBarriersClusterTest {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(120);
    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final int RACE_LIMIT = 8_000;

    private NgrrdClusterTestHarness harness;
    private NgrrdClusterClient client;
    private Path base;
    private String yaml;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws IOException {
        base = tempDir;
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"))
                .replaceFirst("type: COUNTER", "type: GAUGE");
    }

    @AfterEach
    void tearDown() {
        if (harness != null) {
            harness.close();
        }
    }

    /** (a) Migração concluída: lote atrasado em A antes e depois de reiniciar A, sozinho e depois de um OPEN direto. */
    @Test
    void loteAtrasadoNoDonoAntigoERecusadoDepoisDaMigracaoEDoReinicio() throws Exception {
        start(null);
        Fixture series = create("late");
        send(series.source, series, sample(1, 0, 11, 1_000));
        assertCompleted(migrate(series, series.source, series.target));
        awaitTrue("FINISH em A", () -> !hasObject(series.source, series));
        series.handle.checkpoint();
        send(series.target, series, sample(2, 0, 12, 2_000));
        series.handle.checkpoint();
        byte[] imageAtTarget = image(series.target, series);
        long writtenAtSource = node(series.source).metricsSnapshot().samplesWritten();

        SeriesStatus first = send(series.source, series, sample(9, 0, 99, 9_000));
        SeriesStatusResponse open = open(series.source, series);
        SeriesStatus afterOpen = send(series.source, series, sample(9, 0, 99, 9_000));
        report("a", "depois da migração: lote=" + first + " open=" + open.status() + " lote depois do open=" + afterOpen);
        assertNotEquals(SeriesStatus.OK, first);
        assertNotEquals(SeriesStatus.OK, open.status());
        assertNotEquals(SeriesStatus.OK, afterOpen);
        assertFalse(hasObject(series.source, series), "objeto recriado em A");
        assertEquals(writtenAtSource, node(series.source).metricsSnapshot().samplesWritten(), "amostras gravadas em A");

        harness.restartStorageNode(indexOf(series.source));
        SeriesStatus early = trySend(series.source, series, sample(9, 0, 99, 9_000));
        harness.awaitMeshStable();
        SeriesStatus restarted = send(series.source, series, sample(9, 0, 99, 9_000));
        SeriesStatusResponse openRestarted = open(series.source, series);
        SeriesStatus afterOpenRestarted = send(series.source, series, sample(9, 0, 99, 9_000));
        report("a", "depois do reinício de A: lote cedo=" + early + " lote=" + restarted + " open="
                + openRestarted.status() + " lote depois do open=" + afterOpenRestarted);
        assertNotEquals(SeriesStatus.OK, early);
        assertNotEquals(SeriesStatus.OK, restarted);
        assertNotEquals(SeriesStatus.OK, openRestarted.status());
        assertNotEquals(SeriesStatus.OK, afterOpenRestarted);
        assertFalse(hasObject(series.source, series), "objeto recriado em A depois do reinício");
        assertEquals(0L, node(series.source).metricsSnapshot().samplesWritten(), "gravadas em A depois do reinício");

        series.handle.checkpoint();
        assertTrue(Arrays.equals(imageAtTarget, image(series.target, series)), "a imagem de B não mudou");
        report("a", "imagem de B idêntica byte a byte; índices=" + read(series, "in_bps", ConsolidationFunction.AVERAGE));
    }

    /** (a) Destino já com COMMITTED e placement ainda MIGRATING: lote e OPEN em A, que ainda tem o objeto; A reinicia. */
    @Test
    void loteAtrasadoERecusadoEntreOCorteEAConclusaoMesmoComReinicioDeA() throws Exception {
        BlockOnce hook = new BlockOnce();
        start(hook);
        Fixture series = create("cut");
        send(series.source, series, sample(1, 0, 11, 1_000));
        CompletableFuture<MigrationCoordinator.MigrationResult> migration = migrateAsync(series, series.source,
                series.target);
        assertTrue(hook.blocked.await(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS), "destino confirmou COMMITTED");
        SeriesStatus frozen = send(series.source, series, sample(9, 0, 99, 9_000));
        boolean objectBefore = hasObject(series.source, series);

        harness.restartStorageNode(indexOf(series.source));
        SeriesStatus early = trySend(series.source, series, sample(9, 0, 99, 9_000));
        harness.awaitMeshStable();
        SeriesStatusResponse open = tryOpen(series.source, series);
        SeriesStatus afterOpen = trySend(series.source, series, sample(9, 0, 99, 9_000));
        report("a-corte", "congelada=" + frozen + " objeto em A=" + objectBefore + "; reiniciada: cedo=" + early
                + " open=" + (open == null ? "falhou" : open.status()) + " lote depois do open=" + afterOpen);
        hook.release.countDown();
        MigrationCoordinator.MigrationResult result = migration.get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        report("a-corte", "migração " + result.outcome() + " " + result.reason());
        awaitTrue("série atendida", () -> checkpointed(series));
        TreeMap<Integer, Double> values = read(series, "in_bps", ConsolidationFunction.AVERAGE);
        report("a-corte", "índices finais=" + values + " dono=" + ownerOf(series));
        assertNotEquals(SeriesStatus.OK, frozen);
        assertNotEquals(SeriesStatus.OK, early);
        assertNotEquals(SeriesStatus.OK, afterOpen);
        assertFalse(values.containsKey(9), "a amostra atrasada não aparece");
        assertTrue(values.containsKey(1), "a amostra anterior ao corte foi com a imagem");
    }

    /** Corrida: lotes diretos a A durante a migração inteira; o que A confirmou tem de estar em B, e só isso. */
    @Test
    void oQueAConfirmaDuranteAMigracaoEstaEmBESoIsso() throws Exception {
        start(null);
        List<String> problems = new ArrayList<>();
        for (int round = 0; round < 12; round++) {
            Fixture series = create("race" + round);
            TreeSet<Integer> confirmed = new TreeSet<>();
            TreeSet<Integer> refused = new TreeSet<>();
            TreeMap<String, Integer> statuses = new TreeMap<>();
            AtomicBoolean done = new AtomicBoolean();
            CountDownLatch warm = new CountDownLatch(1);
            Thread sender = Thread.ofPlatform().start(() -> {
                int refusedAfterDone = 0;
                for (int index = 1; index < RACE_LIMIT && refusedAfterDone < 20; index++) {
                    SeriesStatus status = trySend(series.source, series, sample(index, 0, index, index * 1_000L));
                    statuses.merge(String.valueOf(status), 1, Integer::sum);
                    (status == SeriesStatus.OK ? confirmed : refused).add(index);
                    if (index == 50) {
                        warm.countDown();
                    }
                    if (done.get()) {
                        refusedAfterDone++;
                    }
                }
            });
            assertTrue(warm.await(60, TimeUnit.SECONDS), "aquecimento");
            MigrationCoordinator.MigrationResult result = migrate(series, series.source, series.target);
            done.set(true);
            sender.join();
            assertCompleted(result);
            awaitTrue("série atendida em B", () -> checkpointed(series));
            TreeSet<Integer> stored = new TreeSet<>(read(series, "in_bps", ConsolidationFunction.AVERAGE).keySet());
            TreeSet<Integer> lost = new TreeSet<>(confirmed);
            lost.removeAll(stored);
            TreeSet<Integer> leaked = new TreeSet<>(refused);
            leaked.retainAll(stored);
            report("corrida", "série " + round + " estados=" + statuses + " confirmadas=" + confirmed.size()
                    + " gravadas=" + stored.size() + " confirmadas ausentes=" + lost + " recusadas presentes=" + leaked);
            if (!lost.isEmpty() || !leaked.isEmpty()) {
                problems.add("série " + round + " ausentes=" + lost + " presentes=" + leaked);
            }
        }
        assertEquals(List.of(), problems);
    }

    /** (b) e (c): efeito real de repetir um lote em A, em B e em A depois de a série voltar; ver {@link Mode}. */
    @Test
    void efeitoDaRepeticaoEOMesmoEmAEmBENaVolta() throws Exception {
        start(null);
        Map<String, Map<Mode, String>> table = new LinkedHashMap<>();
        for (Scenario scenario : scenarios()) {
            Map<Mode, String> row = new LinkedHashMap<>();
            for (Mode mode : Mode.values()) {
                row.put(mode, play(scenario, mode));
            }
            table.put(scenario.name(), row);
            row.forEach((mode, values) -> report("bc", scenario.name() + " | " + mode + " | " + values));
        }
        List<String> differences = new ArrayList<>();
        table.forEach((name, row) -> {
            String inPlace = values(row.get(Mode.REPEAT_AT_A));
            for (Mode mode : List.of(Mode.REPEAT_AT_B, Mode.REPEAT_AT_A_AFTER_RETURN)) {
                if (!inPlace.equals(values(row.get(mode)))) {
                    differences.add(name + " " + mode);
                }
            }
        });
        report("bc", "diferenças entre repetir em A e repetir em B ou na volta=" + differences);
        assertEquals(List.of(), differences);
    }

    /** Placement ausente no líder (cauda não replicada perdida) com a imagem intacta em A: o que faz a reabertura. */
    @Test
    void placementAusenteNoLiderComHandleVinculado() throws Exception {
        start(null);
        Fixture series = create("absent");
        send(series.source, series, sample(1, 0, 11, 1_000));
        series.handle.checkpoint();
        harness.leaderNode().catalog().removePlacement(series.handle.seriesKey());
        awaitTrue("remoção replicada", () -> harness.nodes().stream()
                .noneMatch(node -> node.catalog().placementsLocal().containsKey(series.handle.seriesKey())));
        harness.restartStorageNode(indexOf(series.source));
        harness.awaitMeshStable();
        report("ausente", "objeto em A=" + hasObject(series.source, series));
        String outcome;
        try {
            series.handle.write("in_octets", new Sample(BASE_TS + 5 * STEP_MS, 55d));
            series.handle.checkpoint();
            outcome = "ok";
        } catch (RuntimeException e) {
            outcome = e.toString();
        }
        report("ausente", "write+checkpoint: " + outcome + " | métricas " + client.metrics());
        assertTrue(hasObject(series.source, series), "a imagem continua em A");
    }

    // ------------------------------------------------------------------ cenários de repetição

    private enum Mode {
        /** Lote uma vez, em A, antes das amostras mais novas. */
        ONCE,
        /** Lote em A, amostras mais novas em A, lote de novo em A. */
        REPEAT_AT_A,
        /** Lote em A, migração, amostras mais novas em B, lote de novo em B. */
        REPEAT_AT_B,
        /** Migração, lote em B, mais novas em B, volta para A, lote de novo em A. */
        REPEAT_AT_A_AFTER_RETURN,
        /** Nunca processado antes: migração, mais novas de outro escritor em B, lote pela primeira vez em B. */
        FIRST_TIME_LATE_AT_B
    }

    private record Scenario(String name, List<Point> batch, List<Point> newer, List<Point> after) { }

    private static List<Scenario> scenarios() {
        List<Point> sameStep = List.of(sample(2, 0, 10, 100_000), sample(2, 100, 20, 200_000),
                sample(2, 200, 60, 260_000));
        List<Point> twoSteps = List.of(sample(2, 0, 10, 100_000), sample(2, 150, 20, 200_000),
                sample(3, 0, 60, 260_000), sample(3, 150, 80, 400_000));
        List<Point> next = List.of(sample(4, 0, 30, 500_000), sample(5, 0, 40, 530_000));
        return List.of(
                new Scenario("mesmo passo", sameStep, List.of(), next),
                new Scenario("dois passos", twoSteps, List.of(), next),
                new Scenario("passo já fechado por amostra mais nova", sameStep, List.of(sample(3, 0, 70, 300_000)),
                        next),
                new Scenario("mesmo passo com amostra mais nova", sameStep, List.of(sample(2, 250, 200, 290_000)),
                        next),
                new Scenario("última do lote igual ao passo corrente", twoSteps, List.of(sample(3, 200, 90, 450_000)),
                        next));
    }

    private String play(Scenario scenario, Mode mode) throws Exception {
        Fixture series = create("replay-" + scenario.name().hashCode() + "-" + mode);
        String current = series.source;
        sendOk(current, series, sample(1, 0, 5, 50_000));
        boolean beforeMove = mode == Mode.ONCE || mode == Mode.REPEAT_AT_A || mode == Mode.REPEAT_AT_B;
        if (beforeMove) {
            sendOk(current, series, scenario.batch().toArray(Point[]::new));
        }
        if (mode != Mode.ONCE && mode != Mode.REPEAT_AT_A) {
            move(series, series.source, series.target);
            current = series.target;
        }
        if (mode == Mode.REPEAT_AT_A_AFTER_RETURN) {
            sendOk(current, series, scenario.batch().toArray(Point[]::new));
        }
        if (!scenario.newer().isEmpty()) {
            sendOk(current, series, scenario.newer().toArray(Point[]::new));
        }
        if (mode == Mode.REPEAT_AT_A_AFTER_RETURN) {
            move(series, series.target, series.source);
            current = series.source;
        }
        SeriesStatus repeated = mode == Mode.ONCE ? null
                : send(current, series, scenario.batch().toArray(Point[]::new));
        sendOk(current, series, scenario.after().toArray(Point[]::new));
        series.handle.checkpoint();
        return "lote repetido=" + repeated + " | GAUGE média=" + format(series, "in_bps", ConsolidationFunction.AVERAGE)
                + " máx=" + format(series, "in_bps", ConsolidationFunction.MAX)
                + " | COUNTER média=" + format(series, "out_bps", ConsolidationFunction.AVERAGE)
                + " máx=" + format(series, "out_bps", ConsolidationFunction.MAX);
    }

    private static String values(String row) {
        return row.substring(row.indexOf("| GAUGE"));
    }

    private String format(Fixture series, String metric, ConsolidationFunction cf) {
        StringBuilder text = new StringBuilder("{");
        read(series, metric, cf).forEach((step, value) -> text.append(step).append('=')
                .append(String.format(java.util.Locale.ROOT, "%.3f", value)).append(' '));
        return text.append('}').toString();
    }

    private void move(Fixture series, String from, String to) throws Exception {
        assertCompleted(migrate(series, from, to));
        awaitTrue("FINISH em " + from, () -> !hasObject(from, series));
        // Reabre a série no dono novo pelo cliente, como aconteceria com um escritor normal.
        series.handle.checkpoint();
    }

    // ------------------------------------------------------------------ apoio

    private static final class Fixture {
        private NgrrdHandle handle;
        private String source;
        private String target;
        private String sender;
        private String generation;
        private Map<String, String> tags;
    }

    private record Point(long ts, double gauge, double counter) { }

    private static Point sample(int step, int offsetSec, double gauge, double counter) {
        return new Point(BASE_TS + step * STEP_MS + offsetSec * 1_000L, gauge, counter);
    }

    private void start(MigrationCoordinator.MigrationHooks hooks) throws Exception {
        harness = hooks == null
                ? NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false))
                : NgrrdClusterTestHarness.start(base, 3, builder -> builder.rebalanceEnabled(false), index -> hooks);
        harness.awaitLeader();
        harness.awaitNodeStatuses(3);
        client = harness.connectClient(builder -> builder.requestTimeout(Duration.ofSeconds(5))
                .retryTimeout(Duration.ofSeconds(60)).closeTimeout(Duration.ofSeconds(20)));
    }

    /** Série cujo dono não é o líder; o destino é o outro seguidor e o lote direto sai do líder. */
    private Fixture create(String name) throws Exception {
        String leaderId = harness.leaderNode().nodeId();
        for (int attempt = 0; attempt < 40; attempt++) {
            Fixture series = new Fixture();
            series.tags = Map.of("deviceId", name.replace(' ', '-') + "-" + attempt, "interfaceId", "eth0", "region",
                    "br-sp", "vendor", "x", "role", "core");
            series.handle = client.open(yaml, series.tags);
            var placement = harness.leaderNode().catalog().placementStrong(series.handle.seriesKey()).orElseThrow();
            if (placement.ownerNodeId().equals(leaderId)) {
                continue;
            }
            series.source = placement.ownerNodeId();
            series.generation = placement.generationId();
            series.sender = leaderId;
            series.target = harness.nodes().stream().map(NgrrdStorageNode::nodeId)
                    .filter(id -> !id.equals(leaderId) && !id.equals(series.source)).findFirst().orElseThrow();
            series.handle.write("in_octets", new Sample(BASE_TS, 1d));
            series.handle.write("out_octets", new Sample(BASE_TS, 1d));
            series.handle.checkpoint();
            return series;
        }
        throw new AssertionError("nenhuma série caiu fora do líder");
    }

    private CompletableFuture<MigrationCoordinator.MigrationResult> migrateAsync(Fixture series, String from,
            String to) {
        harness.awaitCatalogReplicaCaughtUp(to);
        return harness.leaderNode().migrationCoordinator().migrate(series.handle.seriesKey(), from, to);
    }

    private MigrationCoordinator.MigrationResult migrate(Fixture series, String from, String to) throws Exception {
        return migrateAsync(series, from, to).get(AWAIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    private static void assertCompleted(MigrationCoordinator.MigrationResult result) {
        assertEquals(MigrationCoordinator.MigrationOutcome.COMPLETED, result.outcome(), result.reason());
    }

    private void sendOk(String target, Fixture series, Point... points) {
        assertEquals(SeriesStatus.OK, send(target, series, points), "escrita aceita em " + target);
    }

    private SeriesStatus send(String target, Fixture series, Point... points) {
        String key = series.handle.seriesKey();
        List<SeriesWrite> writes = new ArrayList<>();
        for (Point point : points) {
            writes.add(new SeriesWrite(key, "in_octets", point.ts(), point.gauge(), series.generation));
            writes.add(new SeriesWrite(key, "out_octets", point.ts(), point.counter(), series.generation));
        }
        WriteBatchResponse response = node(series.sender).rpc().call(NodeId.of(target), Commands.WRITE_BATCH,
                new WriteBatchRequest(writes), WriteBatchResponse.class);
        return response.statusBySeries().get(key);
    }

    /** {@code null} quando o RPC falha (nó ainda subindo). */
    private SeriesStatus trySend(String target, Fixture series, Point... points) {
        try {
            return send(target, series, points);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private SeriesStatusResponse open(String target, Fixture series) {
        return node(series.sender).rpc().call(NodeId.of(target), Commands.OPEN, new OpenRequest(
                series.handle.seriesKey(), yaml, series.tags, null, null, null, true), SeriesStatusResponse.class);
    }

    private SeriesStatusResponse tryOpen(String target, Fixture series) {
        try {
            return open(target, series);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private boolean checkpointed(Fixture series) {
        try {
            series.handle.checkpoint();
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private TreeMap<Integer, Double> read(Fixture series, String metric, ConsolidationFunction cf) {
        TreeMap<Integer, Double> values = new TreeMap<>();
        long span = (RACE_LIMIT + 10) * STEP_MS;
        for (DataPoint point : series.handle.read(metric, new ViewQuery(Duration.ofMillis(span), 300, cf, 10_000),
                BASE_TS + span).points()) {
            if (!Double.isNaN(point.value())) {
                values.put((int) ((point.tsEpochMs() - BASE_TS) / STEP_MS), point.value());
            }
        }
        return values;
    }

    private String ownerOf(Fixture series) {
        return harness.leaderNode().catalog().placementStrong(series.handle.seriesKey()).orElseThrow().ownerNodeId();
    }

    private boolean hasObject(String nodeId, Fixture series) {
        return node(nodeId).volume().storage().exists(objectKey(series));
    }

    private byte[] image(String nodeId, Fixture series) {
        return node(nodeId).volume().storage().get(objectKey(series)).orElseThrow();
    }

    private static String objectKey(Fixture series) {
        return "series/" + series.handle.seriesKey() + ".ngrr";
    }

    private NgrrdStorageNode node(String id) {
        return harness.nodes().get(indexOf(id));
    }

    private int indexOf(String id) {
        for (int i = 0; i < harness.nodes().size(); i++) {
            if (harness.nodes().get(i).nodeId().equals(id)) {
                return i;
            }
        }
        throw new AssertionError("nó desconhecido: " + id);
    }

    private static void report(String label, String message) {
        System.out.println("OWNER_UNREACHABLE [" + label + "] " + message);
    }

    private static void awaitTrue(String description, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + AWAIT_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100L);
        }
        fail("não aconteceu a tempo: " + description);
    }

    /** Segura o primeiro {@code beforeComplete}: destino COMMITTED, placement ainda MIGRATING e FINISH não enviado. */
    private static final class BlockOnce implements MigrationCoordinator.MigrationHooks {
        private final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean();

        @Override
        public void beforeComplete(String migrationId) {
            if (!first.compareAndSet(false, true)) {
                return;
            }
            blocked.countDown();
            try {
                release.await(300, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
