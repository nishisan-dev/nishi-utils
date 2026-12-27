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

import dev.nishisan.utils.oss.cluster.AcceptanceCluster.Client;
import dev.nishisan.utils.oss.cluster.AcceptanceCluster.Dump;
import dev.nishisan.utils.oss.cluster.AcceptanceCluster.Node;
import dev.nishisan.utils.oss.cluster.AcceptanceCluster.Placement;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Aceite do conjunto que trata o nó que congela: teto do buffer, dono inalcançável e exclusão só com prova. Nós e
 * clientes rodam em processos separados ({@link AcceptanceCluster}), e as medições saem em linhas {@code ACEITE}.
 *
 * <p>Só roda a pedido, porque leva horas: {@code -Dacceptance.cases=A1,B3,...}. Cada caso aceita opções depois de
 * {@code ;}, por exemplo {@code A2;node=base;client=base}. As versões diferentes de {@code tip} pedem as fontes delas em
 * {@code acceptance-versions/}, na raiz do repositório. Casos:</p>
 * <ul>
 *   <li>{@code A1} a {@code A4}: dreno e desligamento limpo, com {@code kill -9}, com o nó lento e com o nó morto no
 *       meio da migração;</li>
 *   <li>{@code B1}/{@code B2}: nó congelado no meio da migração, retomado ou morto e reiniciado; {@code B3}/{@code B4}:
 *       o mesmo com o nó já drenado e vazio;</li>
 *   <li>{@code L1}/{@code L2}: líder congelado sem drenagem; {@code L3}/{@code L4}: líder congelado drenando;</li>
 *   <li>{@code H1}: exclusões com o nó congelado; {@code H2}: o mesmo, e o nó volta com o catálogo de antes;</li>
 *   <li>{@code H3}: séries com a cópia removida por purga e o catálogo de volta à mesma geração, que não reabrem, e a
 *       espera das séries sãs por uma vaga na reabertura do cliente;</li>
 *   <li>{@code H4}: quanto uma série sã de outro nó espera por uma vaga, com {@code purged} séries purgadas pedindo reabertura;</li>
 *   <li>{@code F1}/{@code F2}: rede muda, ou recusada, entre um cliente e um nó;</li>
 *   <li>{@code R1} a {@code R4}: criação em ritmo alto enquanto o líder congelado volta; {@code R1} com migração em curso
 *       e {@code R2} sem, retomado; {@code R3} com e {@code R4} sem, morto e reiniciado;</li>
 *   <li>{@code N1}: clientes recém-criados abrem as séries de um nó drenado, morto e removido;</li>
 *   <li>{@code D1}/{@code D2}: muitos clientes perguntando ao líder, com o dono morto sem dreno ou já drenado;</li>
 *   <li>{@code G1}: vazão de {@code BLOCK} entre duas versões, intercaladas.</li>
 * </ul>
 */
@EnabledIfSystemProperty(named = "acceptance.cases", matches = ".+")
@Timeout(value = 115, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class UnreachableOwnerAcceptanceClusterTest {

    private static final String TIP = AcceptanceCluster.TIP;
    /** Acima disso, a coleta das séries que já eram de um nó são parou. */
    private static final long COLLECTION_LIMIT_MS = 10_000L;
    /** Os valores da configuração do cliente e o teto do código que entram em {@link #staleRouteLimitMs()}. */
    private static final long RETRY_BACKOFF_MIN_MS = 100L;
    private static final long OWNER_LOOKUP_MAX_WAIT_MS = 5_000L;
    private static final long STALE_ROUTE_SLACK_MS = 2_000L;
    private static final long FREEZE_MS = 90_000L;
    private static final int SYNC_SECONDS = 60;
    private static final int WRITERS = 3;
    private static final int SERIES_PER_WRITER = 30;
    private static final Pattern VIOLATIONS = Pattern.compile("ordem=(-?\\d+) teto=(-?\\d+)");
    private static final Pattern STUCK = Pattern.compile("presas=([\\d,]*)");
    private static final Pattern FAILED = Pattern.compile(" falhas=(\\d+) ");
    private static final List<String> NODE_MARKERS = List.of("Dual-leader yield", "NGRRD_RECONCILE_ORPHAN_DELETED",
            "NGRRD_SERIES_QUARANTINED", "NGRRD_DELETED_UNCONFIRMED", "NGRRD_DELETE_PENDING", "NGRRD_DELETE_STUCK",
            "NGRRD_CUSTODY_AMBIGUOUS", "NGRRD_CUSTODY_STUCK", "NGRRD_CUSTODY_UNRESOLVED", "NGRRD_CUSTODY_COPY_RETAINED",
            "NGRRD_NODE_DRAINED", "SEVERE");
    private static final List<String> CLIENT_MARKERS = List.of("NGRRD_CLIENT_OWNER_UNREACHABLE ",
            "NGRRD_CLIENT_OWNER_MOVED", "NGRRD_CLIENT_OWNER_ABSENT", "NGRRD_CLIENT_OWNER_MOVE_REFUSED",
            "NGRRD_WRITER_UNFENCED", "UNSUPPORTED", "NGRRD_CLIENT_SPILL_", "SEVERE");
    private static final Set<String> UNREAD_CODES = Set.of("TIMEOUT", "UNSUPPORTED_BY_NODE", "NO_LEADER", "WRONG_OWNER", "MIGRATING");
    private static final AtomicInteger RUNS = new AtomicInteger();

    private final List<String> failures = new java.util.concurrent.CopyOnWriteArrayList<>();
    /** Rótulo das séries apagadas de propósito: a espera delas é informada, mas não conta como coleta parada. */
    private static final String PURGED = "apagadas";
    private final Set<Integer> deletedOnPurpose = new TreeSet<>();
    /** Nós que o próprio roteiro reinicia: a parada deles não conta como coleta parada. */
    private final Set<String> restartedOnPurpose = new TreeSet<>();
    private Map<String, String> options;
    private String scenario;
    private AcceptanceCluster cluster;
    private Node target;
    private Client admin;
    private Client creator;
    private final List<Client> writers = new ArrayList<>();
    private final List<Client> readers = new ArrayList<>();
    /** Dono de cada série no líder quando o evento do caso começou. */
    private Map<Integer, Placement> ownersAtEvent = Map.of();
    /** Dono de cada série antes do dreno: separa as que saíram do alvo das que sempre foram de outros nós. */
    private Map<Integer, Placement> ownersAtStart = Map.of();
    private long eventAtMs;
    private long eventEndedAtMs;

    static Stream<String> cases() {
        return Arrays.stream(System.getProperty("acceptance.cases").split(","));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void aceite(String description, @TempDir Path tempDir) throws Exception {
        String[] parts = description.split(";");
        scenario = parts[0];
        options = new TreeMap<>();
        for (int i = 1; i < parts.length; i++) {
            options.put(parts[i].split("=")[0], parts[i].split("=")[1]);
        }
        String label = String.format("%02d-%s", RUNS.incrementAndGet(), description.replaceAll("[;=]", "_"));
        cluster = new AcceptanceCluster(tempDir.resolve("run"), label, scenario.startsWith("F"));
        cluster.report("INÍCIO caso=" + description);
        try {
            Files.writeString(cluster.home().resolve("definition.yaml"), definition());
            switch (scenario) {
                case "D1", "D2" -> storm();
                case "G1" -> throughput();
                default -> drainScenario();
            }
        } catch (Exception | AssertionError e) {
            failures.add("o roteiro não terminou: " + e);
            cluster.report("ROTEIRO INTERROMPIDO " + e + " " + Arrays.toString(e.getStackTrace()));
        } finally {
            cluster.close();
            cluster.report((failures.isEmpty() ? "RESULTADO PASSOU " : "RESULTADO FALHOU ") + description);
            failures.forEach(failure -> cluster.report("FALHA " + failure));
            cluster.archive();
        }
        assertEquals(List.of(), failures, description);
    }

    private String definition() throws IOException {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml")).replace("type: COUNTER", "type: GAUGE");
        // Muitas séries: o que se mede é a consulta ao líder ou a vazão, não o tamanho do arquivo.
        return scenario.startsWith("D") ? yaml.replace("rows: 8640", "rows: 48").replace("rows: 4320", "rows: 24") : yaml;
    }

    /** {@code timeouts=default} usa os prazos padrão da biblioteca nos nós e nos clientes. */
    private boolean defaultTimeouts() {
        return option("timeouts", "short").equals("default");
    }

    private long requestTimeoutMs() {
        return defaultTimeouts() ? 20_000L : 5_000L;
    }

    /**
     * Quanto espera uma série que já mudou de dono, com o cliente ainda na rota do nó que não responde: o envio que
     * prova o silêncio, o que já saiu atrás dele, a pausa entre os dois e a consulta ao líder, mais uma folga.
     */
    private long staleRouteLimitMs() {
        return 2 * requestTimeoutMs() + RETRY_BACKOFF_MIN_MS + Math.min(OWNER_LOOKUP_MAX_WAIT_MS, requestTimeoutMs())
                + STALE_ROUTE_SLACK_MS;
    }

    private String option(String name, String defaultValue) {
        return options.getOrDefault(name, defaultValue);
    }

    // ------------------------------------------------------------------ casos de drenagem e congelamento

    private void drainScenario() throws Exception {
        prepare();
        switch (scenario) {
            case "A1", "A2" -> stopDrained();
            case "A3" -> stopAfterSlowDrain();
            case "A4" -> dieMidMigration();
            case "B1", "B2" -> freezeMidMigration();
            case "B3", "B4" -> freezeEmpty();
            case "L1", "L2" -> freezeServing();
            case "L3", "L4" -> freezeMidMigration();
            case "H1", "H2" -> deleteWhileFrozen();
            case "H3" -> reopenBesidePurged();
            case "H4" -> waitForReopenSlot();
            case "F1", "F2" -> isolateOneClient();
            case "N1" -> openFromNewClients();
            case "R1", "R2", "R3", "R4" -> createWhileLeaderReturns();
            default -> throw new IllegalArgumentException(scenario);
        }
        finish();
    }

    private void prepare() throws Exception {
        int[] ports = AcceptanceCluster.freePorts(Integer.parseInt(option("nodes", "3")) + 1);
        int isolatedPort = ports[ports.length - 1];
        ports = Arrays.copyOf(ports, ports.length - 1);
        if (scenario.startsWith("F")) {
            cluster.isolate("writer-1", isolatedPort, ports.length - 1, ports);
        }
        cluster.requestTimeoutMs(requestTimeoutMs());
        cluster.recordRequests(option("requests", "false").equals("true"));
        cluster.report("LIMITES séries dos outros nós=" + COLLECTION_LIMIT_MS + " ms; rota velha = 2 x " + requestTimeoutMs()
                + " + " + RETRY_BACKOFF_MIN_MS + " + " + Math.min(OWNER_LOOKUP_MAX_WAIT_MS, requestTimeoutMs()) + " + "
                + STALE_ROUTE_SLACK_MS + " = " + staleRouteLimitMs() + " ms");
        cluster.startNodes(ports, option("node", TIP));
        target = cluster.nodes().get(scenario.startsWith("L") || scenario.startsWith("R") ? 0 : ports.length - 1);
        String clientVersion = option("client", TIP);
        admin = cluster.startClient("admin", clientVersion, Map.of("role", "admin"));
        awaitStatus("nós ativos", 60, status -> status.nodes.size() == cluster.nodes().size()
                && status.nodes.values().stream().allMatch(node -> node.reachable && node.state.equals("ACTIVE")));
        List<String> all = new ArrayList<>();
        for (int w = 1; w <= WRITERS; w++) {
            List<String> mine = new ArrayList<>();
            // H3 precisa de quatro ou mais séries quietas de um mesmo cliente no nó.
            int fast = scenario.equals("H3") ? 8 : 18;
            for (int i = 0; i < SERIES_PER_WRITER; i++) {
                String kind = i < fast ? "1000\t" + AcceptanceClientProcess.FAST
                        : i < fast + 4 ? "20000\t" + AcceptanceClientProcess.SLOW : "1000\t" + AcceptanceClientProcess.QUIET;
                mine.add((w * 1_000 + i) + "\t" + kind);
            }
            all.addAll(mine);
            Path file = Files.write(cluster.home().resolve("writer-" + w + ".series"), mine);
            Map<String, String> settings = new HashMap<>(Map.of("role", "writer", "series", file.toString(),
                    "retryTimeoutMs", option("retryMs", defaultTimeouts() ? "300000" : "30000")));
            settings.putAll(writerProfile(w));
            if (w == 1 && scenario.startsWith("F")) {
                settings.put("isolated", "true");
                settings.put("port", String.valueOf(isolatedPort));
            }
            writers.add(cluster.startClient("writer-" + w, clientVersion, settings));
        }
        Path file = Files.write(cluster.home().resolve("all.series"), all);
        // Em H3 um leitor que abre com as opções padrão recriaria as séries entre a exclusão e a volta do catálogo.
        for (String mode : scenario.equals("H3") ? List.<String>of() : readerModes()) {
            readers.add(cluster.startClient("reader-" + mode, clientVersion,
                    Map.of("role", "reader", "readerMode", mode, "series", file.toString())));
        }
        creator = cluster.startClient("creator", clientVersion, Map.of("role", "creator", "deleteEvery",
                option("deleteEvery", "0"), "createPeriodMs", option("createMs", "1000")));
        cluster.watchLeaderViews();
        AcceptanceCluster.pause(15_000L);
        writers.forEach(writer -> writer.ask("hold"));
        AcceptanceCluster.pause(1_500L);
        syncAll("preparação", 30, Set.of());
        ownersAtStart = leaderDump().placements();
        cluster.report("alvo=" + target.nodeId + " " + admin.ask("status"));
    }

    private List<String> readerModes() {
        return switch (option("readers", "both")) {
            case "both" -> List.of("keep", "reopen");
            case "none" -> List.of();
            default -> List.of(option("readers", "both"));
        };
    }

    /**
     * Perfis dos clientes que gravam. {@code profile=mixed} exercita as políticas de buffer cheio na mesma execução, com
     * capacidade pequena o bastante para encher com o nó fora.
     */
    private Map<String, String> writerProfile(int writer) {
        if (option("profile", "default").equals("mixed")) {
            return switch (writer) {
                case 1 -> Map.of("policy", "BLOCK", "capacity", "60", "batchMaxSamples", "50");
                case 2 -> Map.of("policy", "FAIL", "capacity", "60", "batchMaxSamples", "50");
                default -> Map.of("policy", "SPILL", "capacity", "60", "batchMaxSamples", "50", "reporting", "MARKS");
            };
        }
        return writer == 2 ? Map.of("reporting", "MARKS") : Map.of();
    }

    /** A1 e A2: drena, espera esvaziar e desliga. Nenhuma série quieta falou com o nó depois da migração. */
    private void stopDrained() throws Exception {
        drain();
        awaitDrained(300);
        createForForget();
        beginEvent("nó vazio desligado");
        if (scenario.equals("A1")) {
            target.terminate();
        } else {
            target.kill();
        }
        proveCollectionWithoutTarget();
    }

    private void proveCollectionWithoutTarget() {
        AcceptanceCluster.pause(5_000L);
        releaseQuiet();
        syncAll("com o nó drenado fora", SYNC_SECONDS, Set.of());
        AcceptanceCluster.pause(20_000L);
        syncAll("com o nó drenado fora, segunda vez", SYNC_SECONDS, Set.of());
        checkMarks("com o nó drenado fora");
        endEvent();
        measureForget();
    }

    /** Duas séries só para as exclusões de {@link #measureForget()}. */
    private void createForForget() {
        for (int id : List.of(800_001, 800_002)) {
            cluster.report("criada " + admin.ask("create " + id));
            deletedOnPurpose.add(id);
        }
    }

    /** O passo final do procedimento, e se a criação e a exclusão voltam com ele. */
    private void measureForget() {
        cluster.report("FORGET antes: criação " + admin.ask("create 800003") + "; exclusão " + admin.ask("delete 800001"));
        cluster.report("FORGET: " + admin.ask("forget " + target.nodeId));
        AcceptanceCluster.pause(3_000L);
        cluster.report("FORGET depois: criação " + admin.ask("create 800004") + "; exclusão " + admin.ask("delete 800002")
                + "; " + admin.ask("status"));
        cluster.report("FORGET com assume-uninitialized: " + admin.ask("forget-uninitialized " + target.nodeId));
        AcceptanceCluster.pause(3_000L);
        cluster.report("FORGET com assume-uninitialized, depois: criação " + admin.ask("create 800005") + "; exclusão "
                + admin.ask("delete 800002") + "; " + admin.ask("status"));
    }

    /** A3: o nó anda devagar no meio da migração, termina de drenar e é desligado. */
    private void stopAfterSlowDrain() throws Exception {
        drain();
        awaitMidMigration();
        beginEvent("nó lento");
        target.slowDown(700L, 100L, 40_000L);
        endEvent();
        reportHealth("nó lento");
        awaitDrained(300);
        createForForget();
        beginEvent("nó vazio desligado depois de lento");
        target.terminate();
        proveCollectionWithoutTarget();
    }

    /** A4: o nó morre no meio da migração, fica fora e volta com o mesmo disco. */
    private void dieMidMigration() throws Exception {
        drain();
        awaitMidMigration();
        beginEvent("nó morto no meio da migração");
        target.kill();
        releaseQuiet();
        AcceptanceCluster.pause(FREEZE_MS - 60_000L);
        observeWhileAway();
        target.start();
        afterReturn();
    }

    /** B1, B2, L3 e L4: o nó congela no meio da migração. */
    private void freezeMidMigration() throws Exception {
        drain();
        awaitMidMigration();
        beginEvent("nó congelado no meio da migração");
        target.freeze();
        releaseQuiet();
        AcceptanceCluster.pause(FREEZE_MS - 60_000L);
        observeWhileAway();
        comeBack();
        afterReturn();
    }

    /** B3 e B4: o nó já drenado e vazio congela. Tudo tem de seguir com ele ainda parado. */
    private void freezeEmpty() throws Exception {
        drain();
        awaitDrained(300);
        createForForget();
        beginEvent("nó vazio congelado");
        target.freeze();
        releaseQuiet();
        syncAll("com o nó vazio congelado", SYNC_SECONDS, Set.of());
        checkMarks("com o nó vazio congelado");
        AcceptanceCluster.pause(Math.max(0L, FREEZE_MS - (System.currentTimeMillis() - eventAtMs)));
        syncAll("com o nó vazio ainda congelado", SYNC_SECONDS, Set.of());
        checkMarks("com o nó vazio ainda congelado");
        endEvent();
        if (option("forget", "false").equals("true")) {
            measureForget();
        }
        comeBack();
        AcceptanceCluster.pause(20_000L);
        syncAll("depois da volta do nó vazio", SYNC_SECONDS, Set.of());
        cluster.report("depois da volta: " + admin.ask("status"));
    }

    /** L1 e L2: o líder congela servindo as séries dele, sem drenagem. */
    private void freezeServing() throws Exception {
        beginEvent("líder congelado sem drenagem");
        freezeLeader();
        captureStacks();
        // Com quiet=held as séries quietas só voltam depois do líder: nenhuma abertura acontece no congelamento.
        boolean quietHeld = option("quiet", "released").equals("held");
        if (!quietHeld) {
            releaseQuiet();
        }
        AcceptanceCluster.pause(FREEZE_MS - 60_000L);
        observeWhileAway();
        comeBack();
        if (quietHeld) {
            releaseQuiet();
        }
        AcceptanceCluster.pause(20_000L);
        syncAll("depois da volta do líder", 120, Set.of());
        checkMarks("depois da volta do líder");
        cluster.report("depois da volta: " + admin.ask("status"));
        reportFirstElected();
    }

    /**
     * {@code first=2} ou {@code first=3} escolhe quem assume. O outro seguidor para por 2 s, menos que um heartbeat, e
     * fica sem as últimas escritas do catálogo quando o líder congela. Se storage-2 é o atrasado, storage-3 assume primeiro.
     */
    private void freezeLeader() {
        String first = option("first", "any");
        if (first.equals("any")) {
            target.freeze();
            return;
        }
        Node late = cluster.node(first.equals("3") ? "storage-2" : "storage-3");
        late.freeze();
        AcceptanceCluster.pause(2_000L);
        target.freeze();
        late.resume();
    }

    /** O caminho da eleição que de fato aconteceu; quem compara versões separa por ele, não pelo pedido. */
    private void reportFirstElected() {
        List<String> elected = cluster.nodes().stream().filter(node -> node != target)
                .flatMap(node -> node.lines("(elected)").stream().filter(line -> line.contains("Leader epoch changed"))
                        .map(line -> line.substring(0, 24) + " " + node.nodeId))
                .filter(line -> java.time.Instant.parse(line.substring(0, 24)).toEpochMilli() >= eventAtMs).sorted().toList();
        cluster.report("CAMINHO pedido=" + option("first", "any") + " primeiro="
                + (elected.isEmpty() ? "nenhum" : elected.get(0).substring(25)) + " eleições=" + elected);
    }

    /** Com {@code stacks=true}, guarda as pilhas dos outros nós a cada 2 s, enquanto o líder está congelado. */
    private void captureStacks() {
        if (option("stacks", "false").equals("true")) {
            Thread.ofPlatform().daemon().name("stacks").start(() -> {
                long until = System.currentTimeMillis() + FREEZE_MS - 10_000L;
                while (System.currentTimeMillis() < until) {
                    cluster.nodes().stream().filter(node -> node != target).forEach(Node::captureStacks);
                    AcceptanceCluster.pause(2_000L);
                }
            });
        }
    }

    private void comeBack() throws Exception {
        if (scenario.endsWith("1") || scenario.endsWith("3")) {
            target.resume();
        } else {
            target.kill();
            target.start();
        }
    }

    /**
     * Com o nó fora e séries ainda dele: só elas podem ficar presas. As que o líder já mostra em outro nó têm de seguir.
     */
    private void observeWhileAway() throws Exception {
        Dump leader = leaderDump();
        Map<Integer, Placement> placements = leader.placements();
        Set<Integer> stillThere = placements.entrySet().stream().filter(entry -> isStillAtTarget(entry.getValue()))
                .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new));
        syncAll("com o nó fora", SYNC_SECONDS, stillThere);
        cluster.report("NÃO MIGRADAS com o nó fora: " + stillThere.size() + " séries; estados no líder "
                + leaderDump().placements().entrySet().stream().filter(entry -> stillThere.contains(entry.getKey()))
                        .collect(Collectors.groupingBy(entry -> entry.getValue().toString(), TreeMap::new, Collectors.counting()))
                + "; status " + admin.ask("status"));
        for (Client client : allClients()) {
            cluster.report("métricas de " + client.id + " com o nó fora: " + client.ask("metrics"));
        }
        for (Client writer : writers) {
            cluster.report("marcas de " + writer.id + " com o nó fora: " + writer.ask("marks"));
        }
        endEvent();
    }

    private boolean cameFromTarget(int id) {
        return ownersAtStart.containsKey(id) && isStillAtTarget(ownersAtStart.get(id));
    }

    private boolean isStillAtTarget(Placement placement) {
        return placement.owner().equals(target.nodeId) || placement.target().equals(target.nodeId);
    }

    private void afterReturn() throws Exception {
        awaitDrained(400);
        syncAll("depois da volta e do fim do dreno", 120, Set.of());
        checkMarks("depois da volta");
    }

    // ------------------------------------------------------------------ exclusões

    /**
     * H1: apaga e recria séries com o nó drenado e congelado, que guarda rotas velhas e cópia velha do catálogo. H2: além
     * disso, o nó volta com o diretório do NGrid de antes do dreno (atraso forçado por restauração).
     */
    private void deleteWhileFrozen() throws Exception {
        Path saved = cluster.home().resolve("data-saved");
        drain();
        awaitMidMigration();
        if (scenario.equals("H2")) {
            copy(target.dataDir(), saved);
        }
        awaitDrained(300);
        // Séries à parte, criadas agora e sem escrita posterior: nada compete com a exclusão.
        List<Integer> doomed = List.of(700_001, 700_002, 700_003, 700_004, 700_005, 700_006);
        doomed.forEach(id -> cluster.report("criada " + admin.ask("create " + id)));
        beginEvent("nó vazio congelado com exclusões");
        target.freeze();
        releaseQuiet();
        for (int id : doomed) {
            admin.send("delete " + id);
        }
        for (int id : doomed) {
            cluster.report("exclusão de " + id + " com o nó congelado: " + admin.await(300_000L));
        }
        syncAll("com exclusões e o nó congelado", SYNC_SECONDS, Set.of());
        AcceptanceCluster.pause(Math.max(0L, FREEZE_MS - (System.currentTimeMillis() - eventAtMs)));
        endEvent();
        if (scenario.equals("H2")) {
            target.kill();
            deleteTree(target.dataDir());
            copy(saved, target.dataDir());
            target.start();
        } else {
            target.resume();
        }
        AcceptanceCluster.pause(30_000L);
        syncAll("depois da volta do nó, com exclusões", SYNC_SECONDS, Set.of());
        for (int id : doomed) {
            cluster.report("exclusão repetida de " + id + ": " + admin.ask("delete " + id));
        }
        deletedOnPurpose.addAll(doomed);
        Map<Integer, Set<String>> left = new TreeMap<>();
        cluster.dumps().forEach((node, dump) -> doomed.stream().filter(id -> dump.files().contains(id)
                || dump.placements().containsKey(id)).forEach(id -> left.computeIfAbsent(id, k -> new TreeSet<>()).add(node)));
        cluster.report("séries apagadas que ainda aparecem em algum nó: " + left);
    }

    /**
     * H3: as séries purgadas de {@code writer-1} ficam pedindo reabertura no nó. Depois, um reinício de outro nó, e o do
     * próprio, obriga as séries sãs a reabrir. {@code writer-2} e {@code writer-3} não têm séries purgadas: são o controle.
     */
    private void reopenBesidePurged() throws Exception {
        Node leader = cluster.node(status().leader);
        Node other = cluster.nodes().stream().filter(node -> node != target && node != leader).findFirst().orElseThrow();
        List<Integer> purged = leaderDump().placements().entrySet().stream()
                .filter(entry -> entry.getValue().owner().equals(target.nodeId) && entry.getKey() >= 1_012 && entry.getKey() < 1_030)
                .map(Map.Entry::getKey).toList();
        cluster.report("séries purgadas de writer-1 em " + target.nodeId + ": " + purged);
        if (purged.size() < Integer.parseInt(option("purged", "4"))) {
            throw new AssertionError("séries de menos no nó: " + purged);
        }
        deletedOnPurpose.addAll(purged);
        purge(purged);
        Set<Integer> stuck = new TreeSet<>(purged);
        beginEvent("séries purgadas pedindo reabertura");
        releaseQuiet();
        AcceptanceCluster.pause(15_000L);
        syncAll("com séries purgadas, sem reinício", 30, stuck);
        endEvent();
        reportHealth("purgadas sem reinício");
        for (Node node : List.of(other, target)) {
            // O reconcile recupera as purgadas em menos de um minuto: sem repetir, o reinício acharia o pool livre.
            purge(purged);
            AcceptanceCluster.pause(5_000L);
            cluster.report("antes do reinício de " + node.nodeId + ": " + writers.get(0).id + " " + writers.get(0).ask("sync 3"));
            restartedOnPurpose.add(node.nodeId);
            beginEvent("reinício de " + node.nodeId + " com séries purgadas presas");
            node.kill();
            node.start();
            syncAll("depois do reinício de " + node.nodeId, 120, stuck);
            endEvent();
            reportHealth("reinício de " + node.nodeId);
            writers.forEach(writer -> cluster.report(writer.id + " " + writer.ask("metrics")));
            AcceptanceCluster.pause(10_000L);
        }
    }

    /**
     * H4: o mesmo cliente tem {@code purged} séries purgadas num nó e três sãs em cada um dos outros, que ele tem de
     * reabrir. Critério: a sã confirma em menos de {@link #COLLECTION_LIMIT_MS}, tantas quantas forem as purgadas.
     */
    private void waitForReopenSlot() throws Exception {
        burst = cluster.startClient("criadas", option("client", TIP), Map.of("role", "creator", "createFirstId", "600000",
                "createPeriodMs", "100"));
        AcceptanceCluster.pause(8_000L);
        cluster.report("séries do caso criadas: " + burst.ask("hold-creation"));
        Map<Integer, Placement> placements = leaderDump().placements();
        Map<String, List<Integer>> byNode = placements.keySet().stream().filter(id -> id >= 600_000 && id < 700_000)
                .collect(Collectors.groupingBy(id -> placements.get(id).owner(), TreeMap::new, Collectors.toList()));
        List<Integer> removed = byNode.get(target.nodeId).stream().limit(Integer.parseInt(option("purged", "4"))).toList();
        List<Integer> healthy = byNode.entrySet().stream().filter(entry -> !entry.getKey().equals(target.nodeId))
                .flatMap(entry -> entry.getValue().stream().limit(3)).toList();
        deletedOnPurpose.addAll(removed);
        deletedOnPurpose.addAll(healthy);
        purge(removed);
        for (Node node : cluster.nodes()) {
            node.dump(plantings("outdate", healthy.stream().filter(id -> placements.get(id).owner().equals(node.nodeId)).toList()));
        }
        beginEvent(removed.size() + " séries purgadas pedindo reabertura");
        String answer = burst.ask("pool " + join(removed) + " " + join(healthy));
        endEvent();
        Map<Integer, Placement> after = leaderDump().placements();
        cluster.report("VAGA purgadas=" + removed.size() + " ainda no catálogo=" + removed.stream().filter(after::containsKey).count() + " " + answer);
        cluster.report(burst.ask("metrics"));
        Matcher waits = Pattern.compile("(\\d+)=(\\d+) ms (ok)?").matcher(answer);
        int measured = 0;
        while (waits.find()) {
            measured++;
            if (waits.group(3) == null || Long.parseLong(waits.group(2)) > COLLECTION_LIMIT_MS) {
                failures.add("série sã espera por vaga com " + removed.size() + " purgadas: " + waits.group());
            }
        }
        if (measured != healthy.size() || removed.size() < Integer.parseInt(option("purged", "4"))
                || !after.keySet().containsAll(removed)) {
            failures.add("o cenário não se formou: purgadas=" + removed + " sãs=" + healthy + " " + answer);
        }
    }

    private static String join(List<Integer> ids) {
        return ids.stream().map(String::valueOf).collect(Collectors.joining(","));
    }

    /** Deixa as séries sem arquivo e sem prova da exclusão no dono, com o catálogo de volta à geração apagada. */
    private void purge(List<Integer> ids) throws Exception {
        Map<Integer, Placement> placements = leaderDump().placements();
        List<Integer> present = ids.stream().filter(placements::containsKey).toList();
        Map<String, List<Integer>> byOwner = present.stream()
                .collect(Collectors.groupingBy(id -> placements.get(id).owner(), TreeMap::new, Collectors.toList()));
        Node leader = cluster.node(status().leader);
        leader.dump(plantings("save", present));
        for (int id : present) {
            cluster.report("exclusão de " + id + ": " + admin.ask("delete " + id));
        }
        for (Node node : cluster.nodes()) {
            node.dump(plantings("unprove", present));
        }
        leader.dump(plantings("restore", present));
        cluster.report("séries purgadas agora, por dono: " + byOwner);
    }

    private static List<String> plantings(String command, List<Integer> ids) {
        return ids.stream().map(id -> command + "\t" + AcceptanceClientProcess.key(id)).toList();
    }

    private static void copy(Path from, Path to) throws IOException, InterruptedException {
        // O nó grava durante a cópia: um arquivo que sumiu no meio não invalida a imagem.
        new ProcessBuilder("cp", "-a", from.toString(), to.toString()).inheritIO().start().waitFor();
    }

    private static void deleteTree(Path directory) throws IOException, InterruptedException {
        new ProcessBuilder("rm", "-rf", directory.toString()).inheritIO().start().waitFor();
    }

    // ------------------------------------------------------------------ clientes recém-criados

    /** N1: {@code forget=false} deixa o nó morto no cadastro, para comparar. {@code rounds} clientes por modo de abertura. */
    private void openFromNewClients() throws Exception {
        drain();
        awaitDrained(300);
        beginEvent("nó vazio morto");
        target.kill();
        AcceptanceCluster.pause(5_000L);
        if (option("forget", "true").equals("true")) {
            cluster.report("FORGET: " + admin.ask("forget-uninitialized " + target.nodeId));
        }
        AcceptanceCluster.pause(10_000L);
        Map<Integer, Placement> leader = leaderDump().placements();
        Path ids = Files.write(cluster.home().resolve("open.ids"), ownersAtStart.keySet().stream().map(String::valueOf).toList());
        cluster.report("NOVOS líder=" + byOwner(leader) + " séries que já foram de " + target.nodeId + "="
                + ownersAtStart.keySet().stream().filter(this::cameFromTarget).count());
        for (int round = 1; round <= Integer.parseInt(option("rounds", "5")); round++) {
            for (boolean create : List.of(false, true)) {
                String id = "novo-" + (create ? "padrao-" : "semcriar-") + round;
                Client opener = cluster.startClient(id, option("client", TIP), Map.of("role", "opener", "create",
                        String.valueOf(create), "ids", ids.toString(), "retryTimeoutMs",
                        option("retryMs", defaultTimeouts() ? "300000" : "30000")));
                reportOpenings(opener, leader);
                opener.ask("stop 1");
            }
        }
        endEvent();
    }

    private void reportOpenings(Client opener, Map<Integer, Placement> leader) throws IOException {
        Map<String, List<Long>> byOutcome = new TreeMap<>();
        for (String line : Files.readAllLines(opener.events)) {
            String[] parts = line.split("\t", 8);
            if (parts[0].equals("P")) {
                Placement placement = leader.get(Integer.parseInt(parts[2]));
                byOutcome.computeIfAbsent("tentativa " + parts[3] + ": local antes=" + parts[4] + " depois=" + parts[5]
                        + " líder=" + placement + " -> " + parts[7], ignored -> new ArrayList<>()).add(Long.parseLong(parts[6]));
            }
        }
        byOutcome.forEach((outcome, millis) -> cluster.report("NOVOS " + opener.id + " " + outcome + " n=" + millis.size()
                + " maiorMs=" + millis.stream().mapToLong(Long::longValue).max().orElse(0L)));
        long firstFailures = byOutcome.entrySet().stream().filter(entry -> entry.getKey().startsWith("tentativa 1:")
                && !entry.getKey().endsWith("-> ok")).mapToLong(entry -> entry.getValue().size()).sum();
        if (firstFailures > 0L) {
            failures.add(opener.id + ": " + firstFailures + " séries não abriram na primeira tentativa");
        }
    }

    // ------------------------------------------------------------------ criação na volta do líder

    private static final String GRANT_EXPIRED = "NGRID_HANDBACK_GRANT_EXPIRED";
    private static final String HANDBACK_ABORTED = "left the membership; aborting and retaining leadership";
    private static final List<String> LEADERSHIP_MARKERS = List.of("(elected)", "stepped down", "stepping down", "Dual-leader detected",
            "Dual-leader resolved", "GRANT received", "NGRID_NODE_WAS_PAUSED", "NGRID_SELF_ELECTION_HELD", "NGRID_HANDBACK",
            "Leader view changed", AcceptanceNodeProcess.STARTED);

    /** Um mandato de um nó, pelos logs dele: da eleição até descer, ou sem fim; {@code granted}, se veio de uma devolução. */
    private record Mandate(String nodeId, long from, long to, boolean granted) {
    }

    /** As séries cuja criação foi confirmada, com o instante da confirmação, e as que o líder não conhece, com os nós do arquivo. */
    private final Map<Integer, Long> confirmedCreations = new TreeMap<>();
    private final Map<Integer, Set<String>> vanished = new TreeMap<>();
    /** Nó -> séries no catálogo dele com o líder congelado; séries dos últimos instantes achadas no disco do congelado. */
    private final Map<String, Set<Integer>> heldWhileFrozen = new TreeMap<>();
    private final Set<Integer> onFrozenDisk = new TreeSet<>();
    private volatile boolean interrupting;
    private volatile long lastResumedAtMs;
    private final Set<Integer> soughtOnFrozenDisk = new TreeSet<>();
    private final Map<String, Map<Integer, long[]>> trace = new java.util.concurrent.ConcurrentHashMap<>();
    /** Séries com registro no catálogo que a leitura final achou em quarentena. */
    private final Set<Integer> quarantinedAtEnd = new TreeSet<>();
    private long frozenAtMs;
    /** O padrão da biblioteca, 3 x 9 s de heartbeatTimeout: até aí quem acorda ainda se acha líder. */
    private static final long LEASE_MS = 27_000L;
    private Client burst;

    /**
     * R1 a R4. Critério fixado antes de rodar: toda série cuja criação foi confirmada está no catálogo do líder e a
     * amostra dela é lida no fim. Uma que falte reprova o caso, haja ou não dois líderes, e mesmo com o arquivo no disco.
     */
    private void createWhileLeaderReturns() throws Exception {
        boolean migrating = scenario.equals("R1") || scenario.equals("R3");
        burst = cluster.startClient("criadas", option("client", TIP), Map.of("role", "creator", "createFirstId", "600000",
                "createPeriodMs", option("burstMs", "50"), "createHeld", "true"));
        if (migrating) {
            drain();
            awaitMidMigration();
        }
        beginEvent("líder congelado, com criação na volta" + (migrating ? " e migração em curso" : ""));
        // Criação em curso também no congelamento: mede a confirmada que nenhum seguidor chegou a receber.
        burst.ask("release-creation");
        AcceptanceCluster.pause(3_000L);
        List<Node> others = cluster.nodes().stream().filter(node -> node != target).toList();
        long electedBefore = others.stream().mapToLong(node -> node.count("(elected)")).sum();
        target.freeze();
        frozenAtMs = System.currentTimeMillis();
        burst.ask("pause-creation");
        AcceptanceCluster.pause(2_000L);
        for (Node node : others) {
            heldWhileFrozen.put(node.nodeId, node.dump().placements().keySet());
        }
        checkLastCreations();
        // Com um nó mudo o substituto recusa criar (PLACEMENT_UNAVAILABLE): as criações ficam tentando e saem quando o outro volta.
        if (option("wake", "early").equals("early")) {
            if (!AcceptanceCluster.await(60_000L, () -> others.stream().mapToLong(node -> node.count("(elected)")).sum() > electedBefore)) {
                throw new AssertionError("ninguém assumiu");
            }
            // Com follow=true só interessa a cauda do congelamento, criada em ritmo mais alto.
            if (!option("follow", "false").equals("true")) {
                burst.ask("release-creation");
            }
            AcceptanceCluster.pause(2_000L);
        } else {
            AcceptanceCluster.pause(frozenAtMs + 85_000L - System.currentTimeMillis());
            burst.ask("release-creation");
            AcceptanceCluster.pause(3_000L);
            awaitDroppedConnections(others);
        }
        // Registro do servidor: o que o líder parado tinha gravado, e o que os outros gravam enquanto lideram.
        target.copyCatalogRecords("congelado-" + target.nodeId);
        others.forEach(Node::keepCatalogRecords);
        long returnedAtMs = System.currentTimeMillis();
        cluster.report("ACORDADO depois de " + (returnedAtMs - frozenAtMs) + " ms; lease=" + LEASE_MS + " ms");
        if (scenario.equals("R1") || scenario.equals("R2")) {
            target.resume();
        } else {
            target.kill();
            target.start();
        }
        if (option("interrupt", "false").equals("true")) {
            interrupting = true;
            Thread.ofPlatform().daemon().name("interrupt").start(() -> {
                try {
                    interruptHandback(others);
                } catch (Exception | AssertionError e) {
                    failures.add("roteiro B não terminou: " + e);
                } finally {
                    interrupting = false;
                }
            });
        }
        traceCatalogs(returnedAtMs);
        if (option("follow", "false").equals("true")) {
            followTail();
        }
        if (scenario.equals("R1") || scenario.equals("R2")) {
            awaitHandback(returnedAtMs);
        }
        AcceptanceCluster.pause(30_000L);
        cluster.report("fim da criação em ritmo alto: " + burst.ask("hold-creation"));
        endEvent();
        findVanished();
        if (option("probe", "none").equals("live")) {
            for (int id : vanished.keySet().stream().limit(3).toList()) {
                probeAsUser("AO VIVO", id, burst);
            }
        }
        if (migrating) {
            awaitDrained(400);
        }
        // Mais de um ciclo do reconcile (60 s) em todos os nós: a quarentena não pode depender de quem ciclou antes do fim.
        AcceptanceCluster.pause(75_000L);
        findVanished();
        reportCreations(returnedAtMs);
        Files.write(cluster.home().resolve("final.catalog"), leaderDump().placements().keySet().stream().map(String::valueOf).toList());
    }

    /**
     * Para de novo quem voltou, assim que recebe a devolução, até o substituto desistir dela. O substituto segue líder durante a
     * espera e cria com os três nós vivos; a devolução seguinte tem de carregar tudo. Sem devolução em 15 s, a rodada é comum.
     */
    private void interruptHandback(List<Node> others) throws Exception {
        long grantsBefore = target.count("GRANT received");
        long electedBefore = target.count("(elected)");
        long leaving = others.stream().mapToLong(node -> node.count(HANDBACK_ABORTED)).sum();
        long substitutes = others.stream().mapToLong(node -> node.count("(elected)")).sum();
        long deadline = System.currentTimeMillis() + 15_000L;
        while (target.count("GRANT received") == grantsBefore && System.currentTimeMillis() < deadline) {
            AcceptanceCluster.pause(5L);
        }
        if (target.count("GRANT received") == grantsBefore) {
            cluster.report("ROTEIRO B sem devolução recebida em 15 s; segue como roteiro comum; concessão vencida sozinha="
                    + (target.count(GRANT_EXPIRED) > 0L) + "; quem voltou se elegeu sozinho=" + (target.count("(elected)") > electedBefore));
            return;
        }
        long stoppedAtMs = System.currentTimeMillis();
        target.freeze();
        AcceptanceCluster.pause(200L);
        cluster.report("ROTEIRO B segundo SIGSTOP em quem estava " + (target.count("(elected)") > electedBefore ? "já líder" : "copiando"));
        boolean gaveUp = AcceptanceCluster.await(60_000L, () -> others.stream().mapToLong(node -> node.count(HANDBACK_ABORTED)).sum() > leaving
                || others.stream().mapToLong(node -> node.count("(elected)")).sum() > substitutes);
        target.resume();
        long resumedAtMs = System.currentTimeMillis();
        cluster.report("ROTEIRO B substituto " + (gaveUp ? "desistiu da devolução" : "não desistiu em 60 s") + "; parado por ms=" + (resumedAtMs - stoppedAtMs));
        lastResumedAtMs = resumedAtMs;
    }

    /** Devolução pendente não é resultado: espera quem voltou reassumir, com folga para a segunda pausa, a cópia e as recusas. */
    private void awaitHandback(long returnedAtMs) {
        long fromMs = Math.max(returnedAtMs, lastResumedAtMs);
        boolean finished = AcceptanceCluster.await(fromMs + 320_000L - System.currentTimeMillis(), () -> status().leader.equals(target.nodeId));
        if (!finished) {
            failures.add("devolução não concluída em 320 s");
        }
        List<Long> elected = target.lines("(elected)").stream().map(line -> java.time.Instant.parse(line.substring(0, 24)).toEpochMilli())
                .filter(at -> at >= fromMs).toList();
        long asked = target.lines("requesting orchestrated handover").stream()
                .filter(line -> java.time.Instant.parse(line.substring(0, 24)).toEpochMilli() >= returnedAtMs).count();
        cluster.report("DEVOLUÇÃO " + (finished ? "concluída" : "NÃO CONCLUÍDA") + "; quem voltou assumiu em ms="
                + elected.stream().map(at -> "+" + (at - fromMs)).toList() + " do último SIGCONT, " + elected.stream().map(at -> "+"
                + (at - returnedAtMs)).toList() + " do primeiro; pedidos=" + asked + "; concessões vencidas=" + target.count(GRANT_EXPIRED)
                + "; catálogo=" + status().nodes.values().stream().mapToLong(NodeView::series).sum() + " séries");
        for (Node node : cluster.nodes()) {
            for (String line : node.lines("handback")) {
                cluster.report("DEVOLUÇÃO " + node.nodeId + " " + line.substring(0, Math.min(line.length(), 260)));
            }
            for (String line : node.lines(GRANT_EXPIRED)) {
                cluster.report("DEVOLUÇÃO " + node.nodeId + " " + line.substring(0, Math.min(line.length(), 260)));
            }
        }
    }

    /** O que vê quem segue gravando nas séries que só o líder conhecia ao congelar, ao lado de cinco sãs do mesmo cliente. */
    private void followTail() throws IOException {
        List<Integer> candidates = creationsConfirmedBetween(frozenAtMs - 2_000L, frozenAtMs).stream().filter(id -> id >= 600_000).toList();
        List<Integer> tail = candidates.stream().filter(id -> heldWhileFrozen.values().stream().noneMatch(ids -> ids.contains(id))).toList();
        List<Integer> healthy = candidates.stream().filter(id -> !tail.contains(id)).limit(5).toList();
        cluster.report("ESCRITOR cauda=" + tail + " sãs=" + healthy);
        List<Integer> all = new ArrayList<>(tail);
        all.addAll(healthy);
        cluster.report("ESCRITOR " + burst.ask("follow " + join(all) + " 30"));
        cluster.report("ESCRITOR " + burst.ask("metrics"));
    }

    /** Lido com o líder parado, antes que a volta instale o catálogo do outro por cima. */
    private void checkLastCreations() throws Exception {
        // A confirmação pode chegar ao cliente logo depois do SIGSTOP; o líder a tinha decidido antes.
        List<Integer> last = creationsConfirmedBetween(frozenAtMs - 1_000L, System.currentTimeMillis());
        for (int id : last) {
            soughtOnFrozenDisk.add(id);
            if (target.dataMentions(AcceptanceClientProcess.key(id))) {
                onFrozenDisk.add(id);
            } else {
                cluster.report("NO CONGELAMENTO: série=" + id + " confirmada em +" + (confirmedCreations.get(id) - frozenAtMs)
                        + " ms e em nenhum arquivo de " + target.dataDir().getFileName() + " do líder parado");
            }
        }
        cluster.report("NO CONGELAMENTO: confirmadas no último segundo=" + last.size() + " no disco do líder=" + onFrozenDisk.size()
                + "; seguidores com elas=" + heldWhileFrozen.entrySet().stream().map(entry -> entry.getKey() + ":"
                        + last.stream().filter(entry.getValue()::contains).count()).toList());
    }

    /**
     * Quem acorda se elege quando não acha na fila um heartbeat do líder novo. Acordar logo depois de os outros derrubarem
     * a conexão com ele, o que se repete perto de 60 s e de 93 s, deixa a fila vazia.
     */
    private void awaitDroppedConnections(List<Node> others) {
        String marker = "Disconnect confirmed for " + target.nodeId + " on ";
        Map<String, Long> before = others.stream().collect(Collectors.toMap(node -> node.nodeId, node -> node.count(marker)));
        if (!AcceptanceCluster.await(45_000L, () -> others.stream().allMatch(node -> node.count(marker) > before.get(node.nodeId)))) {
            cluster.report("os outros nós não derrubaram de novo a conexão com " + target.nodeId + "; acorda assim mesmo");
        }
    }

    /** Nos 12 s seguintes à volta, anota quando cada catálogo mostra cada série do caso: é a prova de quem a teve. */
    private void traceCatalogs(long returnedAtMs) throws InterruptedException, IOException {
        List<Thread> tracers = new ArrayList<>();
        for (Node node : cluster.nodes()) {
            Map<Integer, long[]> seen = trace.computeIfAbsent(node.nodeId, ignored -> new java.util.concurrent.ConcurrentHashMap<>());
            tracers.add(Thread.ofPlatform().daemon().name("trace-" + node.nodeId).start(() -> {
                while (interrupting || System.currentTimeMillis() < returnedAtMs + 12_000L) {
                    try {
                        long at = System.currentTimeMillis();
                        for (int id : node.dump().placements().keySet()) {
                            if (id >= AcceptanceClientProcess.CREATED_FIRST_ID) {
                                seen.computeIfAbsent(id, ignored -> new long[] {at, at})[1] = at;
                            }
                        }
                        AcceptanceCluster.pause(200L);
                    } catch (IOException | AssertionError e) {
                        if (interrupting) {
                            // No roteiro B quem voltou fica parado mais uma vez no meio da trilha.
                            AcceptanceCluster.pause(200L);
                            continue;
                        }
                        cluster.report("trilha de " + node.nodeId + " parou: " + e);
                        return;
                    }
                }
            }));
        }
        for (Thread tracer : tracers) {
            tracer.join();
        }
        // Guardada com os logs: com o mandato de cada nó, diz depois quem confirmou cada criação.
        List<String> lines = new ArrayList<>(List.of("instantes\t" + frozenAtMs + "\t" + returnedAtMs));
        heldWhileFrozen.forEach((node, ids) -> ids.stream().filter(id -> id >= AcceptanceClientProcess.CREATED_FIRST_ID)
                .forEach(id -> lines.add("congelado\t" + node + "\t" + id)));
        trace.forEach((node, seen) -> seen.forEach((id, at) -> lines.add("visto\t" + node + "\t" + id + "\t" + at[0] + "\t" + at[1])));
        Files.write(cluster.home().resolve("trace.tsv"), lines);
    }

    /**
     * P1: confirmada com dois líderes, vista só no catálogo de quem cedeu. P2: confirmada antes de congelar, ausente dos
     * dois seguidores com o líder congelado e presente nos arquivos dele. Sem a prova completa, a perda sai como OUTRA.
     */
    private String classify(int id, List<long[]> windows, long returnedAtMs) {
        long at = confirmedCreations.get(id);
        boolean inWindow = windows.stream().anyMatch(window -> at >= window[0] && at <= window[1]);
        boolean seenByRival = trace.entrySet().stream().anyMatch(entry -> !entry.getKey().equals(target.nodeId) && entry.getValue().containsKey(id));
        boolean seenByTarget = trace.getOrDefault(target.nodeId, Map.of()).containsKey(id);
        boolean absentFromFollowers = heldWhileFrozen.values().stream().noneMatch(ids -> ids.contains(id));
        String seen = trace.entrySet().stream().filter(entry -> entry.getValue().containsKey(id)).map(entry -> entry.getKey() + " de +"
                + (entry.getValue().get(id)[0] - returnedAtMs) + " a +" + (entry.getValue().get(id)[1] - returnedAtMs)).toList().toString();
        String kind = inWindow && seenByRival && !seenByTarget ? "P1"
                // Parado ele não executa nada, e os seguidores não tinham o registro: o que ele mostra ao voltar é de antes.
                : at < returnedAtMs && absentFromFollowers && (onFrozenDisk.contains(id) || seenByTarget && !seenByRival) ? "P2-" + (onFrozenDisk.contains(id) ? "DISCO"
                        : soughtOnFrozenDisk.contains(id) ? "MEMÓRIA" : "DISCO-NÃO-VERIFICADO") : "OUTRA";
        return kind + " (com dois líderes=" + inWindow + " antes de congelar=" + (at <= frozenAtMs) + " ausente dos seguidores="
                + absentFromFollowers + " no disco do congelado=" + onFrozenDisk.contains(id) + " vista em=" + seen + ")";
    }

    private List<Integer> creationsConfirmedBetween(long fromMs, long toMs) throws IOException {
        readConfirmedCreations();
        return confirmedCreations.entrySet().stream().filter(entry -> entry.getValue() > fromMs && entry.getValue() <= toMs)
                .map(Map.Entry::getKey).toList();
    }

    private void findVanished() throws IOException {
        readConfirmedCreations();
        vanished.clear();
        Map<String, Dump> dumps = cluster.dumps();
        Map<Integer, Placement> leader = leaderDump().placements();
        for (int id : confirmedCreations.keySet()) {
            if (!leader.containsKey(id)) {
                vanished.put(id, dumps.entrySet().stream().filter(entry -> entry.getValue().files().contains(id))
                        .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new)));
            }
        }
    }

    private void readConfirmedCreations() throws IOException {
        confirmedCreations.clear();
        for (Client client : List.of(creator, burst)) {
            for (String line : Files.readAllLines(client.events)) {
                String[] parts = line.split("\t");
                if (parts[0].equals("N") && parts[5].equals("ok") && parts[6].equals("ok")) {
                    confirmedCreations.put(Integer.parseInt(parts[2]),
                            Long.parseLong(parts[1]) + Long.parseLong(parts[3]) + Long.parseLong(parts[4]));
                }
            }
        }
    }

    private void reportCreations(long returnedAtMs) throws IOException {
        List<Mandate> mandates = readMandates(returnedAtMs);
        // Dois mandatos ao mesmo tempo depois da volta: o de quem dormiu, se não veio de uma devolução, e o de outro nó.
        List<long[]> windows = new ArrayList<>();
        for (Mandate mine : mandates) {
            for (Mandate rival : mandates) {
                long from = Math.max(returnedAtMs, Math.max(mine.from, rival.from));
                long to = Math.min(mine.to, rival.to);
                if (mine.nodeId.equals(target.nodeId) && !rival.nodeId.equals(target.nodeId) && !mine.granted && from < to) {
                    windows.add(new long[] {from, to});
                }
            }
        }
        long substituteUntil = mandates.stream().filter(one -> !one.nodeId.equals(target.nodeId) && one.from < returnedAtMs
                && one.to > returnedAtMs).mapToLong(Mandate::to).max().orElse(0L);
        List<Integer> bySubstitute = confirmedCreations.entrySet().stream().filter(entry -> entry.getValue() >= returnedAtMs
                && entry.getValue() <= substituteUntil).map(Map.Entry::getKey).toList();
        cluster.report("RODADA EXPOSTA " + (!bySubstitute.isEmpty() ? "SIM" : "NÃO") + ": outro já liderava na volta="
                + (substituteUntil > 0L) + ", por mais " + (substituteUntil == Long.MAX_VALUE ? "sem fim" : substituteUntil - returnedAtMs + " ms")
                + "; criações confirmadas enquanto ele liderou=" + bySubstitute.size() + " sumiram="
                + bySubstitute.stream().filter(vanished::containsKey).count());
        long during = confirmedCreations.values().stream().filter(at -> windows.stream()
                .anyMatch(window -> window[1] - window[0] >= 1_000L && at >= window[0] && at <= window[1])).count();
        cluster.report("DOIS LÍDERES " + (during > 0L ? "SIM" : windows.isEmpty() ? "NÃO" : "CURTO") + ": janelas="
                + windows.stream().map(window -> "+" + (window[0] - returnedAtMs) + " a +" + (window[1] - returnedAtMs)).toList()
                + ", criações confirmadas nas de 1 s ou mais=" + during + "; mandatos de quem voltou="
                + mandates.stream().filter(one -> one.nodeId.equals(target.nodeId) && one.to > returnedAtMs)
                        .map(one -> "+" + Math.max(0L, one.from - returnedAtMs) + " a " + (one.to == Long.MAX_VALUE ? "fim" : "+" + (one.to - returnedAtMs))
                                + (one.granted ? " por devolução" : one.from < returnedAtMs ? " de antes" : " sozinho")).toList());
        List<Integer> last = confirmedCreations.entrySet().stream().filter(entry -> entry.getValue() > frozenAtMs - 200L
                && entry.getValue() <= frozenAtMs).map(Map.Entry::getKey).toList();
        cluster.report("CAUDA DO LÍDER: confirmadas nos últimos 200 ms antes de congelar=" + last.size() + " sumiram="
                + last.stream().filter(vanished::containsKey).count() + "; confirmadas que nenhum seguidor tinha="
                + confirmedCreations.entrySet().stream().filter(entry -> entry.getValue() <= frozenAtMs
                        && heldWhileFrozen.values().stream().noneMatch(ids -> ids.contains(entry.getKey()))).map(Map.Entry::getKey).toList());
        Map<Integer, String> kinds = new TreeMap<>();
        vanished.keySet().forEach(id -> kinds.put(id, classify(id, windows, returnedAtMs)));
        cluster.report("CRIAÇÕES confirmadas=" + confirmedCreations.size() + " depois da volta="
                + confirmedCreations.values().stream().filter(at -> at >= returnedAtMs).count() + " sumiram=" + vanished.size() + " por tipo="
                + kinds.values().stream().collect(Collectors.groupingBy(kind -> kind.split(" ")[0], TreeMap::new, Collectors.counting())));
        kinds.forEach((id, kind) -> cluster.report("PERDA série=" + id + " " + kind));
        for (Map.Entry<Integer, Set<String>> entry : vanished.entrySet()) {
            String key = "série=" + AcceptanceClientProcess.key(entry.getKey()) + " ";
            List<String> quarantined = cluster.nodes().stream().flatMap(node -> node.lines("NGRRD_SERIES_QUARANTINED").stream()
                    .filter(line -> line.contains(key)).limit(1).map(line -> node.nodeId + " às " + line.substring(11, 23))).toList();
            cluster.report("SUMIU série=" + entry.getKey() + " confirmada em +" + (confirmedCreations.get(entry.getKey()) - returnedAtMs)
                    + " ms; arquivo em " + entry.getValue() + "; quarentena em " + quarantined);
        }
        for (Node node : cluster.nodes()) {
            cluster.report("RECONCILE " + node.nodeId + " " + node.lines("NGRRD_RECONCILE nodeId").stream()
                    .map(line -> line.substring(11, 19) + line.replaceAll(".*( unplaced=\\d+).*", "$1")).toList());
        }
    }

    /** Os mandatos de cada nó, pelos logs dele; mostra os marcadores de liderança a partir da volta. */
    private List<Mandate> readMandates(long returnedAtMs) throws IOException {
        List<Mandate> mandates = new ArrayList<>();
        for (Node node : cluster.nodes()) {
            long from = -1L;
            boolean granted = false;
            for (String line : Files.readAllLines(node.log(), java.nio.charset.StandardCharsets.UTF_8)) {
                String stamp = line.substring(0, Math.max(0, line.indexOf(' ')));
                if (LEADERSHIP_MARKERS.stream().noneMatch(line::contains) || !stamp.endsWith("Z")) {
                    continue;
                }
                long at = java.time.Instant.parse(stamp).toEpochMilli();
                granted |= line.contains("GRANT received");
                if (line.contains("Leader epoch changed") && line.contains("(elected)")) {
                    from = at;
                } else if (from >= 0L && (line.contains("Leader stepped down") || line.contains("(stepped down"))) {
                    mandates.add(new Mandate(node.nodeId, from, at, granted));
                    from = -1L;
                    granted = false;
                }
                if (at >= returnedAtMs - 200L) {
                    cluster.report("LIDERANÇA " + node.nodeId + " +" + (at - returnedAtMs) + " ms " + line.substring(stamp.length() + 1,
                            Math.min(stamp.length() + 170, line.length())));
                }
            }
            // O mandato de antes do kill -9 acaba com o processo, sem linha no log.
            if (from >= 0L) {
                boolean killed = node == target && (scenario.equals("R3") || scenario.equals("R4")) && from < returnedAtMs;
                mandates.add(new Mandate(node.nodeId, from, killed ? returnedAtMs : Long.MAX_VALUE, granted));
            }
        }
        return mandates;
    }

    private void probeAsUser(String moment, int id, Client client) {
        String prefix = "SUMIDA " + moment + " série=" + id + " ";
        cluster.report(prefix + "handle da criação: " + client.ask("write-held " + id));
        cluster.report(prefix + "abrir sem criar: " + client.ask("read-only " + id));
        cluster.report(prefix + "abertura padrão: " + client.ask("write-new " + id));
        cluster.report(prefix + "abrir sem criar, de novo: " + client.ask("read-only " + id));
    }

    private Map<String, Set<String>> quarantinedByNode(String moment) throws Exception {
        Map<String, Set<String>> byNode = new TreeMap<>();
        for (Node node : cluster.nodes()) {
            String answer = cluster.adminCli(option("client", TIP), "reconcile", node.nodeId);
            Set<String> keys = Pattern.compile("QUARANTINED série=(\\S+)").matcher(answer).results().map(found -> found.group(1))
                    .collect(Collectors.toCollection(TreeSet::new));
            byNode.put(node.nodeId, keys);
            cluster.report(moment + ": em quarentena em " + node.nodeId + "=" + keys.size());
        }
        return byNode;
    }

    /**
     * Com o caso conferido e os nós parados, repete o estado final em cópias dos discos: numa, recriar antes de adotar;
     * na outra, adotar direto. Só informa, e os discos originais não mudam.
     */
    private void examineVanished() throws Exception {
        List<Integer> sample = Stream.concat(quarantinedAtEnd.stream().limit(3), vanished.keySet().stream().limit(3)).distinct().toList();
        for (String copy : List.of("recriar", "adotar")) {
            String moment = "CÓPIA " + copy;
            cluster.restartOnCopy(copy);
            Client user = cluster.startClient("copia-" + copy, option("client", TIP), Map.of("role", "admin"));
            AcceptanceCluster.pause(20_000L);
            if (copy.equals("recriar")) {
                sample.forEach(id -> probeAsUser(moment, id, user));
            }
            // Sempre com --series: sem ela o comando adota tudo o que está em quarentena no nó.
            Map<String, Set<String>> before = quarantinedByNode(moment + " antes");
            for (int id : sample) {
                String key = AcceptanceClientProcess.key(id);
                String record = vanished.containsKey(id) ? "sem registro" : "com registro";
                List<String> holders = before.entrySet().stream().filter(entry -> entry.getValue().contains(key)).map(Map.Entry::getKey).toList();
                if (holders.isEmpty()) {
                    cluster.report(moment + " série=" + id + " (" + record + ") NÃO está em quarentena em nenhum nó: nada a adotar");
                }
                for (String node : holders) {
                    cluster.report(moment + " série=" + id + " (" + record + ") reconcile " + node + " --adopt --series: "
                            + cluster.adminCli(option("client", TIP), "reconcile", node, "--adopt", "--series", key));
                }
                cluster.report(moment + " série=" + id + " (" + record + ") abrir sem criar: " + user.ask("read-only " + id));
                cluster.report(moment + " série=" + id + " (" + record + ") abertura padrão: " + user.ask("write-new " + id));
            }
            Map<String, Set<String>> after = quarantinedByNode(moment + " depois");
            Set<String> adopted = sample.stream().map(AcceptanceClientProcess::key).collect(Collectors.toSet());
            before.forEach((node, keys) -> {
                Set<String> expected = new TreeSet<>(keys);
                expected.removeAll(adopted);
                // O reconcile periódico pode pôr outras em quarentena no meio; o que não pode é alguma sair.
                boolean same = after.get(node).containsAll(expected);
                cluster.report(moment + " " + node + ": as outras " + expected.size() + " seguem em quarentena=" + same);
                if (!same) {
                    failures.add(moment + ": --series mexeu em outras séries de " + node);
                }
            });
            for (Node node : cluster.nodes()) {
                node.terminate();
            }
        }
    }

    // ------------------------------------------------------------------ rede de um cliente

    /** F1 e F2: só {@code writer-1} perde o caminho direto até o nó, que segue são para os outros. */
    private void isolateOneClient() throws Exception {
        beginEvent("rede entre writer-1 e " + target.nodeId + (scenario.equals("F1") ? " muda" : " recusada"));
        if (scenario.equals("F1")) {
            cluster.toNode().mute(true);
            cluster.toClient().mute(true);
        } else {
            cluster.toNode().refuse();
            cluster.toClient().refuse();
        }
        releaseQuiet();
        AcceptanceCluster.pause(FREEZE_MS);
        for (Client writer : writers) {
            cluster.report("REDE: " + writer.id + " " + writer.ask("sync 20") + " " + writer.ask("metrics"));
        }
        endEvent();
        reportHealth("isolamento de rede");
        if (scenario.equals("F1")) {
            cluster.toNode().mute(false);
            cluster.toClient().mute(false);
        } else {
            cluster.toNode().accept();
            cluster.toClient().accept();
        }
        cluster.report("rede refeita");
        AcceptanceCluster.pause(20_000L);
        syncAll("com a rede refeita", 120, Set.of());
    }

    // ------------------------------------------------------------------ passos comuns

    private void drain() {
        cluster.report("drain " + admin.ask("drain " + target.nodeId));
    }

    private void awaitMidMigration() {
        long initial = status().nodes.get(target.nodeId).series;
        awaitStatus("meio da migração", 180, status -> status.inFlight > 0
                && status.nodes.get(target.nodeId).series <= Math.max(1L, initial / 2L)
                && status.nodes.get(target.nodeId).series >= 1L);
    }

    private void awaitDrained(int seconds) {
        awaitStatus("nó drenado e vazio", seconds, status -> status.inFlight == 0
                && status.nodes.get(target.nodeId).series == 0L && status.nodes.get(target.nodeId).state.equals("DRAINED"));
        AcceptanceCluster.pause(3_000L);
    }

    private void releaseQuiet() {
        writers.forEach(writer -> writer.ask("release"));
        cluster.report("séries quietas voltam a escrever");
        // Tempo de cada uma escrever ao menos uma vez: a conferência seguinte só espera pelo que já foi aceito.
        AcceptanceCluster.pause(2_000L);
    }

    private void beginEvent(String description) throws IOException {
        ownersAtEvent = leaderDump().placements();
        eventAtMs = System.currentTimeMillis();
        eventEndedAtMs = 0L;
        cluster.report("EVENTO " + description + "; séries por dono " + byOwner(ownersAtEvent));
    }

    private void endEvent() {
        eventEndedAtMs = System.currentTimeMillis();
    }

    private static Map<String, Long> byOwner(Map<Integer, Placement> placements) {
        return placements.values().stream().collect(Collectors.groupingBy(Placement::toString, TreeMap::new, Collectors.counting()));
    }

    /** O catálogo do líder que os nós no ar conhecem; na falta dele, o do primeiro nó no ar. */
    private Dump leaderDump() throws IOException {
        String leader = status().leader;
        Node node = cluster.nodes().stream().filter(one -> one.isRunning() && one.nodeId.equals(leader)).findFirst()
                .orElseGet(() -> cluster.nodes().stream().filter(Node::isRunning).findFirst().orElseThrow());
        return node.dump();
    }

    /** Cada série com escrita aceita tem de ser confirmada no prazo, menos as de {@code allowed}. */
    private void syncAll(String moment, int seconds, Set<Integer> allowed) {
        writers.forEach(writer -> writer.send("sync " + seconds));
        for (Client writer : writers) {
            String answer = writer.await((seconds + 30) * 1_000L);
            Matcher found = STUCK.matcher(answer);
            Set<Integer> stuck = !found.find() || found.group(1).isEmpty() ? Set.of() : Arrays.stream(found.group(1).split(","))
                    .map(Integer::valueOf).collect(Collectors.toCollection(TreeSet::new));
            Set<Integer> unexpected = new TreeSet<>(stuck);
            unexpected.removeAll(allowed);
            cluster.report("SYNC " + moment + ": " + writer.id + " presas=" + stuck.size() + " inesperadas=" + unexpected
                    + answer.substring(answer.indexOf(" (ms=")));
            if (!unexpected.isEmpty()) {
                failures.add("escritas presas " + moment + ", " + writer.id + ": " + unexpected);
            }
        }
    }

    private void checkMarks(String moment) {
        for (Client writer : writers) {
            String answer = writer.ask("marks");
            cluster.report("MARCAS " + moment + ": " + writer.id + " " + answer);
            long oldest = Long.parseLong(answer.replaceFirst(".*maisAntigaMs=(\\d+).*", "$1"));
            if (oldest > COLLECTION_LIMIT_MS) {
                failures.add("marcas não concluem " + moment + ", " + writer.id + ": " + answer);
            }
        }
    }

    private Collection<Client> allClients() {
        List<Client> all = new ArrayList<>(writers);
        all.addAll(readers);
        all.add(creator);
        if (burst != null) {
            all.add(burst);
        }
        return all;
    }

    private record NodeView(String state, long series, boolean reachable) {
    }

    private record Status(String leader, int inFlight, Map<String, NodeView> nodes) {
    }

    private Status status() {
        String answer = admin.ask("status");
        if (!answer.startsWith("STATUS")) {
            return new Status("?", -1, Map.of(target == null ? "?" : target.nodeId, new NodeView("?", -1L, false)));
        }
        Map<String, NodeView> nodes = new TreeMap<>();
        String leader = "?";
        int inFlight = 0;
        for (String part : answer.split(" ")) {
            if (part.startsWith("leader=")) {
                leader = part.substring(7);
            } else if (part.startsWith("inFlight=")) {
                inFlight = Integer.parseInt(part.substring(9));
            } else if (part.startsWith("storage-")) {
                String[] fields = part.split("[=:]");
                nodes.put(fields[0], new NodeView(fields[1], Long.parseLong(fields[2]), Boolean.parseBoolean(fields[3])));
            }
        }
        return new Status(leader, inFlight, nodes);
    }

    private void awaitStatus(String description, int seconds, java.util.function.Predicate<Status> condition) {
        long startedAt = System.nanoTime();
        if (!AcceptanceCluster.await(seconds * 1_000L, () -> condition.test(status()))) {
            throw new AssertionError("não aconteceu em " + seconds + " s: " + description + "; " + admin.ask("status"));
        }
        cluster.report("PASSO " + description + " em ms=" + AcceptanceCluster.elapsedMs(startedAt) + "; " + admin.ask("status"));
    }

    // ------------------------------------------------------------------ conferência

    private record Balance(int accepted, BitSet confirmed, int uncertain, int refused) {
    }

    private void finish() throws Exception {
        for (Client client : allClients()) {
            cluster.report("CLIENTE " + client.leaderSummary());
        }
        cluster.report("CLIENTE " + admin.leaderSummary());
        cluster.report("NÓS termos=" + cluster.epochs());
        for (Client client : allClients()) {
            client.send("stop 60");
        }
        Map<Integer, Balance> balances = new TreeMap<>();
        for (Client client : allClients()) {
            try {
                cluster.report("PARADA " + client.id + ": " + client.await(300_000L));
            } catch (AssertionError e) {
                // As pilhas já foram guardadas. A rodada é reprovada, e a conferência segue com os outros clientes.
                cluster.report("PROCESSO PRESO na parada: " + client.id);
                failures.add("cliente não parou, e o que ele confirmou não foi conferido: " + e.getMessage());
                client.kill();
                continue;
            }
            readResult(client, balances);
        }
        Path ids = Files.write(cluster.home().resolve("verify.ids"), balances.keySet().stream()
                .filter(id -> !deletedOnPurpose.contains(id)).map(String::valueOf).toList());
        // Antes da leitura final, que abre as séries com as opções padrão: abrir criaria um arquivo que falta.
        crossCatalogsAndFiles(balances.keySet());
        Path found = cluster.home().resolve("verify.found");
        Client verifier = cluster.startClient("verifier", option("verifier", TIP), Map.of("role", "admin"));
        cluster.report(verifier.ask("verify " + ids + " " + found));
        for (Node node : cluster.nodes()) {
            if (node.isRunning()) {
                try {
                    node.terminate();
                } catch (AssertionError e) {
                    cluster.report("PROCESSO PRESO na parada: " + node.nodeId);
                    failures.add("nó não parou: " + e.getMessage());
                }
            }
        }
        cluster.stuckProcesses().forEach((name, reason) -> failures.add("processo preso: " + name + " " + reason));
        compare(balances, Files.readAllLines(found));
        reportHealth("evento");
        reportEvents();
        reportMarkers();
        if (!vanished.isEmpty() || !quarantinedAtEnd.isEmpty()) {
            examineVanished();
        }
    }

    private void readResult(Client client, Map<Integer, Balance> balances) throws IOException {
        long failedSamples = 0L;
        String lastMetrics = "";
        for (String line : Files.readAllLines(client.result)) {
            String[] parts = line.split("\t", -1);
            if (parts[0].equals("S")) {
                balances.put(Integer.parseInt(parts[1]), new Balance(Integer.parseInt(parts[2]),
                        AcceptanceClientProcess.fromRanges(parts[3]), Integer.parseInt(parts[4]), Integer.parseInt(parts[5])));
            } else if (parts[0].equals("METRICS")) {
                lastMetrics = parts[1];
                Matcher failed = FAILED.matcher(parts[1]);
                failedSamples = failed.find() ? Long.parseLong(failed.group(1)) : 0L;
                Matcher violations = VIOLATIONS.matcher(parts[1]);
                if (violations.find() && (Long.parseLong(violations.group(1)) > 0L || Long.parseLong(violations.group(2)) > 0L)) {
                    failures.add("violação do spill em " + client.id + ": " + violations.group());
                }
            }
        }
        cluster.report("MÉTRICAS " + client.id + ": " + lastMetrics);
        if (failedSamples > 0L && (scenario.equals("H3") || scenario.equals("H4"))) {
            cluster.report("amostras descartadas em " + client.id + ", com séries purgadas: " + failedSamples);
        } else if (failedSamples > 0L) {
            failures.add("amostras aceitas que falharam em " + client.id + ": " + failedSamples);
        }
    }

    private void compare(Map<Integer, Balance> balances, List<String> found) {
        long accepted = 0L;
        long confirmed = 0L;
        long read = 0L;
        long lost = 0L;
        long unconfirmed = 0L;
        long uncertain = 0L;
        long refused = 0L;
        long unread = 0L;
        Map<Integer, BitSet> readById = new HashMap<>();
        Set<Integer> notOpened = new TreeSet<>();
        for (String line : found) {
            String[] parts = line.split("\t", -1);
            if (parts[0].equals("V")) {
                readById.put(Integer.parseInt(parts[1]), AcceptanceClientProcess.fromRanges(parts[2]));
            } else {
                cluster.report((parts[0].equals("VR") ? "LEITURA FINAL REPETIDA " : "LEITURA FINAL FALHOU ") + line);
                if (parts[0].equals("VE") && parts[2].startsWith("QUARANTINED") && !vanished.containsKey(Integer.parseInt(parts[1]))) {
                    quarantinedAtEnd.add(Integer.parseInt(parts[1]));
                    cluster.report("CAUDA EM QUARENTENA (P3) série=" + parts[1]);
                }
                // Sem falar com o dono não há prova de perda nem de presença. Qualquer outro erro conta como perda.
                if (parts[0].equals("VE") && UNREAD_CODES.contains(parts[2].split(":")[0])) {
                    notOpened.add(Integer.parseInt(parts[1]));
                }
            }
        }
        Map<String, Set<Integer>> retried = new TreeMap<>();
        found.stream().map(line -> line.split("\t", -1)).filter(parts -> parts[0].equals("VR")).forEach(parts ->
                retried.computeIfAbsent(parts[2].replaceAll("storage-\\d+", "storage-#"), ignored -> new TreeSet<>()).add(Integer.parseInt(parts[1])));
        cluster.report("LEITURA FINAL com mais de uma tentativa: séries="
                + retried.values().stream().flatMap(Set::stream).distinct().count() + " por erro "
                + retried.entrySet().stream().map(entry -> entry.getKey() + " = " + entry.getValue().size()).toList());
        for (Map.Entry<Integer, Balance> entry : balances.entrySet()) {
            if (deletedOnPurpose.contains(entry.getKey())) {
                continue;
            }
            Balance balance = entry.getValue();
            if (notOpened.contains(entry.getKey())) {
                unread += balance.confirmed.cardinality();
            }
            BitSet indexes = readById.getOrDefault(entry.getKey(), new BitSet());
            BitSet missing = (BitSet) balance.confirmed.clone();
            missing.andNot(indexes);
            BitSet unknown = (BitSet) indexes.clone();
            unknown.clear(0, balance.accepted);
            accepted += balance.accepted;
            confirmed += balance.confirmed.cardinality();
            read += indexes.cardinality();
            lost += notOpened.contains(entry.getKey()) ? 0L : missing.cardinality();
            uncertain += balance.uncertain;
            refused += balance.refused;
            unconfirmed += balance.accepted - balance.confirmed.cardinality() - balance.uncertain;
            if (!missing.isEmpty() || !unknown.isEmpty()) {
                cluster.report("GRAVE série=" + entry.getKey() + " dono no evento=" + ownersAtEvent.get(entry.getKey())
                        + " confirmadas ausentes=" + AcceptanceClientProcess.ranges(missing) + " lidas sem escrita="
                        + AcceptanceClientProcess.ranges(unknown));
            }
        }
        cluster.report("CONFERÊNCIA séries=" + balances.size() + " aceitas=" + accepted + " confirmadas=" + confirmed
                + " lidas=" + read + " perdidas=" + lost + " nãoConferidas=" + unread + " semConfirmar=" + unconfirmed + " incertas=" + uncertain
                + " recusas=" + refused);
        if (lost > 0L) {
            failures.add("amostras confirmadas perdidas: " + lost);
        }
        if (unread > 0L) {
            failures.add("amostras confirmadas que a leitura final não conseguiu conferir: " + unread);
        }
        if (unconfirmed > 0L || uncertain > 0L) {
            failures.add("amostras aceitas sem confirmação no fim: " + unconfirmed + ", incertas: " + uncertain);
        }
        if (confirmed == 0L) {
            failures.add("nada comparado");
        }
    }

    /** Dono no catálogo de cada nó contra os arquivos de cada nó. */
    private void crossCatalogsAndFiles(Set<Integer> ids) throws IOException {
        Map<String, Dump> dumps = cluster.dumps();
        Dump leader = dumps.getOrDefault(status().leader, dumps.values().iterator().next());
        dumps.forEach((node, dump) -> cluster.report("CATÁLOGO em " + node + ": " + byOwner(dump.placements())
                + " arquivos=" + dump.files().size() + " estados=" + dump.nodeStates()));
        for (int id : ids) {
            if (deletedOnPurpose.contains(id)) {
                continue;
            }
            Placement placement = leader.placements().get(id);
            Set<String> holders = dumps.entrySet().stream().filter(entry -> entry.getValue().files().contains(id))
                    .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new));
            boolean ownerAway = placement != null && !dumps.containsKey(placement.owner());
            boolean disagree = dumps.values().stream().anyMatch(dump -> placement == null
                    || !dump.placements().containsKey(id) || !dump.placements().get(id).owner().equals(placement.owner()));
            if (placement == null || (!ownerAway && !holders.contains(placement.owner())) || ownerAway) {
                failures.add("série " + id + " com dono " + placement + " e arquivos em " + holders);
            } else if (disagree || holders.size() > 1) {
                cluster.report("DIVERGÊNCIA série=" + id + " dono no líder=" + placement + " arquivos em=" + holders + " catálogos="
                        + dumps.entrySet().stream().map(entry -> entry.getKey() + ":" + entry.getValue().placements().get(id)).toList());
            }
        }
    }

    /** O maior tempo entre a escrita e a confirmação, por nó dono no início do evento. */
    private void reportHealth(String moment) throws IOException {
        for (Client writer : writers) {
            Map<String, long[]> before = new TreeMap<>();
            Map<String, long[]> during = new TreeMap<>();
            for (String line : Files.readAllLines(writer.events)) {
                String[] parts = line.split("\t");
                // Um desfecho incerto (U) também encerra uma espera e mostra quanto ela durou.
                if (!parts[0].equals("C") && !parts[0].equals("U")) {
                    continue;
                }
                long confirmedAt = Long.parseLong(parts[1]);
                int id = Integer.parseInt(parts[2]);
                long age = Long.parseLong(parts[4]);
                Placement placement = ownersAtEvent.get(id);
                String owner = deletedOnPurpose.contains(id) ? PURGED : placement == null ? "?" : isStillAtTarget(placement) ? target.nodeId : placement.owner()
                        + (cameFromTarget(id) ? "<-" + target.nodeId : "");
                // Um intervalo que atravessa o evento conta nele, mesmo que a confirmação chegue depois do fim.
                boolean inEvent = confirmedAt >= eventAtMs && (eventEndedAtMs == 0L || confirmedAt - age <= eventEndedAtMs);
                if (inEvent || confirmedAt < eventAtMs) {
                    long[] worst = (inEvent ? during : before).computeIfAbsent(owner, ignored -> new long[2]);
                    if (age > worst[0]) {
                        worst[0] = age;
                        worst[1] = id;
                    }
                }
            }
            cluster.report("INTERVALO " + moment + " " + writer.id + " maior espera por confirmação, por dono, ms (série): antes "
                    + describe(before) + " | no evento " + describe(during));
            during.forEach((owner, worst) -> {
                long limit = owner.contains("<-") ? staleRouteLimitMs() : COLLECTION_LIMIT_MS;
                if (!owner.equals(PURGED) && !owner.equals(target.nodeId)
                        && !restartedOnPurpose.contains(owner.split("<")[0]) && worst[0] > limit) {
                    failures.add("coleta parada em " + owner + " (" + moment + "), " + writer.id + ": " + worst[0] + " ms, série " + worst[1]);
                }
            });
        }
    }

    private static String describe(Map<String, long[]> worst) {
        return worst.entrySet().stream().map(entry -> entry.getKey() + "=" + entry.getValue()[0] + "(" + entry.getValue()[1] + ")")
                .collect(Collectors.joining(" "));
    }

    /** Leitura e criação, medidas à parte da escrita, antes e durante o último evento. */
    private void reportEvents() throws IOException {
        for (Client reader : readers) {
            Map<String, List<Long>> latencies = new TreeMap<>();
            Map<String, Long> errors = new TreeMap<>();
            long vanished = 0L;
            for (String line : Files.readAllLines(reader.events)) {
                String[] parts = line.split("\t");
                String period = periodOf(Long.parseLong(parts[1]), Long.parseLong(parts[3]));
                Placement placement = ownersAtEvent.get(Integer.parseInt(parts[2]));
                String owner = placement != null && isStillAtTarget(placement) ? "alvo" : "outros";
                if (parts[0].equals("R")) {
                    latencies.computeIfAbsent(period + "/" + owner, ignored -> new ArrayList<>()).add(Long.parseLong(parts[3]));
                    vanished += parts.length > 5 ? 1L : 0L;
                    if (parts.length > 5 && vanished <= 10L) {
                        cluster.report("LEITURA REGREDIU " + reader.id + " " + line.replace('\t', ' '));
                    }
                } else {
                    errors.merge(period + "/" + owner + " " + parts[4].replaceAll("\\d+", "#").substring(0, Math.min(90,
                            parts[4].replaceAll("\\d+", "#").length())), 1L, Long::sum);
                }
            }
            cluster.report("LEITURAS " + reader.id + " ms " + summarize(latencies) + " erros=" + errors);
            if (vanished > 0L) {
                failures.add("amostras já lidas sumiram de uma leitura seguinte em " + reader.id + ": " + vanished);
            }
        }
        Map<String, List<Long>> opens = new TreeMap<>();
        Map<String, List<Long>> writes = new TreeMap<>();
        Map<String, Long> outcomes = new TreeMap<>();
        for (String line : Files.readAllLines(creator.events)) {
            String[] parts = line.split("\t");
            if (parts[0].equals("N")) {
                long openMs = Long.parseLong(parts[3]);
                String period = periodOf(Long.parseLong(parts[1]) + openMs, openMs);
                opens.computeIfAbsent(period, ignored -> new ArrayList<>()).add(openMs);
                writes.computeIfAbsent(period, ignored -> new ArrayList<>()).add(Long.parseLong(parts[4]));
                outcomes.merge(period + " abrir=" + parts[5].split(" ")[0] + " gravar=" + parts[6].split(" ")[0], 1L, Long::sum);
            } else if (parts[0].equals("D")) {
                outcomes.merge(periodOf(Long.parseLong(parts[1]), Long.parseLong(parts[3])) + " apagar="
                        + parts[4].split(" ")[0], 1L, Long::sum);
            }
        }
        cluster.report("CRIAÇÃO abrir ms " + summarize(opens) + " | primeira escrita ms " + summarize(writes)
                + " | desfechos " + outcomes);
    }

    private String periodOf(long endedAtMs, long tookMs) {
        if (endedAtMs < eventAtMs) {
            return "1-antes";
        }
        return eventEndedAtMs != 0L && endedAtMs - tookMs > eventEndedAtMs ? "3-depois" : "2-evento";
    }

    private static String summarize(Map<String, List<Long>> values) {
        return values.entrySet().stream().map(entry -> {
            List<Long> sorted = entry.getValue().stream().sorted().toList();
            return entry.getKey() + "[n=" + sorted.size() + " p50=" + sorted.get(sorted.size() / 2) + " p99="
                    + sorted.get((int) (sorted.size() * 0.99)) + " máx=" + sorted.get(sorted.size() - 1) + "]";
        }).collect(Collectors.joining(" "));
    }

    /** Contagens nos logs, depois de os nós pararem. */
    private void reportMarkers() throws IOException {
        for (Node node : cluster.nodes()) {
            Map<String, Long> counts = new LinkedHashMap<>();
            NODE_MARKERS.forEach(marker -> counts.put(marker, node.count(marker)));
            counts.values().removeIf(count -> count == 0L);
            cluster.report("MARCADORES " + node.nodeId + ": " + counts);
        }
        for (Client client : cluster.clients()) {
            Path log = cluster.home().resolve(client.id + ".log");
            Map<String, Long> counts = new LinkedHashMap<>();
            for (String marker : CLIENT_MARKERS) {
                try (Stream<String> lines = Files.lines(log)) {
                    counts.put(marker, lines.filter(line -> line.contains(marker)).count());
                }
            }
            counts.values().removeIf(count -> count == 0L);
            cluster.report("MARCADORES " + client.id + " (" + client.version + "): " + counts);
            cluster.warnings(client).entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(8)
                    .forEach(entry -> cluster.report("AVISOS " + client.id + " x" + entry.getValue() + " " + entry.getKey()));
        }
    }

    // ------------------------------------------------------------------ consulta em lote ao líder

    /**
     * D1: o dono morre sem drenar e todas as séries dele ficam pendentes: os clientes perguntam sem parar e nada muda.
     * D2: o dono foi drenado antes, e as rotas velhas descobrem o dono novo. {@code leader=new} mata o líder junto.
     */
    private void storm() throws Exception {
        int processes = Integer.parseInt(option("processes", "4"));
        int perProcess = Integer.parseInt(option("clients", "20")) / processes;
        int each = Integer.parseInt(option("series", "1000"));
        cluster.nodeOption("heap", "2g");
        cluster.nodeOption("maxMovesPerCycle", "2000");
        cluster.nodeOption("maxConcurrentMigrations", "16");
        cluster.nodeOption("maxBytesPerSecond", "1073741824");
        cluster.startNodes(AcceptanceCluster.freePorts(4), option("node", TIP));
        target = cluster.nodes().get(3);
        String clientVersion = option("client", TIP);
        admin = cluster.startClient("admin", clientVersion, Map.of("role", "admin"));
        awaitStatus("nós ativos", 60, status -> status.nodes.size() == 4
                && status.nodes.values().stream().allMatch(node -> node.reachable && node.state.equals("ACTIVE")));
        List<Client> storms = new ArrayList<>();
        for (int i = 0; i < processes; i++) {
            Client storm = cluster.launchClient("storm-" + i, clientVersion, Map.of("role", "storm", "heap", "1g",
                    "stormClients", String.valueOf(perProcess), "stormSeries", String.valueOf(each),
                    "stormFirstId", String.valueOf(100_000 + i * perProcess * each)));
            cluster.report(storm.id + " " + storm.await(1_800_000L));
            storms.add(storm);
        }
        List<String> probes = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            probes.add((1_000 + i) + "\t1000\t" + AcceptanceClientProcess.FAST);
        }
        Path file = Files.write(cluster.home().resolve("probe.series"), probes);
        Client probe = cluster.startClient("writer-1", clientVersion, Map.of("role", "writer", "series", file.toString()));
        writers.add(probe);
        creator = cluster.startClient("creator", clientVersion, Map.of("role", "creator"));
        AcceptanceCluster.pause(20_000L);
        cluster.report("catálogo pronto: " + admin.ask("status"));
        if (scenario.equals("D2")) {
            drain();
            awaitDrained(1_800);
        }
        beginEvent("dono fora com " + processes * perProcess + " clientes");
        target.kill();
        if (option("leader", "stable").equals("new")) {
            cluster.nodes().get(0).kill();
        }
        storms.forEach(storm -> storm.send("pulse"));
        storms.forEach(storm -> storm.await(600_000L));
        cluster.report("escritas enfileiradas em ms=" + (System.currentTimeMillis() - eventAtMs));
        int observed = Integer.parseInt(option("observe", "90"));
        storms.forEach(storm -> storm.send("await " + observed));
        storms.forEach(storm -> cluster.report(storm.id + " " + storm.await((observed + 60) * 1_000L)));
        storms.forEach(storm -> cluster.report(storm.id + " " + storm.ask("metrics")));
        cluster.report("cliente de sondagem: " + probe.ask("metrics"));
        endEvent();
        cluster.report("líder depois: " + admin.ask("status"));
        if (option("leader", "stable").equals("new")) {
            cluster.nodes().get(0).start();
        }
        target.start();
        storms.forEach(storm -> storm.send("await 300"));
        for (Client storm : storms) {
            String answer = storm.await(400_000L);
            cluster.report("depois da volta: " + storm.id + " " + answer);
            if (!answer.contains("pendentes=0 ")) {
                failures.add("escritas presas depois da volta em " + storm.id + ": " + answer);
            }
        }
        reportHealth("consulta em lote");
        reportEvents();
        for (Client storm : storms) {
            storm.send("stop");
            storm.await(300_000L);
            for (String line : Files.readAllLines(storm.events)) {
                cluster.report(storm.id + " " + line.replaceAll("retentativas=.*?ownerLookups", "ownerLookups"));
            }
        }
        reportMarkers();
    }

    // ------------------------------------------------------------------ vazão

    /** Um nó e um cliente por rodada, os dois da mesma versão, na ordem ABBA; mede só com o nó são. */
    private void throughput() throws Exception {
        int pairs = Integer.parseInt(option("pairs", "6"));
        String[] versions = {option("before", "base"), TIP};
        for (String capacity : option("capacities", "10/500/1000").split("/")) {
            Map<String, List<Double>> results = new TreeMap<>();
            for (int pair = 0; pair < pairs; pair++) {
                for (int turn = 0; turn < 2; turn++) {
                    String version = versions[(pair + turn) % 2];
                    Path home = cluster.home().resolve(capacity + "-" + pair + "-" + turn);
                    double perSecond;
                    try (AcceptanceCluster single = new AcceptanceCluster(home, "vazão", false)) {
                        Files.writeString(home.resolve("definition.yaml"), definition());
                        single.startNodes(AcceptanceCluster.freePorts(1), version);
                        Client client = single.launchClient("bench", version, Map.of("role", "bench", "capacity", capacity,
                                "batchMaxSamples", "500"));
                        String answer = client.await(120_000L);
                        perSecond = Double.parseDouble(answer.split(" ")[1]);
                    }
                    deleteTree(home.resolve("volume-storage-1"));
                    results.computeIfAbsent(version, ignored -> new ArrayList<>()).add(perSecond);
                    cluster.report("VAZÃO capacidade=" + capacity + " par=" + pair + " versão=" + version + " amostras/s=" + perSecond);
                }
            }
            reportRatio(capacity, results.get(versions[0]), results.get(TIP));
        }
    }

    /** Razão ponta/base por par, com o intervalo de confiança de 95% da média geométrica (t de Student). */
    private void reportRatio(String capacity, List<Double> before, List<Double> after) {
        int count = before.size();
        double[] logs = new double[count];
        for (int i = 0; i < count; i++) {
            logs[i] = Math.log(after.get(i) / before.get(i));
        }
        double mean = Arrays.stream(logs).average().orElseThrow();
        double deviation = Math.sqrt(Arrays.stream(logs).map(value -> (value - mean) * (value - mean)).sum() / (count - 1));
        double[] student = {12.71, 4.30, 3.18, 2.78, 2.57, 2.45, 2.36, 2.31, 2.26};
        double margin = student[Math.min(count - 2, student.length - 1)] * deviation / Math.sqrt(count);
        double lower = Math.exp(mean - margin);
        cluster.report(String.format("RAZÃO capacidade=%s ponta/base=%.4f IC95=[%.4f, %.4f] pares=%d", capacity, Math.exp(mean),
                lower, Math.exp(mean + margin), count));
        if (Math.exp(mean) < 0.95) {
            failures.add("vazão com capacidade " + capacity + " caiu mais de 5%: " + Math.exp(mean));
        }
    }
}
