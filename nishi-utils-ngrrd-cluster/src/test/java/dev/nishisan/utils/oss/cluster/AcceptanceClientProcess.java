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

import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.ConsolidationFunction;
import dev.nishisan.utils.oss.api.DataPoint;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ClientMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.api.DeletePrecondition;
import dev.nishisan.utils.oss.cluster.api.DeleteResult;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.WriteMark;
import dev.nishisan.utils.oss.cluster.api.WriteMarkResult;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.io.Reader;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Um cliente do cluster em processo próprio, dirigido por linhas na entrada padrão. Não é uma classe de teste.
 *
 * <p>Usa só a API que já existia na v8.15.0: a mesma classe compilada roda com o classpath de qualquer das versões
 * comparadas. Os eventos vão para um arquivo; a saída padrão só leva as respostas dos comandos, com o prefixo
 * {@value #REPLY}.</p>
 *
 * <p>Uma amostra só conta como confirmada quando um {@code flush()} da própria série, começado depois da escrita, volta
 * sem erro. Uma falha que não seja de prazo tira da conta as amostras que estavam pendentes, porque o cliente pode
 * tê-las descartado.</p>
 */
final class AcceptanceClientProcess {

    static final String REPLY = "@ ";
    static final String FAST = "fast";
    static final String SLOW = "slow";
    static final String QUIET = "quiet";
    static final int CREATED_FIRST_ID = 500_000;

    private static final long STEP_MS = 300_000L;
    private static final long BASE_TS = 1_700_000_100_000L;
    private static final int WINDOW_STEPS = 4_000;
    private static final int SERIES_FACTOR = 10_000;
    /** Falhas de espera: as amostras continuam no cliente e um {@code flush} posterior ainda as confirma. */
    private static final List<String> WAITING_FAILURES = List.of("TIMEOUT", "NO_LEADER", "REMOTE_ERROR", "MIGRATING",
            "WRONG_OWNER", "SERIES_UNAVAILABLE", "PLACEMENT_UNAVAILABLE");

    private final Properties settings;
    private final String yaml;
    private final PrintWriter events;
    private final List<Series> series = new ArrayList<>();
    private final Map<Integer, Series> created = new ConcurrentHashMap<>();
    private final Deque<OpenMark> openMarks = new ConcurrentLinkedDeque<>();
    private final AtomicLong completedMarks = new AtomicLong();
    private final AtomicLong failedByMarks = new AtomicLong();
    private final AtomicInteger pendingCreations = new AtomicInteger();
    private volatile boolean quietHeld;
    private volatile boolean creationHeld;
    private volatile boolean stopping;
    private NgrrdClusterClient client;

    private AcceptanceClientProcess(Properties settings) throws IOException {
        this.settings = settings;
        this.yaml = Files.readString(Path.of(settings.getProperty("definition")));
        this.events = new PrintWriter(Files.newBufferedWriter(Path.of(settings.getProperty("events"))), true);
    }

    public static void main(String[] args) throws Exception {
        Properties settings = new Properties();
        try (Reader reader = Files.newBufferedReader(Path.of(args[0]))) {
            settings.load(reader);
        }
        System.err.println(AcceptanceNodeProcess.coreFingerprint());
        new AcceptanceClientProcess(settings).run();
        System.exit(0);
    }

    private void run() throws Exception {
        client = connect(settings.getProperty("id"), Path.of(settings.getProperty("dataDir")));
        AcceptanceRequestLog.attach((NGridNode) AcceptanceNodeProcess.field(client, "node"),
                Path.of(settings.getProperty("events")).resolveSibling(settings.getProperty("id") + ".requests"));
        switch (settings.getProperty("role")) {
            case "writer" -> startWriter();
            case "reader" -> startReader();
            case "creator" -> {
                creationHeld = "true".equals(settings.getProperty("createHeld"));
                Thread.ofPlatform().daemon().name("creator").start(this::createLoop);
            }
            case "bench" -> bench();
            case "storm" -> new Storm().run();
            case "opener" -> openAtOnce();
            case "admin" -> { }
            default -> throw new IllegalArgumentException(settings.getProperty("role"));
        }
        reply("READY");
        BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        for (String line = commands.readLine(); line != null; line = commands.readLine()) {
            String[] parts = line.split(" ");
            long startedAt = System.nanoTime();
            String answer;
            try {
                answer = execute(parts);
            } catch (RuntimeException e) {
                answer = "ERRO " + describe(e);
            }
            reply(answer + " (ms=" + elapsedMs(startedAt) + ")");
            if (parts[0].equals("stop")) {
                return;
            }
        }
    }

    private String execute(String[] parts) throws Exception {
        return switch (parts[0]) {
            case "hold" -> {
                quietHeld = true;
                yield "OK";
            }
            case "release" -> {
                quietHeld = false;
                yield "OK";
            }
            case "sync" -> sync(Integer.parseInt(parts[1]) * 1_000L);
            case "marks" -> marks();
            case "metrics" -> metrics(client);
            case "stop" -> stop(Integer.parseInt(parts[1]) * 1_000L);
            case "status" -> status();
            case "drain" -> "OK " + client.drainNode(parts[1]).state();
            case "rebalance" -> "OK " + client.triggerRebalance();
            case "forget" -> "OK " + client.forgetNode(parts[1]);
            // Só existe depois da v8.15.0.
            case "forget-uninitialized" -> "OK " + client.forgetNode(parts[1], true);
            case "delete" -> "OK " + delete(client, Integer.parseInt(parts[1]));
            case "pause-creation" -> {
                creationHeld = true;
                yield "OK";
            }
            case "hold-creation" -> holdCreation();
            case "release-creation" -> {
                creationHeld = false;
                yield "OK";
            }
            case "follow" -> "OK " + keepWriting(parts[1], Integer.parseInt(parts[2]));
            case "pool" -> "OK " + writeBesideRemoved(parts[1], parts[2]);
            case "write-held" -> "OK " + writeHeld(Integer.parseInt(parts[1]));
            case "read-only" -> "OK " + readExisting(Integer.parseInt(parts[1]));
            case "write-new" -> "OK " + writeWithDefaultOpen(Integer.parseInt(parts[1]));
            case "create" -> "OK " + createOne(Integer.parseInt(parts[1]));
            case "verify" -> verify(Path.of(parts[1]), Path.of(parts[2]));
            default -> throw new IllegalArgumentException(parts[0]);
        };
    }

    private NgrrdClusterClient connect(String id, Path dataDir) {
        NgrrdClusterConfig.Builder builder = NgrrdClusterConfig.builder().clientId(id)
                .host(settings.getProperty("host", "127.0.0.1")).port(number("port", 0))
                .peers(settings.getProperty("peers").split(",")).dataDir(dataDir)
                .batchMaxSamples(number("batchMaxSamples", 500))
                .maxBufferedSamplesPerNode(number("capacity", 100_000))
                .bufferFullPolicy(BufferFullPolicy.valueOf(settings.getProperty("policy", "BLOCK")))
                .writeFailureReporting(WriteFailureReporting.valueOf(settings.getProperty("reporting", "BARRIER")))
                .requestTimeout(Duration.ofMillis(number("requestTimeoutMs", 5_000)))
                .retryTimeout(Duration.ofMillis(number("retryTimeoutMs", 30_000)))
                .closeTimeout(Duration.ofMillis(number("closeTimeoutMs", 30_000)));
        return NgrrdCluster.connect(builder.build());
    }

    // ------------------------------------------------------------------ gravação

    private void startWriter() throws Exception {
        for (String line : Files.readAllLines(Path.of(settings.getProperty("series")))) {
            String[] parts = line.split("\t");
            series.add(new Series(Integer.parseInt(parts[0]), Long.parseLong(parts[1]), parts[2]));
        }
        inParallel(series, one -> one.handle = client.open(yaml, tags(one.id)));
        for (Series one : series) {
            Thread.ofVirtual().name("writer-" + one.id).start(() -> writeLoop(one));
            Thread.ofVirtual().name("confirmer-" + one.id).start(() -> confirmLoop(one));
        }
        if ("MARKS".equals(settings.getProperty("reporting"))) {
            Thread.ofPlatform().daemon().name("marks").start(this::markLoop);
        }
    }

    private void writeLoop(Series one) {
        pause((one.id % 10) * 100L);
        while (!stopping) {
            if (!(quietHeld && one.group.equals(QUIET))) {
                writeNext(one);
            }
            pause(one.periodMs);
        }
    }

    private void writeNext(Series one) {
        long startedAtMs = System.currentTimeMillis();
        // Uma recusa não avança o índice: a próxima tentativa conta desde a primeira.
        one.attemptSinceMs = one.attemptSinceMs == 0L ? startedAtMs : one.attemptSinceMs;
        try {
            one.handle.write("in_octets", sample(one.id, one.accepted));
        } catch (RuntimeException e) {
            one.refused.incrementAndGet();
            event("W", one.id, one.accepted, describe(e));
            if (!codeOf(e).equals("BUFFER_FULL")) {
                reopen(one);
            }
            return;
        }
        synchronized (one) {
            one.pendingSince.addLast(one.attemptSinceMs);
            one.accepted++;
        }
        one.attemptSinceMs = 0L;
    }

    private void reopen(Series one) {
        try {
            one.handle = client.open(yaml, tags(one.id));
            event("O", one.id, 0, "reaberta");
        } catch (RuntimeException e) {
            event("O", one.id, 0, describe(e));
        }
    }

    private void confirmLoop(Series one) {
        while (true) {
            int upTo = one.accepted;
            if (upTo == one.confirmed) {
                pause(100L);
                continue;
            }
            long startedAt = System.nanoTime();
            try {
                one.handle.flush();
                settle("C", one, upTo);
            } catch (RuntimeException e) {
                event("F", one.id, upTo, describe(e) + " ms=" + elapsedMs(startedAt));
                if (!WAITING_FAILURES.contains(codeOf(e))) {
                    // O cliente pode ter descartado: não conta como confirmada nem como perdida.
                    synchronized (one) {
                        one.uncertain.set(one.confirmed, upTo);
                    }
                    settle("U", one, upTo);
                }
                pause(200L);
            }
        }
    }

    /** Encerra a espera até {@code upTo}: {@code C} quando confirmada, {@code U} quando o desfecho ficou incerto. */
    private void settle(String kind, Series one, int upTo) {
        long now = System.currentTimeMillis();
        long oldest = now;
        synchronized (one) {
            for (int index = one.confirmed; index < upTo; index++) {
                oldest = Math.min(oldest, one.pendingSince.removeFirst());
            }
            one.confirmed = upTo;
        }
        events.println(kind + "\t" + now + "\t" + one.id + "\t" + upTo + "\t" + (now - oldest));
    }

    private void markLoop() {
        Map<Series, Integer> previous = new ConcurrentHashMap<>();
        while (!stopping) {
            Map<Series, Integer> boundary = new ConcurrentHashMap<>();
            series.forEach(one -> boundary.put(one, one.accepted));
            WriteMark mark = client.mark();
            OpenMark open = new OpenMark(mark.id(), System.currentTimeMillis());
            openMarks.addLast(open);
            Map<Series, Integer> from = Map.copyOf(previous);
            mark.completion().whenComplete((result, failure) -> completeMark(open, from, boundary, result, failure));
            previous.putAll(boundary);
            pause(1_000L);
        }
    }

    private void completeMark(OpenMark open, Map<Series, Integer> previous, Map<Series, Integer> boundary,
            WriteMarkResult result, Throwable failure) {
        openMarks.remove(open);
        if (failure != null) {
            events.println("M\t" + System.currentTimeMillis() + "\t" + open.id + "\t-1\t" + describe(failure));
            return;
        }
        completedMarks.incrementAndGet();
        failedByMarks.addAndGet(result.samplesFailed());
        events.println("M\t" + System.currentTimeMillis() + "\t" + open.id + "\t" + (System.currentTimeMillis() - open.atMs)
                + "\t" + result.samplesFailed() + " " + result.failuresByStatus() + " " + result.failedSeriesSample());
        for (String key : result.failedSeriesSample()) {
            boundary.forEach((one, upTo) -> {
                if (key(one.id).equals(key)) {
                    synchronized (one) {
                        one.uncertain.set(previous.getOrDefault(one, 0), upTo);
                    }
                }
            });
        }
    }

    private String marks() {
        OpenMark oldest = openMarks.peekFirst();
        return "OK concluídas=" + completedMarks + " abertas=" + openMarks.size() + " maisAntigaMs="
                + (oldest == null ? 0L : System.currentTimeMillis() - oldest.atMs) + " falhas=" + failedByMarks;
    }

    /** Espera a confirmação do que já foi aceito e do que está sendo tentado; devolve as séries que não chegaram. */
    private String sync(long timeoutMs) {
        long startedAt = System.nanoTime();
        Map<Series, Integer> wanted = new ConcurrentHashMap<>();
        series.forEach(one -> wanted.put(one, one.accepted + (one.attemptSinceMs == 0L ? 0 : 1)));
        while (elapsedMs(startedAt) < timeoutMs && wanted.entrySet().stream()
                .anyMatch(entry -> entry.getKey().confirmed < entry.getValue())) {
            pause(50L);
        }
        List<String> stuck = wanted.entrySet().stream().filter(entry -> entry.getKey().confirmed < entry.getValue())
                .map(entry -> String.valueOf(entry.getKey().id)).sorted().toList();
        return "SYNC presas=" + String.join(",", stuck);
    }

    private String stop(long timeoutMs) throws Exception {
        stopping = true;
        String outcome = "";
        if (!series.isEmpty()) {
            pause(1_000L);
            outcome = sync(timeoutMs) + " " + marks();
        }
        long startedAt = System.nanoTime();
        while (pendingCreations.get() > 0 && elapsedMs(startedAt) < timeoutMs) {
            pause(50L);
        }
        List<String> lines = new ArrayList<>();
        List<Series> all = new ArrayList<>(series);
        all.addAll(created.values());
        for (Series one : all) {
            synchronized (one) {
                BitSet confirmed = new BitSet();
                confirmed.set(0, one.confirmed);
                confirmed.andNot(one.uncertain);
                long oldest = one.pendingSince.isEmpty() ? 0L : System.currentTimeMillis() - one.pendingSince.peekFirst();
                lines.add("S\t" + one.id + "\t" + one.accepted + "\t" + ranges(confirmed) + "\t" + one.uncertain.cardinality()
                        + "\t" + one.refused + "\t" + oldest);
            }
        }
        String before = metrics(client);
        startedAt = System.nanoTime();
        try {
            client.close();
        } catch (RuntimeException e) {
            outcome += " close=" + describe(e);
        }
        lines.add("CLOSE\t" + elapsedMs(startedAt));
        lines.add("METRICS\t" + before);
        lines.add("METRICS\t" + metrics(client));
        Files.write(Path.of(settings.getProperty("result")), lines);
        return "STOPPED " + outcome + " closeMs=" + lines.stream().filter(line -> line.startsWith("CLOSE"))
                .findFirst().orElseThrow().substring(6);
    }

    // ------------------------------------------------------------------ leitura

    /**
     * {@code readerMode=keep}: um handle somente leitura por série, mantido aberto. {@code readerMode=reopen}: a cada
     * leitura um handle novo, com as opções padrão de abertura, que criam a série ausente.
     */
    private void startReader() throws IOException {
        boolean reopening = settings.getProperty("readerMode").equals("reopen");
        for (String line : Files.readAllLines(Path.of(settings.getProperty("series")))) {
            int id = Integer.parseInt(line.split("\t")[0]);
            Thread.ofVirtual().name("reader-" + id).start(() -> readLoop(id, reopening));
        }
    }

    private void readLoop(int id, boolean reopening) {
        NgrrdHandle handle = null;
        BitSet known = new BitSet();
        pause((id % 20) * 100L);
        while (!stopping) {
            long startedAt = System.nanoTime();
            try {
                if (handle == null) {
                    handle = reopening ? client.open(yaml, tags(id))
                            : client.open(yaml, tags(id), Ngrrd.OpenOptions.defaults().withCreateIfMissing(false));
                }
                BitSet found = readIndexes(handle, id);
                BitSet vanished = (BitSet) known.clone();
                vanished.andNot(found);
                known.or(found);
                events.println("R\t" + System.currentTimeMillis() + "\t" + id + "\t" + elapsedMs(startedAt) + "\t"
                        + found.cardinality() + (vanished.isEmpty() ? "" : "\tSUMIU " + ranges(vanished)));
                if (reopening) {
                    handle.close();
                    handle = null;
                }
            } catch (RuntimeException e) {
                events.println("E\t" + System.currentTimeMillis() + "\t" + id + "\t" + elapsedMs(startedAt) + "\t"
                        + describe(e));
                handle = null;
            }
            pause(2_000L);
        }
    }

    // ------------------------------------------------------------------ criação

    private void createLoop() {
        long periodMs = number("createPeriodMs", 1_000);
        int deleteEvery = number("deleteEvery", 0);
        for (int next = 0; !stopping; next++) {
            while (creationHeld && !stopping) {
                pause(20L);
            }
            int id = number("createFirstId", CREATED_FIRST_ID) + next;
            pendingCreations.incrementAndGet();
            Thread.ofVirtual().name("create-" + id).start(() -> {
                try {
                    createOne(id);
                } finally {
                    pendingCreations.decrementAndGet();
                }
            });
            if (deleteEvery > 0 && next >= 10 && next % deleteEvery == 0) {
                int old = id - 10;
                pendingCreations.incrementAndGet();
                Thread.ofVirtual().name("delete-" + old).start(() -> {
                    long startedAt = System.nanoTime();
                    try {
                        DeleteResult result = delete(client, old);
                        events.println("D\t" + System.currentTimeMillis() + "\t" + old + "\t" + elapsedMs(startedAt)
                                + "\t" + result.status() + " " + result.errorCode() + " " + result.message());
                        created.remove(old);
                    } catch (RuntimeException e) {
                        events.println("D\t" + System.currentTimeMillis() + "\t" + old + "\t" + elapsedMs(startedAt)
                                + "\t" + describe(e));
                        created.remove(old);
                    } finally {
                        pendingCreations.decrementAndGet();
                    }
                });
            }
            pause(periodMs);
        }
    }

    /** Cria a série, grava uma amostra e a confirma; mede a abertura separada da escrita. */
    private String createOne(int id) {
        long startedAtMs = System.currentTimeMillis();
        long startedAt = System.nanoTime();
        String opened = "ok";
        String written = "-";
        long openMs;
        try {
            NgrrdHandle handle = client.open(yaml, tags(id));
            openMs = elapsedMs(startedAt);
            Series one = new Series(id, 0L, "created");
            one.handle = handle;
            one.accepted = 1;
            try {
                handle.write("in_octets", sample(id, 0));
                handle.flush();
                one.confirmed = 1;
                written = "ok";
            } catch (RuntimeException e) {
                one.pendingSince.addLast(startedAtMs);
                written = describe(e);
            }
            created.put(id, one);
        } catch (RuntimeException e) {
            openMs = elapsedMs(startedAt);
            opened = describe(e);
        }
        String line = startedAtMs + "\t" + id + "\t" + openMs + "\t" + (elapsedMs(startedAt) - openMs) + "\t" + opened
                + "\t" + written;
        events.println("N\t" + line);
        return line.replace('\t', ' ');
    }

    private static DeleteResult delete(NgrrdClusterClient client, int id) {
        return client.deleteSeries(key(id), new DeletePrecondition(System.currentTimeMillis() + 3_600_000L));
    }

    // ------------------------------------------------------------------ administração e conferência

    private String status() {
        AdminStatusResponse status = client.clusterStatus();
        StringBuilder text = new StringBuilder("STATUS leader=" + status.leaderNodeId() + " inFlight="
                + status.migrationsInFlight());
        status.nodes().forEach(view -> text.append(' ').append(view.status().nodeId()).append('=')
                .append(view.status().state()).append(':')
                .append(status.seriesCountByNode().getOrDefault(view.status().nodeId(), 0L)).append(':')
                .append(view.reachable()));
        return text.toString();
    }

    private String verify(Path ids, Path answer) throws Exception {
        List<String> lines = new ArrayList<>();
        inParallel(Files.readAllLines(ids), line -> {
            int id = Integer.parseInt(line);
            String found = readFinal(id);
            // Um cliente recém-criado pode ter o catálogo atrasado: insiste, e cada recusa fica registrada.
            for (int attempt = 1; attempt < 4 && found.startsWith("VE"); attempt++) {
                synchronized (lines) {
                    lines.add(found.replaceFirst("VE", "VR"));
                }
                pause(3_000L);
                found = readFinal(id);
            }
            synchronized (lines) {
                lines.add(found);
            }
        });
        Files.write(answer, lines);
        return "VERIFIED " + lines.size();
    }

    /**
     * Abre todas as séries assim que conecta, até três vezes cada uma. Uma linha {@code P} por tentativa: o dono que a
     * réplica local do catálogo mostrava logo antes e logo depois, a duração e o desfecho.
     */
    private void openAtOnce() throws Exception {
        boolean create = settings.getProperty("create").equals("true");
        CatalogService catalog = localCatalog();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String line : Files.readAllLines(Path.of(settings.getProperty("ids")))) {
                int id = Integer.parseInt(line);
                executor.submit(() -> {
                    boolean opened = false;
                    for (int attempt = 1; attempt <= 3 && !opened; attempt++) {
                        String before = localOwner(catalog, id);
                        long startedAt = System.nanoTime();
                        String outcome;
                        try {
                            client.open(yaml, tags(id), Ngrrd.OpenOptions.defaults().withCreateIfMissing(create));
                            outcome = "ok";
                            opened = true;
                        } catch (RuntimeException e) {
                            outcome = describe(e);
                        }
                        event("P", id, attempt, before + "\t" + localOwner(catalog, id) + "\t" + elapsedMs(startedAt) + "\t" + outcome);
                    }
                });
            }
        }
    }

    private static String localOwner(CatalogService catalog, int id) {
        return catalog.placementLocal(key(id)).map(placement -> placement.ownerNodeId() + "/" + placement.state()).orElse("ausente");
    }

    /** A réplica que o cliente consulta antes de perguntar ao líder; por reflexão, porque ele não a expõe. */
    private CatalogService localCatalog() throws ReflectiveOperationException {
        Field resolver = client.getClass().getDeclaredField("resolver");
        resolver.setAccessible(true);
        Field catalog = resolver.getType().getDeclaredField("catalog");
        catalog.setAccessible(true);
        return (CatalogService) catalog.get(resolver.get(client));
    }

    private String holdCreation() {
        creationHeld = true;
        long startedAt = System.nanoTime();
        pause(100L);
        while (pendingCreations.get() > 0 && elapsedMs(startedAt) < 60_000L) {
            pause(50L);
        }
        return "OK pendentes=" + pendingCreations.get();
    }

    /** Escreve o índice 1 pelo handle com que a série foi criada, sem reabrir nada. */
    private String writeHeld(int id) {
        Series one = created.get(id);
        if (one == null) {
            return "sem handle";
        }
        try {
            one.handle.write("in_octets", sample(id, 1));
            one.handle.flush();
            return "gravou o índice 1; lê [" + ranges(readIndexes(one.handle, id)) + "]";
        } catch (RuntimeException e) {
            return describe(e);
        }
    }

    /**
     * Escreve uma amostra por segundo em cada série, pelo handle da criação, durante {@code seconds}, e no fim pede a
     * confirmação. Devolve, por série, as escritas aceitas e recusadas, com o erro, e o desfecho da confirmação.
     */
    private String keepWriting(String ids, int seconds) throws Exception {
        long failedBefore = client.metrics().samplesFailed();
        Map<Integer, String> outcomes = new ConcurrentHashMap<>();
        List<Thread> threads = new ArrayList<>();
        for (String text : ids.split(",")) {
            int id = Integer.parseInt(text);
            Series one = created.get(id);
            threads.add(Thread.ofVirtual().name("follow-" + id).start(() -> {
                Map<String, Integer> refused = new TreeMap<>();
                int acceptedBefore = one.accepted;
                long slowestMs = 0L;
                for (int i = 0; i < seconds; i++) {
                    long startedAt = System.nanoTime();
                    try {
                        one.handle.write("in_octets", sample(id, one.accepted));
                        one.accepted++;
                    } catch (RuntimeException e) {
                        refused.merge(describe(e).replaceAll("\\d+", "#"), 1, Integer::sum);
                    }
                    slowestMs = Math.max(slowestMs, elapsedMs(startedAt));
                    pause(1_000L);
                }
                long startedAt = System.nanoTime();
                String flushed = "confirmou";
                try {
                    one.handle.flush();
                    one.confirmed = one.accepted;
                } catch (RuntimeException e) {
                    flushed = describe(e);
                }
                outcomes.put(id, "{aceitas=" + (one.accepted - acceptedBefore) + " recusadas=" + refused + " escrita mais lenta="
                        + slowestMs + " ms flush=" + flushed + " em " + elapsedMs(startedAt) + " ms}");
            }));
        }
        for (Thread thread : threads) {
            thread.join();
        }
        return "amostras descartadas pelo cliente=" + (client.metrics().samplesFailed() - failedBefore) + " " + new TreeMap<>(outcomes);
    }

    /** Deixa uma escrita sem espera em cada série removida e, 1 s depois, mede quanto cada sadia leva para confirmar a dela. */
    private String writeBesideRemoved(String removed, String healthy) throws Exception {
        for (String id : removed.split(",")) {
            created.get(Integer.parseInt(id)).handle.write("in_octets", sample(Integer.parseInt(id), 1));
        }
        pause(1_000L);
        long reopening = Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().getName().startsWith("ngrrd-write-reopen-"))
                .filter(entry -> List.of(entry.getValue()).stream().anyMatch(frame -> frame.getMethodName().equals("reopen"))).count();
        Map<Integer, String> waits = new ConcurrentHashMap<>();
        inParallel(List.of(healthy.split(",")), text -> {
            int id = Integer.parseInt(text);
            long startedAt = System.nanoTime();
            String outcome = "ok";
            try {
                created.get(id).handle.write("in_octets", sample(id, 1));
                created.get(id).handle.flush();
            } catch (RuntimeException e) {
                outcome = describe(e);
            }
            waits.put(id, elapsedMs(startedAt) + " ms " + outcome);
        });
        return "reabrindo=" + reopening + " esperas das sadias=" + new TreeMap<>(waits);
    }

    private String readExisting(int id) {
        try {
            return "lê [" + ranges(readIndexes(client.open(yaml, tags(id),
                    Ngrrd.OpenOptions.defaults().withCreateIfMissing(false)), id)) + "]";
        } catch (RuntimeException e) {
            return describe(e);
        }
    }

    /** Abre com as opções padrão, lê o que há e grava o índice 2. */
    private String writeWithDefaultOpen(int id) {
        try {
            NgrrdHandle handle = client.open(yaml, tags(id));
            String before = ranges(readIndexes(handle, id));
            handle.write("in_octets", sample(id, 2));
            handle.flush();
            handle.checkpoint();
            return "abriu lendo [" + before + "], gravou o índice 2, lê [" + ranges(readIndexes(handle, id)) + "]";
        } catch (RuntimeException e) {
            return describe(e);
        }
    }

    private String readFinal(int id) {
        try {
            // Primeiro sem criar: abrir com as opções padrão esconderia uma série que sumiu do dono.
            readIndexes(client.open(yaml, tags(id), Ngrrd.OpenOptions.defaults().withCreateIfMissing(false)), id);
            NgrrdHandle handle = client.open(yaml, tags(id));
            handle.checkpoint();
            return "V\t" + id + "\t" + ranges(readIndexes(handle, id));
        } catch (RuntimeException e) {
            return "VE\t" + id + "\t" + describe(e);
        }
    }

    private static String metrics(NgrrdClusterClient client) {
        ClientMetricsSnapshot metrics = client.metrics();
        return "enfileiradas=" + metrics.samplesEnqueued() + " enviadas=" + metrics.samplesSent() + " falhas="
                + metrics.samplesFailed() + " retentativas=" + new TreeMap<>(metrics.retriesByStatus()) + " buffer="
                + new TreeMap<>(metrics.bufferedSamples()) + " ownerLookups=" + metrics.ownerLookups() + " ordem="
                + violations(client, "spillOrderViolations") + " teto=" + violations(client, "spillCeilingViolations")
                + " rpc=" + new TreeMap<>(metrics.rpcLatencyByCommand());
    }

    /** Violações do spill, por reflexão: -1 numa versão que não as conta. */
    private static long violations(NgrrdClusterClient client, String counter) {
        try {
            Field dispatcher = client.getClass().getDeclaredField("dispatcher");
            dispatcher.setAccessible(true);
            Object holder = dispatcher.get(client);
            Method method = holder.getClass().getDeclaredMethod(counter);
            method.setAccessible(true);
            return (long) method.invoke(holder);
        } catch (ReflectiveOperationException e) {
            return -1L;
        }
    }

    // ------------------------------------------------------------------ vazão

    /** Escreve o mais rápido que o buffer deixa, por algumas threads, e mede as amostras enviadas numa janela. */
    private void bench() throws Exception {
        int count = number("benchSeries", 32);
        int first = number("benchFirstId", 0);
        List<Series> targets = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            targets.add(new Series(first + i, 0L, FAST));
        }
        inParallel(targets, one -> one.handle = client.open(yaml, tags(one.id)));
        int threads = number("benchThreads", 4);
        for (int t = 0; t < threads; t++) {
            int offset = t;
            Thread.ofPlatform().daemon().name("bench-" + t).start(() -> {
                for (long tick = 0L; !stopping; tick++) {
                    for (int i = offset; i < count; i += threads) {
                        Series one = targets.get(i);
                        one.handle.write("in_octets", new Sample(BASE_TS + tick * 1_000L, tick));
                    }
                }
            });
        }
        pause(number("benchWarmupMs", 5_000));
        long sentBefore = client.metrics().samplesSent();
        long startedAt = System.nanoTime();
        pause(number("benchMs", 15_000));
        long sent = client.metrics().samplesSent() - sentBefore;
        long perSecond = sent * 1_000L / elapsedMs(startedAt);
        stopping = true;
        reply("BENCH " + perSecond + " " + metrics(client));
    }

    /** Muitos clientes no mesmo processo, cada um com muitas séries: a carga de consultas de dono ao líder. */
    private final class Storm {
        private final List<NgrrdClusterClient> members = new ArrayList<>();
        private final List<List<Series>> owned = new ArrayList<>();

        private void run() throws Exception {
            int clients = number("stormClients", 5);
            int each = number("stormSeries", 100);
            int first = number("stormFirstId", 100_000);
            members.add(client);
            for (int i = 1; i < clients; i++) {
                members.add(connect(settings.getProperty("id") + "-" + i, Path.of(settings.getProperty("dataDir") + "-" + i)));
            }
            long startedAt = System.nanoTime();
            for (int i = 0; i < clients; i++) {
                List<Series> mine = new ArrayList<>();
                for (int s = 0; s < each; s++) {
                    mine.add(new Series(first + i * each + s, 0L, QUIET));
                }
                owned.add(mine);
                NgrrdClusterClient member = members.get(i);
                inParallel(mine, one -> one.handle = member.open(yaml, tags(one.id)));
                pulse(i);
                member.flushAll();
            }
            reply("PREPARED " + clients * each + " ms=" + elapsedMs(startedAt));
            BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            for (String line = commands.readLine(); line != null; line = commands.readLine()) {
                String[] parts = line.split(" ");
                switch (parts[0]) {
                    case "pulse" -> {
                        for (int i = 0; i < members.size(); i++) {
                            pulse(i);
                        }
                        reply("OK");
                    }
                    case "await" -> reply(awaitDrained(Integer.parseInt(parts[1]) * 1_000L));
                    case "metrics" -> {
                        members.forEach(member -> events.println("METRICS\t" + System.currentTimeMillis() + "\t" + metrics(member)));
                        reply("OK pendentes=" + pending());
                    }
                    case "stop" -> {
                        members.forEach(member -> events.println("METRICS\t" + System.currentTimeMillis() + "\t" + metrics(member)));
                        for (NgrrdClusterClient member : members) {
                            member.close();
                        }
                        reply("STOPPED");
                        System.exit(0);
                    }
                    default -> throw new IllegalArgumentException(line);
                }
            }
        }

        private void pulse(int member) {
            for (Series one : owned.get(member)) {
                one.handle.write("in_octets", sample(one.id, one.accepted));
                one.accepted++;
            }
        }

        private long pending() {
            return members.stream().map(NgrrdClusterClient::metrics)
                    .mapToLong(metrics -> metrics.samplesEnqueued() - metrics.samplesSent() - metrics.samplesFailed()).sum();
        }

        private String awaitDrained(long timeoutMs) {
            long startedAt = System.nanoTime();
            while (pending() > 0L && elapsedMs(startedAt) < timeoutMs) {
                pause(20L);
            }
            return "AWAIT pendentes=" + pending() + " ms=" + elapsedMs(startedAt);
        }
    }

    // ------------------------------------------------------------------ apoio

    static String key(int id) {
        return "device:ds" + id + "/iface:eth0";
    }

    static int idOf(String key) {
        return Integer.parseInt(key.replaceFirst(".*device:ds(\\d+)/.*", "$1"));
    }

    private static Map<String, String> tags(int id) {
        return Map.of("deviceId", "ds" + id, "interfaceId", "eth0", "region", "r", "vendor", "x", "role", "core");
    }

    private static Sample sample(int id, int index) {
        return new Sample(BASE_TS + index * STEP_MS, (double) id * SERIES_FACTOR + index);
    }

    private static BitSet readIndexes(NgrrdHandle handle, int id) {
        BitSet indexes = new BitSet();
        for (DataPoint point : handle.read("in_bps", new ViewQuery(Duration.ofMillis(WINDOW_STEPS * STEP_MS),
                (int) (STEP_MS / 1_000L), ConsolidationFunction.AVERAGE, 2 * WINDOW_STEPS),
                BASE_TS + WINDOW_STEPS * STEP_MS).points()) {
            if (Double.isNaN(point.value())) {
                continue;
            }
            double index = point.value() - (double) id * SERIES_FACTOR;
            if (index < 0 || index >= SERIES_FACTOR || index != Math.rint(index)) {
                throw new IllegalStateException("valor que nenhuma amostra da série " + id + " tem: " + point);
            }
            indexes.set((int) index);
        }
        return indexes;
    }

    static String ranges(BitSet bits) {
        List<String> parts = new ArrayList<>();
        for (int from = bits.nextSetBit(0); from >= 0;) {
            int to = bits.nextClearBit(from) - 1;
            parts.add(from + "-" + to);
            from = bits.nextSetBit(to + 1);
        }
        return String.join(",", parts);
    }

    static BitSet fromRanges(String text) {
        BitSet bits = new BitSet();
        for (String part : text.isEmpty() ? new String[0] : text.split(",")) {
            String[] ends = part.split("-");
            bits.set(Integer.parseInt(ends[0]), Integer.parseInt(ends[1]) + 1);
        }
        return bits;
    }

    private static <T> void inParallel(List<T> items, java.util.function.Consumer<T> action) throws Exception {
        try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
            items.forEach(item -> futures.add(executor.submit(() -> action.accept(item))));
            for (java.util.concurrent.Future<?> future : futures) {
                future.get();
            }
        }
    }

    private int number(String name, int defaultValue) {
        return Integer.parseInt(settings.getProperty(name, String.valueOf(defaultValue)));
    }

    private void event(String type, int id, int index, String text) {
        events.println(type + "\t" + System.currentTimeMillis() + "\t" + id + "\t" + index + "\t" + text);
    }

    private static synchronized void reply(String text) {
        System.out.println(REPLY + text.replace('\n', ' '));
        System.out.flush();
    }

    private static String codeOf(Throwable failure) {
        return failure instanceof NgrrdClusterException e ? String.valueOf(e.code()) : failure.getClass().getSimpleName();
    }

    private static String describe(Throwable failure) {
        return codeOf(failure) + ": " + String.valueOf(failure.getMessage()).replaceAll("\\s+", " ");
    }

    private static long elapsedMs(long startedAtNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private record OpenMark(long id, long atMs) {
    }

    /** Os índices abaixo de {@code confirmed} foram confirmados, menos os de {@code uncertain}. */
    private static final class Series {
        private final int id;
        private final long periodMs;
        private final String group;
        private final Deque<Long> pendingSince = new ArrayDeque<>();
        private final BitSet uncertain = new BitSet();
        private final AtomicInteger refused = new AtomicInteger();
        private volatile NgrrdHandle handle;
        private volatile int accepted;
        private volatile int confirmed;
        private volatile long attemptSinceMs;

        private Series(int id, long periodMs, String group) {
            this.id = id;
            this.periodMs = periodMs;
            this.group = group;
        }
    }
}
