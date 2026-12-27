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

import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Cluster de processos do aceite: cada storage node ({@link AcceptanceNodeProcess}) e cada cliente
 * ({@link AcceptanceClientProcess}) roda na própria JVM, com a versão escolhida por classpath. Não é uma classe de teste.
 *
 * <p>Versões: {@value #TIP} é a árvore em teste. Qualquer outra é compilada das fontes em
 * {@code acceptance-versions/<versão>/<módulo>/src/main/java}, na raiz do repositório; essa pasta não é versionada.</p>
 */
final class AcceptanceCluster implements AutoCloseable {

    static final String TIP = "tip";
    private static final Path VERSIONS = Path.of("..", "acceptance-versions");
    private static final Path REPORT_FILE = Path.of("target/surefire-reports/acceptance-output.txt");
    /** A saída do contêiner: o surefire guarda a do teste num arquivo que se perde com ele. */
    private static final Path CONTAINER_OUTPUT = Path.of("/proc/1/fd/1");
    private static final int ARCHIVE_LINE = 3_600;
    private static final String LOG_FORMAT = "%1$tFT%1$tT.%1$tLZ %4$s: %5$s%6$s%n";
    private static final Pattern EPOCH = Pattern.compile("(?:epoch converged to|epoch changed:|New epoch:) (\\d+)");
    private static final Pattern CLIENT_NOISE = Pattern.compile("WARNING:|SEVERE:");

    private final Path home;
    private final String label;
    private final long startedAt = System.nanoTime();
    private final List<Node> nodes = new ArrayList<>();
    private final List<Client> clients = new CopyOnWriteArrayList<>();
    private final Map<String, String> nodeOptions = new TreeMap<>();
    private final Map<String, String> stuckProcesses = new ConcurrentSkipListMap<>();
    private volatile boolean closed;
    /** Prazo de um pedido, nos nós e nos clientes. */
    private long requestTimeoutMs = 5_000L;
    /** Vale para os processos abertos depois: registra os pedidos demorados do transporte de cada um. */
    private static volatile boolean recordRequests;
    private final boolean named;
    private Relay toNode;
    private Relay toClient;

    /** @param named usa nomes de máquina, resolvidos por processo, para pôr um repassador entre dois deles */
    AcceptanceCluster(Path home, String label, boolean named) throws IOException {
        this.home = Files.createDirectories(home);
        this.label = label;
        this.named = named;
    }

    void nodeOption(String name, String value) {
        nodeOptions.put(name, value);
    }

    List<Node> nodes() {
        return nodes;
    }

    Path home() {
        return home;
    }

    Node node(String nodeId) {
        return nodes.stream().filter(node -> node.nodeId.equals(nodeId)).findFirst().orElseThrow();
    }

    List<Client> clients() {
        return clients;
    }

    /** O primeiro nó da lista tem a maior prioridade de liderança. */
    void startNodes(int[] ports, String version) throws Exception {
        for (int i = 0; i < ports.length; i++) {
            nodes.add(new Node(i, ports, version));
        }
        for (Node node : nodes) {
            node.launch();
        }
        for (Node node : nodes) {
            node.awaitStarted(0L);
        }
    }

    Client startClient(String id, String version, Map<String, String> settings) throws Exception {
        Client client = launchClient(id, version, settings);
        String answer = client.await(1_200_000L);
        if (!answer.equals("READY")) {
            throw new AssertionError(id + " não subiu: " + answer);
        }
        return client;
    }

    /** Antes de subir os nós e os clientes. */
    void recordRequests(boolean enabled) {
        recordRequests = enabled;
    }

    void requestTimeoutMs(long millis) {
        requestTimeoutMs = millis;
    }

    Client launchClient(String id, String version, Map<String, String> settings) throws Exception {
        Map<String, String> all = new TreeMap<>(settings);
        all.putIfAbsent("requestTimeoutMs", String.valueOf(requestTimeoutMs));
        Client client = new Client(id, version, all);
        clients.add(client);
        return client;
    }

    /** Sobe todos os nós, que têm de estar parados, sobre uma cópia nova dos discos originais. */
    void restartOnCopy(String name) throws Exception {
        for (Node node : nodes) {
            node.useCopy(name);
        }
        long[] before = nodes.stream().mapToLong(node -> node.count(AcceptanceNodeProcess.STARTED)).toArray();
        for (Node node : nodes) {
            node.launch();
        }
        for (int i = 0; i < before.length; i++) {
            nodes.get(i).awaitStarted(before[i]);
        }
    }

    /** Pilhas de um processo aberto por este harness, em JSON, com as threads virtuais. */
    private void dumpStacks(String name, Process process) {
        try {
            Path stacks = Files.createDirectories(home.resolve("stacks"));
            String prefix = name + "-" + System.currentTimeMillis();
            jcmd(process, stacks.resolve(prefix + "-jcmd.log"), "Thread.dump_to_file", "-format=json", stacks.resolve(prefix + ".json").toString());
        } catch (IOException e) {
            report("pilhas de " + name + " não saíram: " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Prova de um processo preso, ao lado de um sadio da mesma rodada: três amostras em JSON a cada 5 s, e duas de
     * {@code Thread.print} com 10 s entre elas, com o que cada comando demorou e onde estava a thread do coordenador.
     */
    private void captureStuck(String name, Process process) {
        Map<String, Process> compared = new LinkedHashMap<>(Map.of(name, process));
        Stream<Map.Entry<String, Process>> others = name.startsWith("storage-")
                ? nodes.stream().filter(Node::isRunning).map(node -> Map.entry(node.nodeId, node.process))
                : clients.stream().filter(client -> client.process.isAlive()).map(client -> Map.entry(client.id, client.process));
        others.filter(entry -> !entry.getKey().equals(name) && !stuckProcesses.containsKey(entry.getKey()))
                .findFirst().ifPresent(entry -> compared.put(entry.getKey(), entry.getValue()));
        try {
            Path stacks = Files.createDirectories(home.resolve("stacks"));
            for (int sample = 0; sample < 3; sample++) {
                if (sample > 0) {
                    Thread.sleep(5_000L);
                }
                dumpStacks(name, process);
                if (sample == 1) {
                    continue;
                }
                for (Map.Entry<String, Process> one : compared.entrySet()) {
                    Path output = stacks.resolve(one.getKey() + "-" + System.currentTimeMillis() + "-print.txt");
                    long startedAt = System.nanoTime();
                    boolean ended = jcmd(one.getValue(), output, "Thread.print", "-l");
                    long tookMs = elapsedMs(startedAt);
                    String text = Files.readString(output, StandardCharsets.ISO_8859_1);
                    int from = text.indexOf("\"ngrid-coordinator");
                    String coordinator = from < 0 ? "thread ngrid-coordinator ausente" : text.substring(from).split("\n\s*\n", 2)[0].lines()
                            .skip(1).limit(14).map(String::trim).collect(Collectors.joining(" | "));
                    report("PILHA " + (one.getKey().equals(name) ? "do preso " : "do sadio ") + one.getKey() + " amostra=" + (sample / 2 + 1)
                            + " Thread.print em ms=" + tookMs + (ended ? "" : " (não terminou)") + ": " + coordinator);
                }
            }
        } catch (IOException e) {
            report("pilhas de " + name + " não saíram: " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean jcmd(Process process, Path output, String... arguments) throws IOException, InterruptedException {
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                String.valueOf(process.pid())));
        command.addAll(List.of(arguments));
        Process running = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        boolean ended = running.waitFor(20, TimeUnit.SECONDS);
        if (!ended) {
            running.destroyForcibly();
        }
        return ended;
    }

    /**
     * Acompanha, em todo processo aberto por este harness, o líder visto e o último termo de liderança adotado. Quem destoa
     * por mais de 30 s tem as pilhas guardadas uma vez. O termo pega quem já registrou o líder novo e parou de acompanhar.
     */
    void watchLeaderViews() {
        Thread.ofPlatform().daemon().name("leader-views").start(() -> {
            Map<String, Long> behindSince = new TreeMap<>();
            while (!closed) {
                pause(2_000L);
                try {
                    checkLeaderViews(behindSince);
                } catch (UncheckedIOException e) {
                    report("líder visto pelos processos não saiu: " + e);
                }
            }
        });
    }

    private void checkLeaderViews(Map<String, Long> behindSince) {
        Map<String, String> views = new TreeMap<>();
        Map<String, Process> processes = new TreeMap<>();
        Map<String, Long> epochs = new TreeMap<>();
        for (Client client : clients) {
            if (client.process.isAlive()) {
                views.put(client.id, client.leaderView()[0]);
                processes.put(client.id, client.process);
                epochs.put(client.id, lastEpoch(client.log));
            }
        }
        for (Node node : nodes) {
            if (node.isRunning()) {
                processes.put(node.nodeId, node.process);
                epochs.put(node.nodeId, lastEpoch(node.log));
            }
        }
        String majority = views.values().stream().collect(Collectors.groupingBy(view -> view, Collectors.counting()))
                .entrySet().stream().filter(entry -> entry.getValue() * 2 > views.size()).map(Map.Entry::getKey)
                .findFirst().orElse("null");
        long newest = epochs.values().stream().mapToLong(Long::longValue).max().orElse(0L);
        Map<String, String> behind = new TreeMap<>();
        views.forEach((name, view) -> {
            if (!majority.equals("null") && !view.equals(majority)) {
                behind.put(name, "vê " + view + " e a maioria vê " + majority);
            }
        });
        epochs.forEach((name, epoch) -> {
            if (epoch < newest) {
                behind.merge(name, "parou no termo " + epoch + " e os outros estão no " + newest, (first, second) -> first + "; " + second);
            }
        });
        behindSince.keySet().retainAll(behind.keySet());
        behind.forEach((name, reason) -> {
            long since = behindSince.computeIfAbsent(name, ignored -> System.currentTimeMillis());
            if (System.currentTimeMillis() - since > 30_000L && stuckProcesses.putIfAbsent(name, reason) == null) {
                report("PROCESSO PRESO " + name + " há mais de 30 s: " + reason);
                captureStuck(name, processes.get(name));
            }
        });
    }

    /** Processos que passaram mais de 30 s vendo outro líder, ou um termo de liderança velho, e o que se viu neles. */
    Map<String, String> stuckProcesses() {
        return stuckProcesses;
    }

    Map<String, Long> epochs() {
        return nodes.stream().collect(Collectors.toMap(node -> node.nodeId, node -> lastEpoch(node.log), (first, second) -> first, TreeMap::new));
    }

    private static long lastEpoch(Path log) {
        try (Stream<String> lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
            return lines.map(EPOCH::matcher).filter(Matcher::find).mapToLong(found -> Long.parseLong(found.group(1)))
                    .reduce(0L, (first, last) -> last);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** O ngrrd-admin de verdade, num processo da versão pedida. */
    String adminCli(String version, String... arguments) throws Exception {
        List<String> command = java("256m", version, null);
        command.addAll(List.of("dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli", "--seed", nodes.get(0).address()));
        command.addAll(List.of(arguments));
        Path output = Files.createTempFile(home, "admin-cli-", ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        boolean ended = process.waitFor(120, TimeUnit.SECONDS);
        if (!ended) {
            process.destroyForcibly().waitFor();
        }
        return (ended ? "saída=" + process.exitValue() : "não terminou em 120 s") + " " + Files.readAllLines(output).stream()
                .filter(line -> !line.matches("^\\d{4}-.*")).collect(Collectors.joining(" / "));
    }

    // ------------------------------------------------------------------ rede entre um cliente e um nó

    /** Põe um repassador entre o cliente e o nó, nos dois sentidos de conexão. Antes de subir os dois. */
    void isolate(String clientId, int clientPort, int nodeIndex, int[] ports) throws IOException {
        toNode = new Relay("127.0.0.2", ports[nodeIndex]);
        toClient = new Relay("127.0.0.3", clientPort);
    }

    Relay toNode() {
        return toNode;
    }

    Relay toClient() {
        return toClient;
    }

    private Path hostsFile(String process, String overridden, String address) throws IOException {
        StringBuilder text = new StringBuilder("127.0.0.1 localhost\n127.0.0.1 "
                + java.net.InetAddress.getLocalHost().getHostName() + "\n");
        for (String name : List.of("storage-1", "storage-2", "storage-3", "storage-4", "isolated")) {
            text.append(name.equals(overridden) ? address : "127.0.0.1").append(' ').append(name).append(".test\n");
        }
        return Files.writeString(home.resolve(process + ".hosts"), text);
    }

    // ------------------------------------------------------------------ catálogo e arquivos dos nós

    /** A cópia do catálogo de cada nó no ar, com as séries do volume dele. */
    Map<String, Dump> dumps() throws IOException {
        Map<String, Dump> dumps = new TreeMap<>();
        for (Node node : nodes) {
            if (node.isRunning()) {
                dumps.put(node.nodeId, node.dump());
            }
        }
        return dumps;
    }

    record Placement(String owner, String state, String target, boolean deletion) {
        @Override
        public String toString() {
            return owner + "/" + state + (target.equals("null") ? "" : "->" + target) + (deletion ? "/exclusão" : "");
        }
    }

    record Dump(Map<Integer, Placement> placements, Set<Integer> files, Map<String, String> nodeStates) {
        long ownedBy(String nodeId) {
            return placements.values().stream().filter(placement -> placement.owner.equals(nodeId)).count();
        }
    }

    // ------------------------------------------------------------------ versões

    /** Classpath do processo filho: as classes da versão, as de teste e as dependências externas. */
    static synchronized String classpath(String version) {
        String current = System.getProperty("java.class.path");
        // Com as fontes da ponta também ali, as versões saem do mesmo compilador e os resumos das classes se comparam.
        if (version.equals(TIP) && !Files.exists(VERSIONS.resolve(TIP))) {
            return current;
        }
        List<String> external = Arrays.stream(current.split(File.pathSeparator))
                .filter(entry -> !entry.contains("nishi-utils") || entry.endsWith("test-classes"))
                .filter(entry -> !entry.endsWith(File.separator + "target" + File.separator + "classes")).toList();
        if (external.size() < 3) {
            throw new AssertionError("classpath do teste não expandido: " + current);
        }
        return compiled(version, external) + File.pathSeparator + String.join(File.pathSeparator, external);
    }

    private static String compiled(String version, List<String> external) {
        Path output = Path.of("target", "acceptance-versions", version).toAbsolutePath();
        if (Files.exists(output)) {
            return output.toString();
        }
        Path sources = VERSIONS.resolve(version);
        try (Stream<Path> files = Files.walk(sources)) {
            List<Path> java = files.filter(file -> file.toString().endsWith(".java")
                    && file.toString().contains("src/main/java")
                    && !file.endsWith("module-info.java")).toList();
            JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
            Path partial = Files.createDirectories(Path.of(output + ".tmp"));
            StringWriter problems = new StringWriter();
            try (StandardJavaFileManager manager = compiler.getStandardFileManager(null, null, StandardCharsets.UTF_8)) {
                boolean compiled = compiler.getTask(problems, manager, null, List.of("-nowarn", "-proc:none", "-d",
                        partial.toString(), "-classpath", String.join(File.pathSeparator, external)), null,
                        manager.getJavaFileObjectsFromPaths(java)).call();
                if (!compiled || java.isEmpty()) {
                    throw new AssertionError("versão " + version + " não compilou: " + problems);
                }
            }
            Files.move(partial, output);
            return output.toString();
        } catch (IOException e) {
            throw new UncheckedIOException("faltam as fontes da versão " + version + " em " + sources, e);
        }
    }

    // ------------------------------------------------------------------ relato

    void report(String message) {
        String prefix = "ACEITE [" + label + " t=" + elapsedMs(startedAt) / 1_000L + "s] ";
        message.lines().forEach(line -> emit(prefix + line));
    }

    private static synchronized void emit(String line) {
        System.out.println(line);
        byte[] bytes = (line + "\n").getBytes(StandardCharsets.UTF_8);
        try {
            Files.createDirectories(REPORT_FILE.getParent());
            Files.write(REPORT_FILE, bytes, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            if (Files.isWritable(CONTAINER_OUTPUT)) {
                Files.write(CONTAINER_OUTPUT, bytes, StandardOpenOption.WRITE);
            }
        } catch (IOException e) {
            System.out.println("saída do contêiner indisponível: " + e);
        }
    }

    /** Manda os logs para a saída do contêiner, em base64: sem isso eles somem com ele. */
    void archive() throws IOException, InterruptedException {
        Path archive = home.resolveSibling(label + ".tgz");
        Process tar = new ProcessBuilder("tar", "-C", home.toString(), "--exclude=data-*", "--exclude=volume-*",
                "--exclude=client-data-*", "-czf", archive.toString(), ".").inheritIO().start();
        tar.waitFor();
        String text = Base64.getEncoder().encodeToString(Files.readAllBytes(archive));
        report("ARQUIVO bytes=" + Files.size(archive));
        for (int from = 0; from < text.length(); from += ARCHIVE_LINE) {
            emit("ACEITE_TGZ " + label + " " + text.substring(from, Math.min(text.length(), from + ARCHIVE_LINE)));
        }
    }

    /** Linhas de aviso e erro do cliente, agrupadas pelo texto sem números. */
    Map<String, Long> warnings(Client client) throws IOException {
        try (Stream<String> lines = Files.lines(client.log, StandardCharsets.UTF_8)) {
            return lines.filter(line -> CLIENT_NOISE.matcher(line).find())
                    .map(line -> line.replaceFirst("^\\S+ ", "").replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}", "ID")
                            .replaceAll("\\d+", "#"))
                    .map(line -> line.length() > 150 ? line.substring(0, 150) : line)
                    .collect(Collectors.groupingBy(line -> line, LinkedHashMap::new, Collectors.counting()));
        }
    }

    @Override
    public void close() {
        closed = true;
        clients.forEach(Client::kill);
        nodes.forEach(Node::kill);
        for (Relay relay : new Relay[] {toNode, toClient}) {
            if (relay != null) {
                relay.close();
            }
        }
    }

    static long elapsedMs(long startedAtNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAtNanos);
    }

    static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    static boolean await(long timeoutMs, BooleanSupplier condition) {
        long startedAt = System.nanoTime();
        while (elapsedMs(startedAt) < timeoutMs) {
            if (condition.getAsBoolean()) {
                return true;
            }
            pause(20L);
        }
        return false;
    }

    static int[] freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                sockets.add(new ServerSocket(0));
            }
            return sockets.stream().mapToInt(ServerSocket::getLocalPort).toArray();
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
    }

    private static List<String> java(String heap, String version, Path hosts) {
        List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx" + heap, "-XX:+UseSerialGC", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8", "-Djava.util.logging.SimpleFormatter.format=" + LOG_FORMAT,
                "-D" + AcceptanceRequestLog.PROPERTY + "=" + recordRequests));
        if (hosts != null) {
            command.add("-Djdk.net.hosts.file=" + hosts);
        }
        command.addAll(List.of("-cp", classpath(version)));
        return command;
    }

    private static void signal(Process process, String name) {
        try {
            int exit = new ProcessBuilder("bash", "-c", "kill -" + name + " " + process.pid()).start().waitFor();
            if (exit != 0) {
                throw new AssertionError("kill -" + name + " falhou: " + exit);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // ------------------------------------------------------------------ processos

    final class Node {
        final String nodeId;
        private final int index;
        private final int[] ports;
        private final String version;
        private final Path config;
        private final Path log;
        private final Path directory;
        private Process process;
        private volatile boolean frozen;
        /** Vazio, ou o sufixo da cópia dos discos em que o nó roda. */
        private String copy = "";

        private Node(int index, int[] ports, String version) throws IOException {
            this.index = index;
            this.ports = ports;
            this.version = version;
            this.nodeId = "storage-" + (index + 1);
            this.config = home.resolve(nodeId + ".yaml");
            this.log = Files.createFile(home.resolve(nodeId + ".log"));
            this.directory = Files.createDirectories(home.resolve(nodeId));
        }

        private String host(int of) {
            return named ? "storage-" + (of + 1) + ".test" : "127.0.0.1";
        }

        String address() {
            return host(index) + ":" + ports[index];
        }

        private void writeConfig() throws IOException {
            String peers = java.util.stream.IntStream.range(0, ports.length).filter(i -> i != index)
                    .mapToObj(i -> "\"" + host(i) + ":" + ports[i] + "\"").collect(Collectors.joining(", "));
            Files.writeString(config, """
                    node:
                      id: %s
                      host: %s
                      port: %d
                      priority: %d
                      dataDir: %s
                      peers: [%s]
                    ngrrd:
                      volume:
                        dir: %s
                        name: acceptance
                        shardCount: 2
                        segmentBytes: 16777216
                        initialShardCapacityBytes: 16777216
                        writeMode: mmap
                      statusReportInterval: 2s
                      requestTimeout: %dms
                      rebalance:
                        enabled: true
                        interval: 5s
                        minDelta: 1000
                        maxMovesPerCycle: %s
                        maxConcurrentMigrations: %s
                        migrationTimeout: 60s
                        maxBytesPerSecond: %s
                      reconcile:
                        interval: 60s
                        orphanGrace: 1800s
                    """.formatted(nodeId, host(index), ports[index], 100 - index * 40, dataDir(), peers, volumeDir(),
                    requestTimeoutMs,
                    nodeOptions.getOrDefault("maxMovesPerCycle", "8"),
                    nodeOptions.getOrDefault("maxConcurrentMigrations", "4"),
                    nodeOptions.getOrDefault("maxBytesPerSecond", "1048576")));
        }

        /** Pilhas de todas as threads, virtuais inclusive, num arquivo com o instante no nome. */
        void captureStacks() {
            dumpStacks(nodeId, process);
        }

        Path dataDir() {
            return home.resolve("data-" + nodeId + copy);
        }

        Path volumeDir() {
            return home.resolve("volume-" + nodeId + copy);
        }

        void start() throws Exception {
            long before = count(AcceptanceNodeProcess.STARTED);
            launch();
            awaitStarted(before);
        }

        private void launch() throws IOException {
            writeConfig();
            Files.deleteIfExists(directory.resolve(AcceptanceNodeProcess.REQUEST));
            List<String> command = java(nodeOptions.getOrDefault("heap", "768m"), version, !named ? null
                    : hostsFile(nodeId, toClient != null && index == ports.length - 1 ? "isolated" : "", "127.0.0.3"));
            command.addAll(List.of(AcceptanceNodeProcess.class.getName(), config.toString(), directory.toString()));
            process = new ProcessBuilder(command).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
            frozen = false;
            report(nodeId + " iniciado, versão " + version + ", pid=" + process.pid());
        }

        private void awaitStarted(long before) {
            if (!await(120_000L, () -> count(AcceptanceNodeProcess.STARTED) > before || !process.isAlive())
                    || !process.isAlive()) {
                throw new AssertionError(nodeId + " não subiu; ver " + log);
            }
            report(nodeId + " " + lines(AcceptanceNodeProcess.CORE).getLast());
        }

        boolean isRunning() {
            return process != null && process.isAlive() && !frozen;
        }

        void freeze() {
            signal(process, "STOP");
            frozen = true;
            report("SIGSTOP em " + nodeId);
        }

        void resume() {
            signal(process, "CONT");
            frozen = false;
            report("SIGCONT em " + nodeId);
        }

        /** Nó lento: parado {@code stoppedMs} e andando {@code runningMs}, em ciclos, por {@code durationMs}. */
        void slowDown(long stoppedMs, long runningMs, long durationMs) {
            report(nodeId + " lento por " + durationMs + " ms: " + stoppedMs + " parado, " + runningMs + " andando");
            long startedAt = System.nanoTime();
            while (elapsedMs(startedAt) < durationMs) {
                signal(process, "STOP");
                pause(stoppedMs);
                signal(process, "CONT");
                pause(runningMs);
            }
            report(nodeId + " volta à velocidade normal");
        }

        void terminate() throws InterruptedException {
            long startedAt = System.nanoTime();
            process.destroy();
            if (!process.waitFor(120, TimeUnit.SECONDS)) {
                captureStuck(nodeId, process);
                process.destroyForcibly().waitFor();
                throw new AssertionError(nodeId + " não parou com SIGTERM em 120 s");
            }
            report("SIGTERM em " + nodeId + ": parado em ms=" + elapsedMs(startedAt));
        }

        void kill() {
            if (process == null || !process.isAlive()) {
                return;
            }
            process.destroyForcibly().onExit().join();
            frozen = false;
            report("SIGKILL em " + nodeId);
        }

        Dump dump() throws IOException {
            return dump(List.of());
        }

        /** Aplica {@code plantings} ({@link AcceptanceNodeProcess}) e devolve o catálogo depois delas. */
        Dump dump(List<String> plantings) throws IOException {
            String token = UUID.randomUUID().toString();
            List<String> lines = new ArrayList<>(List.of(token));
            lines.addAll(plantings);
            Path partial = Files.write(directory.resolve("request.tmp"), lines);
            Files.move(partial, directory.resolve(AcceptanceNodeProcess.REQUEST), StandardCopyOption.ATOMIC_MOVE);
            Path answer = directory.resolve(token);
            if (!await(30_000L, () -> Files.exists(answer))) {
                throw new AssertionError(nodeId + " não devolveu o catálogo");
            }
            Map<Integer, Placement> placements = new TreeMap<>();
            Set<Integer> files = new TreeSet<>();
            Map<String, String> states = new TreeMap<>();
            for (String line : Files.readAllLines(answer)) {
                String[] parts = line.split("\t");
                switch (parts[0]) {
                    case AcceptanceNodeProcess.PLACEMENT -> placements.put(AcceptanceClientProcess.idOf(parts[1]),
                            new Placement(parts[2], parts[3], parts[4], Boolean.parseBoolean(parts[6])));
                    case AcceptanceNodeProcess.FILE -> files.add(AcceptanceClientProcess.idOf(parts[1]));
                    case AcceptanceNodeProcess.NODE -> states.put(parts[1], parts[2]);
                    default -> throw new IllegalStateException(line);
                }
            }
            Files.delete(answer);
            return new Dump(placements, files, states);
        }

        List<String> lines(String marker) {
            try (Stream<String> lines = Files.lines(log, StandardCharsets.UTF_8)) {
                return lines.filter(line -> line.contains(marker)).toList();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** Cópia, com o nó parado, dos registros do catálogo em disco. */
        void copyCatalogRecords(String name) throws IOException {
            Path output = Files.createDirectories(home.resolve("server").resolve(name));
            List<Path> records = catalogRecords();
            for (Path file : records) {
                Files.copy(file, output.resolve(file.getParent().getFileName() + "-" + file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
            }
            report("REGISTRO DO SERVIDOR copiado em " + name + ": arquivos=" + records.size());
        }

        /**
         * Guarda os registros do catálogo deste nó mesmo que ele os compacte ou apague: um segundo nome para o mesmo arquivo,
         * renovado a cada 20 ms, enquanto o caso durar.
         */
        void keepCatalogRecords() {
            Thread.ofPlatform().daemon().name("records-" + nodeId).start(() -> {
                try {
                    Path output = Files.createDirectories(home.resolve("server").resolve(nodeId));
                    while (!closed) {
                        for (Path file : catalogRecords()) {
                            keep(file, output);
                        }
                        pause(20L);
                    }
                } catch (IOException | UncheckedIOException e) {
                    report("REGISTRO DO SERVIDOR de " + nodeId + " parou: " + e);
                }
            });
        }

        private static void keep(Path file, Path output) throws IOException {
            try {
                Path kept = output.resolve(file.getParent().getFileName() + "-" + Files.getAttribute(file, "unix:ino"));
                if (!Files.exists(kept)) {
                    Files.createLink(kept, file);
                }
            } catch (NoSuchFileException | FileAlreadyExistsException e) {
                // Compactado entre a listagem e a cópia, ou já guardado.
            }
        }

        /** O WAL do mapa e o histórico de replicação do catálogo. */
        private List<Path> catalogRecords() throws IOException {
            List<Path> records = new ArrayList<>();
            Files.walkFileTree(dataDir(), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    String name = file.getFileName().toString();
                    if (file.getParent().getFileName().toString().contains("catalog")
                            && (name.startsWith("wal.log") || name.startsWith("seg-") && file.toString().contains("resend-log"))) {
                        records.add(file);
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException e) {
                    return FileVisitResult.CONTINUE;
                }
            });
            return records;
        }

        /** Com o nó parado: copia os discos originais e passa a rodar na cópia. Os originais ficam como estavam. */
        private void useCopy(String name) throws IOException, InterruptedException {
            copy = "";
            List<Path> originals = List.of(dataDir(), volumeDir());
            copy = "-" + name;
            for (Path original : originals) {
                Path target = original.resolveSibling(original.getFileName() + copy);
                if (new ProcessBuilder("cp", "-a", original.toString(), target.toString()).inheritIO().start().waitFor() != 0) {
                    throw new IOException("a cópia de " + original + " falhou");
                }
            }
        }

        /** Se algum arquivo de dados deste nó cita {@code text}. Serve com o processo parado: lê também o que está só no cache. */
        boolean dataMentions(String text) throws IOException, InterruptedException {
            return new ProcessBuilder("grep", "-rqaF", text, dataDir().toString()).start().waitFor() == 0;
        }

        Path log() {
            return log;
        }

        long count(String marker) {
            try (Stream<String> lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
                return lines.filter(line -> line.contains(marker)).count();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    final class Client {
        final String id;
        final String version;
        final Path events;
        final Path result;
        private final Path log;
        private final Process process;
        private final BlockingQueue<String> answers = new LinkedBlockingQueue<>();

        private Client(String id, String version, Map<String, String> settings) throws IOException {
            this.id = id;
            this.version = version;
            this.events = home.resolve(id + ".events");
            this.result = home.resolve(id + ".result");
            this.log = home.resolve(id + ".log");
            Properties properties = new Properties();
            properties.setProperty("id", id);
            properties.setProperty("peers", nodes.stream().map(Node::address).collect(Collectors.joining(",")));
            properties.setProperty("dataDir", home.resolve("client-data-" + id).toString());
            properties.setProperty("events", events.toString());
            properties.setProperty("result", result.toString());
            properties.setProperty("definition", home.resolve("definition.yaml").toString());
            boolean isolated = settings.containsKey("isolated");
            if (named) {
                properties.setProperty("host", isolated ? "isolated.test" : "localhost");
            }
            properties.putAll(settings);
            Path file = home.resolve(id + ".properties");
            try (var writer = Files.newBufferedWriter(file)) {
                properties.store(writer, null);
            }
            List<String> command = java(settings.getOrDefault("heap", "384m"), version, !named ? null
                    : hostsFile(id, isolated ? nodes.get(nodes.size() - 1).nodeId : "", "127.0.0.2"));
            command.addAll(List.of(AcceptanceClientProcess.class.getName(), file.toString()));
            process = new ProcessBuilder(command).redirectError(log.toFile()).start();
            Thread.ofPlatform().daemon().name("answers-" + id).start(this::readAnswers);
        }

        private void readAnswers() {
            try (BufferedReader reader = process.inputReader(StandardCharsets.UTF_8)) {
                for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                    if (line.startsWith(AcceptanceClientProcess.REPLY)) {
                        answers.add(line.substring(AcceptanceClientProcess.REPLY.length()));
                    }
                }
            } catch (IOException e) {
                // O processo saiu.
            }
            answers.add("FIM do processo");
        }

        void send(String command) {
            try {
                process.outputWriter(StandardCharsets.UTF_8).write(command + "\n");
                process.outputWriter(StandardCharsets.UTF_8).flush();
            } catch (IOException e) {
                throw new UncheckedIOException(id + " não recebe comandos", e);
            }
        }

        String await(long timeoutMs) {
            try {
                String answer = answers.poll(timeoutMs, TimeUnit.MILLISECONDS);
                if (answer == null) {
                    captureStuck(id, process);
                    throw new AssertionError(id + " não respondeu em " + timeoutMs + " ms");
                }
                return answer;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        String ask(String command) {
            send(command);
            return await(420_000L);
        }

        /** O líder que o cliente vê e a hora em que passou a vê-lo, pelo log dele. */
        private String[] leaderView() {
            try (Stream<String> lines = Files.lines(log, StandardCharsets.ISO_8859_1)) {
                return lines.filter(line -> line.contains("Leader view changed: ")).reduce((first, last) -> last)
                        .map(line -> new String[] {line.substring(line.lastIndexOf("-> ") + 3).trim(), line.substring(11, 23)})
                        .orElse(new String[] {"null", "-"});
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        /** Líder visto, hora da troca e última operação boa: confirmação, leitura ou criação. */
        String leaderSummary() throws IOException {
            String[] view = leaderView();
            long lastGoodAt = 0L;
            for (String line : Files.readAllLines(events)) {
                String[] parts = line.split("\t", -1);
                if (parts[0].equals("C") || parts[0].equals("R")) {
                    lastGoodAt = Math.max(lastGoodAt, Long.parseLong(parts[1]));
                } else if (parts[0].equals("N") && parts[5].equals("ok") && parts[6].equals("ok")) {
                    lastGoodAt = Math.max(lastGoodAt, Long.parseLong(parts[1]) + Long.parseLong(parts[3]) + Long.parseLong(parts[4]));
                }
            }
            return id + " líder=" + view[0] + " desde=" + view[1] + " termo=" + lastEpoch(log) + " última operação boa="
                    + (lastGoodAt == 0L ? "-" : java.time.Instant.ofEpochMilli(lastGoodAt).toString().substring(11, 23)
                    + " (há " + (System.currentTimeMillis() - lastGoodAt) + " ms)");
        }

        void kill() {
            process.destroyForcibly().onExit().join();
        }
    }

    /** Repassador TCP que pode ficar mudo (conexões abertas, nada passa) ou recusar. */
    static final class Relay {
        private final InetSocketAddress target;
        private final InetSocketAddress listening;
        private final Set<Socket> sockets = java.util.concurrent.ConcurrentHashMap.newKeySet();
        private volatile ServerSocket server;
        private volatile boolean muted;

        private Relay(String listenHost, int port) throws IOException {
            this.target = new InetSocketAddress("127.0.0.1", port);
            this.listening = new InetSocketAddress(listenHost, port);
            listen();
        }

        private void listen() throws IOException {
            ServerSocket opened = new ServerSocket();
            opened.setReuseAddress(true);
            opened.bind(listening, 100);
            server = opened;
            Thread.ofPlatform().daemon().name("relay-accept").start(() -> {
                while (!opened.isClosed()) {
                    try {
                        Socket inbound = opened.accept();
                        sockets.add(inbound);
                        Thread.ofPlatform().daemon().name("relay-connect").start(() -> connect(inbound));
                    } catch (IOException e) {
                        return;
                    }
                }
            });
        }

        void mute(boolean value) {
            muted = value;
        }

        void refuse() {
            close();
        }

        void accept() throws IOException {
            listen();
        }

        private void connect(Socket inbound) {
            Socket outbound = new Socket();
            sockets.add(outbound);
            try {
                holdWhileMuted();
                outbound.connect(target, 5_000);
                Thread.ofPlatform().daemon().name("relay-back").start(() -> pump(outbound, inbound));
                pump(inbound, outbound);
            } catch (IOException e) {
                closeBoth(inbound, outbound);
            }
        }

        private void pump(Socket from, Socket to) {
            byte[] buffer = new byte[65_536];
            try {
                for (int read = from.getInputStream().read(buffer); read >= 0; read = from.getInputStream().read(buffer)) {
                    holdWhileMuted();
                    to.getOutputStream().write(buffer, 0, read);
                }
            } catch (IOException e) {
                // O outro lado fechou.
            } finally {
                closeBoth(from, to);
            }
        }

        private void holdWhileMuted() {
            while (muted) {
                pause(20L);
            }
        }

        private void closeBoth(Socket... pair) {
            for (Socket socket : pair) {
                sockets.remove(socket);
                try {
                    socket.close();
                } catch (IOException e) {
                    // Já fechado.
                }
            }
        }

        private void close() {
            try {
                server.close();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            closeBoth(sockets.toArray(Socket[]::new));
        }
    }
}
