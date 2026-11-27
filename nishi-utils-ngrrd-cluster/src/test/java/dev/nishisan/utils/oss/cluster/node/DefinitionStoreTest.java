package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class DefinitionStoreTest {
    private static final Duration GRACE = Duration.ofHours(24);
    @TempDir Path base;
    private long now = Instant.parse("2026-11-26T10:00:00Z").toEpochMilli();
    private final Clock clock = new Clock() {
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return this; }
        public Instant instant() { return Instant.ofEpochMilli(now); }
    };
    private final Map<String, String> definitionByHash = new ConcurrentHashMap<>();
    private final List<DefinitionStore> opened = new ArrayList<>();
    private final ExecutorService pool = Executors.newCachedThreadPool();

    @AfterEach
    void cleanup() {
        pool.shutdownNow();
        opened.forEach(DefinitionStore::close);
    }

    private DefinitionStore open(int maxEntries) throws Exception {
        return open(maxEntries, 4096);
    }

    private DefinitionStore open(int maxEntries, int maxYamlBytes) throws Exception {
        var store = new DefinitionStore(base.resolve("definitions"),
                new DefinitionStore.Settings(maxEntries, maxYamlBytes, GRACE), clock, definitionByHash::get);
        opened.add(store);
        return store;
    }

    private static String yaml(String version) {
        return "name: iface-traffic\nversion: " + version + "\n";
    }

    private static String hash(String yaml) { return DefinitionHash.hex(yaml); }

    private Path yamlFile(String hash) { return base.resolve("definitions").resolve(hash + ".yaml"); }

    private Path metaFile(String hash) { return base.resolve("definitions").resolve(hash + ".meta"); }

    private static final Predicate<String> NOTHING_REFERENCED = hash -> false;

    @Test
    void ensureGravaYamlESidecarDeFormaAtomicaESemTemporarios() throws Exception {
        var store = open(10);
        String yaml = yaml("v1"), hash = hash(yaml);
        assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"));
        assertEquals(yaml, Files.readString(yamlFile(hash)));
        var meta = new ObjectMapper().readValue(Files.readAllBytes(metaFile(hash)), DefinitionStore.DefinitionMeta.class);
        assertEquals(new DefinitionStore.DefinitionMeta("iface-traffic", "geometry-1", now), meta);
        try (Stream<Path> files = Files.list(base.resolve("definitions"))) {
            assertEquals(Set.of(hash + ".yaml", hash + ".meta"),
                    Set.copyOf(files.map(path -> path.getFileName().toString()).toList()));
        }
        // Idempotente: sem regravação, mesmo firstSeen.
        now += 1_000;
        assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"));
        assertEquals(now - 1_000, store.meta(hash).orElseThrow().firstSeenEpochMs());
        assertEquals(1, store.stored());
        assertEquals(Optional.of(yaml), store.load(hash));
    }

    @Test
    void temporarioDeGravacaoInterrompidaEDescartadoNaSubida() throws Exception {
        Path dir = Files.createDirectories(base.resolve("definitions"));
        String yaml = yaml("torn"), hash = hash(yaml);
        Files.writeString(dir.resolve(hash + ".yaml.tmp"), yaml.substring(0, 5));
        var store = open(10);
        assertFalse(Files.exists(dir.resolve(hash + ".yaml.tmp")));
        assertEquals(0, store.stored());
        assertEquals(Optional.empty(), store.load(hash));
    }

    @Test
    void ensureRecusaHashQueNaoCorrespondeAoYaml() throws Exception {
        var store = open(10);
        assertThrows(IllegalArgumentException.class, () -> store.ensure(hash(yaml("a")), yaml("b"), "n", "g"));
        assertThrows(IllegalArgumentException.class, () -> store.ensure("../escape", yaml("a"), "n", "g"));
        assertEquals(0, store.stored());
    }

    @Test
    void hashDivergenteNoDiscoELidoComoAusenteELogadoEOEnsureRegrava() throws Exception {
        String yaml = yaml("v1"), hash = hash(yaml);
        open(10).ensure(hash, yaml, "iface-traffic", "geometry-1");
        Files.writeString(yamlFile(hash), yaml + "# tampered\n");
        var capture = new LogCapture();
        Logger logger = Logger.getLogger(DefinitionStore.class.getName());
        logger.addHandler(capture);
        try {
            var store = open(10);
            assertEquals(Optional.empty(), store.load(hash));
            assertTrue(capture.messages.stream().anyMatch(message -> message.startsWith("NGRRD_DEFINITION_CORRUPT hash=" + hash)));
            // O índice ainda conhece o hash; o ensure confere os bytes e os regrava.
            assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"));
            assertEquals(Optional.of(yaml), store.load(hash));
            // Uma corrupção detectada pelo load depois do ensure também força o próximo ensure a regravar.
            Files.writeString(yamlFile(hash), "garbage");
            assertEquals(Optional.empty(), store.load(hash));
            assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"));
            assertEquals(yaml, Files.readString(yamlFile(hash)));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void loadConsultaAMemoriaAntesDoDisco() throws Exception {
        var store = open(10);
        String yaml = yaml("memory"), hash = hash(yaml);
        definitionByHash.put(hash, yaml);
        assertEquals(Optional.of(yaml), store.load(hash));
        assertFalse(Files.exists(yamlFile(hash)));
        assertEquals(Optional.empty(), store.load("not-a-hash"));
    }

    @Test
    void indiceEmMemoriaEReconstruidoDosSidecarsNaSubida() throws Exception {
        var first = open(10);
        String v1 = yaml("v1"), v2 = yaml("v2"), other = yaml("other");
        first.ensure(hash(v1), v1, "iface-traffic", "geometry-1");
        first.ensure(hash(v2), v2, "iface-traffic", "geometry-1");
        first.ensure(hash(other), other, "cpu", "geometry-2");
        // YAML sem sidecar (ensure interrompido entre os dois arquivos) é indexado sem nome.
        String orphan = yaml("orphan");
        Files.writeString(yamlFile(hash(orphan)), orphan);
        var reopened = open(10);
        assertEquals(4, reopened.stored());
        assertEquals(Set.of(hash(v1), hash(v2)), reopened.hashesFor("iface-traffic", "geometry-1"));
        assertEquals(Set.of(hash(other)), reopened.hashesFor("cpu", "geometry-2"));
        assertEquals(first.meta(hash(v1)), reopened.meta(hash(v1)));
        var orphanMeta = reopened.meta(hash(orphan)).orElseThrow();
        assertNull(orphanMeta.name());
        assertNull(orphanMeta.geometryId());
        // O próximo ensure repara o sidecar e o índice por nome.
        assertTrue(reopened.ensure(hash(orphan), orphan, "cpu", "geometry-2"));
        assertEquals(Set.of(hash(other), hash(orphan)), reopened.hashesFor("cpu", "geometry-2"));
        assertTrue(Files.exists(metaFile(hash(orphan))));
    }

    @Test
    void tetoRecusaHashNovoUmaVezNoLogEAColetaLiberaEspaco() throws Exception {
        var store = open(2);
        var capture = new LogCapture();
        Logger logger = Logger.getLogger(DefinitionStore.class.getName());
        logger.addHandler(capture);
        try {
            String a = yaml("a"), b = yaml("b"), c = yaml("c"), d = yaml("d");
            assertTrue(store.ensure(hash(a), a, "n", "g"));
            assertTrue(store.ensure(hash(b), b, "n", "g"));
            assertFalse(store.ensure(hash(c), c, "n", "g"));
            assertFalse(store.ensure(hash(d), d, "n", "g"));
            assertEquals(1, store.full());
            assertEquals(2, store.stored());
            assertFalse(Files.exists(yamlFile(hash(c))));
            assertTrue(store.ensure(hash(a), a, "n", "g"), "an existing hash is still accepted at the ceiling");
            assertEquals(1, capture.messages.stream().filter(message -> message.startsWith("NGRRD_DEFINITIONS_FULL ")).count());
            now += GRACE.toMillis() + 1;
            assertEquals(1, store.collectGarbage(hash -> hash.equals(hash(a)), ignored -> { }));
            assertEquals(0, store.full());
            assertTrue(store.ensure(hash(c), c, "n", "g"));
            assertEquals(Set.of(hash(a), hash(c)), store.hashesFor("n", "g"));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void yamlAcimaDoTamanhoMaximoNaoEGuardado() throws Exception {
        var store = open(10);
        String big = "x: " + "y".repeat(5000);
        assertFalse(store.ensure(hash(big), big, "n", "g"));
        assertEquals(0, store.stored());
        assertEquals(0, store.full());
    }

    @Test
    void coletaRespeitaReferenciasECarenciaERemoveArquivosIndiceEMemoria() throws Exception {
        var store = open(10);
        String referenced = yaml("referenced"), young = yaml("young"), unused = yaml("unused");
        store.ensure(hash(referenced), referenced, "n", "g");
        store.ensure(hash(unused), unused, "n", "g");
        definitionByHash.put(hash(unused), unused);
        now += GRACE.toMillis() + 1;
        store.ensure(hash(young), young, "n", "g");
        List<String> removed = new ArrayList<>();
        int count = store.collectGarbage(hash -> hash.equals(hash(referenced)), hash -> {
            removed.add(hash);
            definitionByHash.remove(hash);
        });
        assertEquals(1, count);
        assertEquals(List.of(hash(unused)), removed);
        assertEquals(1L, store.gcRemoved());
        assertFalse(Files.exists(yamlFile(hash(unused))));
        assertFalse(Files.exists(metaFile(hash(unused))));
        assertFalse(definitionByHash.containsKey(hash(unused)));
        assertEquals(Optional.empty(), store.load(hash(unused)));
        assertEquals(Optional.empty(), store.meta(hash(unused)));
        assertEquals(Set.of(hash(referenced), hash(young)), store.hashesFor("n", "g"));
        assertTrue(Files.exists(yamlFile(hash(referenced))));
        assertTrue(Files.exists(yamlFile(hash(young))));
        // A remoção é durável: um restart não traz o hash de volta.
        assertEquals(Optional.empty(), open(10).meta(hash(unused)));
    }

    @Test
    void coletaNoMesmoProcessoAcimaDoTetoComTrocaDeYaml() throws Exception {
        var store = open(3);
        // Chave da série → hash corrente (hashBySeriesKey), como o nó compõe as referências.
        Map<String, String> hashBySeriesKey = new ConcurrentHashMap<>();
        for (int version = 1; version <= 10; version++) {
            String yaml = yaml("v" + version), hash = hash(yaml);
            if (!store.ensure(hash, yaml, "iface-traffic", "geometry-1")) {
                assertEquals(1, store.full());
                store.collectGarbage(hashBySeriesKey::containsValue, definitionByHash::remove);
                assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"), "version " + version);
            }
            definitionByHash.put(hash, yaml);
            hashBySeriesKey.put("series", hash);
            now += GRACE.toMillis() + 1;
        }
        assertTrue(store.stored() <= 3);
        assertTrue(store.gcRemoved() >= 7);
        String current = hashBySeriesKey.get("series");
        assertEquals(Optional.of(yaml("v10")), store.load(current));
        // Todo hash que saiu do store também saiu da memória do registry.
        for (String hash : definitionByHash.keySet()) assertTrue(store.meta(hash).isPresent(), hash);
    }

    @Test
    void loadSemLockNaoBloqueiaDuranteARemocaoEVoltaYamlOuVazio() throws Exception {
        var store = open(10);
        String yaml = yaml("v1"), hash = hash(yaml);
        store.ensure(hash, yaml, "n", "g");
        now += GRACE.toMillis() + 1;
        CountDownLatch insideWriteLock = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean firstCheck = new AtomicBoolean(true);
        Future<Integer> gc = pool.submit(() -> store.collectGarbage(candidate -> {
            // Primeira chamada: pré-filtro sem lock. Segunda: reconferência sob o lock de escrita.
            if (firstCheck.getAndSet(false)) return false;
            insideWriteLock.countDown();
            await(release);
            return false;
        }, ignored -> { }));
        assertTrue(insideWriteLock.await(10, TimeUnit.SECONDS));
        // A coleta segura o lock de escrita: o load não pode esperar por ele.
        assertEquals(Optional.of(yaml), pool.submit(() -> store.load(hash)).get(5, TimeUnit.SECONDS));
        assertTrue(store.meta(hash).isPresent());
        release.countDown();
        assertEquals(1, gc.get(10, TimeUnit.SECONDS));

        // Loads concorrentes com a coleta do hash: sempre o YAML ou vazio, nunca exceção.
        String other = yaml("v2"), otherHash = hash(other);
        store.ensure(otherHash, other, "n", "g");
        now += GRACE.toMillis() + 1;
        AtomicBoolean stop = new AtomicBoolean();
        Future<Set<Optional<String>>> reader = pool.submit(() -> {
            Set<Optional<String>> seen = ConcurrentHashMap.newKeySet();
            while (!stop.get()) seen.add(store.load(otherHash));
            return seen;
        });
        assertEquals(1, store.collectGarbage(NOTHING_REFERENCED, ignored -> { }));
        stop.set(true);
        Set<Optional<String>> seen = reader.get(10, TimeUnit.SECONDS);
        assertTrue(Set.of(Optional.of(other), Optional.<String>empty()).containsAll(seen), seen.toString());
    }

    @Test
    void ensureConcorrenteEsperaNoMaximoARemocaoDeUmHash() throws Exception {
        var store = open(10);
        String a = yaml("a"), c = yaml("c"), b = yaml("b");
        store.ensure(hash(a), a, "n", "g");
        store.ensure(hash(c), c, "n", "g");
        now += GRACE.toMillis() + 1;
        CountDownLatch blockedOnFirst = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        Map<String, Integer> calls = new ConcurrentHashMap<>();
        List<String> order = new CopyOnWriteArrayList<>();
        Future<Integer> gc = pool.submit(() -> store.collectGarbage(candidate -> {
            int call = calls.merge(candidate, 1, Integer::sum);
            if (call < 2) return false; // pré-filtro sem lock
            order.add(candidate);
            if (order.size() == 1) { blockedOnFirst.countDown(); await(releaseFirst); }
            else await(releaseSecond);
            return false;
        }, ignored -> { }));
        assertTrue(blockedOnFirst.await(10, TimeUnit.SECONDS));
        Future<Boolean> ensure = pool.submit(() -> store.ensure(hash(b), b, "n", "g"));
        assertThrows(TimeoutException.class, () -> ensure.get(300, TimeUnit.MILLISECONDS),
                "ensure waits for the removal in progress");
        releaseFirst.countDown();
        // O lock justo deixa o ensure enfileirado entrar antes de a coleta pegar o próximo hash.
        assertTrue(ensure.get(10, TimeUnit.SECONDS));
        assertFalse(gc.isDone());
        releaseSecond.countDown();
        assertEquals(2, gc.get(10, TimeUnit.SECONDS));
        assertEquals(Set.of(hash(b)), store.hashesFor("n", "g"));
    }

    @Test
    void coletaNaoApagaHashAntigoReutilizadoEntreEnsureEORegistroDoVinculo() throws Exception {
        var store = open(10);
        String yaml = yaml("old"), hash = hash(yaml);
        store.ensure(hash, yaml, "n", "g");
        now += GRACE.toMillis() + 1;
        // Referências do journal ao hash (contagem 0 até o put da migração).
        Set<String> journalReferences = ConcurrentHashMap.newKeySet();
        Future<Integer> gc;
        try (var guard = store.referenceGuard()) {
            assertTrue(store.ensure(hash, yaml, "n", "g"));
            gc = pool.submit(() -> store.collectGarbage(journalReferences::contains, ignored -> { }));
            assertThrows(TimeoutException.class, () -> gc.get(300, TimeUnit.MILLISECONDS),
                    "the collector waits for the guard between ensure and put");
            journalReferences.add(hash);
        }
        assertEquals(0, gc.get(10, TimeUnit.SECONDS));
        assertEquals(Optional.of(yaml), store.load(hash));
        assertTrue(Files.exists(metaFile(hash)));
    }

    @Test
    void coletaAgendadaRodaNoExecutorProprioEParaNoClose() throws Exception {
        var store = open(10);
        String yaml = yaml("scheduled"), hash = hash(yaml);
        store.ensure(hash, yaml, "n", "g");
        now += GRACE.toMillis() + 1;
        CountDownLatch removed = new CountDownLatch(1);
        store.startCollector(Duration.ofMillis(20), NOTHING_REFERENCED, ignored -> removed.countDown());
        assertTrue(removed.await(10, TimeUnit.SECONDS));
        assertThrows(IllegalStateException.class,
                () -> store.startCollector(Duration.ofMillis(20), NOTHING_REFERENCED, ignored -> { }));
        store.close();
        String later = yaml("later");
        store.ensure(hash(later), later, "n", "g");
        now += GRACE.toMillis() + 1;
        Thread.sleep(100);
        assertTrue(store.meta(hash(later)).isPresent(), "no sweep after close");
        assertEquals(new String(Files.readAllBytes(yamlFile(hash(later))), StandardCharsets.UTF_8), later);
    }

    @Test
    void falhaNoForceDaColetaDepoisDeApagarTiraOHashDoIndiceEOEnsureRegrava() throws Exception {
        var store = open(10);
        String yaml = yaml("v1"), hash = hash(yaml);
        store.ensure(hash, yaml, "n", "g");
        definitionByHash.put(hash, yaml);
        now += GRACE.toMillis() + 1;
        AtomicBoolean firstCheck = new AtomicBoolean(true);
        List<String> removed = new CopyOnWriteArrayList<>();
        // A reconferência sob o lock interrompe a própria thread: o force do diretório lança
        // ClosedByInterruptException depois que os arquivos já foram apagados.
        Future<Integer> gc = pool.submit(() -> store.collectGarbage(candidate -> {
            if (!firstCheck.getAndSet(false)) Thread.currentThread().interrupt();
            return false;
        }, candidate -> { removed.add(candidate); definitionByHash.remove(candidate); }));
        assertEquals(1, gc.get(10, TimeUnit.SECONDS));
        assertFalse(Files.exists(yamlFile(hash)));
        assertEquals(List.of(hash), removed);
        assertEquals(Optional.empty(), store.meta(hash));
        assertEquals(0, store.stored());
        assertEquals(Set.of(), store.hashesFor("n", "g"));
        assertEquals(Optional.empty(), store.load(hash));
        // O índice está coerente com o disco: o ensure seguinte regrava o arquivo.
        assertTrue(store.ensure(hash, yaml, "n", "g"));
        assertEquals(yaml, Files.readString(yamlFile(hash)));
        assertTrue(Files.exists(metaFile(hash)));
    }

    @Test
    void closeNaoInterrompeARemocaoEmCursoEAVarreduraParaNoProximoHash() throws Exception {
        var store = open(10);
        String a = yaml("a"), b = yaml("b");
        store.ensure(hash(a), a, "n", "g");
        store.ensure(hash(b), b, "n", "g");
        now += GRACE.toMillis() + 1;
        CountDownLatch insideRemoval = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Map<String, Integer> calls = new ConcurrentHashMap<>();
        List<String> removed = new CopyOnWriteArrayList<>();
        store.startCollector(Duration.ofMillis(10), candidate -> {
            if (calls.merge(candidate, 1, Integer::sum) >= 2 && insideRemoval.getCount() > 0) {
                insideRemoval.countDown();
                await(release);
            }
            return false;
        }, removed::add);
        assertTrue(insideRemoval.await(10, TimeUnit.SECONDS));
        Future<?> closing = pool.submit(store::close);
        Thread.sleep(100);
        release.countDown();
        closing.get(15, TimeUnit.SECONDS);
        // A remoção em curso terminou (sem interrupção) e a varredura parou antes do outro hash.
        assertEquals(1, removed.size());
        String kept = removed.get(0).equals(hash(a)) ? hash(b) : hash(a);
        assertTrue(store.meta(kept).isPresent());
        assertTrue(Files.exists(yamlFile(kept)));
        assertFalse(Files.exists(yamlFile(removed.get(0))));
        assertEquals(0, store.collectGarbage(NOTHING_REFERENCED, ignored -> { }), "a closed store does not collect");
    }

    @Test
    void logsDeCorrupcaoETamanhoSaemUmaVezPorHash() throws Exception {
        var store = open(10);
        var capture = new LogCapture();
        Logger logger = Logger.getLogger(DefinitionStore.class.getName());
        logger.addHandler(capture);
        try {
            String yaml = yaml("v1"), hash = hash(yaml);
            store.ensure(hash, yaml, "n", "g");
            Files.writeString(yamlFile(hash), "garbage");
            for (int i = 0; i < 5; i++) assertEquals(Optional.empty(), store.load(hash));
            String big = "x: " + "y".repeat(5000);
            for (int i = 0; i < 5; i++) assertFalse(store.ensure(hash(big), big, "n", "g"));
            assertEquals(1, count(capture, "NGRRD_DEFINITION_CORRUPT hash=" + hash));
            assertEquals(1, count(capture, "NGRRD_DEFINITION_TOO_LARGE hash=" + hash(big)));
            // Depois de um ensure bem-sucedido, uma corrupção nova volta a ser logada.
            assertTrue(store.ensure(hash, yaml, "n", "g"));
            Files.writeString(yamlFile(hash), "garbage again");
            store.load(hash);
            store.load(hash);
            assertEquals(2, count(capture, "NGRRD_DEFINITION_CORRUPT hash=" + hash));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void subidaJaNoTetoMarcaFullELogaUmaVez() throws Exception {
        var first = open(2);
        String a = yaml("a"), b = yaml("b"), c = yaml("c");
        first.ensure(hash(a), a, "n", "g");
        first.ensure(hash(b), b, "n", "g");
        var capture = new LogCapture();
        Logger logger = Logger.getLogger(DefinitionStore.class.getName());
        logger.addHandler(capture);
        try {
            var reopened = open(2);
            assertEquals(1, reopened.full());
            assertFalse(reopened.ensure(hash(c), c, "n", "g"));
            assertFalse(reopened.ensure(hash(c), c, "n", "g"));
            assertEquals(1, count(capture, "NGRRD_DEFINITIONS_FULL "));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void reparoDoSidecarNoTetoNaoMudaStoredNemPerdeOHash() throws Exception {
        Path dir = Files.createDirectories(base.resolve("definitions"));
        String yaml = yaml("orphan"), hash = hash(yaml);
        Files.writeString(dir.resolve(hash + ".yaml"), yaml);
        var store = open(1);
        assertEquals(1, store.stored());
        assertEquals(1, store.full());
        assertTrue(store.ensure(hash, yaml, "cpu", "geometry-2"));
        assertEquals(1, store.stored());
        assertEquals("cpu", store.meta(hash).orElseThrow().name());
        assertEquals(Set.of(hash), store.hashesFor("cpu", "geometry-2"));
    }

    @Test
    void yamlIntegroGuardadoAntesDeReduzirMaxYamlBytesContinuaLegivel() throws Exception {
        String yaml = "x: " + "y".repeat(3000), hash = hash(yaml);
        assertTrue(open(10, 4096).ensure(hash, yaml, "n", "g"));
        var reduced = open(10, 1024);
        assertEquals(Optional.of(yaml), reduced.load(hash));
        assertTrue(reduced.ensure(hash, yaml, "n", "g"), "the stored file matches; nothing to write");
        // Se precisar regravar (arquivo corrompido), o limite novo vale.
        Files.writeString(yamlFile(hash), "garbage");
        assertEquals(Optional.empty(), reduced.load(hash));
        assertFalse(reduced.ensure(hash, yaml, "n", "g"));
    }

    @Test
    void sidecarSemYamlEApagadoNaSubida() throws Exception {
        Path dir = Files.createDirectories(base.resolve("definitions"));
        String yaml = yaml("lost"), hash = hash(yaml);
        Files.writeString(dir.resolve(hash + ".meta"), "{\"name\":\"n\",\"geometryId\":\"g\",\"firstSeenEpochMs\":1}");
        var store = open(10);
        assertFalse(Files.exists(metaFile(hash)));
        assertEquals(0, store.stored());
        assertEquals(Set.of(), store.hashesFor("n", "g"));
    }

    private static long count(LogCapture capture, String prefix) {
        return capture.messages.stream().filter(message -> message.startsWith(prefix)).count();
    }

    @Test
    void arquivoAcimaDoTetoDeLeituraEAusenteELogadoUmaVez() throws Exception {
        var store = open(10, 16);
        assertEquals(DefinitionStore.MIN_READ_LIMIT_BYTES, store.readLimitBytes());
        assertEquals(16L * 1024 * 1024, open(10, 4 * 1024 * 1024).readLimitBytes());
        var capture = new LogCapture();
        Logger logger = Logger.getLogger(DefinitionStore.class.getName());
        logger.addHandler(capture);
        try {
            String yaml = "a: b\n", hash = hash(yaml);
            assertTrue(store.ensure(hash, yaml, "n", "g"));
            // Arquivo trocado por fora, acima do teto de sanidade: nunca é lido inteiro para a memória.
            Files.write(yamlFile(hash), new byte[(int) DefinitionStore.MIN_READ_LIMIT_BYTES + 1]);
            for (int i = 0; i < 3; i++) assertEquals(Optional.empty(), store.load(hash));
            assertEquals(1, count(capture, "NGRRD_DEFINITION_CORRUPT hash=" + hash + " motivo=tamanho"));
            // O ensure seguinte confere, vê o arquivo corrompido e regrava.
            assertTrue(store.ensure(hash, yaml, "n", "g"));
            assertEquals(Optional.of(yaml), store.load(hash));
        } finally {
            logger.removeHandler(capture);
        }
    }

    @Test
    void falhaAoApagarOYamlDepoisDoSidecarMantemOHashNoIndiceEAVarreduraSeguinteTentaDeNovo() throws Exception {
        var store = open(10);
        String yaml = yaml("v1"), hash = hash(yaml);
        store.ensure(hash, yaml, "n", "g");
        now += GRACE.toMillis() + 1;
        // Um diretório não vazio no lugar do YAML faz o delete lançar IOException depois de o sidecar sair.
        Files.delete(yamlFile(hash));
        Files.createDirectories(yamlFile(hash));
        Files.writeString(yamlFile(hash).resolve("child"), "x");
        List<String> removed = new CopyOnWriteArrayList<>();
        assertEquals(0, store.collectGarbage(NOTHING_REFERENCED, removed::add));
        assertFalse(Files.exists(metaFile(hash)));
        assertTrue(Files.exists(yamlFile(hash)));
        assertEquals(List.of(), removed);
        assertTrue(store.meta(hash).isPresent());
        assertEquals(1, store.stored());
        assertEquals(0, store.gcRemoved());
        // Desfeito o impedimento, a varredura seguinte remove e o índice converge com o disco.
        Files.delete(yamlFile(hash).resolve("child"));
        Files.delete(yamlFile(hash));
        Files.writeString(yamlFile(hash), yaml);
        assertEquals(1, store.collectGarbage(NOTHING_REFERENCED, removed::add));
        assertEquals(List.of(hash), removed);
        assertFalse(Files.exists(yamlFile(hash)));
        assertEquals(Optional.empty(), store.meta(hash));
        assertEquals(0, store.stored());
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("latch timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class LogCapture extends Handler {
        private final List<String> messages = new CopyOnWriteArrayList<>();
        @Override public void publish(LogRecord record) { messages.add(record.getMessage()); }
        @Override public void flush() { }
        @Override public void close() { }
    }
}
