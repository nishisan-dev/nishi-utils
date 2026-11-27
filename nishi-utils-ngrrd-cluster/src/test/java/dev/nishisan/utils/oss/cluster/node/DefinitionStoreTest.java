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
        var store = new DefinitionStore(base.resolve("definitions"),
                new DefinitionStore.Settings(maxEntries, 4096, GRACE), clock, definitionByHash::get);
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
        // Idempotent: no rewrite, same firstSeen.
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
            // The index still knows the hash; ensure checks the bytes and rewrites them.
            assertTrue(store.ensure(hash, yaml, "iface-traffic", "geometry-1"));
            assertEquals(Optional.of(yaml), store.load(hash));
            // A corruption detected by load after ensure also forces the next ensure to rewrite.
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
        // A YAML without sidecar (ensure interrupted between the two files) is indexed without name.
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
        // The next ensure repairs the sidecar and the name index.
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
        // The removal is durable: a restart does not bring the hash back.
        assertEquals(Optional.empty(), open(10).meta(hash(unused)));
    }

    @Test
    void coletaNoMesmoProcessoAcimaDoTetoComTrocaDeYaml() throws Exception {
        var store = open(3);
        // Series key → current hash (hashBySeriesKey) and journal references, as the node composes them.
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
        // Every hash that left the store also left the registry memory.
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
            // First call: lock-free pre-filter. Second call: re-check under the write lock.
            if (firstCheck.getAndSet(false)) return false;
            insideWriteLock.countDown();
            await(release);
            return false;
        }, ignored -> { }));
        assertTrue(insideWriteLock.await(10, TimeUnit.SECONDS));
        // The collector holds the write lock: load must not wait for it.
        assertEquals(Optional.of(yaml), pool.submit(() -> store.load(hash)).get(5, TimeUnit.SECONDS));
        assertTrue(store.meta(hash).isPresent());
        release.countDown();
        assertEquals(1, gc.get(10, TimeUnit.SECONDS));

        // Concurrent loads while a hash is collected: always the YAML or empty, never an exception.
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
            if (call < 2) return false; // lock-free pre-filter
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
        // The fair lock lets the queued ensure in before the collector takes the next hash.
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
        // Journal references for the hash (count 0 until the migration put).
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
