package dev.nishisan.utils.oss.cluster.node;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.ACTIVE;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Rollback 8.16 → 8.15 e volta (§8 do desenho da marca "cedida", §6.4 da spec) com a classe <strong>real</strong> do
 * journal da tag {@code v8.15.0} (recurso {@code legacy/SeriesLifecycleJournal815.java.txt}, extraído por
 * {@code git show v8.15.0:...}). Critério: a 8.15 faz replay, escreve e compacta o diretório gerado pela 8.16 sem
 * erro, ignora e deixa intacto o {@code custody-fences.wal}; na volta, a 8.16 detecta a escrita da outra versão.
 */
class SeriesLifecycleJournalRollback815Test {
    private static final String JOURNAL_CLASS = "dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal";
    private static final long HOUR = 3_600_000L;
    @TempDir Path base;

    @Test
    void a815FazReplayEscreveECompactaIgnorandoOsCercamentosEAVoltaTrocaAEpocaEDescartaACustodia() throws Exception {
        Path dir = base.resolve("volume");
        long epoch = writeWith816(dir);
        byte[] fencesBefore = Files.readAllBytes(dir.resolve(CustodyFenceStore.FILE_NAME));

        Legacy legacy = new Legacy(compileLegacy(base.resolve("legacy")));
        Object journal = legacy.open(dir, 1L);
        try {
            Object entry = legacy.get(journal, "marked");
            assertNotNull(entry, "a 8.15 lê a entrada com custódia e carimbo");
            assertEquals("ACTIVE", legacy.phase(entry));
            assertEquals("g", legacy.generation(entry));
            // A 8.15 serve e escreve: receipts que regravam a entrada (sem carimbo e sem custódia), até compactar.
            for (int i = 2; legacy.compactions(journal) == 0 && i < 20_000; i++)
                legacy.put(journal, "marked", legacy.entry("g", i * HOUR, "ACTIVE"));
            assertTrue(legacy.compactions(journal) > 0, "a 8.15 compacta o diretório da 8.16");
        } finally {
            legacy.close(journal);
        }
        assertArrayEquals(fencesBefore, Files.readAllBytes(dir.resolve(CustodyFenceStore.FILE_NAME)),
                "custody-fences.wal ignorado e intacto");

        try (var back = new SeriesLifecycleJournal(dir)) {
            assertNotEquals(epoch, back.custodyEpoch(), "volta: época nova");
            assertEquals("journalWithoutStamps", back.custodyEpochChange());
            assertNull(back.get("marked").custody(), "a custódia não atravessa o rollback");
            assertFalse(back.fences().isFenced("fenced", 77L), "cercamentos descartados");
            assertTrue(back.get("marked").receivedThrough() > HOUR, "o que a 8.15 escreveu fica");
        }
    }

    @Test
    void escritaDa815SemCompactacaoDepoisDeRegistrosCarimbadosEEscritorEstrangeiro() throws Exception {
        Path dir = base.resolve("volume");
        long epoch = writeWith816(dir);
        Legacy legacy = new Legacy(compileLegacy(base.resolve("legacy")));
        Object journal = legacy.open(dir, 1L << 30);
        try {
            legacy.put(journal, "marked", legacy.entry("g", 5 * HOUR, "ACTIVE"));
            assertEquals(0L, legacy.compactions(journal));
        } finally {
            legacy.close(journal);
        }
        try (var back = new SeriesLifecycleJournal(dir)) {
            assertNotEquals(epoch, back.custodyEpoch());
            assertEquals("foreignWriter", back.custodyEpochChange());
            assertNull(back.get("marked").custody());
            assertNull(back.get("claim").custody(), "N3: o nó inteiro");
            assertEquals(5 * HOUR, back.get("marked").receivedThrough());
        }
    }

    /** Diretório da 8.16: marca, reivindicação, cercamento e registros carimbados. Devolve a época. */
    private static long writeWith816(Path dir) throws Exception {
        try (var journal = new SeriesLifecycleJournal(dir)) {
            journal.put("marked", new SeriesLifecycleJournal.Entry("g", HOUR, ACTIVE, null));
            journal.cede("marked", null, "g", 9L, "b", 5L, 3L, 1L, 1L);
            journal.commitIn("claim", new SeriesLifecycleJournal.Entry("h", HOUR, ACTIVE, null),
                    new SeriesLifecycleJournal.CustodyIn(7L, "a", 11L));
            assertEquals(CustodyFenceStore.FenceResult.FENCED, journal.fences().fence("fenced", "g", 77L, 1L));
            return journal.custodyEpoch();
        }
    }

    /** Compila a cópia da 8.15 e devolve um classloader que carrega primeiro a classe e as aninhadas dela. */
    private static ClassLoader compileLegacy(Path tempDir) throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("src/dev/nishisan/utils/oss/cluster/node"));
        Path source = sourceDir.resolve("SeriesLifecycleJournal.java");
        try (InputStream in = SeriesLifecycleJournalRollback815Test.class.getResourceAsStream(
                "/legacy/SeriesLifecycleJournal815.java.txt")) {
            assertNotNull(in, "recurso legacy/SeriesLifecycleJournal815.java.txt");
            Files.write(source, in.readAllBytes());
        }
        Path out = Files.createDirectories(tempDir.resolve("classes"));
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "o teste exige um JDK (javax.tools)");
        int result = compiler.run(null, null, null, "-proc:none", "-classpath", System.getProperty("java.class.path"),
                "-d", out.toString(), source.toString());
        assertEquals(0, result, "falha ao compilar a cópia da 8.15");
        return new URLClassLoader(new URL[] {out.toUri().toURL()},
                SeriesLifecycleJournalRollback815Test.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                synchronized (getClassLoadingLock(name)) {
                    if (name.equals(JOURNAL_CLASS) || name.startsWith(JOURNAL_CLASS + "$")) {
                        Class<?> loaded = findLoadedClass(name);
                        if (loaded == null) loaded = findClass(name);
                        if (resolve) resolveClass(loaded);
                        return loaded;
                    }
                    return super.loadClass(name, resolve);
                }
            }
        };
    }

    /** Acesso reflexivo à classe da 8.15. */
    private static final class Legacy {
        private final Class<?> journalClass;
        private final Class<?> entryClass;
        private final Class<?> phaseClass;

        Legacy(ClassLoader loader) throws Exception {
            journalClass = Class.forName(JOURNAL_CLASS, true, loader);
            entryClass = Class.forName(JOURNAL_CLASS + "$Entry", true, loader);
            phaseClass = Class.forName(JOURNAL_CLASS + "$Phase", true, loader);
            assertNotSame(SeriesLifecycleJournal.class, journalClass, "a classe carregada é a da 8.15");
            assertEquals(4, entryClass.getRecordComponents().length, "Entry de quatro componentes da 8.15");
        }

        Object open(Path dir, long minCompactBytes) throws Exception {
            Constructor<?> constructor = journalClass.getDeclaredConstructor(Path.class, long.class);
            constructor.setAccessible(true);
            return constructor.newInstance(dir, minCompactBytes);
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        Object entry(String generation, long receivedThrough, String phase) throws Exception {
            Object phaseValue = Enum.valueOf((Class) phaseClass, phase);
            Constructor<?> constructor = entryClass.getDeclaredConstructors()[0];
            return constructor.newInstance(generation, receivedThrough, phaseValue, null);
        }

        Object get(Object journal, String key) throws Exception {
            return journalClass.getMethod("get", String.class).invoke(journal, key);
        }

        void put(Object journal, String key, Object entry) throws Exception {
            journalClass.getMethod("putAll", Map.class).invoke(journal, Map.of(key, entry));
        }

        long compactions(Object journal) throws Exception {
            Method method = journalClass.getDeclaredMethod("compactionCount");
            method.setAccessible(true);
            return (long) method.invoke(journal);
        }

        String phase(Object entry) throws Exception {
            return String.valueOf(entryClass.getMethod("phase").invoke(entry));
        }

        String generation(Object entry) throws Exception {
            return (String) entryClass.getMethod("generationId").invoke(entry);
        }

        void close(Object journal) throws Exception {
            journalClass.getMethod("close").invoke(journal);
        }
    }
}
