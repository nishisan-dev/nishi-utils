package dev.nishisan.utils.oss.cluster.node;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** Cercamento durável (8.16.0, §2.5, §9 itens 10 e 19). */
class CustodyFenceStoreTest {
    private static final Duration LIFE = Duration.ofMinutes(20);
    @TempDir Path base;

    private static CustodyFenceStore fresh(Path dir) throws Exception {
        CustodyFenceStore store = CustodyFenceStore.open(dir);
        store.reset(42L, false);
        return store;
    }

    @Test
    void cercamentoEDuravelAntesDaRespostaESobreviveAoRestart() throws Exception {
        try (var store = fresh(base)) {
            assertEquals(CustodyFenceStore.FenceResult.FENCED, store.fence("k", "g", 7L, 100L));
            // Antes de devolver, o registro já está no arquivo (append com force).
            var records = JournalFiles.records(base.resolve(JournalFiles.FENCES));
            assertEquals(2, records.size());
            assertEquals("k", records.get(1).get("k").asText());
            assertEquals(7L, records.get(1).get("t").asLong());
            assertEquals(1L, store.appendCount());
        }
        try (var store = CustodyFenceStore.open(base)) {
            assertEquals(42L, store.epoch());
            assertTrue(store.isFenced("k", 7L));
            assertFalse(store.isFenced("k", 8L));
            assertFalse(store.isFenced("other", 7L));
        }
    }

    @Test
    void variosTagsPorChaveERecercarNaoGrava() throws Exception {
        try (var store = fresh(base)) {
            assertEquals(CustodyFenceStore.FenceResult.FENCED, store.fence("k", "g", 1L, 1L));
            assertEquals(CustodyFenceStore.FenceResult.FENCED, store.fence("k", "g", 2L, 1L));
            assertEquals(CustodyFenceStore.FenceResult.ALREADY_FENCED, store.fence("k", "g", 1L, 1L));
            assertEquals(2L, store.appendCount(), "recercar não faz append");
            assertEquals(2, store.liveFences("k"));
        }
    }

    @Test
    void tetoDeDezesseisPorChaveEGeracaoERecercarComStoreCheioRespondeJaCercado() throws Exception {
        try (var store = fresh(base)) {
            for (long tag = 1; tag <= CustodyFenceStore.MAX_LIVE_PER_KEY_GENERATION; tag++)
                assertEquals(CustodyFenceStore.FenceResult.FENCED, store.fence("k", "g", tag, 1L));
            assertEquals(CustodyFenceStore.FenceResult.FULL, store.fence("k", "g", 99L, 1L));
            assertEquals(CustodyFenceStore.FenceResult.ALREADY_FENCED, store.fence("k", "g", 3L, 1L),
                    "E3: recercar um tag já cercado com o store cheio");
            assertEquals(CustodyFenceStore.FenceResult.FENCED, store.fence("k", "g2", 99L, 1L),
                    "o teto é por chave e geração");
        }
    }

    @Test
    void falhaDeIoDeixaOStoreEmFalhaMasOsCercamentosEmMemoriaValem() throws Exception {
        try (var store = fresh(base)) {
            store.fence("k", "g", 1L, 1L);
            Field channel = CustodyFenceStore.class.getDeclaredField("channel");
            channel.setAccessible(true);
            ((FileChannel) channel.get(store)).close();
            assertEquals(CustodyFenceStore.FenceResult.FAILED, store.fence("k", "g", 2L, 1L));
            assertTrue(store.failed());
            assertEquals(CustodyFenceStore.FenceResult.FAILED, store.fence("other", "g", 3L, 1L));
            assertTrue(store.isFenced("k", 1L), "os cercamentos já em memória continuam valendo");
            assertEquals(CustodyFenceStore.FenceResult.ALREADY_FENCED, store.fence("k", "g", 1L, 1L),
                    "E3: recercar com o store em falha");
        }
    }

    @Test
    void coletaPorIdadePorGeracaoNovaSoDepoisDeTVidaEPorTrocaDeEpoca() throws Exception {
        long now = 10L * 24 * 3_600_000L;
        Duration retention = Duration.ofHours(24); // max(24 h, 10 × T_vida) com T_vida de 20 min
        try (var store = fresh(base)) {
            store.fence("old", "g", 1L, now - retention.toMillis());            // (a) idade de retenção
            store.fence("young", "g", 2L, now - retention.toMillis() + 1);      // fica
            store.fence("newgen", "g", 3L, now - LIFE.toMillis());              // (b) geração nova e idade de T_vida
            store.fence("newgen-young", "g", 4L, now - LIFE.toMillis() + 1);    // (b) geração nova, ainda sem T_vida
            store.fence("samegen", "g", 5L, now - LIFE.toMillis());             // mesma geração: fica
            Map<String, String> generations = Map.of("newgen", "g2", "newgen-young", "g2", "samegen", "g");
            assertEquals(2, store.collect(now, retention, LIFE, generations::get));
            assertFalse(store.isFenced("old", 1L));
            assertTrue(store.isFenced("young", 2L));
            assertFalse(store.isFenced("newgen", 3L));
            assertTrue(store.isFenced("newgen-young", 4L), "nunca antes de T_vida");
            assertTrue(store.isFenced("samegen", 5L));
        }
        try (var store = CustodyFenceStore.open(base)) {
            assertFalse(store.isFenced("old", 1L), "a coleta reescreve o arquivo");
            assertTrue(store.isFenced("young", 2L));
            // (c) troca de época: o arquivo é recriado vazio.
            store.reset(43L, false);
            assertEquals(0, store.size());
        }
        try (var store = CustodyFenceStore.open(base)) {
            assertEquals(43L, store.epoch());
            assertEquals(0, store.size());
        }
    }

    @Test
    void stampedSoMudaUmaVezEFicaDuravel() throws Exception {
        try (var store = fresh(base)) {
            assertFalse(store.header().stamped());
            store.fence("k", "g", 1L, 1L);
            store.ensureStamped();
            long rewrites = store.rewriteCount();
            store.ensureStamped();
            assertEquals(rewrites, store.rewriteCount(), "no-op depois de gravado");
            assertTrue(store.isFenced("k", 1L), "a reescrita do cabeçalho preserva os cercamentos");
        }
        try (var store = CustodyFenceStore.open(base)) {
            assertTrue(store.header().stamped());
            assertTrue(store.isFenced("k", 1L));
        }
    }

    @Test
    void depoisDoCloseAColetaNaoReescreveOArquivoDeOutraInstancia() throws Exception {
        CustodyFenceStore old = fresh(base);
        assertEquals(CustodyFenceStore.FenceResult.FENCED, old.fence("k", "g", 1L, 1L));
        old.close();
        try (var current = CustodyFenceStore.open(base)) {
            assertEquals(CustodyFenceStore.FenceResult.FENCED, current.fence("k", "g", 2L, Long.MAX_VALUE));
        }
        assertEquals(0, old.collect(Long.MAX_VALUE, Duration.ofMillis(1), LIFE, key -> "g"));
        assertEquals(CustodyFenceStore.FenceResult.FAILED, old.fence("k", "g", 3L, 1L));
        try (var reopened = CustodyFenceStore.open(base)) {
            assertTrue(reopened.isFenced("k", 1L));
            assertTrue(reopened.isFenced("k", 2L), "o cercamento da instância nova não se perde");
            assertFalse(reopened.isFenced("k", 3L));
        }
    }

    @Test
    void gravacaoTardiaNoJournalFechadoFalhaSemReescreverOsCercamentos() throws Exception {
        var entry = new SeriesLifecycleJournal.Entry("g", 1L, SeriesLifecycleJournal.Phase.ACTIVE, null);
        // Sem nenhuma gravação neste processo, o cabeçalho ainda não tem o carimbo: a primeira o regrava.
        var old = new SeriesLifecycleJournal(base);
        old.close();
        try (var current = new SeriesLifecycleJournal(base)) {
            current.put("k", entry);
            assertEquals(CustodyFenceStore.FenceResult.FENCED, current.fences().fence("k", "g", 7L, 1L));
        }
        assertThrows(java.io.UncheckedIOException.class, () -> old.put("late", entry));
        assertThrows(IllegalStateException.class, () -> old.cede("k", entry, "g", 9L, "b", 1L, 0L, 1L, 1L),
                "a primeira falha fecha o journal antigo para as seguintes");
        try (var reopened = new SeriesLifecycleJournal(base)) {
            assertTrue(reopened.fences().isFenced("k", 7L), "o cercamento da instância nova não se perde");
            assertNull(reopened.get("late"));
            assertFalse(reopened.get("k").marked());
        }
    }
}
