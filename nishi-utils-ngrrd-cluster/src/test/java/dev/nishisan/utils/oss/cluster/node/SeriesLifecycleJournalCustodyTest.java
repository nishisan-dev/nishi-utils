package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.nishisan.utils.oss.cluster.catalog.SeriesDeletion;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Custódia no journal (8.16.0, desenho da marca "cedida", §2 e §9 itens 1, 11, 18 e 21): herança M11, regra do
 * {@code seq} (E6), operações CAS, época e carimbo {@code w} no replay (§2.3, E2) e leitura pela 8.15.
 */
class SeriesLifecycleJournalCustodyTest {
    private static final long HOUR = 3_600_000L;
    private static final DefinitionBinding V1 = new DefinitionBinding(DefinitionHash.hex("definition: v1"), null);
    @TempDir Path base;

    private static SeriesLifecycleJournal.Entry active(String generation, long receipt) {
        return new SeriesLifecycleJournal.Entry(generation, receipt, ACTIVE, null);
    }

    /** Entrada com custódia recebida (inTag 7 de "a") e seq 1. */
    private static SeriesLifecycleJournal journalWithClaim(Path dir, long minCompact) throws IOException {
        var journal = new SeriesLifecycleJournal(dir, minCompact);
        journal.put("s", active("g", HOUR));
        journal.commitIn("s", active("g", HOUR), new SeriesLifecycleJournal.CustodyIn(7L, "a", 11L));
        return journal;
    }

    record Op(String name, ThrowingOp action) {
        @Override public String toString() { return name; }
    }

    interface ThrowingOp {
        SeriesLifecycleJournal apply(SeriesLifecycleJournal journal, Path dir) throws Exception;
    }

    static Stream<Op> writePaths() {
        var placement = SeriesPlacement.active("storage-1", 1_790_000_000_000L)
                .withDeletion(new SeriesDeletion("op", HOUR, List.of("storage-1"), true), 42);
        return Stream.of(
                new Op("put de quatro componentes (receipts)", (j, d) -> { j.put("s", active("g", 2 * HOUR)); return j; }),
                new Op("putAll com epoch", (j, d) -> {
                    j.putAll(Map.of("s", new SeriesLifecycleJournal.Entry("g", 3 * HOUR, ACTIVE, null, null, 9))); return j; }),
                new Op("bindDefinitions", (j, d) -> {
                    j.bindDefinitions(Map.of("s", new SeriesLifecycleJournal.BindingUpdate("g", V1, 4))); return j; }),
                new Op("normalize (ACTIVE com placement)", (j, d) -> {
                    j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, ACTIVE, placement.withDeletion(null, 1))); return j; }),
                new Op("quarentena", (j, d) -> { j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, QUARANTINED, null)); return j; }),
                new Op("exclusão PREPARED", (j, d) -> { j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, PREPARED, placement)); return j; }),
                new Op("exclusão COMMITTED", (j, d) -> { j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, COMMITTED, placement)); return j; }),
                new Op("exclusão DELETED", (j, d) -> { j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, DELETED, placement)); return j; }),
                new Op("exclusão FINISHED", (j, d) -> { j.put("s", new SeriesLifecycleJournal.Entry("g", HOUR, FINISHED, placement)); return j; }),
                new Op("compactação", (j, d) -> {
                    j.close();
                    var compacting = new SeriesLifecycleJournal(d, 1);
                    // Um registro grande cruza o limiar amortizado (o dobro do tamanho na abertura).
                    compacting.put("other-" + "x".repeat(20_000), active("o", HOUR));
                    assertTrue(compacting.compactionCount() > 0);
                    return compacting; }),
                new Op("replay", (j, d) -> { j.close(); return new SeriesLifecycleJournal(d); }));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("writePaths")
    void m11TodoCaminhoDeGravacaoDaMesmaGeracaoPreservaCustodiaESeq(Op op) throws Exception {
        Path dir = base.resolve("m11");
        var journal = journalWithClaim(dir, 16L * 1024 * 1024);
        var before = journal.get("s");
        assertTrue(before.custodyValid());
        assertEquals(1L, before.custodySeq());
        journal = op.action().apply(journal, dir);
        try {
            var after = journal.get("s");
            assertEquals(before.custody(), after.custody(), op.name());
            assertEquals(before.custodySeq(), after.custodySeq(), op.name());
        } finally {
            journal.close();
        }
    }

    @Test
    void trocaDeGeracaoDescartaACustodiaECarregaOSeqSemIncrementoENascimentoComecaEmZero() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            assertTrue(journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L));
            assertEquals(2L, journal.get("s").custodySeq());
            // E6: geração nova (ramo de geração diferente de inherit): custódia nula, seq carregado sem subir e sem zerar.
            journal.put("s", active("g2", HOUR));
            assertNull(journal.get("s").custody());
            assertEquals(2L, journal.get("s").custodySeq());
            journal.put("s", active("g3", HOUR));
            assertEquals(2L, journal.get("s").custodySeq());
            // Nascimento: sem custódia e seq 0, como numa exclusão tentada que cria a entrada no destino.
            journal.put("born", new SeriesLifecycleJournal.Entry("g", HOUR, PREPARED,
                    SeriesPlacement.active("x", 1L)));
            assertNull(journal.get("born").custody());
            assertEquals(0L, journal.get("born").custodySeq());
        }
    }

    @Test
    void custodiaDoChamadorNuncaEUsadaForaDasOperacoesExplicitas() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            var forged = active("g", HOUR).withCustody(SeriesLifecycleJournal.Custody.empty(), 40L);
            journal.put("s", forged);
            assertEquals(7L, journal.get("s").custody().inTag(), "a custódia da entrada recebida é ignorada");
            assertEquals(1L, journal.get("s").custodySeq());
        }
    }

    @Test
    void cedeGravaMarcaEOutTagNoMesmoRegistroComCas() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            long forces = journal.fsyncCount();
            assertTrue(journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1_000L));
            assertEquals(forces + 1, journal.fsyncCount(), "marca e outTag num único fsync");
            var custody = journal.get("s").custody();
            assertEquals(99L, custody.cededTag());
            assertEquals(99L, custody.outTag());
            assertEquals("b", custody.cededTo());
            assertEquals(5L, custody.cededToEpoch());
            assertEquals(3L, custody.cededToSeq());
            assertEquals(123L, custody.cededImage());
            assertEquals(1_000L, custody.cededAtMs());
            assertEquals(7L, custody.inTag(), "a reivindicação anterior fica");
            assertFalse(journal.cede("s", null, "g", 100L, "c", 5L, 3L, 1L, 1L), "uma marca não é sobrescrita");
            // Template de outra geração: o argumento é inválido.
            assertThrows(IllegalArgumentException.class,
                    () -> journal.cede("t", active("other", HOUR), "g", 100L, "c", 5L, 3L, 1L, 1L));
            // Geração divergente: recusa.
            journal.put("u", active("g1", HOUR));
            assertFalse(journal.cede("u", null, "g2", 5L, "b", 1L, 0L, 1L, 1L));
            // Sem entrada: cria a do template, com a marca.
            assertTrue(journal.cede("v", active("gv", HOUR), "gv", 5L, "b", 1L, 0L, 1L, 1L));
            assertEquals(ACTIVE, journal.get("v").phase());
            assertEquals(1L, journal.get("v").custodySeq());
            assertTrue(journal.get("v").marked());
        }
    }

    @Test
    void markOutgoingGravaSoOOutTagSemMarca() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            assertTrue(journal.markOutgoing("s", null, "g", 55L));
            var entry = journal.get("s");
            assertFalse(entry.marked());
            assertEquals(55L, entry.custody().outTag());
            assertEquals(2L, entry.custodySeq());
            assertTrue(journal.markOutgoing("w", active("gw", HOUR), "gw", 56L));
            assertEquals(56L, journal.get("w").custody().outTag());
        }
    }

    @Test
    void releaseCededEhCasPorTagGeracaoESeq() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L);
            assertFalse(journal.releaseCeded("s", "g", 98L, 2L), "outra marca");
            assertFalse(journal.releaseCeded("s", "g", 99L, 1L), "seq velho");
            assertFalse(journal.releaseCeded("s", "g2", 99L, 2L), "outra geração");
            assertTrue(journal.releaseCeded("s", "g", 99L, 2L));
            var entry = journal.get("s");
            assertFalse(entry.marked());
            assertEquals(99L, entry.custody().outTag(), "o outTag fica");
            assertEquals(3L, entry.custodySeq());
            assertFalse(journal.releaseCeded("s", "g", 99L, 3L), "sem marca, nada a liberar");
        }
    }

    @Test
    void revokeInRestauraOPrevSoSemMarcaEComOMesmoSeq() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            // Segundo commit-in na mesma geração: prev = a custódia com inTag 7.
            journal.commitIn("s", active("g", HOUR), new SeriesLifecycleJournal.CustodyIn(8L, "b", 12L));
            var entry = journal.get("s");
            assertEquals(8L, entry.custody().inTag());
            assertEquals(7L, entry.custody().prev().inTag());
            assertNull(entry.custody().prev().prev(), "prev guarda um nível só");
            assertEquals(2L, entry.custodySeq());
            assertFalse(journal.revokeIn("s", "g", 7L, 2L), "inTag diferente");
            assertFalse(journal.revokeIn("s", "g", 8L, 1L), "seq velho");
            assertTrue(journal.revokeIn("s", "g", 8L, 2L));
            assertEquals(7L, journal.get("s").custody().inTag(), "prev restaurado");
            assertEquals(3L, journal.get("s").custodySeq());
            // D5: com marca, nunca revoga.
            journal.cede("s", null, "g", 99L, "c", 1L, 0L, 1L, 1L);
            assertFalse(journal.revokeIn("s", "g", 7L, 4L));
        }
    }

    @Test
    void clearInClaimZeraAReivindicacaoSoSemMarca() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            assertTrue(journal.markOutgoing("s", null, "g", 55L));
            assertTrue(journal.clearInClaim("s", "g"));
            var entry = journal.get("s");
            assertEquals(0L, entry.custody().inTag());
            assertNull(entry.custody().inFrom());
            assertEquals(55L, entry.custody().outTag());
            assertEquals(3L, entry.custodySeq());
            assertFalse(journal.clearInClaim("s", "g"), "nada a zerar: sem gravação");
            assertEquals(3L, journal.get("s").custodySeq());
        }
    }

    @Test
    void commitInSemCustodiaGravaCustodiaVaziaESobeOSeqSemNuncaZerar() throws Exception {
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L);
            journal.putWithDefinition("s", active("g", HOUR));
            var entry = journal.get("s");
            assertEquals(SeriesLifecycleJournal.Custody.empty(), entry.custody(), "commit-in de origem sem custódia");
            assertFalse(entry.marked(), "o commit-in zera a marca");
            assertEquals(3L, entry.custodySeq());
            // Commit-in numa geração nova: seq carregado e sobe.
            journal.commitIn("s", active("g9", HOUR), new SeriesLifecycleJournal.CustodyIn(4L, "x", 1L));
            assertEquals(4L, journal.get("s").custodySeq());
            assertNull(journal.get("s").custody().prev(), "prev só da mesma geração");
        }
    }

    @Test
    void seqDaChaveNuncaDiminuiDentroDaEpoca() throws Exception {
        try (var journal = journalWithClaim(base, 1)) {
            long last = journal.get("s").custodySeq();
            List<Runnable> ops = List.of(
                    () -> journal.put("s", active("g", 2 * HOUR)),
                    () -> journal.cede("s", null, "g", 9L, "b", 1L, 0L, 1L, 1L),
                    () -> journal.releaseCeded("s", "g", 9L, journal.get("s").custodySeq()),
                    () -> journal.put("s", active("g2", HOUR)),
                    () -> journal.commitIn("s", active("g2", HOUR), new SeriesLifecycleJournal.CustodyIn(5L, "a", 1L)),
                    () -> journal.markOutgoing("s", null, "g2", 6L),
                    () -> journal.clearInClaim("s", "g2"),
                    () -> journal.put("s", new SeriesLifecycleJournal.Entry("g2", HOUR, DELETED, null)),
                    () -> journal.put("s", active("g3", HOUR)));
            for (Runnable op : ops) {
                op.run();
                long seq = journal.get("s").custodySeq();
                assertTrue(seq >= last, "seq desceu: " + last + " → " + seq);
                last = seq;
            }
        }
    }

    // ------------------------------------------------------------------ época e carimbo (§2.3, E2)

    @Test
    void todoRegistroDestaVersaoLevaOCarimboDaEpocaInclusiveNaCompactacao() throws Exception {
        long epoch;
        try (var journal = new SeriesLifecycleJournal(base, 1)) {
            epoch = journal.custodyEpoch();
            assertNotEquals(0L, epoch);
            journal.put("a", active("g", HOUR));
            journal.bindDefinitions(Map.of("a", new SeriesLifecycleJournal.BindingUpdate("g", V1, 2)));
            journal.commitIn("b", active("g", HOUR), null);
            assertTrue(journal.compactionCount() > 0);
        }
        for (JsonNode record : JournalFiles.records(base.resolve(JournalFiles.WAL)))
            assertEquals(epoch, record.get("w").asLong(), record.toString());
    }

    @Test
    void noSemEscritaCarimbadaMantemAMesmaEpocaEntreRestartsEStampedSoAntesDoPrimeiroAppend() throws Exception {
        long epoch;
        try (var journal = new SeriesLifecycleJournal(base)) {
            epoch = journal.custodyEpoch();
            assertFalse(journal.fences().header().stamped());
        }
        for (int i = 0; i < 3; i++) {
            try (var journal = new SeriesLifecycleJournal(base)) {
                assertEquals(epoch, journal.custodyEpoch(), "restart sem escrita mantém a época");
                assertNull(journal.custodyEpochChange());
            }
        }
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.put("a", active("g", HOUR));
            assertTrue(journal.fences().header().stamped(), "bit stamped durável antes do append carimbado");
        }
        var header = JournalFiles.records(base.resolve(JournalFiles.FENCES)).get(0);
        assertTrue(header.get("stamped").asBoolean());
        assertEquals(epoch, header.get("epoch").asLong());
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertEquals(epoch, journal.custodyEpoch(), "registros carimbados com a época do cabeçalho mantêm a época");
        }
    }

    @Test
    void registroSemCarimboDepoisDeCarimbadoInvalidaACustodiaDoNoInteiroEDescartaCercamentos() throws Exception {
        long epoch;
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L);
            journal.commitIn("t", active("h", HOUR), new SeriesLifecycleJournal.CustodyIn(3L, "a", 1L));
            assertEquals(CustodyFenceStore.FenceResult.FENCED, journal.fences().fence("f", "g", 77L, 1L));
            epoch = journal.custodyEpoch();
        }
        // A 8.15 regrava a entrada de "t" sem carimbo (o receipts ao virar a hora).
        JournalFiles.append(base.resolve(JournalFiles.WAL),
                "{\"key\":\"t\",\"entry\":{\"generationId\":\"h\",\"receivedThrough\":7200000,\"phase\":\"ACTIVE\"}}");
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertNotEquals(epoch, journal.custodyEpoch());
            assertEquals("foreignWriter", journal.custodyEpochChange());
            assertEquals(1L, journal.custodyInvalidations());
            assertNull(journal.get("s").custody(), "N3: toda a custódia do nó, não só a chave");
            assertNull(journal.get("t").custody());
            assertFalse(journal.fences().isFenced("f", 77L), "cercamentos descartados");
            long newEpoch = journal.custodyEpoch();
            // Compactação imediata: nenhum registro sem carimbo sobra.
            for (JsonNode record : JournalFiles.records(base.resolve(JournalFiles.WAL)))
                assertEquals(newEpoch, record.get("w").asLong());
        }
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertNull(journal.custodyEpochChange(), "depois da compactação, o start seguinte é limpo");
        }
    }

    @Test
    void journalCompactadoPorOutraVersaoTrocaAEpocaEDescartaCercamentos() throws Exception {
        long epoch;
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            journal.fences().fence("f", "g", 77L, 1L);
            epoch = journal.custodyEpoch();
        }
        // A compactação da 8.15 reescreve o WAL inteiro sem carimbo e sem custódia.
        Path wal = base.resolve(JournalFiles.WAL);
        Files.delete(wal);
        JournalFiles.append(wal, "{\"key\":\"s\",\"entry\":{\"generationId\":\"g\",\"receivedThrough\":3600000,\"phase\":\"ACTIVE\"}}");
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertNotEquals(epoch, journal.custodyEpoch());
            assertEquals("journalWithoutStamps", journal.custodyEpochChange());
            assertFalse(journal.fences().isFenced("f", 77L));
            assertNull(journal.get("s").custody());
        }
    }

    @Test
    void arquivoDeCercamentosPerdidoTrocaAEpocaMantemERecarimbaACustodia() throws Exception {
        long epoch;
        try (var journal = journalWithClaim(base, 16L * 1024 * 1024)) {
            journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L);
            journal.fences().fence("f", "g", 77L, 1L);
            epoch = journal.custodyEpoch();
        }
        Files.delete(base.resolve(JournalFiles.FENCES));
        try (var journal = new SeriesLifecycleJournal(base)) {
            long newEpoch = journal.custodyEpoch();
            assertNotEquals(epoch, newEpoch);
            assertEquals("fenceStoreLost", journal.custodyEpochChange());
            assertTrue(journal.get("s").marked(), "E2: a marca fica");
            assertEquals(2L, journal.get("s").custodySeq());
            assertFalse(journal.fences().isFenced("f", 77L), "os cercamentos se perderam com o arquivo");
            for (JsonNode record : JournalFiles.records(base.resolve(JournalFiles.WAL)))
                assertEquals(newEpoch, record.get("w").asLong(), "recarimbado");
        }
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertNull(journal.custodyEpochChange());
        }
    }

    @Test
    void arquivoDeCercamentosRestauradoDeOutraCopiaTrocaAEpocaMantemCustodiaECercamentos() throws Exception {
        Path other = base.resolve("other");
        try (var journal = new SeriesLifecycleJournal(other)) {
            journal.fences().fence("restored", "g", 66L, 1L);
        }
        Path dir = base.resolve("node");
        long epoch;
        try (var journal = journalWithClaim(dir, 16L * 1024 * 1024)) {
            journal.cede("s", null, "g", 99L, "b", 5L, 3L, 123L, 1L);
            epoch = journal.custodyEpoch();
        }
        Files.copy(other.resolve(JournalFiles.FENCES), dir.resolve(JournalFiles.FENCES), StandardCopyOption.REPLACE_EXISTING);
        try (var journal = new SeriesLifecycleJournal(dir)) {
            assertNotEquals(epoch, journal.custodyEpoch());
            assertEquals("fenceStoreMismatch", journal.custodyEpochChange());
            assertTrue(journal.get("s").marked());
            assertTrue(journal.fences().isFenced("restored", 66L), "os cercamentos restaurados ficam (só cercam a mais)");
        }
    }

    @Test
    void registroCorrompidoNoMeioDeQualquerDosDoisArquivosFalhaOStart() throws Exception {
        Path walDir = base.resolve("wal");
        try (var journal = new SeriesLifecycleJournal(walDir)) {
            journal.put("a", active("g", HOUR));
            journal.put("b", active("g", HOUR));
        }
        JournalFiles.corruptRecord(walDir.resolve(JournalFiles.WAL), 0);
        assertThrows(IOException.class, () -> new SeriesLifecycleJournal(walDir));

        Path fenceDir = base.resolve("fences");
        try (var journal = new SeriesLifecycleJournal(fenceDir)) {
            journal.fences().fence("a", "g", 1L, 1L);
            journal.fences().fence("b", "g", 2L, 1L);
        }
        JournalFiles.corruptRecord(fenceDir.resolve(JournalFiles.FENCES), 1);
        assertThrows(IOException.class, () -> new SeriesLifecycleJournal(fenceDir));
    }

    @Test
    void caudaRasgadaDosCercamentosETruncadaSemPerderOsCompletos() throws Exception {
        long epoch;
        try (var journal = new SeriesLifecycleJournal(base)) {
            journal.fences().fence("a", "g", 1L, 1L);
            epoch = journal.custodyEpoch();
        }
        JournalFiles.appendTornTail(base.resolve(JournalFiles.FENCES));
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertEquals(epoch, journal.custodyEpoch());
            assertTrue(journal.fences().isFenced("a", 1L));
            assertEquals(CustodyFenceStore.FenceResult.FENCED, journal.fences().fence("b", "g", 2L, 1L));
        }
        try (var journal = new SeriesLifecycleJournal(base)) {
            assertTrue(journal.fences().isFenced("b", 2L));
        }
    }

    // ------------------------------------------------------------------ leitura pela 8.15

    record LegacyEntry(String generationId, long receivedThrough, SeriesLifecycleJournal.Phase phase,
                       SeriesPlacement placement) { }
    record LegacyUpdate(String key, LegacyEntry entry) { }

    @Test
    void reader815LeOJournalComCarimboECustodiaEmTodasAsFases() throws Exception {
        var placement = SeriesPlacement.active("storage-1", 1_790_000_000_000L)
                .withDeletion(new SeriesDeletion("op", HOUR, List.of("storage-1"), true), 42);
        try (var journal = new SeriesLifecycleJournal(base)) {
            for (var phase : SeriesLifecycleJournal.Phase.values()) {
                String key = phase.name();
                journal.put(key, active("g", HOUR));
                journal.commitIn(key, active("g", HOUR), new SeriesLifecycleJournal.CustodyIn(7L, "a", 11L));
                journal.cede(key, null, "g", 9L, "b", 5L, 3L, 1L, 1L);
                if (phase != ACTIVE) journal.put(key, new SeriesLifecycleJournal.Entry("g", HOUR, phase,
                        phase == QUARANTINED ? null : placement));
                assertTrue(journal.get(key).custodyValid());
            }
        }
        ObjectMapper reader815 = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        Map<String, LegacyEntry> read = new java.util.LinkedHashMap<>();
        for (String payload : JournalFiles.payloads(base.resolve(JournalFiles.WAL))) {
            assertTrue(payload.contains("\"w\":"), payload);
            var update = reader815.readValue(payload, LegacyUpdate.class);
            read.put(update.key(), update.entry());
        }
        for (var phase : SeriesLifecycleJournal.Phase.values()) {
            LegacyEntry entry = read.get(phase.name());
            assertEquals(phase, entry.phase());
            assertEquals("g", entry.generationId());
        }
    }
}
