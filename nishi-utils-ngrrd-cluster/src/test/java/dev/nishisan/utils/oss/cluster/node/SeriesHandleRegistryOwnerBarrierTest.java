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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.blob.BlobVolumeRegistry;
import dev.nishisan.utils.oss.blob.NgrrdBlob;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Equivalência da barreira de dono ({@link SeriesHandleRegistry#needsOwnerBarrier}) depois de testar primeiro os
 * predicados baratos: todas as combinações de série aberta em memória, confirmada após restart, esquecida, custódia
 * bloqueando e vínculo persistido são comparadas com a fórmula anterior ({@link #oldFormula}), e o caso comum (série
 * aberta ou já confirmada) decide sem ler o journal.
 */
class SeriesHandleRegistryOwnerBarrierTest {

    private static final long HOUR = 3_600_000L;

    @TempDir Path base;
    private String yaml;
    private BlobVolumeRegistry volumes;
    private SeriesHandleRegistry registry;
    private SeriesLifecycleJournal journal;
    private DefinitionStore store;
    private BindingCommitter committer;
    private final AtomicInteger journalReads = new AtomicInteger();

    @BeforeEach
    void setUp() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        volumes = NgrrdBlob.registry().basePath(base.resolve("volume")).volume("ngrrd").build();
        BlobVolume volume = volumes.require("ngrrd");
        registry = new SeriesHandleRegistry(volume, "ngrrd", Duration.ofMinutes(15), 2, 10_000, Clock.systemUTC());
        journal = new SeriesLifecycleJournal(base.resolve("lifecycle"));
        registry.lifecycle(new SeriesLifecycleService(journal, volume, catalog(), registry, "self", "series",
                Clock.systemUTC(), HOUR));
        store = new DefinitionStore(base.resolve("definitions"), DefinitionStore.Settings.defaults(),
                Clock.systemUTC(), registry::cachedYamlByHash);
        committer = new BindingCommitter(journal, Duration.ofHours(1));
        registry.definitions(store, committer, Durability.FSYNC);
        countJournalReads();
    }

    @AfterEach
    void tearDown() {
        committer.close();
        try {
            registry.close();
        } catch (IllegalStateException ignored) {
            // Sem relevância para a barreira.
        }
        store.close();
        volumes.close();
    }

    @Test
    void todasAsCombinacoesDosPredicadosDaIgualdadeComAFormulaAnterior() throws Exception {
        List<String> mismatches = new ArrayList<>();
        int cases = 0;
        for (int mask = 0; mask < 32; mask++) {
            boolean open = (mask & 1) != 0;
            boolean confirmed = (mask & 2) != 0;
            boolean custody = (mask & 4) != 0;
            boolean binding = (mask & 8) != 0;
            boolean forgotten = (mask & 16) != 0;
            if (open && forgotten) {
                continue; // esquecer fecha a série: combinação inalcançável
            }
            String key = "s-" + mask;
            prepare(key, open, confirmed, custody, binding, forgotten);

            journalReads.set(0);
            boolean actual = registry.needsOwnerBarrier(key);
            boolean expected = oldFormula(open, confirmed, custody, binding, forgotten);
            cases++;
            if (actual != expected) {
                mismatches.add("open=" + open + " confirmed=" + confirmed + " custody=" + custody + " binding="
                        + binding + " forgotten=" + forgotten + ": esperado " + expected + ", obtido " + actual);
            }
        }
        assertEquals(24, cases);
        assertTrue(mismatches.isEmpty(), mismatches.toString());
        // sanidade: a tabela cobre os dois resultados.
        prepare("s-true", false, false, false, true, false);
        assertTrue(registry.needsOwnerBarrier("s-true"));
    }

    @Test
    void serieAbertaOuConfirmadaOuEsquecidaDecideSemLerOJournal() throws Exception {
        prepare("s-open", true, false, false, true, false);
        prepare("s-confirmed", false, true, true, true, false);
        prepare("s-forgotten", false, false, true, true, true);
        for (String key : List.of("s-open", "s-confirmed", "s-forgotten")) {
            journalReads.set(0);
            assertFalse(registry.needsOwnerBarrier(key), key);
            assertEquals(0, journalReads.get(), "o atalho barato não toca o journal: " + key);
        }
        // Só a série fechada, não confirmada, nem esquecida precisa ler o journal.
        prepare("s-closed", false, false, false, true, false);
        journalReads.set(0);
        assertTrue(registry.needsOwnerBarrier("s-closed"));
        assertTrue(journalReads.get() > 0);
    }

    /** A fórmula anterior: custódia primeiro, depois a conjunção dos demais predicados. */
    private static boolean oldFormula(boolean open, boolean confirmed, boolean custody, boolean binding,
            boolean forgotten) {
        if (custody) {
            return false;
        }
        return !open && !confirmed && !forgotten && binding;
    }

    private void prepare(String key, boolean open, boolean confirmed, boolean custody, boolean binding,
            boolean forgotten) {
        DefinitionBinding definition = binding ? new DefinitionBinding(DefinitionHash.hex(yaml), null) : null;
        SeriesLifecycleJournal.Entry entry = new SeriesLifecycleJournal.Entry("g1", 0L,
                SeriesLifecycleJournal.Phase.ACTIVE, null, definition, 0L);
        journal.put(key, entry);
        if (custody) {
            // A marca "cedida" só entra pelo caminho próprio do journal (put herda a custódia da entrada corrente).
            assertTrue(journal.cede(key, entry, "g1", 7L, "other", 1L, 1L, 1L, 1L));
            assertTrue(journal.get(key).marked());
        }
        if (open) {
            registry.open(key, yaml, Ngrrd.OpenOptions.defaults());
        }
        if (confirmed) {
            registry.markOwnerConfirmed(key);
        }
        if (forgotten) {
            registry.forget(key);
        }
    }

    /** Troca o mapa de entradas do journal por um que conta as leituras ({@code get}), sem tocar na produção. */
    private void countJournalReads() throws ReflectiveOperationException {
        Field field = SeriesLifecycleJournal.class.getDeclaredField("entries");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, SeriesLifecycleJournal.Entry> current = (Map<String, SeriesLifecycleJournal.Entry>) field.get(journal);
        ConcurrentHashMap<String, SeriesLifecycleJournal.Entry> counting = new ConcurrentHashMap<>(current) {
            @Override
            public SeriesLifecycleJournal.Entry get(Object key) {
                journalReads.incrementAndGet();
                return super.get(key);
            }
        };
        field.set(journal, counting);
    }

    private static CatalogView catalog() {
        return (CatalogView) Proxy.newProxyInstance(CatalogView.class.getClassLoader(),
                new Class<?>[]{CatalogView.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
