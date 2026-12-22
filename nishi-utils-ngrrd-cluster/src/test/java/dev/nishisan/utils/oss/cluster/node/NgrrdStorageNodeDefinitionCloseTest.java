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
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.writer.WriterAbandonedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Ordem de encerramento do nó para a definição persistida (8.16, D-8.15-9): o {@link BindingCommitter} drena e
 * fecha antes de {@code registry.close()} (que fecha o journal), e o {@link DefinitionStore} fecha depois do
 * registry, mesmo quando ele lança a exceção agregada de writer abandonado. Um único nó sem peers.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class NgrrdStorageNodeDefinitionCloseTest {

    private static final String KEY = "s-close";

    @Test
    void committerDrenaAntesDoJournalFecharENenhumFutureFicaPendurado(@TempDir Path tempDir) throws Exception {
        NgrrdStorageNode node = NgrrdStorageNode.start(config(tempDir));
        SeriesLifecycleJournal journal = node.registry().lifecycle().journal();
        openBound(node);
        BindingCommitter committer = node.bindingCommitter();
        assertEquals(1, committer.pendingCount(), "o vínculo assíncrono está na janela (1 h)");
        // Pedido síncrono de uma geração que não existe mais: o journal o descarta no último commit.
        CompletableFuture<Void> stale = committer.submit(KEY + "-stale",
                new SeriesLifecycleJournal.BindingUpdate("outra-geracao", null, 7L), true);
        String generation = journal.get(KEY).generationId();

        node.close();

        assertTrue(stale.isCompletedExceptionally(), "nenhum pedido síncrono fica pendurado depois do close");
        CompletableFuture<Void> late = committer.submit(KEY,
                new SeriesLifecycleJournal.BindingUpdate(generation, null, 9L), true);
        assertTrue(late.isCompletedExceptionally(), "o committer fechado recusa na hora");
        try (var reopened = new SeriesLifecycleJournal(tempDir.resolve("volume").resolve("ngrrd"))) {
            assertNotNull(reopened.get(KEY).definition(), "o committer drenou antes de o registry fechar o journal");
        }
        assertStoreClosed(node);
    }

    @Test
    void storeFechaMesmoComORegistryLancandoOAgregadoDeWriterAbandonado(@TempDir Path tempDir) throws Exception {
        NgrrdStorageNode node = NgrrdStorageNode.start(config(tempDir));
        openBound(node);
        abandonOnClose(node.registry(), KEY);

        node.close();

        assertStoreClosed(node);
        assertEquals(1L, node.registry().handleMetrics().get("handles.writerAbandoned"));
        try (var reopened = new SeriesLifecycleJournal(tempDir.resolve("volume").resolve("ngrrd"))) {
            assertNotNull(reopened.get(KEY).definition());
        }
    }

    /**
     * Abre a série e deixa o vínculo dela pendente na janela do committer. O placement entra no catálogo antes, como
     * em produção: sem ele, o primeiro ciclo do {@link LocalReconciler} (cerca de 200 ms depois da subida) põe a série
     * em quarentena, e o journal descarta o vínculo pendente dela no último commit. O ciclo forçado no fim fixa essa
     * ordem, que antes só aparecia com o host carregado.
     */
    private static void openBound(NgrrdStorageNode node) throws IOException {
        String yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        SeriesPlacement placement = SeriesPlacement.active(node.nodeId(), System.currentTimeMillis());
        node.catalog().putPlacement(KEY, placement);
        SeriesLifecycleJournal journal = node.registry().lifecycle().journal();
        journal.put(KEY, new SeriesLifecycleJournal.Entry(placement.generationId(), 1L,
                SeriesLifecycleJournal.Phase.ACTIVE, null));
        node.registry().open(KEY, yaml, Ngrrd.OpenOptions.defaults());
        assertTrue(node.registry().bindDefinition(KEY, null).isEmpty(), "vínculo novo: assíncrono");
        node.localReconciler().reconcileOnce();
        assertEquals(SeriesLifecycleJournal.Phase.ACTIVE, journal.get(KEY).phase(), "a série tem dono no catálogo");
    }

    private static void assertStoreClosed(NgrrdStorageNode node) {
        DefinitionStore store = node.definitionStore().orElseThrow();
        IllegalStateException closed = assertThrows(IllegalStateException.class,
                () -> store.startCollector(Duration.ofHours(1), hash -> true, hash -> { }));
        assertEquals("store closed", closed.getMessage());
    }

    private static void abandonOnClose(SeriesHandleRegistry registry, String key) throws ReflectiveOperationException {
        Field entriesField = SeriesHandleRegistry.class.getDeclaredField("entries");
        entriesField.setAccessible(true);
        Object entry = ((Map<?, ?>) entriesField.get(registry)).get(key);
        Field handleField = entry.getClass().getDeclaredField("handle");
        handleField.setAccessible(true);
        NgrrdHandle original = (NgrrdHandle) handleField.get(entry);
        handleField.set(entry, Proxy.newProxyInstance(NgrrdHandle.class.getClassLoader(),
                new Class<?>[]{NgrrdHandle.class}, (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        original.close();
                        throw new WriterAbandonedException("force preso", new IllegalStateException("force em voo"));
                    }
                    try {
                        return method.invoke(original, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                }));
    }

    private static StorageNodeConfig config(Path tempDir) throws IOException {
        return StorageNodeConfig.builder()
                .nodeId("storage-solo")
                .port(allocateFreeLocalPort())
                .dataDir(tempDir.resolve("data"))
                .volumeDir(tempDir.resolve("volume"))
                .shardCount(2)
                .segmentBytes(1L << 20)
                .initialShardCapacityBytes(1L << 20)
                .bootDiscoveryWindow(Duration.ZERO)
                .definitions(new DefinitionSettings(true, Duration.ofHours(1), 100, 262_144, Duration.ofHours(24)))
                .build();
    }

    private static int allocateFreeLocalPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
