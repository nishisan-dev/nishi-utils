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

import dev.nishisan.utils.oss.api.Durability;
import dev.nishisan.utils.oss.cluster.rebalance.ThreadGate;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.ACTIVE;
import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.DELETED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 60, unit = TimeUnit.SECONDS)
class BindingCommitterTest {
    private static final DefinitionBinding V1 = new DefinitionBinding(DefinitionHash.hex("definition: v1"), null);
    private static final DefinitionBinding V2 = new DefinitionBinding(DefinitionHash.hex("definition: v2"), null);

    @TempDir Path base;
    private SeriesLifecycleJournal journal;
    private final List<BindingCommitter> committers = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        journal = new SeriesLifecycleJournal(base);
    }

    @AfterEach
    void tearDown() throws Exception {
        committers.forEach(BindingCommitter::close);
        journal.close();
    }

    private BindingCommitter committer(Duration interval) {
        var committer = new BindingCommitter(journal, interval);
        committers.add(committer);
        return committer;
    }

    private void active(String key, String generation) {
        journal.put(key, new SeriesLifecycleJournal.Entry(generation, 1L, ACTIVE, null));
    }

    private static SeriesLifecycleJournal.BindingUpdate update(String generation, DefinitionBinding binding, long epoch) {
        return new SeriesLifecycleJournal.BindingUpdate(generation, binding, epoch);
    }

    @Test
    void pedidosAssincronosSaemJuntosNumFsyncSoNaJanela() throws Exception {
        for (int i = 0; i < 50; i++) active("s" + i, "g");
        var committer = committer(Duration.ofHours(1));
        long before = journal.fsyncCount();
        for (int i = 0; i < 50; i++) committer.submit("s" + i, update("g", V1, 0), false);
        assertEquals(50, committer.pendingCount());
        assertNull(journal.get("s0").definition(), "assíncrono não grava antes da janela");
        assertTrue(committer.isPending(V1.definitionHash()));
        committer.flushNow();
        assertEquals(before + 1, journal.fsyncCount());
        assertEquals(50, journal.definitionReferences(V1.definitionHash()));
        assertFalse(committer.isPending(V1.definitionHash()));
        assertEquals(50L, committer.committedCount());
    }

    @Test
    void pedidoSincronoAcordaOCommitterEConcluiDepoisDoFsync() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> durable = committer.submit("s", update("g", V1, 0), true);
        durable.get(10, TimeUnit.SECONDS);
        assertEquals(V1, journal.get("s").definition());
        assertEquals(0, committer.pendingCount());
    }

    @Test
    void pedidosDaMesmaSerieSeFundemComOVinculoMaisRecenteEOEpochMaximo() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> first = committer.submit("s", update("g", V1, 9), false);
        CompletableFuture<Void> second = committer.submit("s", update("g", V2, 3), false);
        assertEquals(1, committer.pendingCount());
        assertTrue(committer.isPending(V2.definitionHash()));
        assertFalse(committer.isPending(V1.definitionHash()));
        committer.flushNow();
        first.get(1, TimeUnit.SECONDS);
        second.get(1, TimeUnit.SECONDS);
        assertEquals(V2, journal.get("s").definition());
        assertEquals(9L, journal.get("s").writerEpoch());
    }

    @Test
    void vinculoAssincronoFundidoSobreUmaTrocaSincronaPendenteNaoApagaOFutureDaTroca() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CountDownLatch windowHeld = new CountDownLatch(1);
        CountDownLatch releaseWindow = new CountDownLatch(1);
        AtomicBoolean holdOnce = new AtomicBoolean();
        committer.beforeCommitWindow = () -> {
            if (holdOnce.compareAndSet(false, true)) {
                windowHeld.countDown();
                try {
                    releaseWindow.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        CompletableFuture<Void> swap = committer.submit("s", update("g", V1, 0), true);
        assertTrue(windowHeld.await(10, TimeUnit.SECONDS), "o commit síncrono de V1 não chegou à janela");
        DefinitionBinding otherDurability = new DefinitionBinding(V1.definitionHash(), Durability.OS_CACHE);
        try {
            committer.submit("s", update("g", otherDurability, 0), false);

            CompletableFuture<Void> inherited = committer.pendingRequest("s").definitionSync();
            assertNotNull(inherited, "a fusão assíncrona apagou o future da troca síncrona pendente");
            assertFalse(inherited.isDone());
            releaseWindow.countDown();
            swap.get(10, TimeUnit.SECONDS);
            // Sem espera da janela de uma hora: o pedido fundido herdou o acordar da troca síncrona.
            inherited.get(10, TimeUnit.SECONDS);
            assertEquals(otherDurability, journal.get("s").definition(), "o future concluiu com o vínculo fundido durável");
        } finally {
            releaseWindow.countDown();
        }
    }

    @Test
    void pedidoDeOutraGeracaoOuDescartadoPeloJournalFalhaComoStale() throws Exception {
        active("s", "g1");
        journal.put("deleted", new SeriesLifecycleJournal.Entry("g", 1L, DELETED, null));
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> old = committer.submit("s", update("g0", V1, 0), false);
        CompletableFuture<Void> current = committer.submit("s", update("g1", V2, 0), false);
        ExecutionException superseded = assertThrows(ExecutionException.class, () -> old.get(1, TimeUnit.SECONDS));
        assertInstanceOf(BindingCommitter.StaleBindingException.class, superseded.getCause());
        CompletableFuture<Void> stale = committer.submit("deleted", update("g", V1, 0), true);
        ExecutionException discarded = assertThrows(ExecutionException.class, () -> stale.get(10, TimeUnit.SECONDS));
        assertInstanceOf(BindingCommitter.StaleBindingException.class, discarded.getCause());
        current.get(10, TimeUnit.SECONDS);
        assertEquals(V2, journal.get("s").definition());
        assertEquals(1L, committer.staleCount());
    }

    @Test
    void falhaDeIoNoCommitFalhaOsFuturesDaJanela() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> pending = committer.submit("s", update("g", V1, 0), false);
        journal.close();
        committer.flushNow();
        assertThrows(ExecutionException.class, () -> pending.get(1, TimeUnit.SECONDS));
        assertEquals(1L, committer.failedCommitCount());
        assertEquals(0, committer.pendingCount());
        assertFalse(committer.isPending(V1.definitionHash()));
        journal = new SeriesLifecycleJournal(base);
    }

    @Test
    void closeDrenaOsPendentesAntesDeEncerrar() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> pending = committer.submit("s", update("g", V1, 4), false);
        committer.close();
        pending.get(1, TimeUnit.SECONDS);
        assertEquals(V1, journal.get("s").definition());
        assertEquals(4L, journal.get("s").writerEpoch());
        // Depois do close, nada fica pendurado.
        CompletableFuture<Void> late = committer.submit("s", update("g", V2, 0), true);
        assertThrows(ExecutionException.class, () -> late.get(1, TimeUnit.SECONDS));
    }

    @Test
    void interrupcaoDuranteOCloseNaoFalhaOsPendentes() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        ThreadGate gate = new ThreadGate();
        AtomicBoolean flag = new AtomicBoolean();
        CompletableFuture<Void> pending = committer.submit("s", update("g", V1, 4), false);
        committer.beforeCommitWindow = gate; // segura o último commit, com o pedido ainda pendente
        Thread closer = ThreadGate.closing(() -> {
            committer.close();
            flag.set(Thread.currentThread().isInterrupted());
        });
        try {
            gate.awaitHolder();
            closer.interrupt();
            closer.join(Duration.ofMillis(500)); // folga para um fechamento encurtado voltar; bem abaixo do limite de 30 s
        } finally {
            gate.open();
        }
        ThreadGate.join(closer);

        pending.get(1, TimeUnit.SECONDS);
        assertEquals(V1, journal.get("s").definition());
        assertTrue(flag.get(), "flag de interrupção perdida");
    }

    @Test
    void hashSubstituidoDuranteUmCommitEmVooContinuaProtegidoDaColetaAteOJournalPublicar() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        var store = new DefinitionStore(base.resolve("definitions"), new DefinitionStore.Settings(10, 4096, Duration.ZERO),
                java.time.Clock.systemUTC(), hash -> null);
        try {
            try (var guard = store.referenceGuard()) {
                assertTrue(store.ensure(V1.definitionHash(), "definition: v1", "n", "g"));
                committer.submit("s", update("g", V1, 0), false);
            }
            java.util.function.Predicate<String> referenced = hash -> committer.isPending(hash)
                    || journal.definitionReferences(hash) > 0;
            // O commit fica parado dentro de bindDefinitions, antes de o journal publicar a referência de V1.
            var journalLock = (java.util.concurrent.locks.ReentrantLock) field(journal, "lock");
            journalLock.lock();
            Thread flusher = new Thread(committer::flushNow, "test-flusher");
            try {
                flusher.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!journalLock.hasQueuedThread(flusher)) {
                    assertTrue(System.nanoTime() < deadline, "o commit não chegou ao journal");
                    Thread.sleep(5);
                }
                // Um submit concorrente substitui V1 na fila: V1 sai de pendingByHash, mas ainda vai ser publicado.
                committer.submit("s", update("g", V2, 0), false);
                assertEquals(0, journal.definitionReferences(V1.definitionHash()));
                assertTrue(committer.isPending(V1.definitionHash()), "V1 continua protegido durante o commit em voo");
                assertEquals(0, store.collectGarbage(referenced, removed -> { }));
                assertTrue(store.load(V1.definitionHash()).isPresent());
            } finally {
                journalLock.unlock();
            }
            flusher.join(10_000);
            assertEquals(1, journal.definitionReferences(V1.definitionHash()), "o journal publicou V1");
            assertFalse(committer.isPending(V1.definitionHash()));
            assertTrue(committer.isPending(V2.definitionHash()));
            assertEquals(0, store.collectGarbage(referenced, removed -> { }));
        } finally {
            store.close();
        }
    }

    @Test
    void submitRecusaRevogacaoQueVaiPelaPrimitivaDeSubstituicao() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        assertThrows(IllegalArgumentException.class,
                () -> committer.submit("s", SeriesLifecycleJournal.BindingUpdate.revoke("g"), false));
        assertTrue(committer.pendingDefinition("s", "g").isEmpty());
    }

    @Test
    void supersedeDefinitionDescartaOVinculoPendenteMantemOEpochEAplicaAEscritaDireta() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        CompletableFuture<Void> binding = committer.submit("s", update("g", V1, 0), false);
        CompletableFuture<Void> epoch = committer.submit("s", update("g", null, 7), false);
        assertTrue(committer.isPending(V1.definitionHash()));

        committer.supersedeDefinition("s", () -> journal.putWithDefinition("s",
                new SeriesLifecycleJournal.Entry("g", 1L, ACTIVE, null, V2, 0L)));

        ExecutionException stale = assertThrows(ExecutionException.class, () -> binding.get(1, TimeUnit.SECONDS));
        assertInstanceOf(BindingCommitter.StaleBindingException.class, stale.getCause());
        assertFalse(epoch.isDone(), "o waiter do epoch segue esperando o próximo commit");
        assertTrue(committer.pendingDefinition("s", "g").isEmpty());
        assertFalse(committer.isPending(V1.definitionHash()));
        assertEquals(V2, journal.get("s").definition());
        assertEquals(1, committer.pendingCount(), "o pedido fica só com o epoch");

        committer.flushNow();
        epoch.get(1, TimeUnit.SECONDS);
        assertEquals(V2, journal.get("s").definition(), "o commit seguinte não aplica V1 por cima da escrita direta");
        assertEquals(7L, journal.get("s").writerEpoch());
    }

    @Test
    void supersedeDefinitionSemPendenteSoAplicaAEscritaEEsperaOCommitEmVoo() throws Exception {
        active("s", "g");
        var committer = committer(Duration.ofHours(1));
        committer.supersedeDefinition("s", () -> journal.putWithDefinition("s",
                new SeriesLifecycleJournal.Entry("g", 1L, ACTIVE, null, V1, 0L)));
        assertEquals(V1, journal.get("s").definition());
        assertEquals(0, committer.pendingCount());
        // Epoch puro pendente: a primitiva não mexe nele.
        committer.submit("s", update("g", null, 3), false);
        committer.supersedeDefinition("s", () -> journal.putWithDefinition("s",
                new SeriesLifecycleJournal.Entry("g", 1L, ACTIVE, null, V2, 0L)));
        assertEquals(1, committer.pendingCount());
        committer.flushNow();
        assertEquals(V2, journal.get("s").definition());
        assertEquals(3L, journal.get("s").writerEpoch());
    }

    private static Object field(Object target, String name) throws ReflectiveOperationException {
        var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    @Test
    void muitosPedidosSincronosConcorrentesPagamPoucosFsyncs() throws Exception {
        int series = 200;
        for (int i = 0; i < series; i++) active("s" + i, "g");
        var committer = committer(Duration.ofHours(1));
        long before = journal.fsyncCount();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (int t = 0; t < 8; t++) {
            int offset = t;
            Thread thread = new Thread(() -> {
                for (int i = offset; i < series; i += 8) {
                    var future = committer.submit("s" + i, update("g", null, 10 + i), true);
                    synchronized (futures) { futures.add(future); }
                }
            });
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads) thread.join();
        for (var future : futures) future.get(10, TimeUnit.SECONDS);
        long fsyncs = journal.fsyncCount() - before;
        assertTrue(fsyncs < series, "commit em grupo: " + fsyncs + " fsyncs para " + series + " pedidos síncronos");
        for (int i = 0; i < series; i++) assertEquals(10L + i, journal.get("s" + i).writerEpoch());
    }
}
