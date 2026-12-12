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

import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal.Phase.ACTIVE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cerca por escritor (8.16, §3.3.1): o commit de uma subida de epoch que termina no instante em que a cerca lê a
 * entrada do journal não abre a cerca para um epoch antigo. O commit é segurado com a janela já montada e solto pelo
 * gancho {@code afterEntryRead}, que espera ele terminar (journal com o epoch novo e pendente removido) antes de a
 * cerca seguir: a intercalação é determinística. O gancho {@code afterPendingRead} cobre o outro ponto: o commit que
 * termina entre a leitura do pendente e a da entrada.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterFencingRaceTest {

    private static final String KEY = "s-race";
    private static final String GENERATION = "g1";
    private static final long DURABLE_EPOCH = 5L;
    private static final long STALE_EPOCH = 6L;
    private static final long RAISED_EPOCH = 7L;

    @TempDir Path base;
    private SeriesLifecycleJournal journal;
    private BindingCommitter committer;
    private WriterFencing fencing;
    private final CountDownLatch commitHeld = new CountDownLatch(1);
    private final CountDownLatch commitReleased = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws IOException {
        journal = new SeriesLifecycleJournal(base);
        journal.put(KEY, new SeriesLifecycleJournal.Entry(GENERATION, 1L, ACTIVE, null, null, DURABLE_EPOCH));
        committer = new BindingCommitter(journal, Duration.ofHours(1));
        fencing = new WriterFencing(journal, committer, WriterFencing.UnfencedWrites.REJECT);
    }

    @AfterEach
    void tearDown() throws IOException {
        fencing.afterEntryRead = null;
        fencing.afterPendingRead = null;
        commitReleased.countDown();
        committer.close();
        journal.close();
    }

    @Test
    void writeComEpochAntigoECercadoQuandoOCommitDoEpochNovoTerminaNaLeituraDaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextEntryRead();

        WriterFencing.WriteDecision decision = fencing.onWrite(KEY, STALE_EPOCH, true);

        assertCommitFinished();
        assertEquals(SeriesStatus.FENCED, decision.status(), "epoch " + STALE_EPOCH + " < " + RAISED_EPOCH);
        assertEquals(0L, decision.adopt());
        assertEquals(WriterFencing.fencedMessage(KEY, STALE_EPOCH, RAISED_EPOCH), decision.message());
        assertEquals(1L, fencing.metrics().get("fencing.rejectedWrites"));
        assertEquals(RAISED_EPOCH, journal.get(KEY).writerEpoch());
    }

    @Test
    void openComEpochAntigoECercadoQuandoOCommitDoEpochNovoTerminaNaLeituraDaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextEntryRead();

        WriterFencing.OpenDecision decision = fencing.onOpen(KEY, STALE_EPOCH);

        assertCommitFinished();
        assertTrue(decision.fenced(), "epoch " + STALE_EPOCH + " < " + RAISED_EPOCH);
        assertEquals(RAISED_EPOCH, decision.epoch());
        assertNull(decision.durable());
        assertEquals(1L, fencing.metrics().get("fencing.rejectedOpens"));
        assertEquals(1L, fencing.metrics().get("fencing.epochRaises"), "o OPEN cercado não pede outro commit");
        assertEquals(RAISED_EPOCH, journal.get(KEY).writerEpoch());
    }

    @Test
    void openComOEpochPendenteReaproveitaOCommitQuandoEleTerminaNaLeituraDaEntrada() throws Exception {
        CompletableFuture<Void> raised = raiseWithCommitHeld();
        finishCommitOnNextEntryRead();

        WriterFencing.OpenDecision retry = fencing.onOpen(KEY, RAISED_EPOCH);

        assertCommitFinished();
        assertFalse(retry.fenced());
        assertEquals(RAISED_EPOCH, retry.epoch());
        assertSame(raised, retry.durable(), "o retry espera o mesmo commit, já concluído");
        assertEquals(1L, fencing.metrics().get("fencing.epochRaises"), "nenhum commit novo para um epoch já durável");
    }

    @Test
    void epochCorrenteNaoVoltaAoDuravelAntigoQuandoOCommitTerminaNaLeituraDaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextEntryRead();

        long current = fencing.currentEpoch(KEY);

        assertCommitFinished();
        assertEquals(RAISED_EPOCH, current);
    }

    @Test
    void writeComEpochAntigoECercadoQuandoOCommitTerminaEntreALeituraDoPendenteEADaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextPendingRead();

        WriterFencing.WriteDecision decision = fencing.onWrite(KEY, STALE_EPOCH, true);

        assertCommitFinished();
        assertEquals(SeriesStatus.FENCED, decision.status(), "epoch " + STALE_EPOCH + " < " + RAISED_EPOCH);
        assertEquals(0L, decision.adopt());
        assertEquals(WriterFencing.fencedMessage(KEY, STALE_EPOCH, RAISED_EPOCH), decision.message());
        assertEquals(1L, fencing.metrics().get("fencing.rejectedWrites"));
    }

    @Test
    void openComEpochAntigoECercadoQuandoOCommitTerminaEntreALeituraDoPendenteEADaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextPendingRead();

        WriterFencing.OpenDecision decision = fencing.onOpen(KEY, STALE_EPOCH);

        assertCommitFinished();
        assertTrue(decision.fenced(), "epoch " + STALE_EPOCH + " < " + RAISED_EPOCH);
        assertEquals(RAISED_EPOCH, decision.epoch());
        assertNull(decision.durable());
        assertEquals(1L, fencing.metrics().get("fencing.rejectedOpens"));
        assertEquals(1L, fencing.metrics().get("fencing.epochRaises"), "o OPEN cercado não pede outro commit");
    }

    @Test
    void openComOEpochNovoNaoPedeCommitQuandoOCommitTerminaEntreALeituraDoPendenteEADaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextPendingRead();

        WriterFencing.OpenDecision retry = fencing.onOpen(KEY, RAISED_EPOCH);

        assertCommitFinished();
        assertFalse(retry.fenced());
        assertEquals(RAISED_EPOCH, retry.epoch());
        assertNull(retry.durable(), "a entrada lida já traz o epoch durável: nada a esperar");
        assertEquals(1L, fencing.metrics().get("fencing.epochRaises"), "nenhum commit novo para um epoch já durável");
    }

    @Test
    void epochCorrenteEOEpochNovoQuandoOCommitTerminaEntreALeituraDoPendenteEADaEntrada() throws Exception {
        raiseWithCommitHeld();
        finishCommitOnNextPendingRead();

        long current = fencing.currentEpoch(KEY);

        assertCommitFinished();
        assertEquals(RAISED_EPOCH, current);
    }

    @Test
    void pendenteDeGeracaoSubstituidaNaoCercaAGeracaoNova() throws Exception {
        raiseWithCommitHeld();
        // Exclusão e recriação da série com o commit da geração antiga ainda em voo: a entrada nova nasce sem epoch.
        journal.put(KEY, new SeriesLifecycleJournal.Entry("g2", 1L, ACTIVE, null));

        assertEquals(0L, fencing.currentEpoch(KEY));
        assertNull(fencing.onWrite(KEY, 3L, true).status());
        WriterFencing.OpenDecision open = fencing.onOpen(KEY, 3L);
        assertFalse(open.fenced());
        assertEquals(3L, open.epoch());
    }

    /**
     * Sobe o epoch para {@link #RAISED_EPOCH} num OPEN e segura o commit na thread do committer, com a janela já
     * montada: o epoch fica pendente em memória e o journal continua com {@link #DURABLE_EPOCH}.
     */
    private CompletableFuture<Void> raiseWithCommitHeld() throws InterruptedException {
        committer.beforeCommitWindow = () -> {
            commitHeld.countDown();
            awaitRelease();
        };
        WriterFencing.OpenDecision raise = fencing.onOpen(KEY, RAISED_EPOCH);
        assertFalse(raise.fenced());
        assertTrue(commitHeld.await(30, TimeUnit.SECONDS), "o committer não montou a janela");
        assertFalse(raise.durable().isDone());
        assertEquals(DURABLE_EPOCH, journal.get(KEY).writerEpoch());
        return raise.durable();
    }

    /**
     * Na primeira leitura da entrada pela cerca, solta o commit segurado e espera ele terminar: o {@code flushNow} da
     * thread do teste toma o {@code commitLock}, que a thread do committer só solta depois de gravar o journal e
     * concluir o future (o {@code whenComplete} que remove o pendente roda nessa conclusão).
     */
    private void finishCommitOnNextEntryRead() {
        AtomicBoolean fired = new AtomicBoolean();
        fencing.afterEntryRead = key -> {
            if (!fired.compareAndSet(false, true)) return;
            commitReleased.countDown();
            committer.flushNow();
        };
    }

    /** Como {@link #finishCommitOnNextEntryRead()}, mas logo depois da leitura do epoch pendente (ordem nova). */
    private void finishCommitOnNextPendingRead() {
        AtomicBoolean fired = new AtomicBoolean();
        fencing.afterPendingRead = key -> {
            if (!fired.compareAndSet(false, true)) return;
            commitReleased.countDown();
            committer.flushNow();
        };
    }

    private void assertCommitFinished() {
        assertEquals(0L, commitReleased.getCount(), "a cerca não leu a entrada do journal");
        assertEquals(RAISED_EPOCH, journal.get(KEY).writerEpoch());
    }

    private void awaitRelease() {
        try {
            if (!commitReleased.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("commit não foi solto");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
