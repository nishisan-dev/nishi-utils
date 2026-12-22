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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.catalog.CatalogView;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Gravação assíncrona do espelho de votantes do registrador de época (M-b da revisão): a alocação, sob o lock do
 * alocador, nunca espera o {@code put} do espelho; pedidos seguidos se fundem no último, uma execução por vez; o
 * reset descarta a gravação pendente; o fechamento não espera a gravação em curso.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WriterEpochMirrorWriterTest {

    private static final Map<String, Long> A = Map.of("A", 1L);
    private static final Map<String, Long> B = Map.of("A", 1L, "B", 2L);
    private static final Map<String, Long> C = Map.of("A", 1L, "B", 2L, "C", 3L);

    /** Uma thread virtual por execução, como em produção, com como esperar todas terminarem. */
    private static final class VirtualThreadExecutor implements Executor {
        private final List<Thread> threads = new CopyOnWriteArrayList<>();

        @Override
        public void execute(Runnable execution) {
            Thread thread = Thread.ofVirtual().unstarted(execution);
            threads.add(thread);
            thread.start();
        }

        /** Uma execução agenda a seguinte antes de terminar, então o laço também alcança as reagendadas. */
        void joinAll() throws InterruptedException {
            for (int i = 0; i < threads.size(); i++) {
                join(threads.get(i));
            }
        }
    }

    /** Executor que só guarda as execuções agendadas: o teste decide quando e em que thread cada uma roda. */
    private static final class ManualExecutor implements Executor {
        private final List<Runnable> executions = new CopyOnWriteArrayList<>();

        @Override
        public void execute(Runnable execution) {
            executions.add(execution);
        }

        int scheduled() {
            return executions.size();
        }

        void run(int index) {
            executions.get(index).run();
        }

        Thread start(int index) {
            return Thread.ofPlatform().daemon().start(executions.get(index));
        }

        /** Roda em ordem as execuções ainda não rodadas, inclusive as que elas agendarem. */
        void runFrom(int first) {
            for (int i = first; i < executions.size(); i++) {
                run(i);
            }
        }
    }

    /** Gravação que registra o que grava; a primeira fica presa até {@link #release}. */
    private static final class StuckFirstWrite implements Consumer<Map<String, Long>> {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final List<Map<String, Long>> written = new CopyOnWriteArrayList<>();
        private volatile boolean interrupted;

        @Override
        public void accept(Map<String, Long> voters) {
            written.add(voters);
            if (written.size() == 1) {
                started.countDown();
                interrupted = !awaitQuietly(released);
            }
        }

        void awaitStarted() throws InterruptedException {
            assertTrue(started.await(30, TimeUnit.SECONDS), "a primeira gravação começou");
        }

        void release() {
            released.countDown();
        }
    }

    /** Espera sem limite; {@code false} se a thread foi interrompida. */
    private static boolean awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void awaitState(Thread thread, Thread.State state) throws InterruptedException {
        while (thread.getState() != state) {
            assertTrue(thread.isAlive(), "a thread terminou sem passar por " + state);
            Thread.sleep(1);
        }
    }

    private static void join(Thread thread) throws InterruptedException {
        thread.join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(thread.isAlive(), "a thread terminou");
    }

    /** Configuração {@code voters} que roda {@code during} enquanto o pedido a copia, com o pedido já criado. */
    private static Map<String, Long> votersCopiedDuring(Map<String, Long> voters, Runnable during) {
        Runnable duringFirstRead = once(during);
        return new AbstractMap<>() {
            @Override
            public Set<Entry<String, Long>> entrySet() {
                duringFirstRead.run();
                return voters.entrySet();
            }
        };
    }

    /** Com threads virtuais, como em produção: os pedidos voltam com a gravação presa e se fundem no último. */
    @Test
    void pedidoVoltaNaHoraComAGravacaoBloqueadaEPedidosSeFundemNoUltimo() throws Exception {
        VirtualThreadExecutor executor = new VirtualThreadExecutor();
        StuckFirstWrite write = new StuckFirstWrite();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(write, executor, Duration.ZERO);
        writer.request(A);
        write.awaitStarted();
        Thread requests = Thread.ofPlatform().daemon().start(() -> {
            writer.request(B);
            writer.request(C);
        });
        // A gravação só é solta depois: se um pedido a esperasse, esta thread não terminaria.
        join(requests);
        assertEquals(List.of(A), write.written, "a primeira gravação segue presa");
        write.release();
        executor.joinAll();
        assertEquals(List.of(A, C), write.written, "o primeiro e o último; o do meio se fundiu");
        assertEquals(2, writer.applied());
    }

    @Test
    void resetDescartaAGravacaoPendenteENaoRecolocaAMarca() {
        List<Runnable> queued = new ArrayList<>();
        List<Map<String, Long>> applied = new ArrayList<>();
        List<String> cleared = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(applied::add, queued::add, Duration.ZERO);
        writer.request(Map.of("A", 1L));
        writer.clear(() -> cleared.add("limpo"));
        queued.forEach(Runnable::run);
        assertEquals(List.of(), applied, "a gravação agendada antes do reset não recoloca a marca");
        assertEquals(List.of("limpo"), cleared);
    }

    /** Com a primeira gravação presa, N pedidos dão só mais uma gravação, a última, e uma só execução por vez. */
    @Test
    void comAGravacaoPresaNPedidosDaoSoAPrimeiraEAUltimaComUmaExecucaoPorVez() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        StuckFirstWrite write = new StuckFirstWrite();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(write, executor, Duration.ZERO);
        writer.request(Map.of("A", 0L));
        Thread first = executor.start(0);
        write.awaitStarted();
        for (long i = 1; i <= 50; i++) {
            writer.request(Map.of("A", i));
            assertEquals(1, executor.scheduled(), "nenhuma execução além da que está gravando");
        }
        write.release();
        join(first);
        assertEquals(2, executor.scheduled(), "uma execução para os 50 pedidos");
        executor.runFrom(1);
        assertEquals(2, executor.scheduled());
        assertEquals(List.of(Map.of("A", 0L), Map.of("A", 50L)), write.written);
        assertEquals(2, writer.applied());
    }

    /**
     * A última configuração pedida é a última gravada, com o escalonamento mais hostil: se o segundo pedido ganhar
     * execução própria, ela para no lock com ele na mão, e a do terceiro passa à frente (na thread que segura o
     * lock, como na passagem de um lock não justo).
     */
    @Test
    void aUltimaConfiguracaoPedidaEAUltimaGravada() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<Map<String, Long>> written = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            written.add(voters);
            if (written.size() == 1) {
                started.countDown();
                awaitQuietly(release);
                executor.runFrom(2);
            }
        }, executor, Duration.ZERO);
        writer.request(A);
        Thread first = executor.start(0);
        assertTrue(started.await(30, TimeUnit.SECONDS));
        writer.request(B);
        Thread second = null;
        if (executor.scheduled() > 1) {
            second = executor.start(1);
            awaitState(second, Thread.State.WAITING);
        }
        writer.request(C);
        release.countDown();
        join(first);
        if (second != null) {
            join(second);
        } else {
            executor.runFrom(1);
        }
        assertEquals(C, written.getLast(), "gravadas: " + written);
    }

    /** O pedido só sai da fila com o lock: um pedido novo durante a espera do lock (reset em curso) o substitui. */
    @Test
    void pedidoFeitoComAExecucaoEsperandoOLockSubstituiOAnterior() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, executor, Duration.ZERO);
        CountDownLatch clearing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread reset = Thread.ofPlatform().daemon().start(() -> writer.clear(() -> {
            clearing.countDown();
            awaitQuietly(release);
        }));
        assertTrue(clearing.await(30, TimeUnit.SECONDS));
        writer.request(A);
        Thread execution = executor.start(0);
        awaitState(execution, Thread.State.WAITING);
        writer.request(B);
        release.countDown();
        join(reset);
        join(execution);
        executor.runFrom(1);
        assertEquals(List.of(B), written);
    }

    /**
     * O instante do pedido perdido: imediatamente antes de soltar {@code scheduled}. O pedido não agenda (a vaga está
     * ocupada), então a leitura de {@code pending} tem de vir depois da soltura; lida antes, o pedido fica parado.
     */
    @Test
    void pedidoImediatamenteAntesDeSoltarAVagaDisparaOutraExecucao() {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, executor, Duration.ZERO);
        writer.beforeReleaseHook(once(() -> {
            writer.request(B);
            assertEquals(1, executor.scheduled(), "a execução em curso ainda ocupa a vaga");
        }));
        writer.request(A);
        executor.run(0);
        assertEquals(2, executor.scheduled(), "o pedido feito no fim da execução agendou outra");
        executor.runFrom(1);
        assertEquals(List.of(A, B), written);
        assertEquals(2, executor.scheduled(), "sem pedido novo, nenhuma execução a mais");
    }

    /** O caso simétrico: logo depois da soltura, o pedido agenda a própria execução; a que termina, nenhuma. */
    @Test
    void pedidoLogoDepoisDeSoltarAVagaAgendaUmaSoExecucao() {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, executor, Duration.ZERO);
        writer.afterReleaseHook(once(() -> {
            writer.request(B);
            assertEquals(2, executor.scheduled(), "a vaga já está livre");
        }));
        writer.request(A);
        executor.run(0);
        assertEquals(2, executor.scheduled(), "a execução que terminou não agendou outra para o mesmo pedido");
        executor.runFrom(1);
        assertEquals(List.of(A, B), written);
        assertEquals(2, executor.scheduled());
    }

    @Test
    void resetSeguidoDePedidoNoFimDaExecucaoDisparaOutra() {
        ManualExecutor executor = new ManualExecutor();
        List<Object> events = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(events::add, executor, Duration.ZERO);
        writer.beforeReleaseHook(once(() -> {
            writer.request(B);
            writer.clear(() -> events.add("limpo"));
            writer.request(C);
        }));
        writer.request(A);
        executor.run(0);
        assertEquals(2, executor.scheduled(), "o pedido posterior ao reset agendou outra execução");
        executor.runFrom(1);
        assertEquals(List.of(A, "limpo", C), events);
    }

    /** Roda {@code action} só na primeira vez. */
    private static Runnable once(Runnable action) {
        AtomicBoolean done = new AtomicBoolean();
        return () -> {
            if (done.compareAndSet(false, true)) {
                action.run();
            }
        };
    }

    @Test
    void excecaoNaGravacaoNaoImpedeAsSeguintes() {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new ArrayList<>();
        AtomicReference<WriterEpochMirrorWriter> self = new AtomicReference<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            if (voters.equals(A)) {
                self.get().request(B);
                throw new IllegalStateException("sem líder");
            }
            written.add(voters);
        }, executor, Duration.ZERO);
        self.set(writer);
        writer.request(A);
        executor.run(0);
        assertEquals(2, executor.scheduled(), "o pedido feito durante a gravação que falhou agendou outra execução");
        executor.runFrom(1);
        writer.request(C);
        executor.runFrom(2);
        assertEquals(List.of(B, C), written);
        assertEquals(2, writer.applied());
    }

    /** O {@link Error} chega ao executor (não é engolido) e não prende a vaga. */
    @Test
    void errorNaGravacaoSaiParaOExecutorENaoImpedeAsSeguintes() {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new ArrayList<>();
        AtomicReference<WriterEpochMirrorWriter> self = new AtomicReference<>();
        Error failure = new OutOfMemoryError("simulado");
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            if (voters.equals(A)) {
                self.get().request(B);
                throw failure;
            }
            written.add(voters);
        }, executor, Duration.ZERO);
        self.set(writer);
        writer.request(A);
        assertSame(failure, assertThrows(OutOfMemoryError.class, () -> executor.run(0)));
        assertEquals(2, executor.scheduled(), "o pedido feito durante a gravação que falhou agendou outra execução");
        executor.runFrom(1);
        writer.request(C);
        executor.runFrom(2);
        assertEquals(List.of(B, C), written);
    }

    /**
     * Interrompida na espera do intervalo, a execução termina sem gravar nem se reagendar sozinha; o pedido seguinte
     * agenda outra, que volta a esperar o intervalo. O intervalo de uma hora garante que há o que esperar.
     */
    @Test
    void interrupcaoNaEsperaDoIntervaloNaoImpedeAExecucaoSeguinte() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, executor, Duration.ofHours(1));
        writer.request(A);
        executor.run(0);
        writer.request(B);
        Thread.currentThread().interrupt();
        executor.run(1);
        assertTrue(Thread.interrupted(), "a interrupção continua sinalizada na thread");
        assertEquals(2, executor.scheduled(), "o pedido que ficou espera o próximo");

        writer.beforeReleaseHook(once(() -> writer.request(C)));
        writer.request(B);
        assertEquals(3, executor.scheduled(), "o pedido seguinte agenda outra execução");
        Thread.currentThread().interrupt();
        executor.run(2);
        assertTrue(Thread.interrupted());
        assertEquals(4, executor.scheduled(), "o pedido feito no fim da execução interrompida também");
        Thread waiting = executor.start(3);
        awaitState(waiting, Thread.State.TIMED_WAITING);
        waiting.interrupt();
        join(waiting);
        assertEquals(List.of(A), written);
    }

    /** A gravação que falhou também conta para o intervalo: com o catálogo fora, o escritor não insiste sem pausa. */
    @Test
    void gravacaoSeguinteAUmaFalhaEsperaOIntervaloMinimo() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> attempts = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(voters -> {
            attempts.add(voters);
            throw new IllegalStateException("sem líder");
        }, executor, Duration.ofHours(1));
        writer.request(A);
        executor.run(0);
        writer.request(B);
        Thread second = executor.start(1);
        awaitState(second, Thread.State.TIMED_WAITING);
        assertEquals(List.of(A), attempts, "a segunda gravação espera o intervalo");
        second.interrupt();
        join(second);
        assertEquals(List.of(A), attempts);
        assertTrue(WriterEpochRequestHandler.MIRROR_MIN_INTERVAL.isPositive(), "produção tem intervalo mínimo");
    }

    /**
     * O espelho montado para produção usa o intervalo mínimo. Interrompida antes de começar, a segunda execução só
     * deixa de gravar se tiver intervalo a esperar. O relógio não mede nada: descarta a rodada em que a máquina parou
     * por mais que o intervalo entre as duas execuções.
     */
    @Test
    void ambienteDeProducaoEsperaOIntervaloMinimoEntreGravacoes() {
        for (int round = 0; round < 20; round++) {
            StuckCatalog catalog = new StuckCatalog("A", "B");
            catalog.release.countDown();
            ManualExecutor executor = new ManualExecutor();
            SwitchableLeader view = new SwitchableLeader();
            WriterEpochLeader.Environment environment = WriterEpochRequestHandler.environment("A", catalog, catalog,
                    view::reachableNodeIds, view, () -> true, Clock.systemUTC(), REQUEST_TIMEOUT, executor);
            long start = System.nanoTime();
            environment.mirror(A);
            executor.run(0);
            environment.mirror(B);
            Thread.currentThread().interrupt();
            executor.run(1);
            assertTrue(Thread.interrupted(), "a interrupção continua sinalizada na thread");
            if (System.nanoTime() - start < WriterEpochRequestHandler.MIRROR_MIN_INTERVAL.toNanos()) {
                assertEquals(List.of("A"), catalog.puts, "a segunda gravação espera o intervalo");
                return;
            }
        }
        fail("nenhuma rodada coube no intervalo mínimo");
    }

    @Test
    void execucaoRecusadaPeloExecutorNaoImpedeOPedidoSeguinte() {
        ManualExecutor executor = new ManualExecutor();
        AtomicReference<Throwable> refusal = new AtomicReference<>();
        List<Map<String, Long>> written = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, execution -> {
            if (refusal.get() instanceof RuntimeException e) {
                throw e;
            }
            if (refusal.get() instanceof Error e) {
                throw e;
            }
            executor.execute(execution);
        }, Duration.ZERO);

        refusal.set(new RejectedExecutionException("cheio"));
        writer.request(A);
        assertEquals(0, executor.scheduled());
        refusal.set(null);
        writer.request(B);
        executor.runFrom(0);
        assertEquals(List.of(B), written);

        // Falha do executor que não é recusa: sai para quem pediu, sem prender a vaga.
        refusal.set(new OutOfMemoryError("sem thread nativa"));
        assertThrows(OutOfMemoryError.class, () -> writer.request(A));
        refusal.set(null);
        writer.request(C);
        executor.runFrom(1);
        assertEquals(List.of(B, C), written);

        // Recusa ao reagendar no fim da execução: o pedido fica para a execução do seguinte.
        writer.beforeReleaseHook(once(() -> {
            refusal.set(new RejectedExecutionException("cheio"));
            writer.request(B);
        }));
        writer.request(A);
        executor.run(2);
        assertEquals(3, executor.scheduled());
        refusal.set(null);
        writer.request(C);
        executor.runFrom(3);
        assertEquals(List.of(B, C, A, C), written);
    }

    /**
     * O caso que a geração protege: um pedido criado antes do reset só chega à fila depois dele. Sem a conferência
     * da geração, a execução recolocaria a marca depois do reset.
     */
    @Test
    void pedidoCriadoAntesDoResetEPostoNaFilaDepoisNaoGravaDepoisDele() {
        ManualExecutor executor = new ManualExecutor();
        List<Object> events = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(events::add, executor, Duration.ZERO);
        writer.request(votersCopiedDuring(B, () -> writer.clear(() -> events.add("limpo"))));
        assertEquals(1, executor.scheduled(), "o pedido foi posto na fila depois do reset");
        executor.runFrom(0);
        assertEquals(List.of("limpo"), events, "o pedido anterior ao reset não recoloca a marca");
        assertEquals(0, writer.applied());

        writer.request(C);
        executor.runFrom(1);
        assertEquals(List.of("limpo", C), events, "o pedido posterior ao reset grava");
    }

    /** O pedido anterior ao reset, posto na fila por último, não descarta o que foi feito depois do reset. */
    @Test
    void pedidoAnteriorAoResetNaoTomaOLugarDoPosterior() {
        ManualExecutor executor = new ManualExecutor();
        List<Object> events = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(events::add, executor, Duration.ZERO);
        writer.request(votersCopiedDuring(A, () -> {
            writer.clear(() -> events.add("limpo"));
            writer.request(B);
        }));
        executor.runFrom(0);
        assertEquals(List.of("limpo", B), events);
    }

    /**
     * Reset pedido com uma gravação em curso e outra pendente: espera a primeira terminar e, depois dele, nenhuma
     * das duas grava.
     */
    @Test
    void resetEsperaAGravacaoEmCursoENadaAnteriorAEleGravaDepois() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        StuckFirstWrite write = new StuckFirstWrite();
        List<Object> atClear = new CopyOnWriteArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(write, executor, Duration.ZERO);
        writer.request(A);
        Thread first = executor.start(0);
        write.awaitStarted();
        writer.request(B);
        Thread reset = Thread.ofPlatform().daemon().start(() -> writer.clear(() -> atClear.add(writer.applied())));
        awaitState(reset, Thread.State.WAITING);
        assertEquals(List.of(), atClear, "o reset espera a gravação em curso");
        write.release();
        join(reset);
        join(first);
        executor.runFrom(1);
        assertEquals(List.of(1L), atClear, "a limpeza rodou depois da gravação em curso");
        assertEquals(List.of(A), write.written, "o pedido pendente foi descartado pelo reset");
    }

    /** O fechamento só sinaliza: volta com a gravação presa, sem interrompê-la, e nenhuma outra começa. */
    @Test
    void fechamentoNaoEsperaNemInterrompeAGravacaoPresaENenhumaOutraComeca() throws Exception {
        ManualExecutor executor = new ManualExecutor();
        StuckFirstWrite write = new StuckFirstWrite();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(write, executor, Duration.ZERO);
        writer.request(A);
        Thread first = executor.start(0);
        write.awaitStarted();
        writer.request(B);
        Thread closing = Thread.ofPlatform().daemon().start(writer::close);
        join(closing);
        assertTrue(writer.closed());
        assertTrue(first.isAlive(), "a gravação presa segue em curso");
        writer.request(C);
        write.release();
        join(first);
        assertFalse(write.interrupted, "a gravação presa não foi interrompida");
        writer.request(C);
        assertEquals(1, executor.scheduled(), "nenhuma execução agendada depois do fechamento");
        assertEquals(List.of(A), write.written);
        assertEquals(1, writer.applied());
    }

    @Test
    void execucaoJaAgendadaNoFechamentoNaoGrava() {
        ManualExecutor executor = new ManualExecutor();
        List<Map<String, Long>> written = new ArrayList<>();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(written::add, executor, Duration.ZERO);
        writer.request(A);
        // O pedido em andamento durante o fechamento chega à fila depois dele.
        writer.request(votersCopiedDuring(B, writer::close));
        executor.runFrom(0);
        assertEquals(List.of(), written);
        assertEquals(1, executor.scheduled());
    }

    /**
     * O caminho de produção: {@link WriterEpochRequestHandler#close} volta com o {@code put} do espelho preso, e a
     * gravação em curso não passa ao nó seguinte do catálogo.
     */
    @Test
    void fechamentoDoHandlerNaoEsperaOPutPresoENenhumPutNovoComeca() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, new SwitchableLeader());
        WriterEpochRequestHandler handler = handler(environment);
        environment.mirror(C);
        assertTrue(catalog.started.await(30, TimeUnit.SECONDS), "o primeiro put do espelho está preso");
        Thread closing = Thread.ofPlatform().daemon().start(handler::close);
        join(closing);
        environment.mirror(C);
        catalog.release.countDown();
        // Sem gravação em curso, o reset obtém o lock: a execução que estava presa já terminou.
        environment.clearMirror(Set.of());
        assertEquals(1, catalog.puts.size(), "nenhum put novo depois do fechamento: " + catalog.puts);
        assertFalse(catalog.interrupted, "o put preso não foi interrompido");
    }

    /** O fechamento com a gravação à espera do lock do status do nó: o {@code put} ainda não começou e não começa. */
    @Test
    void fechamentoComAGravacaoEsperandoOLockDoNoNaoFazOPut() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, new SwitchableLeader());
        WriterEpochRequestHandler handler = handler(environment);
        try (var guard = CoordinationLocks.acquire(catalog)) {
            environment.mirror(C);
            assertTrue(catalog.lockRequested.await(30, TimeUnit.SECONDS), "a gravação chegou ao lock do nó");
            handler.close();
        }
        catalog.release.countDown();
        environment.clearMirror(Set.of());
        assertEquals(List.of(), catalog.puts);
    }

    /** Perdida a liderança com o primeiro {@code put} preso, a gravação não passa ao nó seguinte do catálogo. */
    @Test
    void gravacaoEmCursoParaNoNoSeguinteQuandoALiderancaSePerde() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        SwitchableLeader view = new SwitchableLeader();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, view);
        environment.mirror(C);
        assertTrue(catalog.started.await(30, TimeUnit.SECONDS), "o primeiro put do espelho está preso");
        view.leader = false;
        catalog.release.countDown();
        // Barreira: o reset só obtém o lock quando a gravação em curso termina.
        environment.clearMirror(Set.of());
        assertEquals(1, catalog.puts.size(), "nenhum put novo do líder deposto: " + catalog.puts);
    }

    /** A liderança é conferida de novo sob o lock do nó, logo antes do {@code put}. */
    @Test
    void liderancaPerdidaNaEsperaDoLockDoNoNaoFazOPut() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        SwitchableLeader view = new SwitchableLeader();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, view);
        try (var guard = CoordinationLocks.acquire(catalog)) {
            environment.mirror(C);
            assertTrue(catalog.lockRequested.await(30, TimeUnit.SECONDS), "a gravação chegou ao lock do nó");
            view.leader = false;
        }
        catalog.release.countDown();
        environment.clearMirror(Set.of());
        assertEquals(List.of(), catalog.puts);
    }

    /** O reset já aceito termina depois do fechamento: as marcas saem, sem recolocar nem deixar nenhuma. */
    @Test
    void limpezaDoResetDepoisDoFechamentoTiraAsMarcas() {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        catalog.release.countDown();
        catalog.markVoters("A", "B");
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, new SwitchableLeader());
        handler(environment).close();
        environment.clearMirror(List.of("A", "B", "C"));
        assertEquals(List.of("A", "B"), catalog.puts, "só os nós com marca são gravados");
        assertTrue(catalog.nodesLocal().stream().noneMatch(StorageNodeStatus::writerEpochVoter));
    }

    /** A marca que o reset não conseguiu tirar vira aviso com o nó, e as dos outros nós saem assim mesmo. */
    @Test
    void falhaDaLimpezaDoResetViraAvisoENaoImpedeADosOutrosNos() {
        StuckCatalog catalog = new StuckCatalog("A", "B", "C");
        catalog.release.countDown();
        catalog.markVoters("A", "B");
        catalog.failingNode = "A";
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, new SwitchableLeader());
        List<LogRecord> warnings = warningsDuring(() -> environment.clearMirror(List.of("A", "B")));
        assertEquals(1, warnings.size(), "um aviso, do nó que falhou");
        assertTrue(warnings.getFirst().getMessage().contains("não confirmado para A"), warnings.getFirst().getMessage());
        assertEquals(List.of("A", "B"), catalog.puts);
        assertFalse(catalog.nodes.get("B").writerEpochVoter(), "a marca do outro nó saiu");
    }

    /** Os avisos que o {@link WriterEpochRequestHandler} emite durante {@code action}. */
    private static List<LogRecord> warningsDuring(Runnable action) {
        List<LogRecord> warnings = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel() == Level.WARNING) {
                    warnings.add(record);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(WriterEpochRequestHandler.class.getName());
        logger.addHandler(capture);
        try {
            action.run();
        } finally {
            logger.removeHandler(capture);
        }
        return warnings;
    }

    /**
     * A liderança muda depois da conferência e antes da gravação, e o operador drena o nó no líder novo: a gravação
     * do líder deposto é recusada em vez de levar a ele o status copiado antes do drain.
     */
    @Test
    void drainNoLiderNovoPermaneceComAGravacaoDoLiderDepostoEmCurso() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A");
        SwitchableLeader view = new SwitchableLeader();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, view);
        environment.mirror(A);
        assertTrue(catalog.started.await(30, TimeUnit.SECONDS), "a gravação passou da conferência da liderança");
        catalog.loseLeadership(view);
        catalog.newLeaderNodes.computeIfPresent("A", (id, status) -> status.withState(NodeState.DRAINING, 1L));
        catalog.release.countDown();
        // Barreira: o reset só obtém o lock quando a gravação em curso termina.
        environment.clearMirror(Set.of());
        assertEquals(NodeState.DRAINING, catalog.newLeaderNodes.get("A").state(), "o drain do operador permanece");
        assertFalse(catalog.newLeaderNodes.get("A").writerEpochVoter(), "nada do líder deposto chegou ao novo");
        assertFalse(catalog.nodes.get("A").writerEpochVoter(), "a gravação recusada foi descartada");
    }

    /** O mesmo, com o nó esquecido no líder novo: ele não volta ao catálogo. */
    @Test
    void noEsquecidoNoLiderNovoNaoReapareceComAGravacaoDoLiderDepostoEmCurso() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A");
        SwitchableLeader view = new SwitchableLeader();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, view);
        environment.mirror(A);
        assertTrue(catalog.started.await(30, TimeUnit.SECONDS), "a gravação passou da conferência da liderança");
        catalog.loseLeadership(view);
        catalog.newLeaderNodes.remove("A");
        catalog.release.countDown();
        environment.clearMirror(Set.of());
        assertEquals(Map.of(), catalog.newLeaderNodes, "o nó esquecido não reaparece");
    }

    /** O nó que sai do catálogo enquanto a gravação espera o lock dele não é gravado de volta. */
    @Test
    void noQueSaiuDoCatalogoNaEsperaDoLockNaoEGravado() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A");
        catalog.release.countDown();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, new SwitchableLeader());
        try (var guard = CoordinationLocks.acquire(catalog)) {
            environment.mirror(A);
            assertTrue(catalog.lockRequested.await(30, TimeUnit.SECONDS), "a gravação chegou ao lock do nó");
            catalog.nodes.remove("A");
        }
        environment.clearMirror(Set.of());
        assertEquals(List.of(), catalog.puts);
        assertEquals(Map.of(), catalog.nodes);
    }

    /** Reset com a liderança perdida no meio: a marca fica, o aviso diz por quê, e o líder novo não é tocado. */
    @Test
    void limpezaDoResetComLiderancaPerdidaDeixaAMarcaEAvisa() throws Exception {
        StuckCatalog catalog = new StuckCatalog("A");
        catalog.markVoters("A");
        SwitchableLeader view = new SwitchableLeader();
        WriterEpochLeader.Environment environment = productionEnvironment(catalog, view);
        AtomicReference<List<LogRecord>> warnings = new AtomicReference<>();
        Thread reset = Thread.ofPlatform().daemon()
                .start(() -> warnings.set(warningsDuring(() -> environment.clearMirror(List.of("A")))));
        assertTrue(catalog.started.await(30, TimeUnit.SECONDS), "a limpeza chegou à gravação");
        catalog.loseLeadership(view);
        catalog.newLeaderNodes.computeIfPresent("A", (id, status) -> status.withState(NodeState.DRAINING, 1L));
        catalog.release.countDown();
        join(reset);
        assertEquals(NodeState.DRAINING, catalog.newLeaderNodes.get("A").state(), "o drain do operador permanece");
        assertTrue(catalog.newLeaderNodes.get("A").writerEpochVoter(), "a marca continua no catálogo");
        assertEquals(1, warnings.get().size());
        String message = warnings.get().getFirst().getMessage();
        assertTrue(message.contains("não confirmado para A: este nó não é mais o líder"), message);
        assertTrue(message.contains("a marca de votante pode continuar no catálogo"), message);
    }

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);

    /** Visão de liderança com os três nós alcançáveis; este nó é o líder até {@link #leader} mudar. */
    private static final class SwitchableLeader implements PlacementRequestHandler.LeaderView {
        private volatile boolean leader = true;

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of(leader ? "A" : "B");
        }

        @Override
        public Set<String> reachableNodeIds() {
            return Set.of("A", "B", "C");
        }
    }

    private static WriterEpochLeader.Environment productionEnvironment(StuckCatalog catalog, SwitchableLeader view) {
        return WriterEpochRequestHandler.environment("A", catalog, catalog, view::reachableNodeIds, view, () -> true,
                Clock.systemUTC(), REQUEST_TIMEOUT);
    }

    private static WriterEpochRequestHandler handler(WriterEpochLeader.Environment environment) {
        return new WriterEpochRequestHandler(new MigrationCommitDurabilityTest.FakeTransport(), NodeId.of("A"),
                WriterEpochState.inMemory("A", WriterEpochRegister.blank(1L, 0L, false), () -> 1L, Set.of()),
                new MigrationCommitDurabilityTest.NoRpc(), new SwitchableLeader(), environment, REQUEST_TIMEOUT);
    }

    /**
     * Catálogo de nós sem marca de votante cuja primeira gravação de status fica presa até {@link #release}. Tem a
     * réplica deste nó e, depois de {@link #loseLeadership}, a do líder novo. A gravação só como líder recusa quando
     * este nó não lidera; {@link #putNodeStatus} encaminha ao líder novo, como o {@code put} do mapa distribuído.
     */
    private static final class StuckCatalog implements CatalogView, LeaderStatusWriter {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch lockRequested = new CountDownLatch(1);
        private final Map<String, StorageNodeStatus> nodes = new ConcurrentHashMap<>();
        private final List<String> puts = new CopyOnWriteArrayList<>();
        private final Map<String, StorageNodeStatus> newLeaderNodes = new ConcurrentHashMap<>();
        private volatile boolean leader = true;
        private volatile boolean interrupted;
        /** Nó cuja gravação de status falha; {@code null} = nenhum. */
        private volatile String failingNode;

        StuckCatalog(String... ids) {
            for (String id : ids) {
                nodes.put(id, new StorageNodeStatus(id, NodeState.ACTIVE, 0L, 0L, 0L, 0L));
            }
        }

        void markVoters(String... ids) {
            for (String id : ids) {
                nodes.computeIfPresent(id, (key, status) -> status.withWriterEpochVoterSince(1L));
            }
        }

        /** Passa a liderança a outro nó, que começa com a réplica deste. */
        void loseLeadership(SwitchableLeader view) {
            newLeaderNodes.putAll(nodes);
            leader = false;
            view.leader = false;
        }

        @Override
        public Optional<SeriesPlacement> placementStrong(String seriesKey) {
            return Optional.empty();
        }

        @Override
        public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
            return Optional.ofNullable(nodes.get(nodeId));
        }

        @Override
        public Collection<StorageNodeStatus> nodesLocal() {
            return List.copyOf(nodes.values());
        }

        @Override
        public Map<String, SeriesPlacement> placementsLocal() {
            return Map.of();
        }

        @Override
        public void putPlacement(String seriesKey, SeriesPlacement placement) {
            throw new UnsupportedOperationException("putPlacement");
        }

        @Override
        public Object nodeStatusLock(String nodeId) {
            lockRequested.countDown();
            return this;
        }

        @Override
        public void putNodeStatusAsLeader(StorageNodeStatus status) {
            enterWrite(status);
            if (!leader) {
                throw new NotLeaderException(status.nodeId(), null);
            }
            nodes.put(status.nodeId(), status);
        }

        @Override
        public void putNodeStatus(StorageNodeStatus status) {
            enterWrite(status);
            (leader ? nodes : newLeaderNodes).put(status.nodeId(), status);
        }

        private void enterWrite(StorageNodeStatus status) {
            puts.add(status.nodeId());
            if (puts.size() == 1) {
                started.countDown();
                interrupted = !awaitQuietly(release);
            }
            if (status.nodeId().equals(failingNode)) {
                throw new IllegalStateException("sem líder");
            }
        }
    }

    /** A alocação, sob o lock do alocador, devolve a época sem esperar o put do espelho (bloqueado aqui). */
    @Test
    void alocacaoNaoEsperaOPutDoEspelho() throws Exception {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        VirtualThreadExecutor executor = new VirtualThreadExecutor();
        StuckFirstWrite write = new StuckFirstWrite();
        WriterEpochMirrorWriter writer = new WriterEpochMirrorWriter(write, executor, Duration.ZERO);
        WriterEpochLeader.Environment base = view.environment("A");
        WriterEpochAllocator allocator = new WriterEpochAllocator(new WriterEpochLeader(view.waves(),
                new AsyncMirror(base, writer), Set.of()));
        List<Long> epochs = new CopyOnWriteArrayList<>();
        try {
            // O init já pede o espelho sob o lock do alocador: ele e as alocações têm de terminar com o put preso.
            Thread allocations = Thread.ofPlatform().daemon().start(() -> {
                allocator.init(cluster.ids(), Set.of(), Duration.ofSeconds(30));
                awaitQuietly(write.started);
                for (int i = 0; i < 20; i++) {
                    epochs.add(allocator.acquire("t", Duration.ofSeconds(30)));
                }
            });
            join(allocations);
            assertEquals(20, epochs.size(), "20 alocações com o put do espelho bloqueado");
            assertEquals(1, write.written.size(), "a primeira gravação segue presa");
            assertEquals(0, writer.applied());
        } finally {
            write.release();
            allocator.close();
        }
        executor.joinAll();
    }

    /** Ambiente que delega tudo e manda o espelho para o {@link WriterEpochMirrorWriter}, como o de produção. */
    private record AsyncMirror(WriterEpochLeader.Environment base, WriterEpochMirrorWriter writer)
            implements WriterEpochLeader.Environment {
        @Override
        public String self() {
            return base.self();
        }

        @Override
        public Set<String> catalogNodes() {
            return base.catalogNodes();
        }

        @Override
        public Set<String> meshStorageNodes() {
            return base.meshStorageNodes();
        }

        @Override
        public boolean reachable(String node) {
            return base.reachable(node);
        }

        @Override
        public boolean supportsRegister(String node) {
            return base.supportsRegister(node);
        }

        @Override
        public boolean mirrorVoter(String node) {
            return base.mirrorVoter(node);
        }

        @Override
        public boolean mirrorHistory() {
            return base.mirrorHistory();
        }

        @Override
        public void mirror(Map<String, Long> voters) {
            writer.request(voters);
        }

        @Override
        public void clearMirror(Collection<String> nodes) {
            writer.clear(() -> base.clearMirror(nodes));
        }

        @Override
        public boolean caughtUp() {
            return base.caughtUp();
        }

        @Override
        public long nowMillis() {
            return base.nowMillis();
        }

        @Override
        public long jitter() {
            return base.jitter();
        }

        @Override
        public long nonce() {
            return base.nonce();
        }

        @Override
        public void backoff() {
            base.backoff();
        }
    }
}
