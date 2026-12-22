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

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Gravação assíncrona do espelho de votantes do registrador de época ({@code writerEpochVoterSince} em
 * {@code ngrrd.nodes}, 8.16.0). O líder reafirma o espelho a cada decisão e a cada alocação, sob o lock do alocador;
 * a gravação ({@code DistributedMap.put}, que pode esperar vários {@code requestTimeout} sem líder) não pode ficar
 * nesse caminho. Aqui o pedido só guarda a configuração mais recente e agenda uma execução fora do lock; pedidos
 * seguidos se fundem no último, e as execuções respeitam um intervalo mínimo.
 *
 * <p><b>Uma execução por vez.</b> {@code scheduled} fica verdadeiro do agendamento ao fim da execução, e o pedido só
 * sai de {@code pending} com o lock tomado, logo antes de gravar. Com uma gravação presa, os pedidos novos se fundem
 * em {@code pending} sem acumular execuções, e a última configuração pedida é a última gravada. Ao terminar, a
 * execução solta {@code scheduled} e só então relê {@code pending}: o pedido que achou {@code scheduled} ainda
 * verdadeiro aparece nessa leitura e ganha outra execução; o que chega depois da soltura agenda a sua.</p>
 *
 * <p><b>Falhas.</b> Nenhuma deixa {@code scheduled} preso. A gravação é de melhor esforço: {@link RuntimeException}
 * vai para o log e o pedido se perde (o líder reafirma o espelho na próxima alocação). {@link Error} não é engolido:
 * sai da execução para o executor, depois de soltar {@code scheduled}. Execução interrompida na espera do intervalo,
 * ou recusada pelo executor, deixa o pedido em {@code pending} para a execução do pedido seguinte.</p>
 *
 * <p><b>Reset.</b> A limpeza do {@code writer-epoch-reset} ({@link #clear}) é síncrona, espera a gravação em curso e
 * descarta o pedido pendente. A geração cobre o pedido criado antes do reset e posto em {@code pending} depois dele:
 * ele não recoloca a marca nem toma o lugar de um pedido posterior ao reset. A garantia vale no mesmo processo: a
 * geração não conhece um reset feito em outro nó. Quem grava ({@code apply}) confere a liderança para reduzir essa
 * janela, sem fechá-la (ver {@link WriterEpochRequestHandler#environment}).</p>
 *
 * <p><b>Fechamento.</b> {@link #close} só sinaliza: não espera nem interrompe a gravação em curso, e nenhuma outra
 * começa depois dele.</p>
 */
final class WriterEpochMirrorWriter implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochMirrorWriter.class.getName());

    private record Request(Map<String, Long> voters, long generation) {
    }

    private final Consumer<Map<String, Long>> apply;
    private final Executor executor;
    private final long minIntervalNanos;
    /** Exclusão entre a gravação e o reset; as execuções já não concorrem entre si. */
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicReference<Request> pending = new AtomicReference<>();
    /** Se há uma execução agendada ou em curso. */
    private final AtomicBoolean scheduled = new AtomicBoolean();
    private final AtomicLong generation = new AtomicLong();
    private final AtomicLong applied = new AtomicLong();
    private volatile long lastRunNanos;
    private volatile boolean ran;
    private volatile boolean closed;
    private volatile Runnable beforeReleaseHook = () -> {
    };
    private volatile Runnable afterReleaseHook = () -> {
    };

    /**
     * @param apply       grava as marcas da configuração dada (pode bloquear; roda fora do lock do alocador). Se fizer
     *                    várias gravações, deve parar entre elas quando {@link #closed()}, e conferir a liderança
     *                    antes de cada uma
     * @param executor    onde as gravações rodam; nunca na própria thread que pede
     * @param minInterval intervalo mínimo entre duas gravações
     */
    WriterEpochMirrorWriter(Consumer<Map<String, Long>> apply, Executor executor, Duration minInterval) {
        this.apply = Objects.requireNonNull(apply, "apply");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.minIntervalNanos = Math.max(0L, Objects.requireNonNull(minInterval, "minInterval").toNanos());
    }

    /** Pede a gravação do espelho de {@code voters}; volta na hora. Sem efeito depois de {@link #close}. */
    void request(Map<String, Long> voters) {
        // A geração é lida antes de tudo: um reset a partir daqui invalida este pedido.
        long created = generation.get();
        Request request = new Request(Map.copyOf(voters), created);
        pending.updateAndGet(current -> current != null && current.generation() > created ? current : request);
        schedule();
    }

    /** Limpeza síncrona (reset): descarta o pedido pendente e roda {@code clear} sem gravação concorrente. */
    void clear(Runnable clear) {
        lock.lock();
        try {
            generation.incrementAndGet();
            pending.set(null);
            clear.run();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Fecha sem esperar: a gravação em curso segue até o fim, sem interrupção, e nenhuma outra começa. Um
     * {@link #clear} em curso ou posterior não é afetado: é a parte final de um comando síncrono já aceito.
     */
    @Override
    public void close() {
        closed = true;
        pending.set(null);
    }

    /** Se o escritor foi fechado. */
    boolean closed() {
        return closed;
    }

    /** Gravações concluídas (testes e métricas). */
    long applied() {
        return applied.get();
    }

    /** Gancho de teste: roda imediatamente antes de o fim da execução soltar {@code scheduled}. */
    void beforeReleaseHook(Runnable hook) {
        this.beforeReleaseHook = Objects.requireNonNull(hook, "hook");
    }

    /** Gancho de teste: roda logo depois de o fim da execução soltar {@code scheduled}. */
    void afterReleaseHook(Runnable hook) {
        this.afterReleaseHook = Objects.requireNonNull(hook, "hook");
    }

    private void schedule() {
        if (closed || !scheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.execute(this::run);
        } catch (RejectedExecutionException e) {
            scheduled.set(false);
            LOGGER.log(Level.FINE, "Espelho do votante de época não agendado", e);
        } catch (RuntimeException | Error e) {
            scheduled.set(false);
            throw e;
        }
    }

    private void run() {
        Request leftPending = null;
        try {
            leftPending = writeLatest();
        } finally {
            release();
            // Só depois de soltar: quem pediu antes disto achou scheduled verdadeiro e não agendou.
            Request next = pending.get();
            if (next != null && next != leftPending) {
                schedule();
            }
        }
    }

    /** Solta a vaga da execução; os ganchos ficam colados à soltura, dos dois lados. */
    private void release() {
        beforeReleaseHook.run();
        scheduled.set(false);
        afterReleaseHook.run();
    }

    /**
     * Espera o intervalo mínimo e grava o pedido mais recente.
     *
     * @return o pedido deixado em {@code pending} porque a espera foi interrompida; {@code null} nos outros casos
     */
    private Request writeLatest() {
        if (!awaitInterval()) {
            return pending.get();
        }
        lock.lock();
        try {
            Request request = pending.getAndSet(null);
            if (request == null || closed || request.generation() != generation.get()) {
                return null;
            }
            try {
                apply.accept(request.voters());
                applied.incrementAndGet();
            } catch (RuntimeException e) {
                LOGGER.log(Level.FINE, "Espelho do votante de época não gravado", e);
            } finally {
                lastRunNanos = System.nanoTime();
                ran = true;
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    /** Espera o que falta do intervalo mínimo; {@code false} se a thread foi interrompida. */
    private boolean awaitInterval() {
        if (!ran) {
            return true;
        }
        long wait = lastRunNanos + minIntervalNanos - System.nanoTime();
        if (wait <= 0) {
            return true;
        }
        try {
            Thread.sleep(Duration.ofNanos(wait));
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
