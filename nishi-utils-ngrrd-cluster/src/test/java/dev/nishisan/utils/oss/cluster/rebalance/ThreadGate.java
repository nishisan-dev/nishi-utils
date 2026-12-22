package dev.nishisan.utils.oss.cluster.rebalance;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Portão de teste que segura a primeira thread a passar por ele até {@link #open()}. Uma interrupção não abre o portão nem
 * se perde: a flag volta ligada na saída, como acontece com uma thread parada dentro de uma chamada de sistema. As threads
 * seguintes passam direto.
 */
final class ThreadGate implements Runnable {
    private static final long LIMIT_SECONDS = 60L;

    private final AtomicBoolean taken = new AtomicBoolean();
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch opened = new CountDownLatch(1);
    private volatile Thread holder;

    @Override
    public void run() {
        if (!taken.compareAndSet(false, true)) return;
        holder = Thread.currentThread();
        reached.countDown();
        boolean interrupted = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIMIT_SECONDS);
        try {
            while (true) {
                try {
                    if (!opened.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                        throw new IllegalStateException("portão de teste não foi aberto");
                    }
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    /** Espera uma thread chegar ao portão e a devolve. */
    Thread awaitHolder() throws InterruptedException {
        assertTrue(reached.await(CustodyHarness.AWAIT.toSeconds(), TimeUnit.SECONDS), "nenhuma thread chegou ao portão");
        return holder;
    }

    void open() {
        opened.countDown();
    }

    /** Roda {@code close} noutra thread e volta quando ele já sinalizou o encerramento: na espera limitada, ou terminado. */
    static Thread closing(Runnable close) throws InterruptedException {
        Thread closer = new Thread(close, "test-closer");
        closer.setDaemon(true);
        closer.start();
        CustodyHarness.awaitTrue("o close() chegou à espera", () -> closer.getState() == Thread.State.TIMED_WAITING
                || closer.getState() == Thread.State.TERMINATED);
        return closer;
    }

    static void join(Thread thread) throws InterruptedException {
        thread.join(CustodyHarness.AWAIT);
        assertTrue(!thread.isAlive(), "a thread " + thread.getName() + " não terminou");
    }
}
