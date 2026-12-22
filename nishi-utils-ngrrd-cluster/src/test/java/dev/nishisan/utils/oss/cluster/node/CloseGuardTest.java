package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.rebalance.ThreadGate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Um fechamento por vez: ver {@link CloseGuard}. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CloseGuardTest {
    private final CloseGuard guard = new CloseGuard();
    private final ThreadGate gate = new ThreadGate();
    private final AtomicInteger shutdowns = new AtomicInteger();

    @AfterEach
    void tearDown() {
        gate.open();
    }

    private Thread startHeldShutdown(CloseGuard target) throws InterruptedException {
        Thread first = new Thread(() -> target.run(() -> {
            gate.run();
            shutdowns.incrementAndGet();
        }), "test-first");
        first.setDaemon(true);
        first.start();
        gate.awaitHolder();
        return first;
    }

    @Test
    void reentradaNaMesmaThreadVoltaNaHora() {
        guard.run(() -> {
            guard.run(shutdowns::incrementAndGet);
            assertEquals(0, shutdowns.get(), "o fechamento aninhado não roda");
            shutdowns.incrementAndGet();
        });
        assertEquals(1, shutdowns.get());
    }

    @Test
    void repeticaoDepoisDeTerminadoNaoFazNada() {
        guard.run(shutdowns::incrementAndGet);
        guard.run(shutdowns::incrementAndGet);
        assertEquals(1, shutdowns.get());
    }

    @Test
    void fechamentoQueSaiuComErroEhRefeitoPelaChamadaSeguinte() {
        assertThrows(AssertionError.class, () -> guard.run(() -> {
            throw new AssertionError("falha");
        }));
        guard.run(shutdowns::incrementAndGet);
        assertEquals(1, shutdowns.get());
    }

    @Test
    void interromperQuemEsperaNaoEncurtaAEsperaNemPerdeAFlag() throws Exception {
        Thread first = startHeldShutdown(guard);
        AtomicBoolean flag = new AtomicBoolean();
        AtomicInteger seen = new AtomicInteger(-1);
        Thread second = ThreadGate.closing(() -> {
            guard.run(shutdowns::incrementAndGet);
            seen.set(shutdowns.get());
            flag.set(Thread.currentThread().isInterrupted());
        });
        second.interrupt();
        second.join(Duration.ofMillis(300));
        assertTrue(second.isAlive(), "a interrupção encurtou a espera");
        gate.open();
        ThreadGate.join(first);
        ThreadGate.join(second);
        assertEquals(1, seen.get(), "voltou depois do primeiro fechamento e sem repetir");
        assertTrue(flag.get(), "flag de interrupção perdida");
    }

    @Test
    void aFlagFicaDesligadaDuranteOFechamentoEVoltaEmQualquerSaida() throws Exception {
        AtomicBoolean during = new AtomicBoolean(true);
        AtomicBoolean afterStep = new AtomicBoolean(true);
        AtomicBoolean after = new AtomicBoolean();
        Thread closer = new Thread(() -> {
            Thread.currentThread().interrupt();
            assertThrows(AssertionError.class, () -> guard.run(() -> {
                during.set(Thread.currentThread().isInterrupted());
                Thread.currentThread().interrupt(); // como uma etapa que religa a flag
                guard.holdInterrupt();
                afterStep.set(Thread.currentThread().isInterrupted());
                throw new AssertionError("falha");
            }));
            after.set(Thread.currentThread().isInterrupted());
        }, "test-interrupted");
        closer.start();
        ThreadGate.join(closer);
        assertFalse(during.get(), "o fechamento começou com a flag ligada");
        assertFalse(afterStep.get(), "a etapa seguinte herdaria a flag");
        assertTrue(after.get(), "flag perdida na saída com erro");
    }

    /** Quem fecha o nó de um callback que segura um lock de que o fechamento precisa não trava as duas threads para sempre. */
    @Test
    void aEsperaTemLimiteENaoFechaPorConta() throws Exception {
        CloseGuard bounded = new CloseGuard(Duration.ofMillis(100));
        Thread first = startHeldShutdown(bounded);
        bounded.run(shutdowns::incrementAndGet);
        assertEquals(0, shutdowns.get(), "o segundo fechamento não roda por cima do primeiro");
        gate.open();
        ThreadGate.join(first);
        assertEquals(1, shutdowns.get());
    }
}
