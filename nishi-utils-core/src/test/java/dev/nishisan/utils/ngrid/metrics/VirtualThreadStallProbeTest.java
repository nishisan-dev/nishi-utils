/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.ngrid.metrics;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.testsupport.VirtualThreadCarriers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sonda de latência do scheduler de virtual threads ({@code NGRID_VT_STALL}).
 * <p>
 * O travamento é provocado com duas virtual threads presas em laço de CPU com paralelismo 2 (virtual
 * threads não são preemptadas): vale em qualquer JDK, ao contrário do pinning por monitor, que só
 * existe no JDK 21. Classe própria: o paralelismo é fixado no bloco {@code static}.
 */
class VirtualThreadStallProbeTest {

    static {
        VirtualThreadCarriers.limitParallelism(2);
    }

    private final Logger probeLogger = Logger.getLogger(VirtualThreadStallProbe.class.getName());
    private final List<String> markers = new CopyOnWriteArrayList<>();
    private final Handler capture = new Handler() {
        @Override
        public void publish(LogRecord record) {
            String message = record.getMessage();
            if (message != null && message.startsWith(VirtualThreadStallProbe.MARKER)) {
                markers.add(message);
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
        }
    };
    private ScheduledThreadPoolExecutor scheduler;

    @TempDir
    Path tempDir;

    @BeforeEach
    void setUp() {
        probeLogger.addHandler(capture);
        scheduler = new ScheduledThreadPoolExecutor(1, r -> {
            Thread thread = new Thread(r, "stall-probe-test-tick");
            thread.setDaemon(true);
            return thread;
        });
    }

    @AfterEach
    void tearDown() {
        probeLogger.removeHandler(capture);
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Scheduler travado gera NGRID_VT_STALL uma vez por janela de log, já durante o travamento")
    void schedulerTravadoGeraUmMarcadorPorJanela() throws Exception {
        assertTrue(VirtualThreadCarriers.observedCarriers() <= 2,
                "o paralelismo 2 precisa valer nesta fork, senão o teste não prova nada");
        VirtualThreadStallProbe probe = new VirtualThreadStallProbe("node-a", scheduler, Duration.ofMillis(50),
                Duration.ofMillis(300), Duration.ofSeconds(30));
        probe.start();
        try {
            Thread.sleep(300); // regime sem travamento
            assertEquals(0L, probe.stallCount());

            long stallMs = 1_500L;
            List<Thread> hogs = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                hogs.add(Thread.ofVirtual().name("carrier-hog-" + i).start(() -> spin(stallMs)));
            }
            // Ainda dentro do travamento a sonda já precisa ter avisado (pela thread de plataforma).
            Thread.sleep(stallMs - 300);
            assertEquals(1, markers.size(), "o aviso deve sair durante o travamento: " + markers);
            assertTrue(markers.get(0).contains("ongoing=true"), markers.get(0));
            assertTrue(markers.get(0).contains("node=node-a"), markers.get(0));
            for (Thread hog : hogs) {
                hog.join();
            }
            long deadline = System.currentTimeMillis() + 5_000;
            while (probe.stallCount() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(1L, probe.stallCount(), "a sonda presa no travamento conta um travamento quando roda");
            assertTrue(probe.maxDelayMillis() >= 300, "atraso medido: " + probe.maxDelayMillis());
            Thread.sleep(300);
            assertEquals(1, markers.size(), "a taxa de log limita a uma linha por janela: " + markers);
        } finally {
            probe.close();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    @DisplayName("Sem travamento a sonda não loga e mede atraso baixo")
    void semTravamentoNaoLoga() throws Exception {
        VirtualThreadStallProbe probe = new VirtualThreadStallProbe("node-b", scheduler, Duration.ofMillis(20),
                Duration.ofMillis(500), Duration.ofSeconds(30));
        probe.start();
        try {
            Thread.sleep(1_000);
        } finally {
            probe.close();
        }
        assertEquals(0L, probe.stallCount());
        assertEquals(List.of(), markers);
        assertTrue(probe.maxDelayMillis() < 500, "atraso medido: " + probe.maxDelayMillis());
    }

    @Test
    @DisplayName("Intervalo zero desliga a sonda e close cancela o agendamento")
    void intervaloZeroDesligaACloseCancela() {
        VirtualThreadStallProbe disabled = new VirtualThreadStallProbe("node-c", scheduler, Duration.ZERO,
                Duration.ofSeconds(1), Duration.ofSeconds(10));
        disabled.start();
        assertEquals(0, scheduler.getQueue().size(), "intervalo zero não agenda nada");

        VirtualThreadStallProbe enabled = new VirtualThreadStallProbe("node-c", scheduler, Duration.ofSeconds(1),
                Duration.ofSeconds(1), Duration.ofSeconds(10));
        enabled.start();
        enabled.start();
        assertEquals(1, scheduler.getQueue().size(), "start repetido agenda uma vez só");
        enabled.close();
        scheduler.purge();
        assertEquals(0, scheduler.getQueue().size(), "close cancela o agendamento");
    }

    @Test
    @DisplayName("Configuração da sonda: padrões prudentes e validação")
    void configuracaoDaSonda() {
        NGridConfig.Builder builder = NGridConfig.builder(new NodeInfo(NodeId.of("cfg"), "127.0.0.1", 1))
                .dataDirectory(tempDir);
        NGridConfig defaults = builder.build();
        assertEquals(Duration.ofSeconds(1), defaults.virtualThreadStallProbeInterval());
        assertEquals(Duration.ofSeconds(1), defaults.virtualThreadStallThreshold());

        NGridConfig tuned = NGridConfig.builder(new NodeInfo(NodeId.of("cfg"), "127.0.0.1", 1))
                .dataDirectory(tempDir)
                .virtualThreadStallProbeInterval(Duration.ZERO)
                .virtualThreadStallThreshold(Duration.ofMillis(250))
                .build();
        assertEquals(Duration.ZERO, tuned.virtualThreadStallProbeInterval());
        assertEquals(Duration.ofMillis(250), tuned.virtualThreadStallThreshold());

        assertThrows(IllegalArgumentException.class, () -> builder.virtualThreadStallProbeInterval(Duration.ofMillis(-1)));
        assertThrows(IllegalArgumentException.class, () -> builder.virtualThreadStallThreshold(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new VirtualThreadStallProbe("x", scheduler,
                Duration.ofSeconds(1), Duration.ZERO, Duration.ofSeconds(1)));
    }

    private static void spin(long millis) {
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        long sink = 0;
        while (System.nanoTime() < end) {
            sink += System.nanoTime() & 1L;
        }
        if (sink == Long.MIN_VALUE) {
            System.out.println(sink); // evita que o laço seja eliminado
        }
    }
}
