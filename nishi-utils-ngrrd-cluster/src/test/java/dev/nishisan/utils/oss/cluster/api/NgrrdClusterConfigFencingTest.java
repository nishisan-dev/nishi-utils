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

package dev.nishisan.utils.oss.cluster.api;

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.metrics.LatencySnapshot;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * API pública da cerca por escritor no cliente (T7, spec 8.16.0 §3.3.4 e §6.5): {@link WriterOptions},
 * {@link ErrorCode#FENCED}, {@code client.requireFencing} (D40), os construtores da 8.15 (D32) e o default de
 * {@link NgrrdClusterClient#open(String, Map, Ngrrd.OpenOptions, WriterOptions)}.
 */
class NgrrdClusterConfigFencingTest {

    private static final Function<String, String> NO_ENV = name -> null;

    private static NgrrdClusterConfig fromYaml(String clientLines) {
        String yaml = "client:\n  id: c1\n  host: 127.0.0.1\n  seed: 127.0.0.1:9000\n" + clientLines;
        return NgrrdClusterConfig.fromYaml(yaml, NO_ENV);
    }

    private static NgrrdClusterConfig.Builder base() {
        return NgrrdClusterConfig.builder().clientId("c1").host("127.0.0.1").seed("127.0.0.1:9000");
    }

    @Test
    void requireFencingEFalsoPorPadraoEConfiguravelPeloBuilderEPeloYaml() {
        assertFalse(base().build().requireFencing());
        assertFalse(fromYaml("").requireFencing());
        assertTrue(base().requireFencing(true).build().requireFencing());
        assertTrue(fromYaml("  requireFencing: true\n").requireFencing());
        assertFalse(fromYaml("  requireFencing: false\n").requireFencing());
    }

    @Test
    @SuppressWarnings("deprecation")
    void construtoresDaOitoQuinzeContinuamEPreenchemOsPadroesDaCerca() {
        // D32: a assinatura exata da 8.15 de NgrrdClusterConfig e de ClientMetricsSnapshot continua compilando.
        NgrrdClusterConfig legacy = new NgrrdClusterConfig("c1", "127.0.0.1", 0, "127.0.0.1:9000", List.of(), null,
                500, Duration.ofMillis(200), 100_000L, NgrrdClusterConfig.BufferFullPolicy.BLOCK,
                Duration.ofSeconds(20), Duration.ofMinutes(5), Duration.ofMillis(100), Duration.ofSeconds(2),
                Duration.ofSeconds(30), Duration.ofSeconds(30), 2_000, null,
                NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        assertFalse(legacy.requireFencing());

        ClientMetricsSnapshot snapshot = new ClientMetricsSnapshot(1L, 2L, 3L, 4L, Map.of(), Map.of(), 5,
                LatencySnapshot.EMPTY, 6L, 7L, 8L, Map.of(), 9, 10L, 11);
        assertEquals(0L, snapshot.fenced());
        assertEquals(0L, snapshot.fencingDrainedOnReopen());
        assertEquals(0, snapshot.unfencedSeries());
    }

    @Test
    void writerOptionsExigeEpochPositivo() {
        assertEquals(7L, WriterOptions.epoch(7L).writerEpoch());
        assertEquals(new WriterOptions(7L), WriterOptions.epoch(7L));
        assertThrows(IllegalArgumentException.class, () -> WriterOptions.epoch(0L));
        assertThrows(IllegalArgumentException.class, () -> new WriterOptions(-1L));
        assertEquals(ErrorCode.FENCED, ErrorCode.valueOf("FENCED"));
    }

    @Test
    void openComWriterOptionsNoDefaultDaInterfaceSoAceitaWriterNulo() {
        AtomicReference<Object[]> delegated = new AtomicReference<>();
        NgrrdHandle handle = (NgrrdHandle) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {NgrrdHandle.class}, (proxy, method, args) -> null);
        NgrrdClusterClient client = (NgrrdClusterClient) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] {NgrrdClusterClient.class}, (proxy, method, args) -> {
                    if (method.isDefault()) {
                        return InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    if (method.getName().equals("open") && args.length == 3 && !(args[0] instanceof Path)) {
                        delegated.set(args);
                        return handle;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        Ngrrd.OpenOptions options = Ngrrd.OpenOptions.defaults();

        assertSame(handle, client.open("yaml", Map.of(), options, null), "sem writer, é a variante sem epoch");
        assertEquals("yaml", delegated.get()[0]);
        assertThrows(UnsupportedOperationException.class,
                () -> client.open("yaml", Map.of(), options, WriterOptions.epoch(1L)));
    }
}
