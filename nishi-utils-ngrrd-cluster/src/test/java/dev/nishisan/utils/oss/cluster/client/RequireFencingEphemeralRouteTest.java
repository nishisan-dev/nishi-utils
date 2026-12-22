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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.Window;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.B;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@code requireFencing} com rotas efêmeras (spec 8.17.0, §3.7): a falta do eco é guardada por nó, então recriar a rota
 * não grava mais um lote sem cerca.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class RequireFencingEphemeralRouteTest {

    private static final Duration PROBE = Duration.ofMillis(WriteDispatcher.UNFENCED_NODE_PROBE_MS);

    private final EphemeralRouteFixture fixture = new EphemeralRouteFixture();
    private final FakeWriterContext context = new FakeWriterContext().epoch(5L);
    /** {@code reportedAtEpochMs} do status local que anuncia a cerca; {@code -1} = não anuncia. */
    private final AtomicLong advertisedAt = new AtomicLong(-1L);

    @BeforeEach
    void setUp() {
        fixture.start(WriteFailureReporting.MARKS, 1, Duration.ofMillis(2));
        fixture.dispatcher.fencingPolicy(true, null, nodeId -> advertisedAt.get());
        fixture.nodes.legacy.add(A);
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    /**
     * Escreve numa rota nova e espera o OK sem eco torná-la terminal. Espera pelo aviso ao contexto, que sai depois do
     * registro do nó; o contador de rotas cercadas sobe antes dele.
     */
    private void writeWithoutEcho(String key, int batchesAfter) {
        int notified = context.terminals().size();
        fixture.write(context, key, 1L);
        Await.untilTrue("aviso de rota terminal sem o eco", AWAIT, () -> context.terminals().size() == notified + 1);
        assertEquals(1, fixture.dispatcher.fencedRoutesCount());
        assertEquals(batchesAfter, fixture.nodes.batchesTo(A).size());
        Await.untilTrue("rota terminal despejada", AWAIT, () -> fixture.evict() == 1);
    }

    private void assertRefused(String key) {
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE,
                assertThrows(NgrrdClusterException.class, () -> fixture.write(context, key, 2L)).code());
    }

    @Test
    void soUmLotePorNoSaiSemCercaPorMaisQueARotaSejaRecriada() {
        writeWithoutEcho("s1", 1);

        for (int i = 0; i < 5; i++) {
            assertRefused("s1");
            assertRefused("s" + (i + 2));
            fixture.evict();
        }

        assertEquals(1, fixture.nodes.batchesTo(A).size(), "nenhum outro lote saiu sem cerca");
        // Um nó que confirma a cerca não é afetado, nem um escritor sem época.
        fixture.write(context, B, "outra", 1L);
        fixture.dispatcher.flushSeriesSync("outra", B, AWAIT);
        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs("outra"));
        fixture.write(new FakeWriterContext(), "sem-epoca", 1L);
        fixture.flush("sem-epoca");
        assertEquals(Map.of(1L, 0L), fixture.nodes.acceptedEpochs("sem-epoca"));
    }

    @Test
    void recusaSaiComStatusMaisNovoQueAnunciaACerca() {
        advertisedAt.set(100L);
        writeWithoutEcho("s1", 1);
        assertRefused("s1");

        // O mesmo status, já visto no registro, não muda nada; um mais novo libera.
        assertRefused("s2");
        fixture.nodes.legacy.clear();
        advertisedAt.set(101L);
        fixture.write(context, "s1", 2L);
        fixture.write(context, "s2", 2L);
        fixture.dispatcher.flushAllSync();

        assertEquals(5L, fixture.nodes.acceptedEpochs("s1").get(2L));
        assertEquals(Map.of(2L, 5L), fixture.nodes.acceptedEpochs("s2"));
        assertEquals(0, fixture.dispatcher.unfencedSeries());
    }

    @Test
    void sondaValeQuandoARotaSaiEntreAConferenciaEAAdmissao() {
        writeWithoutEcho("s1", 1);
        fixture.nodes.legacy.clear();
        fixture.clock.advance(PROBE);
        AtomicInteger evicted = new AtomicInteger();
        fixture.once(Window.ADMISSION, () -> evicted.set(fixture.evict()));

        fixture.write(context, "s2", 1L);
        fixture.flush("s2");

        assertEquals(1, evicted.get(), "a rota saiu depois da conferência");
        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs("s2"));
    }

    @Test
    void sondaSemAmostraAdmitidaVoltaParaAProximaEscrita() {
        writeWithoutEcho("s1", 1);
        fixture.nodes.legacy.clear();
        fixture.clock.advance(PROBE);
        FakeWriterContext closing = new FakeWriterContext().epoch(5L);
        fixture.once(Window.ADMISSION, closing::close);
        assertEquals(ErrorCode.CLOSED,
                assertThrows(NgrrdClusterException.class, () -> fixture.write(closing, "s2", 1L)).code());
        assertEquals(1, fixture.nodes.batchesTo(A).size(), "nenhum lote saiu na vez gasta");

        fixture.write(context, "s3", 1L);
        fixture.flush("s3");

        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs("s3"));
    }

    @Test
    void recusaDoLiderNaSondaGastaAVez() {
        AtomicInteger lookups = new AtomicInteger();
        fixture.dispatcher.fencingPolicy(true, nodeId -> {
            lookups.incrementAndGet();
            return NodeCapabilities.Support.REFUSED;
        }, nodeId -> -1L);
        fixture.dispatcher.noteUnfenced("s1", EphemeralRouteFixture.GEN, A, 5L, "OPEN");
        fixture.clock.advance(PROBE);

        for (int i = 0; i < 5; i++) {
            assertRefused("s2");
        }

        assertEquals(1, lookups.get(), "uma leitura forte por intervalo de sondagem, não uma por escrita");
        assertEquals(0, fixture.nodes.batchesTo(A).size());
    }

    /** O eco de um lote enviado antes do registro pode ser de antes de o nó deixar de honrar a cerca. */
    @Test
    void ecoDeLoteEnviadoAntesDoRegistroNaoOEncerra() {
        fixture.nodes.legacy.clear();
        CountDownLatch gate = fixture.nodes.holdNextBatch();
        fixture.write(context, "s1", 1L);
        fixture.nodes.awaitHeld();
        fixture.dispatcher.noteUnfenced("outra", EphemeralRouteFixture.GEN, A, 5L, "OPEN");

        gate.countDown();
        fixture.flush("s1");
        fixture.settle(A);

        assertEquals(Map.of(1L, 5L), fixture.nodes.acceptedEpochs("s1"));
        assertRefused("s2");
    }

    @Test
    void depoisDoPrazoUmaSoRotaSondaONo() {
        writeWithoutEcho("s1", 1);
        fixture.clock.advance(PROBE.minusSeconds(30));
        assertRefused("s2");

        fixture.clock.advance(Duration.ofSeconds(30));
        writeWithoutEcho("s2", 2);
        assertRefused("s3");
        assertEquals(2, fixture.nodes.batchesTo(A).size(), "só a sonda saiu");

        // A sonda seguinte encontra o nó já com a cerca: o eco encerra a recusa para todas.
        fixture.nodes.legacy.clear();
        fixture.clock.advance(PROBE);
        CountDownLatch gate = fixture.nodes.holdNextBatch();
        fixture.write(context, "s4", 1L);
        fixture.nodes.awaitHeld();
        assertRefused("s5");
        gate.countDown();
        fixture.flush("s4");
        Await.untilTrue("recusa encerrada pelo eco", AWAIT, () -> {
            try {
                fixture.write(context, "s5", 3L);
                return true;
            } catch (NgrrdClusterException e) {
                return false;
            }
        });
        fixture.flush("s5");
        assertEquals(Map.of(3L, 5L), fixture.nodes.acceptedEpochs("s5"));
    }
}
