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
package dev.nishisan.utils.ngrid.replication;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * O seguidor mantém um único fetch em voo por tópico e só o dá como perdido depois do
 * {@code relayStreamFetchTimeout}. Antes, a resposta atrasada de um fetch já reenviado também liberava a
 * trava: cada resposta atrasada puxava mais um fetch com o reenviado ainda pendente, e com o líder travado
 * os fetches esperando por ele cresciam com a duração do travamento.
 */
class RelayStreamFetchInFlightTest {

    private static final String TOPIC = "map:inflight";
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final NodeId FOLLOWER = NodeId.of("aaa-follower");
    private static final long EPOCH = 3L;
    private static final Duration FETCH_TIMEOUT = Duration.ofMillis(1_500);

    @TempDir
    Path tempDir;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;

    @BeforeEach
    void setUp() throws Exception {
        scheduler = Executors.newScheduledThreadPool(2);
        transport = new ScriptedTransport(new NodeInfo(FOLLOWER, "127.0.0.1", 1),
                List.of(new NodeInfo(LEADER, "127.0.0.1", 2)));
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60), Duration.ofSeconds(60), 2,
                        null),
                scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1)
                        .strictConsistency(false)
                        .leaderLocalApply(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .relayStreamFetchTimeout(FETCH_TIMEOUT)
                        .operationTimeout(Duration.ofSeconds(5))
                        .dataDirectory(tempDir)
                        .build());
        manager.registerHandler(TOPIC, new ReplicationHandler() {
            @Override
            public void apply(UUID operationId, Object payload) {
                // o protocolo de fetch é o que está em teste
            }

            @Override
            public void installSnapshot(Object snapshot) {
                // não há snapshot neste teste
            }
        });
        manager.start();
        coordinator.start();
        adoptLeader();
    }

    @AfterEach
    void tearDown() throws Exception {
        manager.close();
        coordinator.close();
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Fetch com a resposta perdida só é reenviado depois do prazo, e o seguidor alcança o líder")
    void fetchPerdidoEReenviadoDepoisDoPrazoEOSeguidorAlcancaOLider() throws Exception {
        long firstAt = awaitFetches(1);
        assertEquals(1L, fetchFrom(0), "o primeiro fetch parte do cursor vazio");

        // A resposta do primeiro fetch se perde: nenhum outro sai enquanto ele está dentro do prazo.
        sleepUntil(firstAt + FETCH_TIMEOUT.toMillis() * 2 / 3);
        assertEquals(1, fetches(), "com um fetch do tópico pendente não se envia outro");

        long resentAt = awaitFetches(2);
        assertTrue(resentAt - firstAt >= FETCH_TIMEOUT.toMillis() - 100,
                "o reenvio só sai depois do prazo (saiu em " + (resentAt - firstAt) + " ms)");
        assertEquals(1L, fetchFrom(1), "o reenvio parte do mesmo cursor");

        // O líder responde o reenvio; o seguidor puxa o resto e alcança o líder.
        deliver(batch(1, 1, 5, 8));
        awaitFetches(3);
        assertEquals(6L, fetchFrom(2));
        deliver(batch(6, 6, 8, 8));
        awaitCondition(() -> manager.getLastAppliedSequence() >= 8, 10_000, "o seguidor deve aplicar 1..8");
        assertEquals(8L, manager.getRelayStreamCursor(TOPIC));
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Resposta atrasada de um fetch dado como perdido não puxa fetch extra")
    void respostaAtrasadaNaoPuxaFetchExtra() throws Exception {
        awaitFetches(1);
        awaitFetches(2); // o primeiro é dado como perdido e reenviado com o mesmo cursor

        // Chega a resposta a um dos dois (mesmo from): é a resposta do fetch em voo e libera o próximo.
        deliver(batch(1, 1, 5, 5));
        long thirdAt = awaitFetches(3);
        assertEquals(6L, fetchFrom(2));

        // Chega a resposta atrasada do outro, com dados além do cursor: é ingerida, mas o fetch de 6
        // continua pendente e nenhum outro fetch pode sair antes do prazo dele.
        deliver(batch(1, 1, 7, 7));
        awaitCondition(() -> manager.getRelayStreamCursor(TOPIC) == 7L, 5_000, "a resposta atrasada é ingerida");
        sleepUntil(thirdAt + FETCH_TIMEOUT.toMillis() * 2 / 3);
        assertEquals(3, fetches(), "a resposta atrasada não pode liberar outro fetch com o de 6 pendente");

        // A resposta do fetch pendente libera o seguinte, a partir do cursor já avançado.
        deliver(batch(6, 6, 9, 9));
        awaitFetches(4);
        assertEquals(10L, fetchFrom(3));
        awaitCondition(() -> manager.getLastAppliedSequence() >= 9, 10_000, "o seguidor deve aplicar 1..9");
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Rajada de respostas atrasadas com o mesmo from, depois da resposta do fetch, libera um único fetch")
    void rajadaDeRespostasAtrasadasLiberaNoMaximoUmFetch() throws Exception {
        int burst = 16;
        long cursor = 0;
        int expectedFetches = awaitFetchesCount(1);
        for (int round = 0; round < 6; round++) {
            long from = cursor + 1;
            assertEquals(from, fetchFrom(expectedFetches - 1), "o fetch em voo parte do cursor");
            // A resposta legítima e as atrasadas (mesmo from, mesmo conteúdo) chegam juntas, cada uma na
            // sua thread: só uma delas responde o fetch em voo, as outras já são "atrasadas" assim que
            // a primeira é reconhecida, mesmo antes de o laço enviar o próximo fetch.
            RelayStreamBatchPayload payload = batch(from, (int) from, (int) from + 4, from + 4);
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < burst; i++) {
                threads.add(Thread.ofVirtual().unstarted(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    deliver(payload);
                }));
            }
            threads.forEach(Thread::start);
            start.countDown();
            for (Thread t : threads) {
                t.join();
            }
            cursor += 5;
            expectedFetches++;
            awaitFetchesCount(expectedFetches);
            // Folga de várias vezes o intervalo de poll, abaixo do prazo do fetch pendente: um fetch
            // extra liberado pela rajada sairia aqui.
            Thread.sleep(400);
            assertEquals(expectedFetches, fetches(),
                    "a rajada de respostas atrasadas não pode liberar mais que um fetch (rodada " + round + ")");
            assertEquals(cursor, manager.getRelayStreamCursor(TOPIC));
        }
    }

    private void adoptLeader() throws InterruptedException {
        awaitCondition(() -> {
            coordinator.onMessage(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(-1L, EPOCH)));
            return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
        }, 10_000, "o seguidor deve adotar o líder");
    }

    private int fetches() {
        return transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size();
    }

    private long fetchFrom(int index) {
        return transport.sentOfType(MessageType.RELAY_STREAM_FETCH).get(index)
                .payload(RelayStreamFetchPayload.class).fromSequence();
    }

    private int awaitFetchesCount(int count) throws InterruptedException {
        awaitFetches(count);
        return count;
    }

    /** Espera o n-ésimo fetch e devolve o instante (ms) em que foi visto. */
    private long awaitFetches(int count) throws InterruptedException {
        awaitCondition(() -> fetches() >= count, 10_000, "esperados " + count + " fetches");
        return System.currentTimeMillis();
    }

    private void deliver(RelayStreamBatchPayload batch) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, FOLLOWER, batch));
    }

    /** Lote do líder respondendo um fetch de {@code from}, com as sequências {@code first..last}. */
    private static RelayStreamBatchPayload batch(long from, int first, int last, long leaderHwm) {
        List<byte[]> frames = new ArrayList<>();
        for (int seq = first; seq <= last; seq++) {
            frames.add(RelayEntryCodec.encode(new RelayEntry(EPOCH, seq, TOPIC, UUID.randomUUID(),
                    ("op-" + seq).getBytes(StandardCharsets.UTF_8))));
        }
        return new RelayStreamBatchPayload(TOPIC, from, frames, leaderHwm, 1L, false);
    }

    private static void sleepUntil(long epochMillis) throws InterruptedException {
        long remaining = epochMillis - System.currentTimeMillis();
        if (remaining > 0) {
            Thread.sleep(remaining);
        }
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs, String what)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                fail(what);
            }
            Thread.sleep(10);
        }
    }
}
