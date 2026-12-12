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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.node.InProcessStorageNode;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Ponta a ponta, cliente e nó reais no mesmo processo: uma série fechada no nó enquanto uma troca de definição de
 * outro escritor está em commit não é reaberta pelo nó com a definição da troca, que ainda não é durável. O nó
 * responde {@code NOT_OPEN}, e o handle do cliente refaz o OPEN com a definição dele. Esse OPEN só responde depois
 * do {@code fsync} do vínculo, e a escrita ou a leitura chega à aplicação sem erro, sem perda e sem duplicata.
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class RemoteSeriesReopenDuringDefinitionSwapTest {

    private static final String K = "device:r1/iface:eth0";
    private static final long T0 = 1_700_000_100_000L;
    private static final Duration AWAIT = Duration.ofSeconds(20);
    private static final RetryPolicy RETRY = new RetryPolicy(Duration.ofSeconds(20), Duration.ofMillis(5),
            Duration.ofMillis(40));

    @TempDir Path base;
    private InProcessStorageNode node;
    private String yaml;
    private String swapped;
    private WriteDispatcher dispatcher;
    private RemoteSeriesHandle handle;
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private final List<NgrrdClusterException> terminals = new CopyOnWriteArrayList<>();
    /** Escritas de {@link #K} aceitas pelo nó (status OK num WRITE_BATCH). */
    private final AtomicInteger acceptedWrites = new AtomicInteger();
    /** NOT_OPEN recebidos pelo cliente no comando observado. */
    private final CountDownLatch notOpen = new CountDownLatch(1);
    /** Leitura do vínculo pelo OPEN que o cliente refaz depois do NOT_OPEN. */
    private final AtomicReference<CountDownLatch> reopenBindRead = new AtomicReference<>();
    /** Vínculo durável no journal quando o OPEN refeito respondeu. */
    private final AtomicReference<String> durableWhenReopenAnswered = new AtomicReference<>();
    private volatile String observedCommand;

    @BeforeEach
    void setUp() throws Exception {
        yaml = Files.readString(Path.of("src/test/resources/iface-traffic-blob.yaml"), StandardCharsets.UTF_8);
        swapped = yaml.replace("maxLatenessSec: 600", "maxLatenessSec: 300");
        node = new InProcessStorageNode(base);
        String generation = node.place(K);
        FixedPlacementLookup placements = new FixedPlacementLookup(InProcessStorageNode.SELF, generation);
        ClusterRpc rpc = new LoopbackRpc();
        AtomicReference<RemoteSeriesHandle> handleRef = new AtomicReference<>();
        dispatcher = new WriteDispatcher(rpc, placements, RETRY, 1, Duration.ofMillis(5), 10_000,
                NgrrdClusterConfig.BufferFullPolicy.BLOCK, Duration.ofSeconds(5), key -> handleRef.get().reopen(),
                (key, owner) -> { }, Clock.systemUTC(), null, null, NgrrdClusterConfig.WriteFailureReporting.BARRIER);
        dispatcher.terminalListener((write, failure) -> terminals.add(failure));
        handle = new RemoteSeriesHandle(K, yaml, DefinitionHash.hex(yaml), Map.of(), Ngrrd.OpenOptions.defaults(),
                placements, rpc, dispatcher, RETRY, AWAIT, Duration.ofSeconds(2), Clock.systemUTC(), (key, h) -> { },
                CapabilityFixtures.advertisingAll(), () -> false);
        handleRef.set(handle);
        handle.open();
        node.flushBindings();
        assertEquals(DefinitionHash.hex(yaml), node.durableHash(K), "vínculo durável H0");
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
        if (dispatcher != null) dispatcher.close(Duration.ofSeconds(2));
        if (node != null) node.close();
    }

    @Test
    void escritaComASerieFechadaDuranteATrocaDeOutroEscritorChegaSemErroDepoisDoFsync() throws Exception {
        observedCommand = Commands.WRITE_BATCH;
        CountDownLatch release = new CountDownLatch(1);
        Future<SeriesStatusResponse> swap = swapHeldAndClosed(release);
        try {
            handle.write("in_octets", new Sample(T0, 1_000d));

            awaitReopenWaitingForFsync();
            assertEquals(0, acceptedWrites.get(), "nenhuma escrita admitida antes do fsync do vínculo");
            assertEquals(DefinitionHash.hex(yaml), node.durableHash(K));
        } finally {
            release.countDown();
        }
        assertEquals(SeriesStatus.OK, swap.get(10, TimeUnit.SECONDS).status(), "a troca de outro escritor (H1)");

        handle.flush();

        assertEquals(1, acceptedWrites.get(), "a amostra chegou uma vez só");
        assertEquals(0L, dispatcher.samplesFailed());
        assertTrue(terminals.isEmpty(), String.valueOf(terminals));
        assertDurableReopen();
    }

    @Test
    void leituraComASerieFechadaDuranteATrocaDeOutroEscritorChegaSemErroDepoisDoFsync() throws Exception {
        observedCommand = Commands.READ_PRESET;
        CountDownLatch release = new CountDownLatch(1);
        Future<SeriesStatusResponse> swap = swapHeldAndClosed(release);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        try {
            Future<Map<String, SeriesResult>> read = reader.submit(() -> handle.read("daily"));

            awaitReopenWaitingForFsync();
            assertFalse(read.isDone(), "a leitura espera o OPEN refeito");
            release.countDown();
            assertEquals(SeriesStatus.OK, swap.get(10, TimeUnit.SECONDS).status(), "a troca de outro escritor (H1)");
            assertNotNull(read.get(10, TimeUnit.SECONDS), "a leitura chegou à aplicação sem erro");
        } finally {
            release.countDown();
            reader.shutdownNow();
        }
        assertDurableReopen();
    }

    /**
     * Outro escritor troca a definição para H1 e o commit fica preso. Depois a série é fechada no nó, e o vínculo em
     * memória sai.
     */
    private Future<SeriesStatusResponse> swapHeldAndClosed(CountDownLatch release) throws Exception {
        // Com a série aberta, o OPEN de outra definição reaproveita o handle aberto: fecha antes, como na troca real.
        assertEquals(SeriesStatus.OK,
                ((SeriesStatusResponse) node.handle(Commands.CLOSE, new SeriesCommandRequest(K))).status());
        CountDownLatch held = node.holdNextBindingCommit(release);
        Future<SeriesStatusResponse> swap = executor.submit(() -> (SeriesStatusResponse) node.handle(Commands.OPEN,
                new OpenRequest(K, swapped, Map.of(), null, null, null)));
        assertTrue(held.await(10, TimeUnit.SECONDS), "o commit da troca não chegou à janela");
        assertEquals(SeriesStatus.OK,
                ((SeriesStatusResponse) node.handle(Commands.CLOSE, new SeriesCommandRequest(K))).status());
        return swap;
    }

    /** O nó respondeu NOT_OPEN, e o OPEN refeito pelo cliente já enfileirou o vínculo e espera o fsync. */
    private void awaitReopenWaitingForFsync() throws InterruptedException {
        assertTrue(notOpen.await(10, TimeUnit.SECONDS), "o nó não respondeu NOT_OPEN durante a troca em commit");
        CountDownLatch bindRead = reopenBindRead.get();
        assertNotNull(bindRead);
        assertTrue(bindRead.await(10, TimeUnit.SECONDS), "o cliente não refez o OPEN");
        node.awaitStripe(K);
    }

    /** O OPEN refeito respondeu com o vínculo dele (H0) já durável; memória e journal coerentes. */
    private void assertDurableReopen() {
        String h0 = DefinitionHash.hex(yaml);
        assertEquals(h0, durableWhenReopenAnswered.get(), "o OPEN refeito respondeu antes do fsync do vínculo");
        assertEquals(h0, node.durableHash(K));
        assertEquals(h0, node.servedHash(K));
    }

    /** Entrega os comandos direto ao nó, como o transporte faria, e observa as respostas. */
    private final class LoopbackRpc implements ClusterRpc {
        private boolean reopenOpen;

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
            Object answer = node.handle(command, body);
            observe(command, body, answer);
            return responseType.cast(answer);
        }

        private synchronized void observe(String command, Object body, Object answer) {
            if (answer instanceof WriteBatchResponse batch && body instanceof WriteBatchRequest request) {
                for (SeriesWrite write : request.writes()) {
                    if (K.equals(write.seriesKey()) && batch.statusBySeries().get(K) == SeriesStatus.OK) {
                        acceptedWrites.incrementAndGet();
                    }
                }
            }
            SeriesStatus status = answer instanceof WriteBatchResponse batch ? batch.statusBySeries().get(K)
                    : answer instanceof ReadPresetResponse preset ? preset.status() : null;
            if (command.equals(observedCommand) && status == SeriesStatus.NOT_OPEN && notOpen.getCount() > 0) {
                // Arma antes de devolver o NOT_OPEN: a próxima leitura do vínculo é a do OPEN que o cliente refaz.
                reopenBindRead.set(node.armNextBindingRead());
                reopenOpen = true;
                notOpen.countDown();
            } else if (reopenOpen && command.equals(Commands.OPEN)) {
                reopenOpen = false;
                durableWhenReopenAnswered.set(node.durableHash(K));
            }
        }

        @Override
        public NodeId localId() {
            return NodeId.of("client-under-test");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.empty();
        }
    }
}
