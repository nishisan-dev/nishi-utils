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
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cópia lenta, ou que recomeça, dentro de uma devolução da liderança (8.16.0). Os dois lados são reais, ligados por
 * {@link ScriptedTransport}; só passam os heartbeats, a devolução e a cópia.
 *
 * <p>Um bloco mais lento que o prazo do vigia de sync parado não derruba a cópia da devolução. Se ela recomeça mesmo
 * assim, a tentativa continua sendo uma só: o interino conta um estouro, com o motivo de até onde a cópia chegou.
 */
@Timeout(60)
class HandbackSlowCopyTest {

    private static final String CATALOG = "map:catalog";
    private static final long INTERIM_FRONTIER = 300L;
    private static final NodeInfo PREFERRED = new NodeInfo(NodeId.of("slow-preferred"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo INTERIM = new NodeInfo(NodeId.of("slow-interim"), "127.0.0.1", 2, Set.of(), 50);
    private static final Set<MessageType> CARRIED = EnumSet.of(MessageType.HEARTBEAT, MessageType.HANDBACK_REQUEST,
            MessageType.HANDBACK_GRANT, MessageType.HANDBACK_ABORT, MessageType.HANDBACK_COMPLETE,
            MessageType.SYNC_REQUEST, MessageType.SYNC_RESPONSE);
    private static final int CHUNKS = 3;
    /** Prazo do vigia de sync parado nos testes; ele roda a cada segundo. */
    private static final long G_MS = 500L;
    /** Um bloco lento: o vigia certamente passa por ele depois do prazo. */
    private static final long SLOW_MS = 1_600L;
    private static final Duration HANDBACK_DEADLINE = Duration.ofSeconds(8);

    @TempDir
    Path directory;

    private final CopyHandler copy = new CopyHandler();
    private final List<String> overruns = new CopyOnWriteArrayList<>();
    /** Mensagens que se perdem no caminho. */
    private volatile Set<MessageType> lost = Set.of();
    /** O prazo do nó preferido; o do interino é sempre {@link #HANDBACK_DEADLINE}. */
    private Duration snapshotTimeout = HANDBACK_DEADLINE;
    private volatile Node interim;
    private volatile Node preferred;
    private long savedStuck;
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger managerLogger = Logger.getLogger(ReplicationManager.class.getName());
    private Handler logCapture;

    @BeforeEach
    void setUp() {
        savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = G_MS;
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                String message = String.valueOf(record.getMessage());
                if (message.contains(ReplicationManager.HANDBACK_OVERRUN_MARKER)) {
                    overruns.add(message);
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        managerLogger.addHandler(logCapture);
    }

    @AfterEach
    void tearDown() throws Exception {
        copy.beforeWrite = chunk -> { };
        lost = EnumSet.allOf(MessageType.class);
        try {
            if (preferred != null) {
                preferred.close();
            }
            if (interim != null) {
                interim.close();
            }
        } finally {
            managerLogger.removeHandler(logCapture);
            ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
        }
    }

    @Test
    void blocosMaisLentosQueOVigiaNaoRecomecamACopiaDaDevolucao() throws Exception {
        copy.beforeWrite = chunk -> sleep(SLOW_MS);
        startHandback();

        awaitCondition(() -> preferred.coordinator.isLeader(), 20_000, "a devolução deve concluir");
        assertEquals(1, copy.resets, "a cópia recomeçou do zero");
        assertEquals(1, requestsOfFirstChunk());
        assertEquals(List.of(), overruns);
        assertEquals(1, interim.transport.sentOfType(MessageType.HANDBACK_GRANT).size(), "na primeira tentativa");
        awaitCondition(() -> !interim.coordinator.isLeader(), 5_000, "o interino desce");
    }

    /**
     * O segundo bloco, lento, falha sempre: a cópia recomeça várias vezes dentro da mesma devolução, até quem tem o prazo
     * menor desistir, o interino ou o nó preferido.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void copiaLentaQueRecomecaNaDevolucaoContaUmSoEstouro(boolean candidateGivesUp) throws Exception {
        copy.beforeWrite = chunk -> {
            if (chunk == 1) {
                sleep(SLOW_MS);
                throw new IllegalStateException("bloco que sempre falha (teste)");
            }
        };
        snapshotTimeout = HANDBACK_DEADLINE.plusSeconds(candidateGivesUp ? -1 : 4);
        startHandback();

        awaitCondition(() -> !overruns.isEmpty(), 20_000, "o prazo da devolução deve estourar");
        int copiesInHandback = requestsOfFirstChunk();
        assertTrue(copiesInHandback >= 3, "a cópia deve ter recomeçado dentro da devolução: " + copiesInHandback);
        assertSingleOverrun(" reason=copy ", CATALOG + "=", " notFullyServed=[" + CATALOG + "]",
                candidateGivesUp ? " candidateDeadline=" : " handoverMaxDurationMs=");

        // A cópia comum continua recomeçando depois da devolução: não é outra tentativa.
        awaitCondition(() -> requestsOfFirstChunk() >= copiesInHandback + 2, 15_000, "a cópia comum continua");
        assertInterimStillServes();
    }

    /** Todo pedido de cópia se perde, e o vigia pede de novo: nenhum bloco saiu, e o motivo não pode ser a cópia. */
    @Test
    void copiaPedidaDeNovoSemNadaServidoContaUmSoEstouroDeCopiaNaoComecada() throws Exception {
        lost = EnumSet.of(MessageType.SYNC_REQUEST);
        startHandback();

        awaitCondition(() -> !overruns.isEmpty(), 20_000, "o prazo da devolução deve estourar");
        int asked = requestsOfFirstChunk();
        assertTrue(asked >= 2, "a cópia deve ter sido pedida de novo dentro da devolução: " + asked);
        assertSingleOverrun(" reason=copy-not-started ");
        assertFalse(overruns.get(0).contains("Raise"), overruns.get(0));

        awaitCondition(() -> requestsOfFirstChunk() >= asked + 2, 15_000, "a cópia comum continua sendo pedida");
        assertInterimStillServes();
    }

    // ------------------------------------------------------------------ apoio

    /** O interino lidera à frente do disco do preferido, que volta e recebe a concessão. */
    private void startHandback() throws Exception {
        interim = new Node(INTERIM, List.of(), true, INTERIM_FRONTIER, new CopyHandler());
        interim.start();
        awaitCondition(() -> interim.coordinator.isLeader() && !interim.manager.isLeaderSyncing(), 10_000,
                "o interino deve liderar e servir");
        preferred = new Node(PREFERRED, List.of(INTERIM), false, INTERIM_FRONTIER - 10L, copy);
        interim.transport.connect(PREFERRED);
        preferred.start();
        awaitCondition(() -> !interim.transport.sentOfType(MessageType.HANDBACK_GRANT).isEmpty(), 15_000,
                "o interino deve conceder a devolução");
    }

    private void assertSingleOverrun(String... expected) {
        assertEquals(1, overruns.size(), () -> "um estouro por tentativa: " + overruns);
        String overrun = overruns.get(0);
        assertTrue(overrun.contains(" consecutive=1 "), overrun);
        for (String text : expected) {
            assertTrue(overrun.contains(text), text + " em: " + overrun);
        }
    }

    private void assertInterimStillServes() throws Exception {
        assertEquals(1, overruns.size(), () -> "um estouro por tentativa: " + overruns);
        assertEquals(1, interim.transport.sentOfType(MessageType.HANDBACK_GRANT).size());
        assertTrue(interim.coordinator.isLeader());
        assertFalse(preferred.coordinator.isLeader());
        assertFalse(interim.manager.isHandoverFreezing());
        interim.manager.replicate(CATALOG, "depois").get(5, TimeUnit.SECONDS);
    }

    private int requestsOfFirstChunk() {
        return (int) preferred.transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                .filter(message -> message.payload(SyncRequestPayload.class).chunkIndex() == 0).count();
    }

    private void carry(ClusterMessage message) {
        if (!CARRIED.contains(message.type()) || lost.contains(message.type())) {
            return;
        }
        Node target = message.source().equals(INTERIM.nodeId()) ? preferred : interim;
        if (target != null) {
            target.inbox.execute(() -> target.transport.deliver(message));
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Um nó real; o que ele envia chega ao outro em ordem, numa thread de quem recebe. */
    private final class Node {
        private final ScriptedTransport transport;
        private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
        private final ExecutorService inbox = Executors.newSingleThreadExecutor();
        private final ClusterCoordinator coordinator;
        private final ReplicationManager manager;

        Node(NodeInfo local, List<NodeInfo> peers, boolean leadsAlone, long frontier, ReplicationHandler handler)
                throws Exception {
            Path home = Files.createDirectory(directory.resolve(local.nodeId().value()));
            try (ObjectOutputStream out = new ObjectOutputStream(
                    Files.newOutputStream(home.resolve("sequence-state.dat")))) {
                out.writeObject(new HashMap<>(Map.of(CATALOG, frontier + 1L, "_topic:" + CATALOG, frontier,
                        "_global", frontier)));
            }
            transport = new ScriptedTransport(local, peers);
            transport.onSend = HandbackSlowCopyTest.this::carry;
            transport.onBroadcast = HandbackSlowCopyTest.this::carry;
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(200), Duration.ofSeconds(20), Duration.ofSeconds(60),
                            leadsAlone ? 1 : 2, null).withPairMode(leadsAlone), scheduler);
            manager = new ReplicationManager(transport, coordinator,
                    ReplicationConfig.builder(1).strictConsistency(false)
                            .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                            .operationTimeout(Duration.ofSeconds(5))
                            .affinityHandbackMode(true)
                            .handoverRequestTimeout(Duration.ofSeconds(4))
                            .handoverSnapshotTimeout(snapshotTimeout)
                            .handoverMaxDuration(HANDBACK_DEADLINE)
                            .handoverCooldown(Duration.ofMillis(500))
                            .dataDirectory(home).build());
            manager.registerHandler(CATALOG, handler);
        }

        void start() {
            manager.start();
            coordinator.start();
        }

        void close() throws Exception {
            manager.close();
            coordinator.close();
            scheduler.shutdownNow();
            inbox.shutdownNow();
        }
    }

    /** Serve a cópia em {@link #CHUNKS} blocos numerados e a instala bloco a bloco. */
    private static final class CopyHandler implements ReplicationHandler {
        private volatile IntConsumer beforeWrite = chunk -> { };
        private volatile int resets;

        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public byte[] encodePayload(Object payload) {
            return payload.toString().getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public SnapshotChunk getSnapshotChunk(int chunkIndex) {
            return new SnapshotChunk(chunkIndex, chunkIndex < CHUNKS - 1);
        }

        @Override
        public void resetState() {
            resets++;
        }

        @Override
        public void installSnapshot(Object snapshot) {
            beforeWrite.accept((Integer) snapshot);
        }
    }
}
