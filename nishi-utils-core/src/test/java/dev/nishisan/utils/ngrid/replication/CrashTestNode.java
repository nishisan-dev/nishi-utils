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
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.ListHandler;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;

/**
 * Apoio dos testes do contador de sequência depois de uma queda do processo (8.16.0): um nó sozinho, ou ao lado de um
 * líder simulado, sobre transporte em memória, e a cópia do disco que a queda deixaria.
 *
 * <p>A queda não é cronometrada. O op-log vem de um líder de verdade, copiado depois que as escritas foram
 * confirmadas, e o {@code sequence-state.dat} é escrito pelo teste com o valor que a gravação anterior teria deixado.
 */
final class CrashTestNode implements AutoCloseable {

    static final NodeId LOCAL = NodeId.of("aaa-leader");
    static final NodeId FOLLOWER = NodeId.of("mmm-follower");
    /** Líder simulado de um nó criado por {@link #besideLeader}. */
    static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final long LEADER_EPOCH = 7L;

    final ScriptedTransport transport;
    final ClusterCoordinator coordinator;
    final ReplicationManager manager;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private final Map<String, ListHandler> handlers = new ConcurrentHashMap<>();

    CrashTestNode(Path data) {
        this(data, List.of(), 1);
    }

    /** Nó que volta ao lado de outro que já lidera: segue-o depois de {@link #follow}. */
    static CrashTestNode besideLeader(Path data) {
        return new CrashTestNode(data, List.of(new NodeInfo(LEADER, "127.0.0.1", 2)), 2);
    }

    private CrashTestNode(Path data, List<NodeInfo> peers, int minClusterSize) {
        transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1), peers);
        coordinator = new ClusterCoordinator(transport, ClusterCoordinatorConfig.of(Duration.ofMillis(100),
                Duration.ofSeconds(5), Duration.ofSeconds(60), minClusterSize, null).withPairMode(peers.isEmpty()),
                scheduler);
        manager = new ReplicationManager(transport, coordinator, ReplicationConfig.builder(1)
                .strictConsistency(false)
                .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                .operationTimeout(Duration.ofSeconds(10))
                .dataDirectory(data)
                .build());
    }

    /** Registra o tópico com o estado que a fila ou o mapa do nó recuperou do próprio disco. */
    CrashTestNode register(String topic, List<String> restored) {
        ListHandler handler = new ListHandler();
        handler.entries.addAll(restored);
        handlers.put(topic, handler);
        manager.registerHandler(topic, handler);
        return this;
    }

    CrashTestNode start() {
        manager.start();
        return this;
    }

    /** Entra na eleição e espera liderar sozinho, com as escritas liberadas. */
    CrashTestNode lead() throws InterruptedException {
        coordinator.start();
        // A elegibilidade vem antes: numa volta suja, só a promoção já processada a devolve.
        awaitCondition(() -> coordinator.isLeader() && manager.isLeadershipEligible() && !manager.isLeaderSyncing(),
                20_000, "o nó sozinho deve liderar");
        return this;
    }

    /** Entra na eleição e segue o líder simulado, que anuncia estas fronteiras. */
    CrashTestNode follow(Map<String, Long> leaderFrontiers) throws InterruptedException {
        long watermark = leaderFrontiers.values().stream().mapToLong(Long::longValue).sum();
        coordinator.start();
        scheduler.scheduleAtFixedRate(() -> transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb",
                LEADER, null, HeartbeatPayload.now(watermark, LEADER_EPOCH, true, leaderFrontiers))), 0, 50,
                TimeUnit.MILLISECONDS);
        awaitCondition(() -> LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null)), 10_000,
                "o nó deve seguir o líder simulado");
        return this;
    }

    /** Onde começa cada pedido de stream que este nó já fez para o tópico, em ordem. */
    List<Long> fetchStarts(String topic) {
        return transport.sentOfType(MessageType.RELAY_STREAM_FETCH).stream()
                .map(message -> message.payload(RelayStreamFetchPayload.class))
                .filter(fetch -> fetch.topic().equals(topic)).map(RelayStreamFetchPayload::fromSequence).toList();
    }

    ListHandler handler(String topic) {
        return handlers.get(topic);
    }

    List<String> state(String topic) {
        return List.copyOf(handlers.get(topic).entries);
    }

    void write(String topic, String... values) throws Exception {
        for (String value : values) {
            manager.replicate(topic, value.getBytes(StandardCharsets.UTF_8)).get(15, TimeUnit.SECONDS);
        }
    }

    void sendFetch(String topic, long from) {
        transport.clearSent();
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_FETCH, "stream", FOLLOWER, LOCAL,
                new RelayStreamFetchPayload(topic, from, 16)));
    }

    /** O lote que um seguidor recebe ao pedir a partir desta sequência. */
    RelayStreamBatchPayload fetch(String topic, long from) throws InterruptedException {
        sendFetch(topic, from);
        return answer(MessageType.RELAY_STREAM_BATCH).payload(RelayStreamBatchPayload.class);
    }

    void sendSyncRequest(String topic) {
        transport.clearSent();
        transport.deliver(ClusterMessage.request(MessageType.SYNC_REQUEST, "sync", FOLLOWER, LOCAL,
                new SyncRequestPayload(topic)));
    }

    /** O snapshot que um seguidor recebe agora. */
    SyncResponsePayload snapshot(String topic) throws InterruptedException {
        sendSyncRequest(topic);
        return answer(MessageType.SYNC_RESPONSE).payload(SyncResponsePayload.class);
    }

    private ClusterMessage answer(MessageType type) throws InterruptedException {
        awaitCondition(() -> !transport.sentOfType(type).isEmpty(), 10_000, "o líder não respondeu com " + type);
        return transport.sentOfType(type).get(0);
    }

    static List<String> values(RelayStreamBatchPayload batch) {
        return batch.frames().stream()
                .map(frame -> new String(RelayEntryCodec.decode(frame).payloadBytes(), StandardCharsets.UTF_8))
                .toList();
    }

    /** Diretório do op-log do tópico dentro do diretório de dados. */
    static Path opLogDirectory(Path data, String topic) {
        return data.resolve("resend-log").resolve(ResendLogStore.dirName(topic));
    }

    /**
     * Impede o op-log do tópico de abrir: um diretório com nome de segmento, que nenhum usuário do sistema lê como
     * arquivo. Apagá-lo é o conserto, num passo só, sem corrida com as tentativas do nó.
     *
     * @return o diretório a apagar para o op-log abrir
     */
    static Path breakOpLog(Path data, String topic) throws IOException {
        return Files.createDirectory(opLogDirectory(data, topic).resolve("seg-0000000099.dat"));
    }

    /**
     * O disco de um processo morto: op-log inteiro, relay sem o marcador de parada limpa e, para cada tópico, a
     * fronteira e o contador da última gravação.
     */
    static void crashImage(Path source, Path target, Map<String, Long> savedByTopic) throws IOException {
        for (String topic : savedByTopic.keySet()) {
            Path oplog = Files.createDirectories(opLogDirectory(target, topic));
            try (var segments = Files.newDirectoryStream(opLogDirectory(source, topic))) {
                for (Path segment : segments) {
                    Files.copy(segment, oplog.resolve(segment.getFileName().toString()));
                }
            }
            Files.createDirectories(target.resolve("relay").resolve(RelayStore.dirName(topic)));
        }
        TopicHoldTestSupport.writeSequenceState(target, savedByTopic);
    }

    @Override
    public void close() throws Exception {
        try {
            manager.close();
        } finally {
            coordinator.close();
            scheduler.shutdownNow();
        }
    }
}
