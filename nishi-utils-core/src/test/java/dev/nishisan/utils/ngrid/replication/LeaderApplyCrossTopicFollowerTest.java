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

import dev.nishisan.utils.ngrid.ClusterTestUtils;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGridConfig;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * 8.16.0 — três nós reais: o que o {@code apply} de um tópico escreve em outro, parado por disco no líder, chega igual
 * e na mesma ordem aos seguidores, e continua assim depois que um deles assume.
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class LeaderApplyCrossTopicFollowerTest {

    private static final String TOPIC = "map:catalog";
    /** Tópico que para por disco, só no líder. */
    private static final String STALLED = "map:stalled";

    @TempDir
    Path data;

    private final List<Member> members = new ArrayList<>();

    /** Um nó e os handlers dele. */
    private record Member(NGridNode node, LeaderApplyTestNode.GatedHandler topic,
            LeaderApplyTestNode.GatedHandler stalled) {

        boolean leads() {
            return node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing();
        }

        CompletableFuture<ReplicationResult> write(String name, String value) {
            return node.replicationManager().replicate(name, value.getBytes(StandardCharsets.UTF_8));
        }

        /** Aplicar o valor escreve outro no tópico parado; só o líder faz isso, e os seguidores o recebem dele. */
        void chain(String value, String inner) {
            topic.during(value, () -> node.coordinator().isLeader() ? write(STALLED, inner) : null);
        }
    }

    @AfterEach
    void closeAll() throws Exception {
        for (Member member : members) {
            member.node().close();
        }
    }

    @Test
    void seguidoresFicamIguaisAoLiderInclusiveDepoisDeUmAssumir() throws Exception {
        startCluster();
        Member leader = awaitLeader();
        leader.stalled().breakOn("stuck", new IOException("disco fora"));
        CompletableFuture<ReplicationResult> stuck = leader.write(STALLED, "stuck");
        TopicHoldTestSupport.awaitCondition(() -> leader.stalled().attempts("stuck") >= 2, 10_000,
                "o tópico deve parar no líder");

        leader.write(TOPIC, "t1").get(5, TimeUnit.SECONDS);
        leader.write(TOPIC, "t2").get(5, TimeUnit.SECONDS);
        assertFalse(stuck.isDone(), "o tópico continua parado no líder");
        leader.stalled().heal("stuck");
        leader.write(TOPIC, "t3").get(5, TimeUnit.SECONDS);
        stuck.get(10, TimeUnit.SECONDS);
        leader.write(STALLED, "after").get(10, TimeUnit.SECONDS);

        List<String> topicContent = List.of("t1", "t2", "t3");
        List<String> stalledContent = List.of("stuck", "from-t1", "from-t2", "from-t3", "after");
        awaitContent(topicContent, stalledContent);
        for (Member member : members) {
            assertEquals(1, member.stalled().attempts("from-t1"), "aplicada uma vez, e não copiada por snapshot");
        }

        leader.node().close();
        members.remove(leader);
        Member successor = awaitLeader();
        successor.write(TOPIC, "t4").get(10, TimeUnit.SECONDS);
        successor.write(STALLED, "after-failover").get(10, TimeUnit.SECONDS);

        awaitContent(List.of("t1", "t2", "t3", "t4"),
                List.of("stuck", "from-t1", "from-t2", "from-t3", "after", "from-t4", "after-failover"));
        assertEquals(topicContent, leader.topic().applied);
        assertEquals(stalledContent, leader.stalled().applied, "o antigo líder parou com o que os outros tinham");
    }

    private void startCluster() throws Exception {
        List<NodeInfo> infos = new ArrayList<>();
        Set<Integer> ports = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            infos.add(new NodeInfo(NodeId.of("cross-topic-" + i), "127.0.0.1", freePort(ports)));
        }
        for (NodeInfo self : infos) {
            NGridConfig.Builder config = NGridConfig.builder(self)
                    .dataDirectory(data.resolve(self.nodeId().value()))
                    .replicationFactor(2)
                    .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                    .replicationOperationTimeout(Duration.ofSeconds(30))
                    .heartbeatInterval(Duration.ofMillis(200));
            infos.stream().filter(peer -> peer != self).forEach(config::addPeer);
            Member member = new Member(new NGridNode(config.build()), new LeaderApplyTestNode.GatedHandler(),
                    new LeaderApplyTestNode.GatedHandler());
            members.add(member);
            for (int i = 1; i <= 4; i++) {
                member.chain("t" + i, "from-t" + i);
            }
            member.node().start();
            member.node().replicationManager().registerHandler(TOPIC, member.topic());
            member.node().replicationManager().registerHandler(STALLED, member.stalled());
        }
        ClusterTestUtils.awaitClusterConsensus(members.stream().map(Member::node).toArray(NGridNode[]::new));
    }

    private Member awaitLeader() throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> members.stream().filter(Member::leads).count() == 1, 40_000,
                "um nó deve liderar e aceitar escritas");
        return members.stream().filter(Member::leads).findFirst().orElseThrow();
    }

    /** Espera todos os nós vivos terem exatamente este conteúdo, nesta ordem. */
    private void awaitContent(List<String> topicContent, List<String> stalledContent) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline && !members.stream().allMatch(member ->
                member.topic().applied.size() >= topicContent.size()
                        && member.stalled().applied.size() >= stalledContent.size())) {
            Thread.sleep(20);
        }
        for (Member member : members) {
            assertEquals(topicContent, member.topic().applied);
            assertEquals(stalledContent, member.stalled().applied);
        }
    }

    private static int freePort(Set<Integer> used) throws IOException {
        while (true) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.bind(new InetSocketAddress("127.0.0.1", 0));
                if (used.add(socket.getLocalPort())) {
                    return socket.getLocalPort();
                }
            }
        }
    }
}
