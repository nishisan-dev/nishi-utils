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

package dev.nishisan.utils.oss.cluster.perf;

import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.oss.cluster.NgrrdCluster;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.StorageNodeConfig;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;

import java.io.Closeable;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

/**
 * Cluster in-process mínimo do harness de desempenho: N storage nodes em malha completa via loopback, com
 * parar/subir de um nó por índice (mesmo {@code nodeId} e volume). É independente de {@code NgrrdClusterTestHarness}
 * de propósito: aquele cresce a cada versão, e este precisa compilar igual na 8.15.0 e na 8.16.
 *
 * <p>O nó 0 tem a maior prioridade de liderança, então é o líder esperado depois do assentamento; os cenários de
 * troca de líder e de handback derrubam e devolvem esse nó.</p>
 */
final class PerfCluster implements Closeable {

    private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(180);
    private static final int STABLE_CHECKS_REQUIRED = 5;

    private final Path base;
    private final List<StorageNodeConfig> configs = new ArrayList<>();
    private final List<NgrrdStorageNode> nodes = new ArrayList<>();
    private final List<NgrrdClusterClient> clients = new CopyOnWriteArrayList<>();

    private PerfCluster(Path base) {
        this.base = base;
    }

    /**
     * Opções de escala do cluster: {@code weightedNode} (índice, ou -1) recebe {@code weight} e os demais peso 1, em
     * {@link DistributionMode#WEIGHT}; {@code maxOpenHandles} é o teto de handles abertos de cada nó;
     * {@code placementInspectTimeout} é o prazo da inspeção dos participantes na criação de série nova (nulo = o
     * padrão, 2 s, que não comporta a criação em massa concorrente concentrada num nó só).
     */
    record Options(int weightedNode, double weight, int maxOpenHandles, Duration placementInspectTimeout) {
        static final Options DEFAULT = new Options(-1, 1.0, 0, null);
    }

    static PerfCluster start(Path base, int nodeCount, boolean rebalance) throws IOException {
        return start(base, nodeCount, rebalance, Options.DEFAULT);
    }

    static PerfCluster start(Path base, int nodeCount, boolean rebalance, Options options) throws IOException {
        PerfCluster cluster = new PerfCluster(base);
        int[] ports = freePorts(nodeCount);
        List<String> addresses = new ArrayList<>();
        for (int port : ports) {
            addresses.add("127.0.0.1:" + port);
        }
        for (int i = 0; i < nodeCount; i++) {
            List<String> peers = new ArrayList<>(addresses);
            peers.remove(i);
            StorageNodeConfig.Builder builder = StorageNodeConfig.builder()
                    .nodeId("storage-" + i)
                    .port(ports[i])
                    .peers(peers.toArray(new String[0]))
                    .dataDir(base.resolve("storage-" + i + "/data"))
                    .volumeDir(base.resolve("storage-" + i + "/volume"))
                    .priority(nodeCount - i)
                    .rebalanceEnabled(rebalance)
                    .statusReportInterval(Duration.ofSeconds(2));
            if (options.weightedNode() >= 0) {
                builder.distributionMode(DistributionMode.WEIGHT)
                        .weight(i == options.weightedNode() ? options.weight() : 1.0);
            }
            if (options.maxOpenHandles() > 0) {
                builder.maxOpenHandles(options.maxOpenHandles());
            }
            if (options.placementInspectTimeout() != null) {
                builder.placementInspectTimeout(options.placementInspectTimeout());
            }
            StorageNodeConfig config = builder.build();
            cluster.configs.add(config);
            cluster.nodes.add(NgrrdStorageNode.start(config));
        }
        return cluster;
    }

    /** Conecta um cliente novo; com {@code fenced}, no modo com cerca ({@link PerfVersionAdapter#configure}). */
    NgrrdClusterClient connectClient(boolean fenced) {
        awaitStable();
        List<String> peers = new ArrayList<>();
        for (StorageNodeConfig config : configs) {
            peers.add(config.host() + ":" + config.port());
        }
        NgrrdClusterConfig.Builder builder = NgrrdClusterConfig.builder()
                .peers(peers.toArray(new String[0]))
                .dataDir(base.resolve("client-" + clients.size() + "/data"))
                .requestTimeout(Duration.ofSeconds(PerfSupport.integer("requestTimeoutSec", 10)))
                .retryTimeout(Duration.ofSeconds(60))
                .closeTimeout(Duration.ofSeconds(120))
                // SPILL desligado nos dois lados (gate item 5): BLOCK é o padrão, explícito aqui para não depender dele.
                .bufferFullPolicy(NgrrdClusterConfig.BufferFullPolicy.BLOCK)
                // MARKS: a falha de escrita durante a queda do nó não pode envenenar toda barreira seguinte.
                .writeFailureReporting(NgrrdClusterConfig.WriteFailureReporting.MARKS);
        NgrrdClusterClient client = NgrrdCluster.connect(PerfVersionAdapter.configure(builder, fenced).build());
        clients.add(client);
        awaitStable();
        return client;
    }

    int size() {
        return nodes.size();
    }

    NgrrdStorageNode node(int index) {
        return nodes.get(index);
    }

    /** Índice do nó que se considera líder agora, ou -1. */
    int leaderIndex() {
        for (int i = 0; i < nodes.size(); i++) {
            NgrrdStorageNode node = nodes.get(i);
            if (node != null && node.isLeader()) {
                return i;
            }
        }
        return -1;
    }

    /** Para o nó (fechamento limpo) e o remove da malha; {@link #startNode} o devolve. */
    void stopNode(int index) {
        NgrrdStorageNode node = nodes.get(index);
        if (node != null) {
            node.close();
            nodes.set(index, null);
        }
    }

    NgrrdStorageNode startNode(int index) throws IOException {
        NgrrdStorageNode node = NgrrdStorageNode.start(configs.get(index));
        nodes.set(index, node);
        return node;
    }

    /** Espera as {@code expected} séries com placement ACTIVE no catálogo do líder. */
    void awaitPlacements(int expected) {
        await("placements ACTIVE", () -> {
            int leader = leaderIndex();
            if (leader < 0) {
                return false;
            }
            Map<String, SeriesPlacement> placements = nodes.get(leader).catalog().placementsLocal();
            return placements.size() >= expected
                    && placements.values().stream().allMatch(p -> p.state() == PlacementState.ACTIVE);
        });
    }

    /** Espera o líder ver o status de todos os nós com o modo de distribuição {@code mode}. */
    void awaitDistribution(DistributionMode mode) {
        await("status dos nós com distribuição " + mode, () -> {
            int leader = leaderIndex();
            if (leader < 0) {
                return false;
            }
            for (StorageNodeConfig config : configs) {
                Optional<StorageNodeStatus> status = nodes.get(leader).catalog().nodeStatusLocal(config.nodeId());
                if (status.isEmpty() || status.get().distributionMode() != mode) {
                    return false;
                }
            }
            return true;
        });
    }

    /** Espera a réplica local do catálogo do nó {@code index} conhecer {@code expected} séries. */
    void awaitLocalCatalog(int index, int expected) {
        await("réplica do catálogo de storage-" + index, () ->
                nodes.get(index).catalog().placementsLocal().size() >= expected);
    }

    /** Mesmo líder visto por todos os nós vivos e mesma contagem de membros, por 5 checagens seguidas. */
    void awaitStable() {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        Optional<NodeInfo> stableLeader = Optional.empty();
        int checks = 0;
        while (System.currentTimeMillis() < deadline) {
            Optional<NodeInfo> leader = consensusLeader();
            if (leader.isPresent() && leader.equals(stableLeader)) {
                checks++;
            } else {
                stableLeader = leader;
                checks = leader.isPresent() ? 1 : 0;
            }
            if (checks >= STABLE_CHECKS_REQUIRED) {
                return;
            }
            sleep(150L);
        }
        throw new IllegalStateException("malha não estabilizou dentro de " + AWAIT_TIMEOUT);
    }

    void await(String description, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            sleep(100L);
        }
        throw new IllegalStateException("condição não satisfeita em " + AWAIT_TIMEOUT + ": " + description);
    }

    private Optional<NodeInfo> consensusLeader() {
        List<NgrrdStorageNode> live = nodes.stream().filter(n -> n != null).toList();
        if (live.isEmpty()) {
            return Optional.empty();
        }
        Optional<NodeInfo> first = live.get(0).node().coordinator().leaderInfo();
        if (first.isEmpty()) {
            return Optional.empty();
        }
        int members = live.get(0).node().coordinator().activeMembers().size();
        for (NgrrdStorageNode node : live) {
            if (!first.equals(node.node().coordinator().leaderInfo())
                    || node.node().coordinator().activeMembers().size() != members) {
                return Optional.empty();
            }
        }
        return first;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrompido", e);
        }
    }

    private static int[] freePorts(int count) throws IOException {
        int[] ports = new int[count];
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                ServerSocket socket = new ServerSocket(0);
                socket.setReuseAddress(true);
                sockets.add(socket);
                ports[i] = socket.getLocalPort();
            }
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
        return ports;
    }

    @Override
    public void close() {
        for (NgrrdClusterClient client : clients) {
            try {
                client.close();
            } catch (RuntimeException e) {
                System.err.println("falha ao fechar cliente: " + e);
            }
        }
        for (NgrrdStorageNode node : nodes) {
            if (node != null) {
                node.close();
            }
        }
    }
}
