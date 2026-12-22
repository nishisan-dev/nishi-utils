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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.structures.NGrid;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.NGridNodeBuilder;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriteBatchResponse;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.StorageNodeConfig;
import dev.nishisan.utils.oss.cluster.node.StorageRequestHandler;
import dev.nishisan.utils.oss.cluster.rebalance.MigrationCoordinator;
import dev.nishisan.utils.oss.cluster.rebalance.RebalanceSettings;
import dev.nishisan.utils.oss.cluster.rpc.TransportClusterRpc;
import dev.nishisan.utils.oss.config.NgrrdYamlLoader;
import dev.nishisan.utils.oss.format.DefinitionHash;
import dev.nishisan.utils.oss.format.SeriesGeometry;

import java.io.Closeable;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.ObjIntConsumer;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * Harness reutilizável para os testes de cluster real (profile
 * {@code ngrrd-cluster}) deste módulo: sobe N {@link NgrrdStorageNode} em
 * malha completa via loopback com portas pré-alocadas, e conecta clientes
 * transparentes ({@link NgrrdClusterClient}) a eles. Pensado para sobreviver
 * aos marcos seguintes (M2/M3): {@link #addStorageNode} e
 * {@link #restartStorageNode} cobrem os cenários de rebalanceamento e reinício
 * de nó com o mesmo {@code nodeId}/volume.
 */
public final class NgrrdClusterTestHarness implements Closeable {

    /**
     * M3: 60 s bastava para os harnesses de 2 storage nodes (única configuração exercitada até o M2).
     * Os testes de churn de liderança do M3 (seção 0) são os primeiros a montar harnesses de 3+
     * storage nodes + cliente — medido isoladamente (só {@code NgrrdCluster.connect} num harness de 3
     * nós, sem série alguma), a malha de 4 membros (3 storage + 1 cliente) pode legitimamente levar
     * ~15 s só para o PRIMEIRO assentamento (member count oscila 2→3→4 e o líder muda até então) antes
     * de sequer começar a contar as {@value #STABLE_CHECKS_REQUIRED} checagens seguidas — sob a carga
     * adicional de escritas/placements concorrentes, esse tempo aumenta. Não é o mesmo risco descrito
     * no Javadoc de {@link #STABLE_CHECKS_REQUIRED} (aquele é sobre pedir MAIS checagens seguidas,
     * o que aumenta a chance de cair no meio de um live-lock); aumentar só o teto TOTAL de espera dá
     * mais tentativas para a mesma janela de 5 checagens ser encontrada, sem mudar o critério em si.
     */
    private static final Duration DEFAULT_AWAIT_TIMEOUT = Duration.ofSeconds(150);
    private static final Duration DEFAULT_STATUS_REPORT_INTERVAL = Duration.ofSeconds(2);
    /**
     * Checagens seguidas exigidas antes de considerar a malha estável — mesmo valor de
     * {@code StorageNodeClusterTest} (M1b). Tentativa de aumentar bastante esse número (20, ~3 s)
     * para tentar absorver de vez o churn de bootstrap do M0 (epoch 1→N, "dual-leader" ocasional —
     * ver checkpoint do M1b) teve o efeito <strong>oposto</strong> na prática: em vez de reduzir o
     * risco, aumentou a chance de a espera cair bem no meio de um live-lock ainda em curso e nunca
     * completar as {@value #STABLE_CHECKS_REQUIRED} checagens seguidas, travando o teste por minutos
     * (observado empiricamente). Mantido curto de propósito; a robustez contra o churn residual fica
     * por conta da retentativa em {@code DistributedWriteReadClusterTest} e do relaxamento da
     * asserção de distribuição (mesmo tratamento dado pelo M1b), não de esperar mais aqui.
     */
    private static final int STABLE_CHECKS_REQUIRED = 5;

    private final Path base;
    private final List<StorageNodeConfig> configs;
    private final List<NgrrdStorageNode> storageNodes;
    private final List<NgrrdClusterClient> clients = new CopyOnWriteArrayList<>();

    private NgrrdClusterTestHarness(Path base, List<StorageNodeConfig> configs, List<NgrrdStorageNode> storageNodes) {
        this.base = base;
        this.configs = new ArrayList<>(configs);
        this.storageNodes = new ArrayList<>(storageNodes);
    }

    /**
     * Sobe {@code storageNodeCount} storage nodes em malha completa
     * (peers cruzados), cada um sob {@code base/storage-<i>/{data,volume}}.
     * {@code customize} é aplicado a cada {@link StorageNodeConfig.Builder}
     * depois de nodeId/porta/peers/diretórios já preenchidos — pode
     * sobrescrever qualquer um deles.
     */
    public static NgrrdClusterTestHarness start(Path base, int storageNodeCount,
            Consumer<StorageNodeConfig.Builder> customize) throws IOException {
        return start(base, storageNodeCount, customize, index -> NO_OP_MIGRATION_HOOKS);
    }

    private static final MigrationCoordinator.MigrationHooks NO_OP_MIGRATION_HOOKS =
            new MigrationCoordinator.MigrationHooks() {
            };

    /**
     * Como {@link #start(Path, int, Consumer)}, mas permitindo injetar
     * {@link MigrationCoordinator.MigrationHooks} por índice de nó — usado apenas pelos testes de
     * queda do líder durante uma migração (M3), que não sabem de antemão qual nó será eleito.
     */
    public static NgrrdClusterTestHarness start(Path base, int storageNodeCount,
            Consumer<StorageNodeConfig.Builder> customize,
            IntFunction<MigrationCoordinator.MigrationHooks> migrationHooksByIndex) throws IOException {
        return start(base, storageNodeCount, customize, migrationHooksByIndex, index -> UnaryOperator.identity());
    }

    /**
     * Como {@link #start(Path, int, Consumer, IntFunction)}, mas decorando por índice de nó (o nó
     * {@code i} tem {@code nodeId} {@code storage-i}) o {@link StorageRequestHandler.PlacementLookup} do
     * {@code StorageRequestHandler} — simula a réplica local do catálogo atrasada num nó específico
     * (issue #177). Ver a limitação em
     * {@link NgrrdStorageNode#start(StorageNodeConfig, MigrationCoordinator.MigrationHooks, UnaryOperator)}:
     * só o handler de storage enxerga a visão decorada. {@link #restartStorageNode} e
     * {@link #addStorageNode} sobem nós sem decorador.
     */
    public static NgrrdClusterTestHarness start(Path base, int storageNodeCount,
            Consumer<StorageNodeConfig.Builder> customize,
            IntFunction<MigrationCoordinator.MigrationHooks> migrationHooksByIndex,
            IntFunction<UnaryOperator<StorageRequestHandler.PlacementLookup>> lookupDecoratorByIndex)
            throws IOException {
        return start(base, storageNodeCount, (builder, index) -> customize.accept(builder), migrationHooksByIndex,
                lookupDecoratorByIndex);
    }

    /**
     * Como {@link #start(Path, int, Consumer)}, mas com o customizador recebendo também o índice do nó (o nó
     * {@code i} tem {@code nodeId} {@code storage-i}) — para configurações diferentes por nó (issue #167,
     * item 3: cota e regras de placement de um nó específico). {@link #restartStorageNode} reutiliza a
     * configuração resultante.
     */
    public static NgrrdClusterTestHarness start(Path base, int storageNodeCount,
            ObjIntConsumer<StorageNodeConfig.Builder> customizeByIndex) throws IOException {
        return start(base, storageNodeCount, customizeByIndex, index -> NO_OP_MIGRATION_HOOKS,
                index -> UnaryOperator.identity());
    }

    private static NgrrdClusterTestHarness start(Path base, int storageNodeCount,
            ObjIntConsumer<StorageNodeConfig.Builder> customizeByIndex,
            IntFunction<MigrationCoordinator.MigrationHooks> migrationHooksByIndex,
            IntFunction<UnaryOperator<StorageRequestHandler.PlacementLookup>> lookupDecoratorByIndex)
            throws IOException {
        Objects.requireNonNull(base, "base");
        if (storageNodeCount <= 0) {
            throw new IllegalArgumentException("storageNodeCount deve ser > 0: " + storageNodeCount);
        }
        int[] ports = allocateFreePorts(storageNodeCount);
        List<String> addresses = new ArrayList<>(storageNodeCount);
        for (int port : ports) {
            addresses.add("127.0.0.1:" + port);
        }

        List<StorageNodeConfig> configs = new ArrayList<>(storageNodeCount);
        List<NgrrdStorageNode> nodes = new ArrayList<>(storageNodeCount);
        for (int i = 0; i < storageNodeCount; i++) {
            StorageNodeConfig.Builder builder = StorageNodeConfig.builder()
                    .nodeId("storage-" + i)
                    .port(ports[i])
                    .peers(peersExcept(addresses, i))
                    .dataDir(base.resolve("storage-" + i + "/data"))
                    .volumeDir(base.resolve("storage-" + i + "/volume"))
                    .statusReportInterval(DEFAULT_STATUS_REPORT_INTERVAL);
            customizeByIndex.accept(builder, i);
            StorageNodeConfig config = builder.build();
            configs.add(config);
            nodes.add(NgrrdStorageNode.start(config, migrationHooksByIndex.apply(i), lookupDecoratorByIndex.apply(i)));
        }
        return new NgrrdClusterTestHarness(base, configs, nodes);
    }

    private static String[] peersExcept(List<String> addresses, int index) {
        List<String> peers = new ArrayList<>(addresses);
        peers.remove(index);
        return peers.toArray(new String[0]);
    }

    /**
     * Conecta um cliente transparente à malha de storage nodes deste harness.
     * {@code customize} é aplicado depois de {@code peers}/{@code dataDir} já
     * preenchidos.
     */
    public NgrrdClusterClient connectClient(Consumer<NgrrdClusterConfig.Builder> customize) {
        // M3: espera a malha de storage nodes JÁ estar assentada ANTES de entrar com o cliente.
        // Medido por A/B com NGrid puro (3 nós + um membro leader-ineligible entrando e saindo): um
        // membro que entra numa malha ainda em eleição leva os nós a adotarem líderes DIFERENTES entre
        // si (ciclo de 3 vias: A→A, B→C, C→B) e a malha não volta a convergir dentro de 150 s; entrando
        // depois do assentamento, a reconvergência é de ~3,6 s. Como {@code start()} devolve os nós
        // recém-subidos e os testes chamam {@code awaitLeader()} (que exige só que ALGUM nó veja um
        // líder), sem esta espera o cliente entrava exatamente na janela de bootstrap.
        awaitMeshStable();
        NgrrdClusterConfig.Builder builder = NgrrdClusterConfig.builder()
                .peers(storagePeerAddresses())
                .dataDir(base.resolve("client-" + clients.size() + "/data"));
        customize.accept(builder);
        NgrrdClusterClient client = NgrrdCluster.connect(builder.build());
        clients.add(client);
        // Entrar (ou sair) um membro pode reabrir a eleição por um instante (mesmo "churn" de
        // bootstrap já observado com storage nodes puros — ver checkpoint do M1b): espera a malha
        // assentar num único líder visto por todos os storage nodes antes de devolver o cliente — do
        // contrário um PLACE imediato pode esgotar as retentativas de NOT_LEADER do PlacementResolver
        // em pleno reshuffle. Não fixa a contagem total de membros esperada (um cliente anterior pode
        // ter sido fechado fora do harness, via `client.close()` direto) — exige só que os storage
        // nodes concordem entre si (mesmo líder, mesma contagem de membros ativos).
        awaitMeshStable();
        return client;
    }

    private String[] storagePeerAddresses() {
        List<String> addresses = new ArrayList<>(storageNodes.size());
        for (NgrrdStorageNode node : storageNodes) {
            addresses.add(node.config().host() + ":" + node.config().port());
        }
        return addresses.toArray(new String[0]);
    }

    /** Espera até que algum storage node enxergue um líder eleito. */
    public void awaitLeader() {
        awaitTrue("líder eleito entre os storage nodes", () ->
                storageNodes.stream().anyMatch(node -> node.node().coordinator().leaderInfo().isPresent()));
    }

    /**
     * Espera até que o catálogo local do primeiro storage node reporte {@code n} nós.
     *
     * <p>Espera a malha assentar primeiro: o status de cada nó é uma escrita roteada ao líder, então
     * enquanto os nós não concordarem sobre quem é o líder as publicações são recusadas e a contagem
     * não avança. Esperar a estabilidade antes torna a falha (quando houver) apontar para a causa
     * certa — malha que não converge — em vez de "status não reportado".</p>
     */
    public void awaitNodeStatuses(int n) {
        awaitMeshStable();
        CatalogService catalog = storageNodes.get(0).catalog();
        awaitTrue(n + " storage node(s) reportados no catálogo", () -> catalog.nodesLocal().size() == n);
    }

    /**
     * Espera o status de {@code nodeId} visto pelo líder anunciar a réplica do catálogo em dia (lag conhecido
     * dentro de {@link RebalanceSettings#DEFAULT_MAX_DESTINATION_CATALOG_LAG}). Pré-condição de quem dispara
     * uma migração direto no {@code MigrationCoordinator} logo após escrever no catálogo: desde a issue
     * #177 o coordenador recusa ({@code SKIPPED}) um destino cujo último status publicado ainda não conhece
     * o high-watermark do líder — o status de boot, publicado antes da primeira escrita no catálogo, diz
     * exatamente isso até o próximo relatório.
     */
    public void awaitCatalogReplicaCaughtUp(String nodeId) {
        awaitTrue("réplica do catálogo de " + nodeId + " em dia no status visto pelo líder", () -> {
            CatalogReplicaStatus replica = leaderNode().catalog().nodeStatusLocal(nodeId)
                    .map(StorageNodeStatus::catalogReplica)
                    .orElse(null);
            return replica != null && replica.caughtUp(RebalanceSettings.DEFAULT_MAX_DESTINATION_CATALOG_LAG);
        });
    }

    /** Espera até que o catálogo local do primeiro storage node tenha {@code n} placements {@code ACTIVE}. */
    public void awaitPlacements(int n) {
        CatalogService catalog = storageNodes.get(0).catalog();
        awaitTrue(n + " placement(s) ACTIVE no catálogo", () -> {
            Map<String, SeriesPlacement> placements = catalog.placementsLocal();
            return placements.size() == n
                    && placements.values().stream().allMatch(p -> p.state() == PlacementState.ACTIVE);
        });
    }

    /** O storage node que atualmente se considera líder. */
    public NgrrdStorageNode leaderNode() {
        return storageNodes.stream()
                .filter(NgrrdStorageNode::isLeader)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("nenhum storage node deste harness é líder agora"));
    }

    /** Snapshot imutável dos storage nodes atuais deste harness. */
    public List<NgrrdStorageNode> nodes() {
        return List.copyOf(storageNodes);
    }

    /**
     * Sobe um novo storage node, com peers apontando para todos os já
     * existentes (e vice-versa na próxima vez que eles reconectarem via
     * gossip). Preparação para o rebalanceamento do M3.
     */
    public NgrrdStorageNode addStorageNode(Consumer<StorageNodeConfig.Builder> customize) throws IOException {
        int port = allocateFreePorts(1)[0];
        int index = storageNodes.size();
        StorageNodeConfig.Builder builder = StorageNodeConfig.builder()
                .nodeId("storage-" + index)
                .port(port)
                .peers(storagePeerAddresses())
                .dataDir(base.resolve("storage-" + index + "/data"))
                .volumeDir(base.resolve("storage-" + index + "/volume"))
                .statusReportInterval(DEFAULT_STATUS_REPORT_INTERVAL);
        customize.accept(builder);
        StorageNodeConfig config = builder.build();
        NgrrdStorageNode node = NgrrdStorageNode.start(config);
        configs.add(config);
        storageNodes.add(node);
        return node;
    }

    /**
     * Fecha o storage node em {@code index} e sobe um novo processo com
     * exatamente a mesma {@link StorageNodeConfig} (mesmo {@code nodeId},
     * {@code dataDir} e {@code volumeDir}) — simula reinício/manutenção sem
     * perder identidade nem dados.
     */
    public NgrrdStorageNode restartStorageNode(int index) throws IOException {
        storageNodes.get(index).close();
        NgrrdStorageNode restarted = NgrrdStorageNode.start(configs.get(index));
        storageNodes.set(index, restarted);
        return restarted;
    }

    /**
     * Como {@link #restartStorageNode(int)}, mas rodando {@code whileStopped} com o nó parado (recebe a configuração
     * dele, para mexer nos diretórios) e decorando o {@link StorageRequestHandler.PlacementLookup} do processo novo —
     * simula, por exemplo, uma cópia local que sobreviveu à queda e a réplica do catálogo atrasada depois do restart.
     */
    public NgrrdStorageNode restartStorageNode(int index, java.util.function.Consumer<StorageNodeConfig> whileStopped,
            UnaryOperator<StorageRequestHandler.PlacementLookup> lookupDecorator) throws IOException {
        storageNodes.get(index).close();
        whileStopped.accept(configs.get(index));
        NgrrdStorageNode restarted = NgrrdStorageNode.start(configs.get(index), NO_OP_MIGRATION_HOOKS, lookupDecorator);
        storageNodes.set(index, restarted);
        return restarted;
    }

    /**
     * Como {@link #restartStorageNode(int)}, mas parando o nó com {@code stopper} em vez de {@code close()} — por
     * exemplo, a queda abrupta simulada de {@code NodeTestHooks#closeAbruptly}.
     */
    public NgrrdStorageNode restartStorageNodeAfter(int index, java.util.function.Consumer<NgrrdStorageNode> stopper)
            throws IOException {
        stopper.accept(storageNodes.get(index));
        NgrrdStorageNode restarted = NgrrdStorageNode.start(configs.get(index));
        storageNodes.set(index, restarted);
        return restarted;
    }

    /**
     * Fecha o storage node em {@code index} sem subir outro processo; {@link #startStorageNode} o sobe de novo com
     * a mesma configuração. Permite parar todos os nós antes de subir qualquer um.
     */
    public void stopStorageNode(int index) {
        storageNodes.get(index).close();
    }

    /** Sobe de novo, com a mesma {@link StorageNodeConfig}, o storage node em {@code index} parado por {@link #stopStorageNode}. */
    public NgrrdStorageNode startStorageNode(int index) throws IOException {
        NgrrdStorageNode started = NgrrdStorageNode.start(configs.get(index));
        storageNodes.set(index, started);
        return started;
    }

    /**
     * Espera a malha convergir de verdade do ponto de vista dos storage nodes: o mesmo líder visto por
     * todos eles e a mesma contagem de membros ativos entre si, por {@value #STABLE_CHECKS_REQUIRED}
     * checagens seguidas — não apenas uma vez (mesmo critério de {@code StorageNodeClusterTest.awaitClusterStable},
     * indisponível aqui por viver noutro pacote de teste). De propósito, não exige um total exato de
     * membros: um cliente conectado por este harness pode ter sido fechado diretamente pelo chamador
     * (sem passar por {@link #close()}), então o único invariante verificável de fora é o consenso
     * entre os storage nodes, não um número fixo.
     */
    public void awaitMeshStable() {
        long deadline = System.currentTimeMillis() + DEFAULT_AWAIT_TIMEOUT.toMillis();
        Optional<NodeInfo> stableLeader = Optional.empty();
        int stableChecks = 0;
        while (System.currentTimeMillis() < deadline) {
            Optional<NodeInfo> leader = consensusLeader();
            if (leader.isPresent() && leader.equals(stableLeader)) {
                stableChecks++;
            } else if (leader.isPresent()) {
                stableLeader = leader;
                stableChecks = 1;
            } else {
                stableLeader = Optional.empty();
                stableChecks = 0;
            }
            if (stableChecks >= STABLE_CHECKS_REQUIRED) {
                return;
            }
            try {
                Thread.sleep(150L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrompido aguardando a malha estabilizar");
            }
        }
        fail("malha não estabilizou dentro de " + DEFAULT_AWAIT_TIMEOUT + " — " + meshDiagnostics());
    }

    /**
     * Retrato da visão de cada storage node (líder visto, contagem e composição dos membros ativos),
     * anexado à mensagem de falha de {@link #awaitMeshStable()} — sem ele, a falha só diz "não
     * estabilizou" e não permite distinguir divergência de líder de divergência de contagem de membros.
     */
    private String meshDiagnostics() {
        StringBuilder sb = new StringBuilder("visão por nó: ");
        for (NgrrdStorageNode node : storageNodes) {
            sb.append('[').append(node.nodeId())
                    .append(" leader=").append(node.node().coordinator().leaderInfo()
                            .map(info -> info.nodeId().value()).orElse("<none>"))
                    .append(" members=").append(node.node().coordinator().activeMembers().stream()
                            .map(info -> info.nodeId().value())
                            .sorted()
                            .toList())
                    .append("] ");
        }
        return sb.toString();
    }

    private Optional<NodeInfo> consensusLeader() {
        Optional<NodeInfo> firstLeader = storageNodes.get(0).node().coordinator().leaderInfo();
        if (firstLeader.isEmpty()) {
            return Optional.empty();
        }
        int firstMemberCount = storageNodes.get(0).node().coordinator().activeMembers().size();
        for (NgrrdStorageNode node : storageNodes) {
            if (!firstLeader.equals(node.node().coordinator().leaderInfo())) {
                return Optional.empty();
            }
            if (node.node().coordinator().activeMembers().size() != firstMemberCount) {
                return Optional.empty();
            }
        }
        return firstLeader;
    }

    private static void awaitTrue(String description, BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + DEFAULT_AWAIT_TIMEOUT.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrompido aguardando: " + description);
            }
        }
        if (!condition.getAsBoolean()) {
            fail("Condição não satisfeita a tempo (" + DEFAULT_AWAIT_TIMEOUT + "): " + description);
        }
    }

    private static int[] allocateFreePorts(int count) throws IOException {
        int[] ports = new int[count];
        List<ServerSocket> sockets = new ArrayList<>(count);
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


    /**
     * Espera uma condição arbitrária com o mesmo teto e a mesma cadência das demais esperas do harness. Existe para
     * que os testes não sincronizem com {@code Thread.sleep}.
     */
    public static void awaitCondition(String description, BooleanSupplier condition) {
        awaitTrue(description, condition);
    }

    /**
     * Sobe um membro leve do NGrid: mesmo papel e mesma inelegibilidade a líder do cliente transparente, mas que
     * declara <strong>só</strong> {@code ngrrd.nodes}, sem {@code ngrrd.catalog} nem {@code ngrrd.geometries}
     * (8.17, §5.1 e §5.4). Escreve por RPC direto ao líder e ao dono, sem passar pelo catálogo replicado.
     *
     * <p>Serve para o caso que não pode passar pela inicialização do cliente real (diretório de dados da 8.16 sem
     * limpeza). Nos demais, use {@link #connectClient}: o cliente transparente já registra só esse mapa.</p>
     *
     * @param clientId id do membro no NGrid
     * @param dataDir  diretório de dados do NGrid do membro (pode já ter estado de uma subida anterior)
     */
    public ClientMember startLightMember(String clientId, Path dataDir) throws IOException {
        return startClientMember(clientId, dataDir, false);
    }

    /**
     * Sobe um membro do NGrid com o papel e a inelegibilidade do cliente transparente. Com {@code catalogReplica}
     * ele declara os três mapas do catálogo, como o cliente 8.16; sem, só {@code ngrrd.nodes}, como o da 8.17.
     */
    public ClientMember startClientMember(String clientId, Path dataDir, boolean catalogReplica) throws IOException {
        awaitMeshStable();
        Files.createDirectories(dataDir);
        int port = allocateFreePorts(1)[0];
        NGridNodeBuilder builder = NGrid.node("127.0.0.1", port)
                .id(clientId)
                .priority(0)
                .roles(ClientMember.CLIENT_ROLE, NodeInfo.ROLE_LEADER_INELIGIBLE)
                .dataDir(dataDir)
                .peers(storagePeerAddresses());
        if (catalogReplica) {
            CatalogService.declareMaps(builder);
        } else {
            builder.map(CatalogService.NODES_MAP, NMapPersistenceMode.ASYNC_WITH_FSYNC);
        }
        NGridNode node = builder.start();
        ClientMember member = new ClientMember(node, dataDir, this);
        clientMembers.add(member);
        int expectedMembers = storageNodes.size() + 1;
        awaitTrue("membro leve " + clientId + " enxerga líder e a malha completa", () ->
                node.coordinator().leaderInfo().isPresent()
                        && node.coordinator().activeMembers().size() >= expectedMembers);
        awaitMeshStable();
        return member;
    }

    /**
     * Membro do NGrid com o papel de cliente, montado à mão (sem o cliente transparente); ver
     * {@link #startClientMember}. Fala com o cluster pelos mesmos comandos de RPC do cliente real.
     */
    public static final class ClientMember implements Closeable {

        static final String CLIENT_ROLE = "client";
        private static final String YAML_RESOURCE = "src/test/resources/iface-traffic-blob.yaml";
        private static final Duration RPC_TIMEOUT = Duration.ofSeconds(5);

        private final NGridNode node;
        private final NgrrdClusterTestHarness harness;
        private final TransportClusterRpc rpc;
        private final String yaml;
        private final String yamlHash;
        private final GeometryDescriptor geometry;
        private final Path dataDir;
        private final java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean();

        private ClientMember(NGridNode node, Path dataDir, NgrrdClusterTestHarness harness) throws IOException {
            this.node = node;
            this.dataDir = dataDir;
            this.harness = harness;
            this.rpc = new TransportClusterRpc(node.transport(), node.coordinator(), RPC_TIMEOUT);
            this.yaml = Files.readString(Path.of(YAML_RESOURCE), StandardCharsets.UTF_8);
            this.yamlHash = DefinitionHash.hex(yaml);
            this.geometry = GeometryDescriptor.from(new SeriesGeometry(NgrrdYamlLoader.parse(yaml, ignored -> null)));
        }

        public NGridNode node() {
            return node;
        }

        public String nodeId() {
            return node.transport().local().nodeId().value();
        }

        /** Diretório de dados do NGrid deste membro. */
        public Path dataDir() {
            return dataDir;
        }

        /** Quantos status de storage node este membro enxerga na réplica local de {@code ngrrd.nodes}. */
        public int nodeStatusCount() {
            return node.getMap(CatalogService.NODES_MAP, String.class, StorageNodeStatus.class).values().size();
        }

        /**
         * Quantos placements este membro tem na réplica local de {@code ngrrd.catalog}. Só para membros subidos
         * com réplica: num membro leve, chamar isto <strong>registraria</strong> o mapa (é o mesmo efeito de
         * {@code NGridNode.getMap}).
         */
        public int catalogReplicaSize() {
            return node.getMap(CatalogService.CATALOG_MAP, String.class, SeriesPlacement.class).values().size();
        }

        /** Nomes dos mapas registrados neste membro. */
        public Set<String> mapNames() {
            return Set.copyOf(node.getMapNames());
        }

        /** Tópicos presentes no vetor de fronteiras que este membro anuncia (heartbeat e FOLLOWER_PROGRESS). */
        public Set<String> advertisedTopics() {
            return Set.copyOf(node.replicationManager().appliedFrontiers().byTopic().keySet());
        }

        /** Chave da série da definição de teste para o {@code deviceId} dado. */
        public static String seriesKey(String deviceId) {
            return "device:" + deviceId + "/iface:eth0";
        }

        /**
         * Cria a série no líder (PLACE), abre no dono e grava uma amostra, tudo por RPC. Repete até o cluster
         * aceitar (troca de líder, dono ainda subindo).
         */
        public void writeSample(String deviceId, long tsEpochMs, double value) {
            String key = seriesKey(deviceId);
            Map<String, String> tags = Map.of("deviceId", deviceId, "interfaceId", "eth0", "region", "br-sp",
                    "vendor", "x", "role", "core");
            String[] lastError = {"nenhuma tentativa"};
            try {
                harness.awaitTrue("escrita de " + key + " por " + nodeId(),
                        () -> tryWrite(key, tags, tsEpochMs, value, lastError));
            } catch (AssertionError e) {
                throw new AssertionError(e.getMessage() + " (último erro: " + lastError[0] + ")", e);
            }
        }

        private boolean tryWrite(String key, Map<String, String> tags, long tsEpochMs, double value,
                String[] lastError) {
            try {
                PlaceResponse placed = placeAtLeader(key);
                if (placed == null) {
                    lastError[0] = "PLACE sem OK";
                    return false;
                }
                var placement = placed.placement();
                NodeId owner = NodeId.of(placement.ownerNodeId());
                Ngrrd.OpenOptions options = Ngrrd.OpenOptions.defaults();
                SeriesStatusResponse opened = rpc.call(owner, Commands.OPEN,
                        new OpenRequest(key, yaml, tags, options.durability(), options.onGeometryChange(),
                                placement, null),
                        SeriesStatusResponse.class);
                if (opened.status() != SeriesStatus.OK) {
                    lastError[0] = "OPEN " + opened.status() + " " + opened.message();
                    return false;
                }
                WriteBatchResponse written = rpc.call(owner, Commands.WRITE_BATCH,
                        new WriteBatchRequest(List.of(new SeriesWrite(key, "in_octets", tsEpochMs, value,
                                placement.generationId()))),
                        WriteBatchResponse.class);
                SeriesStatus status = written.statusBySeries().get(key);
                if (status != SeriesStatus.OK) {
                    lastError[0] = "WRITE_BATCH " + status;
                    return false;
                }
                return true;
            } catch (RuntimeException e) {
                lastError[0] = e.toString();
                return false;
            }
        }

        /** Só cria a placement da série no líder (uma escrita de catálogo), sem abrir nem gravar. */
        public void createSeries(String deviceId) {
            String key = seriesKey(deviceId);
            harness.awaitTrue("PLACE de " + key + " pelo membro leve", () -> {
                try {
                    return placeAtLeader(key) != null;
                } catch (RuntimeException e) {
                    return false;
                }
            });
        }

        private PlaceResponse placeAtLeader(String key) {
            NodeId leader = rpc.leaderId().orElse(null);
            if (leader == null) {
                return null;
            }
            PlaceResponse response = rpc.call(leader, Commands.PLACE,
                    new PlaceRequest(key, yamlHash, null, geometry, "iface-traffic-blob", false, true),
                    PlaceResponse.class);
            return response.status() == SeriesStatus.OK && response.placement() != null ? response : null;
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            try {
                node.close();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
    }

    private final List<ClientMember> clientMembers = new CopyOnWriteArrayList<>();

    @Override
    public void close() {
        for (ClientMember member : clientMembers) {
            member.close();
        }
        for (NgrrdClusterClient client : clients) {
            client.close();
        }
        for (NgrrdStorageNode node : storageNodes) {
            node.close();
        }
    }
}
