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

package dev.nishisan.utils.oss.cluster.catalog;

import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.structures.Consistency;
import dev.nishisan.utils.ngrid.structures.DistributedMap;
import dev.nishisan.utils.ngrid.structures.NGridNode;
import dev.nishisan.utils.ngrid.structures.NGridNodeBuilder;
import dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Fachada sobre os três {@link DistributedMap} do catálogo do cluster ngrrd:
 * {@value #CATALOG_MAP} (placement por série), {@value #NODES_MAP} (status dos
 * storage nodes) e {@value #GEOMETRIES_MAP} (geometrias físicas compartilhadas).
 *
 * <p>Escrita sempre passa pelo líder — comportamento herdado de
 * {@link DistributedMap#put}/{@code remove}, que já encaminha automaticamente ao
 * líder quando o nó local é follower. Leitura local aqui é sempre eventual
 * ({@link Consistency#EVENTUAL}): reflete a cópia replicada no nó local, que pode
 * estar levemente atrasada em relação ao líder. {@link #placementStrong} força
 * leitura no líder para as decisões que exigem a visão mais recente (ex.: antes
 * de decidir um novo placement).
 */
public final class CatalogService implements CatalogView {

    /** Nome do {@link DistributedMap} de placement por série. */
    public static final String CATALOG_MAP = "ngrrd.catalog";

    /** Nome do {@link DistributedMap} de status dos storage nodes. */
    public static final String NODES_MAP = "ngrrd.nodes";

    private final DistributedMap<String, SeriesPlacement> catalog;
    private final DistributedMap<String, StorageNodeStatus> nodes;
    /** Physical geometry registry, replicated and persisted with the catalog. */
    public static final String GEOMETRIES_MAP = "ngrrd.geometries";
    private final DistributedMap<String, GeometryDescriptor> geometries;
    private final java.util.concurrent.ConcurrentMap<String, SeriesPlacement> admissionEntries = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentMap<String, GeometryDescriptor> geometryCache = new java.util.concurrent.ConcurrentHashMap<>();
    private final Object[] placementLocks = java.util.stream.IntStream.range(0, 256)
            .mapToObj(i -> new Object()).toArray();
    /** Locks por nó (listrados) dos escritores de {@link StorageNodeStatus}; ver {@link #nodeStatusLock}. */
    private final Object[] nodeStatusLocks = java.util.stream.IntStream.range(0, 64)
            .mapToObj(i -> dev.nishisan.utils.oss.cluster.rpc.CoordinationLocks.newStripe()).toArray();
    /**
     * Índice de <em>recuperação do líder</em>: as séries que podem ter exclusão pendente
     * ({@code deletion != null}), para que o {@code recover()} não varra o catálogo inteiro a cada ciclo.
     * Não é API de consulta nem de visibilidade: é um <em>superconjunto</em> da verdade que pode atrasar até a
     * próxima reconstrução.
     * <ul>
     *   <li>A chave entra antes de a reserva ser gravada e só sai depois de a gravação sem reserva (ou a
     *   remoção) dar certo, sempre sob {@link #placementLock(String)}.</li>
     *   <li>Entradas velhas são podadas por {@link #pendingDeletionsLocal()}, que confere cada uma no
     *   catálogo.</li>
     *   <li>Escritas que chegam à réplica local sem passar por esta instância (replicação, snapshot, carga do
     *   disco, escrita encaminhada por outro nó) só entram por {@link #rebuildPendingDeletions()}, que o líder
     *   chama ao assumir e periodicamente, ou por {@link #notePendingDeletion(String)}, quando o líder vê a
     *   reserva numa leitura.</li>
     * </ul>
     */
    private final Set<String> pendingDeletionKeys = ConcurrentHashMap.newKeySet();

    public CatalogService(DistributedMap<String, SeriesPlacement> catalog,
            DistributedMap<String, StorageNodeStatus> nodes) {
        this(catalog, nodes, null);
    }

    public CatalogService(DistributedMap<String, SeriesPlacement> catalog,
            DistributedMap<String, StorageNodeStatus> nodes, DistributedMap<String, GeometryDescriptor> geometries) {
        this.geometries = geometries;
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.nodes = Objects.requireNonNull(nodes, "nodes");
    }

    /**
     * Registra os três mapas do catálogo no builder do nó. Necessário porque o
     * NGrid exige que todo mapa usado por um nó esteja declarado em todos os
     * participantes do cluster, sob pena de {@code UnknownMapRequestHandler}.
     *
     * <p>Persistência em disco ({@link NMapPersistenceMode#ASYNC_WITH_FSYNC}),
     * não o padrão {@code DISABLED} de {@link NGridNodeBuilder#map(String)}: sem
     * isso, a réplica local do catálogo de um nó reiniciado (mesmo
     * {@code nodeId}/porta/diretórios) volta vazia — o {@code ReplicationManager}
     * persiste o watermark de replicação, então o nó se considera "em dia" com um
     * mapa que na verdade nunca foi escrito em disco, e passa a responder
     * {@code WRONG_OWNER} para séries que são suas. Também satisfaz a
     * exigência de {@link dev.nishisan.utils.ngrid.structures.DeploymentProfile#PRODUCTION}
     * de que todo mapa configurado tenha persistência habilitada (ver
     * planning/ngrrd-cluster.md, seção 3).</p>
     */
    public static void declareMaps(NGridNodeBuilder builder) {
        builder.map(CATALOG_MAP, NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .map(NODES_MAP, NMapPersistenceMode.ASYNC_WITH_FSYNC)
                .map(GEOMETRIES_MAP, NMapPersistenceMode.ASYNC_WITH_FSYNC);
    }

    /**
     * Registra só {@value #NODES_MAP} no builder do nó de um cliente (8.17), com a mesma persistência de
     * {@link #declareMaps}: o cliente não guarda réplica do catálogo de séries nem das geometrias.
     *
     * <p>Um nó montado assim nunca pode passar por {@link #from(NGridNode)}: {@code NGridNode.getMap} cria o mapa que
     * não existe, e a réplica voltaria em silêncio.</p>
     */
    public static void declareClientMaps(NGridNodeBuilder builder) {
        builder.map(NODES_MAP, NMapPersistenceMode.ASYNC_WITH_FSYNC);
    }

    /** Constrói o serviço a partir dos mapas já registrados e iniciados em {@code node}. */
    public static CatalogService from(NGridNode node) {
        DistributedMap<String, SeriesPlacement> catalogMap =
                node.getMap(CATALOG_MAP, String.class, SeriesPlacement.class);
        DistributedMap<String, StorageNodeStatus> nodesMap =
                node.getMap(NODES_MAP, String.class, StorageNodeStatus.class);
        return new CatalogService(catalogMap, nodesMap,
                node.getMap(GEOMETRIES_MAP, String.class, GeometryDescriptor.class));
    }

    /** Leitura eventual do placement da série, a partir da cópia replicada local. */
    @Override
    public Optional<SeriesPlacement> placementLocal(String seriesKey) {
        return catalog.getOptional(seriesKey, Consistency.EVENTUAL);
    }

    /** Leitura forte do placement da série, roteada ao líder quando o nó local não é líder. */
    @Override
    public Optional<SeriesPlacement> placementStrong(String seriesKey) {
        return catalog.getOptional(seriesKey, Consistency.STRONG);
    }

    /**
     * Grava o placement da série; roteado ao líder pelo próprio {@link DistributedMap}.
     *
     * <p>Mantém o índice de exclusões pendentes sob {@link #placementLock(String)} (reentrante: os chamadores
     * já o seguram). Uma reserva entra no índice antes da gravação, e a saída só acontece depois de uma
     * gravação sem reserva bem-sucedida: se a gravação falhar, o índice fica com uma chave a mais, nunca
     * a menos.</p>
     */
    @Override
    public void putPlacement(String seriesKey, SeriesPlacement placement) {
        try (var guard = CoordinationLocks.acquire(placementLock(seriesKey))) {
            boolean pending = placement.deletion() != null;
            if (pending) {
                pendingDeletionKeys.add(seriesKey);
            }
            catalog.put(seriesKey, placement);
            admissionEntries.put(seriesKey, placement);
            if (!pending) {
                pendingDeletionKeys.remove(seriesKey);
            }
        }
    }

    /**
     * Remove o placement da série; roteado ao líder pelo próprio {@link DistributedMap}. A chave sai do
     * índice de exclusões pendentes só depois de a remoção dar certo, sob {@link #placementLock(String)}.
     */
    @Override
    public void removePlacement(String seriesKey) {
        try (var guard = CoordinationLocks.acquire(placementLock(seriesKey))) {
            catalog.remove(seriesKey);
            admissionEntries.remove(seriesKey);
            pendingDeletionKeys.remove(seriesKey);
        }
    }

    /**
     * Placements com exclusão pendente segundo o índice de recuperação do líder: custo proporcional ao
     * número de pendentes, não ao tamanho do catálogo. Pode deixar de fora uma reserva que chegou à réplica
     * sem passar por esta instância até a próxima {@link #rebuildPendingDeletions()}; não use para decidir
     * visibilidade nem para responder consultas.
     *
     * <p>Cada chave do índice é conferida no catálogo; a que não tem mais reserva é podada sob
     * {@link #placementLock(String)}, relida ali para não perder uma reserva sendo gravada naquele
     * instante.</p>
     */
    @Override
    public Map<String, SeriesPlacement> pendingDeletionsLocal() {
        Map<String, SeriesPlacement> pending = new HashMap<>();
        for (String key : pendingDeletionKeys) {
            SeriesPlacement placement = catalog.getOptional(key, Consistency.EVENTUAL).orElse(null);
            if (placement != null && placement.deletion() != null) {
                pending.put(key, placement);
                continue;
            }
            try (var guard = CoordinationLocks.acquire(placementLock(key))) {
                SeriesPlacement current = catalog.getOptional(key, Consistency.EVENTUAL).orElse(null);
                if (current != null && current.deletion() != null) {
                    pending.put(key, current);
                } else {
                    pendingDeletionKeys.remove(key);
                }
            }
        }
        return pending;
    }

    /**
     * Reconstrução do índice de recuperação do líder: acrescenta toda série da réplica local com
     * {@code deletion != null}. Percorre as chaves do mapa sem copiá-lo; só acrescenta (a poda é de
     * {@link #pendingDeletionsLocal()}), então não disputa com as gravações concorrentes. Custo
     * O(catálogo): o líder chama ao assumir e com período longo, nunca a cada ciclo.
     *
     * @return quantas séries com exclusão pendente a varredura encontrou
     */
    @Override
    public int rebuildPendingDeletions() {
        int found = 0;
        for (String key : catalog.keySet()) {
            SeriesPlacement placement = catalog.getOptional(key, Consistency.EVENTUAL).orElse(null);
            if (placement != null && placement.deletion() != null) {
                pendingDeletionKeys.add(key);
                found++;
            }
        }
        return found;
    }

    /**
     * Anotação oportunista no índice de recuperação do líder: quem leu {@code deletion != null} no
     * placement de {@code seriesKey} (o líder, no {@code PLACE} ou no {@code delete}) põe a chave no índice,
     * sem esperar a próxima reconstrução. Uma chave anotada sem reserva é podada por
     * {@link #pendingDeletionsLocal()}.
     */
    @Override
    public void notePendingDeletion(String seriesKey) {
        try (var guard = CoordinationLocks.acquire(placementLock(seriesKey))) {
            pendingDeletionKeys.add(seriesKey);
        }
    }

    /** Cópia imutável do catálogo na visão local (eventual) do nó. */
    @Override
    public Map<String, SeriesPlacement> placementsLocal() {
        return catalog.entrySet().stream()
                .collect(Collectors.collectingAndThen(
                        Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue),
                        Map::copyOf));
    }

    /**
     * Séries {@link PlacementState#ACTIVE} agrupadas pelo respectivo dono, a
     * partir da visão local do catálogo — usado pelo Rebalancer para decidir
     * movimentações entre nós.
     */
    public Map<String, List<String>> seriesByOwnerLocal() {
        return catalog.entrySet().stream()
                .filter(entry -> entry.getValue().state() == PlacementState.ACTIVE)
                .collect(Collectors.collectingAndThen(
                        Collectors.groupingBy(
                                entry -> entry.getValue().ownerNodeId(),
                                Collectors.mapping(Map.Entry::getKey, Collectors.toUnmodifiableList())),
                        Map::copyOf));
    }

    /** Leitura eventual do status de um storage node específico. */
    @Override
    public Optional<StorageNodeStatus> nodeStatusLocal(String nodeId) {
        return nodes.getOptional(nodeId, Consistency.EVENTUAL);
    }

    /** Leitura forte do status de um storage node, roteada ao líder quando o nó local não é líder. */
    @Override
    public Optional<StorageNodeStatus> nodeStatusStrong(String nodeId) {
        return nodes.getOptional(nodeId, Consistency.STRONG);
    }

    /** Snapshot local (eventual) do status de todos os storage nodes conhecidos. */
    @Override
    public Collection<StorageNodeStatus> nodesLocal() {
        return nodes.values();
    }

    /** Publica/atualiza o status de um storage node; roteado ao líder pelo próprio {@link DistributedMap}. */
    @Override
    public void putNodeStatus(StorageNodeStatus status) {
        nodes.put(status.nodeId(), status);
    }

    /**
     * Remove o status de um storage node esquecido ({@code ngrrd.admin.forget}, revisão #178 B9): ele
     * deixa de aparecer no {@code status} e de ser considerado por placement/rebalance. Roteado ao líder
     * pelo próprio {@link DistributedMap}. Um nó que volte a subir com esse id publica um status novo.
     *
     * @since 8.8.0
     */
    public void removeNodeStatus(String nodeId) {
        nodes.remove(Objects.requireNonNull(nodeId, "nodeId"));
    }
    @Override
    public boolean geometryTrackingEnabled() { return geometries != null; }

    @Override
    public Object nodeStatusLock(String nodeId) {
        return nodeStatusLocks[Math.floorMod(Objects.requireNonNull(nodeId, "nodeId").hashCode(), nodeStatusLocks.length)];
    }

    @Override
    public Object placementLock(String key) {
        return placementLocks[Math.floorMod(key.hashCode(), placementLocks.length)];
    }

    @Override
    public void putGeometry(GeometryDescriptor geometry) {
        if (geometries != null) {
            var old = geometries.getOptional(geometry.id(), Consistency.STRONG);
            if (old.isPresent() && !old.get().equals(geometry)) {
                throw new IllegalArgumentException("geometry id collision");
            }
            if (old.isEmpty()) { geometries.put(geometry.id(), geometry); }
            geometryCache.put(geometry.id(), geometry);
        }
    }

    @Override
    public Optional<GeometryDescriptor> geometryLocal(String id) {
        if (geometries == null || id == null) { return Optional.empty(); }
        GeometryDescriptor cached = geometryCache.get(id);
        if (cached != null) { return Optional.of(cached); }
        var found = geometries.getOptional(id, Consistency.EVENTUAL);
        found.ifPresent(g -> geometryCache.put(id, g));
        return found;
    }

    @Override
    public Optional<GeometryDescriptor> geometryStrong(String id) {
        return geometries == null || id == null ? Optional.empty() : geometries.getOptional(id, Consistency.STRONG);
    }
    @Override
    public void resetAdmissionTracking() {
        admissionEntries.clear();
        admissionEntries.putAll(placementsLocal());
        pendingBytesByNode();
    }

    @Override
    public Map<String, Long> pendingBytesByNode() {
        Map<String, Long> reported = new java.util.HashMap<>();
        nodesLocal().forEach(n -> reported.put(n.nodeId(), n.reportedAtEpochMs()));
        Map<String, Long> result = new java.util.HashMap<>();
        admissionEntries.forEach((key, placement) -> {
            String target = placement.targetNodeId() != null ? placement.targetNodeId() : placement.ownerNodeId();
            if (placement.targetNodeId() == null && placement.geometryConfirmed()
                    && placement.updatedAtEpochMs() < reported.getOrDefault(target, 0L)) {
                admissionEntries.remove(key, placement);
            } else {
                geometryLocal(placement.geometryId()).ifPresent(g -> result.merge(target, g.regionBytes(), Math::addExact));
            }
        });
        return result;
    }

    @Override
    public Map<String, Long> pendingMigrationSeriesByNode() {
        Map<String, Long> result = new java.util.HashMap<>();
        admissionEntries.values().stream().filter(p -> p.state() == PlacementState.MIGRATING)
                .forEach(p -> result.merge(p.targetNodeId(), 1L, Long::sum));
        return result;
    }
}
