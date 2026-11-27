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

import java.util.Collection;
import java.util.Map;
import java.util.Optional;

/**
 * Visão do catálogo consumida pelos colaboradores do líder ({@code PlacementRequestHandler},
 * {@code MigrationCoordinator}, {@code Rebalancer}) — isola a dependência de {@link CatalogService}
 * (que por sua vez envolve {@code DistributedMap}, classe final do core) para permitir fakes nos
 * testes unitários desses colaboradores. {@link CatalogService} implementa esta interface
 * diretamente: nenhum adaptador é necessário em produção.
 */
public interface CatalogView {

    /** Leitura forte (round-trip ao líder) do placement da série. */
    Optional<SeriesPlacement> placementStrong(String seriesKey);

    /**
     * Leitura forte (round-trip ao líder) do status de um storage node — usada quando a réplica local
     * (eventual) não é confiável o bastante (ex.: decidir se {@code self} ainda está {@code ACTIVE}
     * antes de adotar uma série, ou preservar {@code DRAINING}/{@code DRAINED} ao republicar o próprio
     * status). Pode lançar se não houver líder alcançável — o chamador decide o que fazer.
     */
    Optional<StorageNodeStatus> nodeStatusStrong(String nodeId);

    /** Snapshot local (eventual) do status de todos os storage nodes conhecidos. */
    Collection<StorageNodeStatus> nodesLocal();

    /**
     * Status de um storage node na visão local (eventual) — no líder, a autoritativa. O default procura em
     * {@link #nodesLocal()}; {@link CatalogService} lê direto do mapa.
     */
    default Optional<StorageNodeStatus> nodeStatusLocal(String nodeId) {
        return nodesLocal().stream().filter(status -> status.nodeId().equals(nodeId)).findFirst();
    }

    /** Cópia imutável do catálogo na visão local (eventual) do nó. */
    Map<String, SeriesPlacement> placementsLocal();

    /**
     * Placement de uma série na visão local (eventual) do nó, lido na hora. O default copia o catálogo
     * inteiro via {@link #placementsLocal()} — implementações reais devem ler a chave direto.
     */
    default Optional<SeriesPlacement> placementLocal(String seriesKey) {
        return Optional.ofNullable(placementsLocal().get(seriesKey));
    }

    /** Grava o placement da série; roteado ao líder pelo próprio {@code DistributedMap}. */
    void putPlacement(String seriesKey, SeriesPlacement placement);

    /** Remove a placement; implementations must route through the leader. */
    default void removePlacement(String seriesKey) { throw new UnsupportedOperationException("removePlacement"); }

    /**
     * Placements com exclusão pendente ({@code deletion != null}) segundo o índice de recuperação do líder.
     * Não é API de consulta nem de visibilidade: em {@link CatalogService} o índice pode atrasar até a
     * próxima {@link #rebuildPendingDeletions()}. O default filtra {@link #placementsLocal()} (serve aos
     * fakes); {@link CatalogService} lê do índice, com custo proporcional aos pendentes.
     *
     * <p>Um decorator deve delegar os três métodos do índice juntos ({@link #pendingDeletionsLocal()},
     * {@link #rebuildPendingDeletions()} e {@link #notePendingDeletion(String)}): delegar só parte deles
     * deixa o {@code recover()} lendo um índice que ninguém mantém.</p>
     */
    default Map<String, SeriesPlacement> pendingDeletionsLocal() {
        Map<String, SeriesPlacement> pending = new java.util.HashMap<>();
        placementsLocal().forEach((key, placement) -> {
            if (placement.deletion() != null) pending.put(key, placement);
        });
        return pending;
    }

    /**
     * Reconstrói, a partir da réplica local, o índice de recuperação por trás de
     * {@link #pendingDeletionsLocal()}. Chamado pelo líder ao assumir e com período longo. O default não tem
     * índice e devolve {@code -1}.
     *
     * @return quantas séries com exclusão pendente foram encontradas, ou {@code -1} sem índice
     */
    default int rebuildPendingDeletions() { return -1; }

    /**
     * Anota no índice de recuperação a série cujo placement o líder acabou de ler com
     * {@code deletion != null}. O default (sem índice) não faz nada.
     */
    default void notePendingDeletion(String seriesKey) { }

    /**
     * Publica/atualiza o status de um storage node; roteado ao líder pelo próprio {@code DistributedMap}
     * — usado por {@code NodeStatusReporter} (isolamento do {@code CatalogService}/{@code DistributedMap}
     * reais para testes com fake, mesmo padrão dos demais métodos desta interface).
     */
    void putNodeStatus(StorageNodeStatus status);

    /**
     * Identidade do lock por nó que serializa, no líder, todo escritor do {@link StorageNodeStatus} de
     * {@code nodeId} (merge de {@code NODE_STATUS_REPORT}, {@code drain}/{@code activate}/manutenção,
     * {@code forget} e a promoção a {@code DRAINED}); adquira por {@code CoordinationLocks.acquire}. O lock é
     * local ao líder. O default devolve uma identidade única por catálogo (serve aos fakes).
     */
    default Object nodeStatusLock(String nodeId) { return this; }
    /** Whether this catalog persists geometry references. */
    default boolean geometryTrackingEnabled() { return false; }

    /** Shared leader-side lock identity; acquire through {@code CoordinationLocks.acquire}. */
    default Object placementLock(String seriesKey) { return this; }

    /** Registers a validated, immutable geometry before its reference is published. */
    default void putGeometry(GeometryDescriptor geometry) { }

    /** Local replicated geometry lookup. */
    default Optional<GeometryDescriptor> geometryLocal(String id) { return Optional.empty(); }

    /** Strong geometry lookup used before acknowledging a reference. */
    default Optional<GeometryDescriptor> geometryStrong(String id) { return geometryLocal(id); }
    /** Rebuilds leader-local admission tracking after a leadership change. */
    default void resetAdmissionTracking() { }

    /** Pending allocated bytes not yet reflected in node reports. */
    default Map<String, Long> pendingBytesByNode() { return Map.of(); }

    /** Incoming migrations whose destination has not yet become the catalog owner. */
    default Map<String, Long> pendingMigrationSeriesByNode() { return Map.of(); }
}
