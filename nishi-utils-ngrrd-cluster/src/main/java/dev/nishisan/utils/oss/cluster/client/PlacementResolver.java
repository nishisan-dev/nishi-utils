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
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.PlaceRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;

import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;

/**
 * Resolve o dono de uma série no cliente sobre o cache de rotas ({@link BoundedRouteCache}) e, na falta dele,
 * {@code ngrrd.place} ou {@code ngrrd.catalog.lookup} no líder. O cliente não tem réplica do catálogo (8.17, §5.1): uma
 * entrada do cache vale até ser desmentida ou despejada, e pode ter horas.
 *
 * <p>Erros de rede/RPC não são traduzidos aqui — {@link ClusterRpc#call} já
 * lança {@link NgrrdClusterException} com {@link ErrorCode#TIMEOUT}/
 * {@link ErrorCode#REMOTE_ERROR}, que sobem sem modificação.</p>
 */
public final class PlacementResolver implements PlacementLookup {

    private final BoundedRouteCache cache;
    private final ClusterRpc rpc;
    private final RetryPolicy retry;
    private final Clock clock;
    private final CatalogLookupClient catalogLookupClient;
    private volatile BiConsumer<String, String> generationDeletedListener = (seriesKey, generation) -> { };
    private volatile UnaryOperator<String> liveRouteGeneration = seriesKey -> null;

    /** {@code cache} é o mesmo do {@link WriteDispatcher} do cliente. */
    PlacementResolver(BoundedRouteCache cache, ClusterRpc rpc, RetryPolicy retry, Clock clock,
            CatalogLookupClient catalogLookupClient) {
        this.cache = Objects.requireNonNull(cache, "cache");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.retry = Objects.requireNonNull(retry, "retry");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.catalogLookupClient = Objects.requireNonNull(catalogLookupClient, "catalogLookupClient");
    }

    /**
     * Liga as rotas de escrita vivas do cliente.
     *
     * @param generationOf      geração da rota viva de uma série, ou {@code null} ({@link WriteDispatcher#routeGeneration})
     * @param generationDeleted quem é avisado, com a série e a geração, de cada geração que o cliente soube apagada: a
     *                          rota viva dela não pode devolvê-la ao cache quando sair, mesmo que a lápide já tenha
     *                          saído ({@link WriteDispatcher#noteGenerationDeleted})
     */
    void liveRoutes(UnaryOperator<String> generationOf, BiConsumer<String, String> generationDeleted) {
        this.liveRouteGeneration = Objects.requireNonNull(generationOf, "generationOf");
        this.generationDeletedListener = Objects.requireNonNull(generationDeleted, "generationDeleted");
    }

    /**
     * Grava a lápide de {@code generation} no cache; sem geração, só descarta a entrada. O aviso à rota vem antes: se ela
     * sair entre os dois, a lápide cobre o que ela gravou. Nunca chamar sob o lock de uma rota.
     */
    @Override public void noteDeleted(String key, String generation) {
        if (generation != null) {
            generationDeletedListener.accept(key, generation);
        }
        cache.noteDeleted(key, generation);
    }

    /** Se há lápide de geração apagada para {@code key} — visível para testes. */
    boolean masksDeletedGeneration(String key) {
        RouteEntry entry = cache.get(key);
        return entry != null && entry.state() == RouteEntry.State.DELETED;
    }

    /**
     * Placement conhecido sem RPC, ou {@code null}. A geração apagada fica escondida pela lápide do cache, que só sai
     * pela resposta do líder ou por despejo.
     */
    private SeriesPlacement known(String seriesKey) {
        RouteEntry entry = cache.get(seriesKey);
        return entry == null || entry.state() == RouteEntry.State.DELETED ? null : toPlacement(entry);
    }

    /** O cache não guarda a criação nem a confirmação da geometria; ninguém no cliente as lê. */
    private static SeriesPlacement toPlacement(RouteEntry entry) {
        return new SeriesPlacement(entry.ownerNodeId(), null, PlacementState.ACTIVE, null, entry.updatedAtEpochMs(),
                entry.updatedAtEpochMs(), entry.geometryId(), false, entry.definitionName(), entry.generationId(),
                null);
    }

    @Override
    public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
        return resolve(seriesKey, definitionHashHex, null);
    }

    @Override
    public SeriesPlacement resolve(String seriesKey, String definitionHashHex,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry) {
        return resolve(seriesKey, definitionHashHex, geometry, retry.timeout());
    }

    @Override
    public SeriesPlacement resolve(String seriesKey, String definitionHashHex,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, Duration maxWait) {
        return resolve(seriesKey, definitionHashHex, geometry, maxWait, null);
    }

    @Override
    public SeriesPlacement resolve(String seriesKey, String definitionHashHex,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, Duration maxWait,
            String definitionName) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(maxWait, "maxWait");
        long deadline = clock.millis() + Math.min(retry.timeout().toMillis(), maxWait.toMillis());
        LeaderCalls.remainingUntil(clock, deadline, "posicionar a série " + seriesKey);
        SeriesPlacement known = known(seriesKey);
        if (known != null) {
            return known;
        }
        return placeAtLeader(seriesKey, definitionHashHex, geometry, definitionName, deadline, true);
    }

    @Override
    public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(maxWait, "maxWait");
        SeriesPlacement known = known(seriesKey);
        if (known != null) {
            return known;
        }
        // Sem entrada (ou com a geração apagada), só o líder confirma com autoridade se a série existe.
        return lookupAtLeader(seriesKey, maxWait);
    }

    @Override
    public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(maxWait, "maxWait");
        return lookupAtLeader(seriesKey, maxWait);
    }

    /**
     * Uma única consulta ({@code ngrrd.catalog.lookup}, paginada pelo {@link CatalogLookupClient}) para
     * todas as chaves: as {@code ACTIVE} viram entrada autoritativa do cache e as ausentes descartam a
     * que tiverem. Placements em {@code MIGRATING} ou em exclusão são devolvidos sem entrar no cache.
     *
     * <p>A rota viva de uma série ausente é avisada de que a geração dela acabou, para não a devolver ao cache quando
     * sair. Vale a geração lida antes da pergunta: a de uma série recriada durante a consulta não é a que o líder negou.
     * Nunca chamar sob o lock de uma rota.</p>
     */
    @Override
    public Map<String, SeriesPlacement> resolveExistingAtLeader(Collection<String> seriesKeys, Duration maxWait) {
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        Objects.requireNonNull(maxWait, "maxWait");
        Set<String> distinctKeys = new LinkedHashSet<>(seriesKeys);
        Map<String, String> routeGenerations = new HashMap<>();
        for (String seriesKey : distinctKeys) {
            String generation = liveRouteGeneration.apply(seriesKey);
            if (generation != null) {
                routeGenerations.put(seriesKey, generation);
            }
        }
        long askedAtMs = cache.now();
        Map<String, SeriesPlacement> found = catalogLookupClient.lookup(seriesKeys, maxWait);
        for (String seriesKey : distinctKeys) {
            SeriesPlacement placement = found.get(seriesKey);
            String routeGeneration = routeGenerations.get(seriesKey);
            if (placement == null && routeGeneration != null) {
                // Antes de a entrada sair: se a rota sair entre os dois, o que ela gravou sai junto.
                generationDeletedListener.accept(seriesKey, routeGeneration);
            }
            cache.leaderAnswered(seriesKey, placement, askedAtMs);
        }
        return found;
    }

    /**
     * Placement de {@code seriesKey} segundo o líder. Presente e {@code ACTIVE}, vira a entrada do cache;
     * ausente, descarta a entrada e lança {@link SeriesNotFoundException} com {@code NOT_PLACED}.
     */
    private SeriesPlacement lookupAtLeader(String seriesKey, Duration maxWait) {
        SeriesPlacement placement = resolveExistingAtLeader(List.of(seriesKey), maxWait).get(seriesKey);
        if (placement == null) {
            throw new SeriesNotFoundException(seriesKey, SeriesNotFoundException.Reason.NOT_PLACED);
        }
        return placement;
    }

    @Override
    public Optional<SeriesPlacement> placementCached(String seriesKey) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        return Optional.ofNullable(known(seriesKey));
    }

    @Override
    public void invalidate(String seriesKey) {
        cache.invalidate(seriesKey);
    }

    @Override
    public void invalidateIfUnchanged(String seriesKey, SeriesPlacement seen) {
        cache.invalidateIfUnchanged(seriesKey, seen.ownerNodeId(), seen.generationId(), seen.updatedAtEpochMs());
    }

    /**
     * Registra a dica de dono de um {@code WRONG_OWNER} (#177) sem deixá-la passar por mais fresca do que
     * é: ela leva o {@code updatedAtEpochMs} da entrada que contradiz, nunca o relógio do cliente. Uma dica
     * que contradiga uma resposta do líder com menos de {@link BoundedRouteCache#AUTHORITATIVE_HINT_HOLD} é
     * ignorada. Sem entrada, também: a geração da série é desconhecida, e a próxima resolução pergunta ao
     * líder.
     */
    @Override
    public void noteOwner(String seriesKey, String ownerNodeId) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        cache.noteOwner(seriesKey, ownerNodeId);
    }

    @Override public SeriesPlacement resolveFresh(String key, String hash,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, Duration wait, String definitionName) {
        return placeAtLeader(key, hash, geometry, definitionName,
                clock.millis() + Math.min(wait.toMillis(), retry.timeout().toMillis()), true);
    }

    /**
     * {@code ngrrd.place} para a criação de uma série pela escrita direta ({@link RouteResolver.RoutePlacer}). Não
     * grava no cache: até o {@code OPEN} dar certo, a série pode não existir no dono, e um acerto de cache pularia esse
     * {@code OPEN}.
     */
    SeriesPlacement placeForRoute(String seriesKey, RouteResolver.RouteRequest request, Duration maxWait) {
        DefinitionInterner.InternedDefinition definition = DefinitionInterner.fromRef(request.definition());
        return placeAtLeader(seriesKey, definition.hashHex(), definition.geometry(), definition.definitionName(),
                clock.millis() + Math.min(maxWait.toMillis(), retry.timeout().toMillis()), false);
    }

    private SeriesPlacement placeAtLeader(String seriesKey, String definitionHashHex,
            dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor geometry, String definitionName,
            long deadline, boolean store) {
        int attempt = 0;
        // B2 (achado do Refuter): quando o nó consultado responde NOT_LEADER indicando quem é o líder
        // atual, vamos direto a ele na próxima tentativa — só cai de volta em rpc.leaderId() (que pode
        // estar vazio/desatualizado bem no meio de um handoff) quando a resposta não trouxe essa
        // indicação.
        NodeId leaderHint = null;
        String description = "posicionar a série " + seriesKey;
        for (;;) {
            attempt++;
            NodeId leader = leaderHint != null ? leaderHint
                    : LeaderCalls.awaitLeaderOrThrow(rpc, clock, deadline, description);
            leaderHint = null;
            long askedAtMs = cache.now();
            PlaceResponse response;
            try {
                // acceptsPlacementUnavailable=true: este cliente entende PLACEMENT_UNAVAILABLE (8.10.0+).
                response = rpc.call(leader, Commands.PLACE,
                        new PlaceRequest(seriesKey, definitionHashHex, null, geometry, definitionName, false, true),
                        PlaceResponse.class,
                        LeaderCalls.remainingUntil(clock, deadline, description));
            } catch (NgrrdClusterException e) {
                // B3 (achado do Refuter): falha de TRANSPORTE (não de aplicação) ao chamar o líder —
                // retenta com backoff até o prazo de retry.timeout(), esperando a conexão voltar em vez
                // de tentar de novo às cegas.
                if (!TransportRetry.isTransportFailure(e) || clock.millis() >= deadline) {
                    throw e;
                }
                TransportRetry.awaitConnectionOrBackoff(rpc, leader,
                        LeaderCalls.cappedBackoff(clock, retry.backoffFor(attempt), deadline, description));
                continue;
            }
            if (response == null || response.status() == null) {
                // Status que esta versão não conhece (o codec lê enum desconhecido como null): líder mais novo.
                throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "PLACE respondeu um status desconhecido"
                        + " para " + seriesKey + (response != null && response.message() != null
                                ? ": " + response.message() : ""));
            }
            switch (response.status()) {
                case OK -> {
                    if (store) {
                        cache.leaderAnswered(seriesKey, response.placement(), askedAtMs);
                    }
                    return response.placement();
                }
                case NOT_LEADER -> {
                    if (response.leaderNodeId() != null) {
                        leaderHint = NodeId.of(response.leaderNodeId());
                    }
                    LeaderCalls.sleepQuietly(LeaderCalls.cappedBackoff(clock, retry.backoffFor(attempt), deadline,
                            description));
                }
                case QUARANTINED -> throw new NgrrdClusterException(ErrorCode.QUARANTINED, response.message());
                case MIGRATING -> LeaderCalls.sleepQuietly(LeaderCalls.cappedBackoff(clock,
                        retry.backoffFor(attempt), deadline, description));
                case NO_STORAGE_NODE_AVAILABLE -> throw new NgrrdClusterException(
                        ErrorCode.NO_STORAGE_NODE_AVAILABLE, response.message());
                // Falha transitória do gate de criação: sem retry aqui — o chamador do open decide se e
                // quando tentar de novo; séries já posicionadas não passam por este caminho.
                case PLACEMENT_UNAVAILABLE -> throw new NgrrdClusterException(ErrorCode.PLACEMENT_UNAVAILABLE,
                        response.message(), response.unavailableNodeIds());
                default -> throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        "PLACE respondeu " + response.status() + " para " + seriesKey);
            }
        }
    }
}
