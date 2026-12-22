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
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.CatalogService;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.PlaceRequest;
import dev.nishisan.utils.oss.cluster.protocol.PlaceResponse;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;

import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;

/**
 * Resolve o dono de uma série no cliente sobre o cache de rotas ({@link BoundedRouteCache}) e, na falta dele,
 * {@code ngrrd.place} ou {@code ngrrd.catalog.lookup} no líder.
 *
 * <p>Dois modos, conforme o construtor:</p>
 * <ul>
 *   <li><b>Sem réplica</b> (8.17, §5.1): só o cache e o líder. Uma entrada vale até ser desmentida ou despejada.</li>
 *   <li><b>Com a réplica do catálogo:</b> a réplica é a referência, e uma entrada do cache só vale por
 *       {@link BoundedRouteCache#AUTHORITATIVE_HINT_HOLD} contra ela. Entre as duas, vence o maior
 *       {@code updatedAtEpochMs}.</li>
 * </ul>
 *
 * <p>Erros de rede/RPC não são traduzidos aqui — {@link ClusterRpc#call} já
 * lança {@link NgrrdClusterException} com {@link ErrorCode#TIMEOUT}/
 * {@link ErrorCode#REMOTE_ERROR}, que sobem sem modificação.</p>
 */
public final class PlacementResolver implements PlacementLookup {

    /** Leitura da réplica local do catálogo; {@code null} no cliente sem réplica. */
    private final Function<String, Optional<SeriesPlacement>> replica;
    private final BoundedRouteCache cache;
    /** Geração apagada que a réplica atrasada ainda pode mostrar, por série. Só no cliente com réplica. */
    private final ConcurrentMap<String, String> deletedGenerations = new ConcurrentHashMap<>();
    private final ClusterRpc rpc;
    private final RetryPolicy retry;
    private final Clock clock;
    private final CatalogLookupClient catalogLookupClient;

    /** Cliente com a réplica do catálogo e um cache próprio, do tamanho padrão. */
    public PlacementResolver(CatalogService catalog, ClusterRpc rpc, RetryPolicy retry, Clock clock,
            CatalogLookupClient catalogLookupClient) {
        this(Objects.requireNonNull(catalog, "catalog")::placementLocal,
                new BoundedRouteCache(NgrrdClusterConfig.DEFAULT_ROUTES_MAX_ENTRIES, clock), rpc, retry, clock,
                catalogLookupClient);
    }

    /** Cliente sem réplica do catálogo (8.17, §5.1); {@code cache} é o do dispatcher e do {@link RouteResolver}. */
    PlacementResolver(BoundedRouteCache cache, ClusterRpc rpc, RetryPolicy retry, Clock clock,
            CatalogLookupClient catalogLookupClient) {
        this(null, cache, rpc, retry, clock, catalogLookupClient);
    }

    private PlacementResolver(Function<String, Optional<SeriesPlacement>> replica, BoundedRouteCache cache,
            ClusterRpc rpc, RetryPolicy retry, Clock clock, CatalogLookupClient catalogLookupClient) {
        this.replica = replica;
        this.cache = Objects.requireNonNull(cache, "cache");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.retry = Objects.requireNonNull(retry, "retry");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.catalogLookupClient = Objects.requireNonNull(catalogLookupClient, "catalogLookupClient");
    }

    /** Mask this generation even while the local replicated placement still lags its removal. */
    @Override public void noteDeleted(String key, String generation) {
        if (replica == null) {
            cache.noteDeleted(key, generation);
            return;
        }
        // A máscara vem antes: quem lê no meio já não vê a geração apagada.
        if (generation != null) {
            deletedGenerations.put(key, generation);
        }
        cache.invalidate(key);
    }

    /** Se há máscara de geração apagada para {@code key} — visível para testes. */
    boolean masksDeletedGeneration(String key) {
        if (replica != null) {
            return deletedGenerations.containsKey(key);
        }
        RouteEntry entry = cache.get(key);
        return entry != null && entry.state() == RouteEntry.State.DELETED;
    }

    private SeriesPlacement replicaPlacement(String seriesKey) {
        return replica == null ? null : replica.apply(seriesKey).orElse(null);
    }

    /**
     * Placement conhecido sem RPC, ou {@code null}.
     *
     * <p>A geração apagada fica escondida. Sem réplica, quem a esconde é a lápide do cache, que só sai pela resposta do
     * líder ou por despejo. Com réplica, é a máscara de {@link #deletedGenerations}, que a resposta do líder não tira
     * (a réplica pode continuar atrasada depois dela) e que sai quando nem o cache nem a réplica mostram a geração.</p>
     */
    private SeriesPlacement known(String seriesKey) {
        if (replica == null) {
            RouteEntry entry = cache.get(seriesKey);
            return entry == null || entry.state() == RouteEntry.State.DELETED ? null : toPlacement(entry);
        }
        // Lida antes da réplica: uma máscara gravada depois desta leitura não é retirada por um placement mais velho.
        String deleted = deletedGenerations.get(seriesKey);
        RouteEntry entry = cache.get(seriesKey);
        if (entry != null
                && clock.millis() - entry.storedAtMs() > BoundedRouteCache.AUTHORITATIVE_HINT_HOLD.toMillis()) {
            cache.remove(seriesKey, entry);
            entry = null;
        }
        SeriesPlacement cached = entry == null ? null : toPlacement(entry);
        SeriesPlacement local = replicaPlacement(seriesKey);
        if (deleted != null) {
            boolean inCache = cached != null && deleted.equals(cached.generationId());
            boolean inReplica = local != null && deleted.equals(local.generationId());
            if (!inCache && !inReplica) {
                // A réplica mostra outra geração ou nenhuma: já aplicou a remoção, ou ainda não recebeu nem a criação
                // da geração apagada. Este último caso não se distingue aqui: a geração pode reaparecer sem máscara até
                // a remoção chegar; o dono responde SERIES_DELETED e a máscara é gravada de novo.
                deletedGenerations.remove(seriesKey, deleted);
            }
            cached = inCache ? null : cached;
            local = inReplica ? null : local;
        }
        return freshest(cached, local);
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
        // Cache e réplica coexistem — nenhum tem precedência absoluta: um WRONG_OWNER recente pode ter
        // atualizado o cache depois da última replicação do catálogo (ou vice-versa, se a entrada estiver
        // simplesmente desatualizada). Vence quem tiver o updatedAtEpochMs mais recente (uma dica de
        // WRONG_OWNER é carimbada com o maior updatedAt já conhecido, não com o relógio do cliente — ver
        // noteOwner).
        SeriesPlacement freshest = known(seriesKey);
        if (freshest != null && freshest.state() == PlacementState.ACTIVE) {
            return freshest;
        }
        return placeAtLeader(seriesKey, definitionHashHex, geometry, definitionName, deadline, true);
    }

    @Override
    public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(maxWait, "maxWait");
        SeriesPlacement freshest = known(seriesKey);
        if (freshest != null && freshest.state() == PlacementState.ACTIVE) {
            return freshest;
        }
        // Ausente ou em MIGRATING: o que se sabe aqui pode estar desatualizado ou ainda não ter chegado
        // por replicação — só o líder confirma com autoridade se a série existe.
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
     */
    @Override
    public Map<String, SeriesPlacement> resolveExistingAtLeader(Collection<String> seriesKeys, Duration maxWait) {
        Objects.requireNonNull(seriesKeys, "seriesKeys");
        Objects.requireNonNull(maxWait, "maxWait");
        long askedAtMs = cache.now();
        Map<String, SeriesPlacement> found = catalogLookupClient.lookup(seriesKeys, maxWait);
        for (String seriesKey : new LinkedHashSet<>(seriesKeys)) {
            cache.leaderAnswered(seriesKey, found.get(seriesKey), askedAtMs);
        }
        return found;
    }

    /**
     * Placement de {@code seriesKey} segundo o líder. Presente e {@code ACTIVE}, vira a entrada do cache
     * (mais recente que uma réplica atrasada); ausente, descarta a entrada e lança
     * {@link SeriesNotFoundException} com {@code NOT_PLACED}.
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

    private static SeriesPlacement freshest(SeriesPlacement a, SeriesPlacement b) {
        if (a == null) {
            return b;
        }
        if (b == null) {
            return a;
        }
        return a.updatedAtEpochMs() >= b.updatedAtEpochMs() ? a : b;
    }

    @Override
    public void invalidate(String seriesKey) {
        cache.invalidate(seriesKey);
    }

    /**
     * Registra a dica de dono de um {@code WRONG_OWNER} (#177) sem deixá-la passar por mais fresca do que
     * é: a dica é carimbada com o maior {@code updatedAtEpochMs} já conhecido para a série (cache ou
     * réplica local) — nunca com o relógio do cliente —, de modo que vence o empate com a entrada que
     * contradiz, mas perde para uma entrada da réplica estritamente mais nova. Uma dica que contradiga uma
     * resposta do líder com menos de {@link BoundedRouteCache#AUTHORITATIVE_HINT_HOLD} é ignorada.
     *
     * <p>Sem nada conhecido, o cliente com réplica guarda a dica com o relógio dele. O cliente sem réplica a
     * ignora: a geração da série é desconhecida, e a próxima resolução pergunta ao líder.</p>
     */
    @Override
    public void noteOwner(String seriesKey, String ownerNodeId) {
        Objects.requireNonNull(seriesKey, "seriesKey");
        Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        if (!cache.noteOwner(seriesKey, ownerNodeId, replicaPlacement(seriesKey)) && replica != null) {
            cache.putHintIfAbsent(seriesKey, SeriesPlacement.active(ownerNodeId, clock.millis()));
        }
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
