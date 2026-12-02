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

import java.io.Serializable;
import java.util.Objects;

/**
 * Entrada do catálogo {@code ngrrd.catalog}: onde uma série vive hoje e, durante
 * uma migração, para onde está indo.
 *
 * <p>Fora de migração ({@link PlacementState#ACTIVE}), {@code targetNodeId} e
 * {@code migrationId} são sempre {@code null}. Em {@link PlacementState#MIGRATING}
 * ambos são obrigatórios. O construtor compacto garante essa invariante — não há
 * caminho para construir uma instância inconsistente.
 *
 * @param ownerNodeId      nó dono atual da série; obrigatório em qualquer estado
 * @param targetNodeId     nó de destino da migração em curso; {@code null} fora de migração
 * @param state            estado da entrada
 * @param migrationId      identificador da migração em curso; {@code null} fora de migração
 * @param createdAtEpochMs instante em que a série foi colocada pela primeira vez
 * @param updatedAtEpochMs instante da última transição desta entrada
 * @param geometryId reference to the immutable physical descriptor, or null for legacy records
 * @param geometryConfirmed whether the current owner confirmed the persisted geometry
 * @param generationId stable series generation; a fresh placement gets a new token
 * @param deletion durable deletion reservation, or null
 * @param definitionName {@code metadata.name} da definição ngrrd da série (issue #167, item 3), alimentado
 *                       pelo {@code PlaceRequest} do cliente e usado pelas regras de placement no rebalance;
 *                       {@code null} num placement legado (criado antes deste campo ou por adoção) — o
 *                       {@code PLACE} seguinte do cliente preenche oportunisticamente
 */
public record SeriesPlacement(
        String ownerNodeId,
        String targetNodeId,
        PlacementState state,
        String migrationId,
        long createdAtEpochMs,
        long updatedAtEpochMs,
        String geometryId, boolean geometryConfirmed,
        String definitionName, String generationId, SeriesDeletion deletion) implements Serializable {

    /**
     * B1 (achado do Debugger): o {@code NMapPersistence} do core grava o WAL via
     * {@code ObjectOutputStream} — sem {@link Serializable}, TODO append falhava com
     * {@code NotSerializableException} e o catálogo persistente (F1.3) nunca persistia de fato,
     * mesmo com {@code persistenceMode = ASYNC_WITH_FSYNC} configurado.
     */
    private static final long serialVersionUID = 1L;

    public SeriesPlacement(String ownerNodeId, String targetNodeId, PlacementState state, String migrationId,
            long createdAtEpochMs, long updatedAtEpochMs, String geometryId, boolean geometryConfirmed,
            String definitionName) {
        this(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, updatedAtEpochMs,
                geometryId, geometryConfirmed, definitionName, null, null);
    }

    public SeriesPlacement withDeletion(SeriesDeletion value, long now) {
        return new SeriesPlacement(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs,
                now, geometryId, geometryConfirmed, definitionName, generationId, value);
    }

    public SeriesPlacement(String ownerNodeId, String targetNodeId, PlacementState state, String migrationId,
            long createdAtEpochMs, long updatedAtEpochMs) {
        this(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, updatedAtEpochMs, null, false);
    }

    /** Forma da 8.7.0, sem {@code definitionName}. */
    public SeriesPlacement(String ownerNodeId, String targetNodeId, PlacementState state, String migrationId,
            long createdAtEpochMs, long updatedAtEpochMs, String geometryId, boolean geometryConfirmed) {
        this(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, updatedAtEpochMs, geometryId,
                geometryConfirmed, null);
    }

    /** Changes only geometry metadata; ownership, migration identity and definition name are preserved. */
    public SeriesPlacement withGeometry(String id, boolean confirmed, long now) {
        return new SeriesPlacement(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, now, id, confirmed,
                definitionName, generationId, deletion);
    }

    /** Grava o nome da definição (branco = {@code null}); dono, migração e geometria são preservados. */
    public SeriesPlacement withDefinitionName(String name, long now) {
        return new SeriesPlacement(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, now, geometryId,
                geometryConfirmed, name, generationId, deletion);
    }

    public SeriesPlacement {
        // Stable identity for records written before generation fencing existed.
        if (generationId == null) generationId = "legacy:" + createdAtEpochMs;
        if (geometryConfirmed && geometryId == null) {
            throw new IllegalArgumentException("confirmed geometry requires an id");
        }
        definitionName = definitionName == null || definitionName.isBlank() ? null : definitionName;
        Objects.requireNonNull(ownerNodeId, "ownerNodeId é obrigatório");
        Objects.requireNonNull(state, "state é obrigatório");
        // Switch expression (não statement) de propósito: é exaustiva sobre PlacementState sem
        // `default` — se um novo estado for adicionado ao enum sem cobrir o caso aqui, a compilação
        // quebra, em vez de deixar a validação passar em branco silenciosamente.
        String violation = switch (state) {
            case MIGRATING -> (targetNodeId == null || migrationId == null)
                    ? "MIGRATING exige targetNodeId e migrationId não nulos"
                    : null;
            case ACTIVE -> (targetNodeId != null || migrationId != null)
                    ? "ACTIVE exige targetNodeId e migrationId nulos"
                    : null;
        };
        if (violation != null) {
            throw new IllegalArgumentException(violation);
        }
    }

    /** Cria o placement inicial de uma série recém-colocada em {@code owner}. */
    public static SeriesPlacement active(String owner, long now) {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, now, now, null, false, null,
                java.util.UUID.randomUUID().toString(), null);
    }

    /**
     * Inicia a migração de {@code current} para {@code target}, preservando o dono e a criação.
     *
     * @throws IllegalStateException se {@code current} não estiver {@code ACTIVE}
     */
    public static SeriesPlacement migrating(SeriesPlacement current, String target, String migrationId, long now) {
        if (current.state() != PlacementState.ACTIVE) {
            throw new IllegalStateException(
                    "migrating() exige um placement ACTIVE; estado atual: " + current.state());
        }
        return new SeriesPlacement(current.ownerNodeId(), target, PlacementState.MIGRATING, migrationId,
                current.createdAtEpochMs(), now, current.geometryId(), current.geometryConfirmed(),
                current.definitionName(), current.generationId(), current.deletion());
    }

    /**
     * Conclui a migração: o dono passa a ser o antigo alvo, volta a {@code ACTIVE}.
     *
     * @throws IllegalStateException se {@code migrating} não estiver {@code MIGRATING}
     */
    public static SeriesPlacement completed(SeriesPlacement migrating, long now) {
        if (migrating.state() != PlacementState.MIGRATING) {
            throw new IllegalStateException(
                    "completed() exige um placement MIGRATING; estado atual: " + migrating.state());
        }
        return new SeriesPlacement(migrating.targetNodeId(), null, PlacementState.ACTIVE, null,
                migrating.createdAtEpochMs(), now, migrating.geometryId(), migrating.geometryConfirmed(),
                migrating.definitionName(), migrating.generationId(), migrating.deletion());
    }

    /**
     * Aborta a migração: a série volta a {@code ACTIVE} no dono original.
     *
     * @throws IllegalStateException se {@code migrating} não estiver {@code MIGRATING}
     */
    public static SeriesPlacement aborted(SeriesPlacement migrating, long now) {
        if (migrating.state() != PlacementState.MIGRATING) {
            throw new IllegalStateException(
                    "aborted() exige um placement MIGRATING; estado atual: " + migrating.state());
        }
        return new SeriesPlacement(migrating.ownerNodeId(), null, PlacementState.ACTIVE, null,
                migrating.createdAtEpochMs(), now, migrating.geometryId(), migrating.geometryConfirmed(),
                migrating.definitionName(), migrating.generationId(), migrating.deletion());
    }

    /**
     * Reflip da custódia (8.16.0, §6.3): a série {@code ACTIVE} passa a {@code owner}, provado pela cadeia de tags,
     * preservando geração, criação, geometria e nome da definição.
     *
     * @throws IllegalStateException se {@code active} não estiver {@code ACTIVE}
     */
    public static SeriesPlacement reassigned(SeriesPlacement active, String owner, long now) {
        if (active.state() != PlacementState.ACTIVE) {
            throw new IllegalStateException("reassigned() exige um placement ACTIVE; estado atual: " + active.state());
        }
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, active.createdAtEpochMs(), now,
                active.geometryId(), active.geometryConfirmed(), active.definitionName(), active.generationId(),
                active.deletion());
    }

    /**
     * Cópia com {@code updatedAt = now} e nada mais mudado (8.16.0, liberação administrativa, D6): invalida o CAS de
     * qualquer reflip calculado sobre o placement anterior.
     */
    public SeriesPlacement touched(long now) {
        return new SeriesPlacement(ownerNodeId, targetNodeId, state, migrationId, createdAtEpochMs, now, geometryId,
                geometryConfirmed, definitionName, generationId, deletion);
    }

    /** Indica se {@code nodeId} é o dono atual desta série. */
    public boolean isOwnedBy(String nodeId) {
        return ownerNodeId.equals(nodeId);
    }
}
