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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;

import java.util.Objects;

/**
 * Entrada do cache de rotas do cliente (8.17, §4.2): o que se sabe do dono de uma série sem manter uma rota de
 * escrita viva. Imutável.
 *
 * <p>{@code ownerNodeId}, {@code definitionName} e {@code geometryId} devem ser a mesma instância de {@link String}
 * para todas as entradas de um nó ou de uma definição (o cache as internaliza, para economizar memória).</p>
 *
 * @param ownerNodeId       dono da série
 * @param generationId      geração da série
 * @param updatedAtEpochMs  carimbo do placement que originou a entrada (base da regra de dica contraditória, #177)
 * @param authoritative     {@code true} se a entrada veio de resposta do líder; {@code false} se é dica
 *                          ({@code WRONG_OWNER})
 * @param storedAtMs        instante local em que a entrada foi gravada (a resposta do líder vale por 2 s contra
 *                          dica contrária)
 * @param state             {@link State#ACTIVE} ou {@link State#DELETED} (lápide da geração)
 * @param definitionName    {@code metadata.name} da definição vinculada; {@code null} se o placement não o traz
 * @param geometryId        geometria do placement; {@code null} se o placement não a traz
 * @param refusalCode       recusa terminal da rota que saiu ({@link ErrorCode#FENCED} ou
 *                          {@link ErrorCode#QUARANTINED}); {@code null} = nenhuma
 * @param refusalEpoch      época da recusa de cerca ({@code FENCED}); {@code 0} quando não há ou não se aplica
 */
record RouteEntry(
        String ownerNodeId,
        String generationId,
        long updatedAtEpochMs,
        boolean authoritative,
        long storedAtMs,
        State state,
        String definitionName,
        String geometryId,
        ErrorCode refusalCode,
        long refusalEpoch) {

    /** Estado da entrada no cache. */
    enum State {
        /** Série ativa na geração e no dono da entrada. */
        ACTIVE,
        /** Lápide: a geração foi apagada; uma dica ou entrada antiga dela é ignorada. */
        DELETED
    }

    RouteEntry {
        Objects.requireNonNull(generationId, "generationId");
        Objects.requireNonNull(state, "state");
        if (state == State.ACTIVE) {
            Objects.requireNonNull(ownerNodeId, "ownerNodeId");
        }
        if (refusalCode != null && refusalCode != ErrorCode.FENCED && refusalCode != ErrorCode.QUARANTINED) {
            throw new IllegalArgumentException("refusalCode só pode ser FENCED ou QUARANTINED: " + refusalCode);
        }
        if (refusalEpoch < 0) {
            throw new IllegalArgumentException("refusalEpoch deve ser >= 0: " + refusalEpoch);
        }
    }

    /** {@code true} se a entrada guarda uma recusa terminal da rota que saiu. */
    boolean hasRefusal() {
        return refusalCode != null;
    }
}
