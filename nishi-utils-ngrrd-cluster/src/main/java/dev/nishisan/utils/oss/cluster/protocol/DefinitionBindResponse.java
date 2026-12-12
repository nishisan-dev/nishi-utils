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

package dev.nishisan.utils.oss.cluster.protocol;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Resposta de {@link Commands#ADMIN_DEFINITIONS_BIND} (8.17, §7.4): estado e relatório do trabalho de vinculação em
 * lote.
 *
 * <p>Estado e desfechos vão como {@code String} no fio (D16), para que um admin de outra versão leia um valor novo sem
 * falhar; os valores desta versão estão em {@link State} e {@link Outcome}.</p>
 *
 * @param status             {@code OK}; {@code ERROR} com o motivo em {@code message} (pedido inválido, repositório
 *                           cheio, segundo {@code START} com o {@code jobId} em curso, persistência desligada);
 *                           {@code NOT_FOUND} para {@code STATUS}/{@code CANCEL} de um trabalho que o nó não conhece
 * @param message            detalhe legível, ou {@code null}
 * @param jobId              trabalho a que a resposta se refere, ou {@code null}
 * @param state              um de {@link State}, ou {@code null} sem trabalho
 * @param total              séries enumeradas
 * @param processed          séries com desfecho
 * @param outcomes           contagem por desfecho ({@link Outcome})
 * @param groups             relatório por grupo {@code (definitionName, geometryId)} do placement
 * @param journalConsistency conferência do journal contra o volume; {@code null} enquanto {@code RUNNING} e num
 *                           trabalho cancelado ou que falhou
 */
public record DefinitionBindResponse(SeriesStatus status, String message, String jobId, String state, long total,
        long processed, Map<String, Long> outcomes, List<GroupReport> groups, JournalConsistency journalConsistency) {

    /** Máximo de chaves de exemplo em cada lista do relatório. */
    public static final int MAX_SAMPLE_KEYS = 20;

    public DefinitionBindResponse {
        outcomes = Map.copyOf(Objects.requireNonNullElse(outcomes, Map.of()));
        groups = List.copyOf(Objects.requireNonNullElse(groups, List.of()));
    }

    /** Resposta sem trabalho: só status e mensagem (e o {@code jobId} em curso, num segundo {@code START}). */
    public static DefinitionBindResponse refused(SeriesStatus status, String message, String jobId) {
        return new DefinitionBindResponse(status, message, jobId, null, 0L, 0L, Map.of(), List.of(), null);
    }

    /** Estados do trabalho nesta versão. */
    public static final class State {
        public static final String RUNNING = "RUNNING";
        public static final String DONE = "DONE";
        public static final String CANCELLED = "CANCELLED";
        public static final String FAILED = "FAILED";

        private State() {
        }
    }

    /** Desfechos por série nesta versão (§7.2). */
    public static final class Outcome {
        public static final String BOUND = "BOUND";
        public static final String ALREADY_BOUND = "ALREADY_BOUND";
        public static final String NO_CANDIDATE = "NO_CANDIDATE";
        public static final String AMBIGUOUS = "AMBIGUOUS";
        public static final String UNKNOWN_NAME = "UNKNOWN_NAME";
        public static final String GEOMETRY_MISMATCH = "GEOMETRY_MISMATCH";
        public static final String OBJECT_MISSING = "OBJECT_MISSING";
        public static final String BUSY = "BUSY";
        public static final String NOT_OWNER = "NOT_OWNER";
        public static final String ERROR = "ERROR";

        private Outcome() {
        }
    }

    /**
     * Conferência entre as séries do volume e as entradas {@code ACTIVE} do journal (§7.5, passo 7). Só relata.
     *
     * @param seriesWithoutEntry               objetos no volume sem entrada {@code ACTIVE}
     * @param seriesWithoutEntrySample         até {@value #MAX_SAMPLE_KEYS} chaves desse lado
     * @param activeEntriesWithoutSeries       entradas {@code ACTIVE} sem objeto no volume
     * @param activeEntriesWithoutSeriesSample até {@value #MAX_SAMPLE_KEYS} chaves desse lado
     */
    public record JournalConsistency(long seriesWithoutEntry, List<String> seriesWithoutEntrySample,
            long activeEntriesWithoutSeries, List<String> activeEntriesWithoutSeriesSample) {
        public JournalConsistency {
            seriesWithoutEntrySample = List.copyOf(Objects.requireNonNullElse(seriesWithoutEntrySample, List.of()));
            activeEntriesWithoutSeriesSample = List.copyOf(
                    Objects.requireNonNullElse(activeEntriesWithoutSeriesSample, List.of()));
        }
    }

    /**
     * Relatório de um grupo {@code (definitionName, geometryId)} do placement; os dois são nulos para séries sem
     * placement.
     *
     * @param definitionName  {@code definitionName} do placement, ou {@code null}
     * @param geometryId      {@code geometryId} do placement, ou {@code null}
     * @param outcomes        contagem por desfecho ({@link Outcome})
     * @param candidateHashes hashes dos YAMLs fornecidos que casam com o grupo (com mais de um, o grupo é ambíguo)
     * @param sampleKeys      até {@value #MAX_SAMPLE_KEYS} chaves de exemplo do grupo
     */
    public record GroupReport(String definitionName, String geometryId, Map<String, Long> outcomes,
            List<String> candidateHashes, List<String> sampleKeys) {
        public GroupReport {
            outcomes = Map.copyOf(Objects.requireNonNullElse(outcomes, Map.of()));
            candidateHashes = List.copyOf(Objects.requireNonNullElse(candidateHashes, List.of()));
            sampleKeys = List.copyOf(Objects.requireNonNullElse(sampleKeys, List.of()));
        }
    }
}
