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
import java.util.Objects;

/**
 * Pedido de {@link Commands#ADMIN_DEFINITIONS_BIND} (8.17, §7.4): inicia, consulta ou cancela o trabalho de vinculação
 * em lote das séries sem vínculo de definição do nó alvo. O admin fala direto com o nó.
 *
 * <p>Os limites ({@link #MAX_YAMLS}, {@link #MAX_TOTAL_YAML_BYTES}, a faixa de {@code maxSeriesPerSecond} e o tamanho
 * de cada YAML, até {@code ngrrd.definitions.maxYamlBytes}) são conferidos pelo nó, que responde {@code ERROR} com o
 * motivo.</p>
 *
 * @param action             {@code START}, {@code STATUS} ou {@code CANCEL}; nulo vale {@code STATUS}
 * @param jobId              trabalho consultado ou cancelado; nulo em {@code START} e, em {@code STATUS}, o trabalho
 *                           corrente ou o último
 * @param yamls              YAMLs candidatos (só em {@code START}); nunca nulo (vazio quando ausente)
 * @param confirm            {@code false} = simulação: faz tudo, menos gravar
 * @param allowMissingName   vincula série cujo placement não tem {@code definitionName} quando há um único candidato
 *                           com o {@code geometryId} dela (QL8)
 * @param maxSeriesPerSecond vazão máxima, entre {@value #MIN_SERIES_PER_SECOND} e {@value #MAX_SERIES_PER_SECOND};
 *                           {@code 0} vale {@value #DEFAULT_SERIES_PER_SECOND}
 * @param requestedBy        quem pediu, para a auditoria
 */
public record DefinitionBindRequest(Action action, String jobId, List<String> yamls, boolean confirm,
        boolean allowMissingName, int maxSeriesPerSecond, String requestedBy) {

    /** Ação pedida ao nó. */
    public enum Action { START, STATUS, CANCEL }

    /** Máximo de YAMLs num pedido. */
    public static final int MAX_YAMLS = 256;
    /** Soma máxima dos YAMLs de um pedido, em bytes UTF-8 (8 MiB). */
    public static final int MAX_TOTAL_YAML_BYTES = 8 * 1024 * 1024;
    /** Menor vazão aceita, em séries por segundo. */
    public static final int MIN_SERIES_PER_SECOND = 1;
    /** Maior vazão aceita, em séries por segundo. */
    public static final int MAX_SERIES_PER_SECOND = 20_000;
    /** Vazão usada quando o pedido traz {@code 0}. */
    public static final int DEFAULT_SERIES_PER_SECOND = 1000;

    public DefinitionBindRequest {
        if (action == null) action = Action.STATUS;
        yamls = List.copyOf(Objects.requireNonNullElse(yamls, List.of()));
    }

    /** Pedido {@code START}. */
    public static DefinitionBindRequest start(List<String> yamls, boolean confirm, boolean allowMissingName,
            int maxSeriesPerSecond, String requestedBy) {
        return new DefinitionBindRequest(Action.START, null, yamls, confirm, allowMissingName, maxSeriesPerSecond,
                requestedBy);
    }

    /** Pedido {@code STATUS} do trabalho {@code jobId} (nulo = o corrente ou o último). */
    public static DefinitionBindRequest status(String jobId) {
        return new DefinitionBindRequest(Action.STATUS, jobId, List.of(), false, false, 0, null);
    }

    /** Pedido {@code CANCEL} do trabalho {@code jobId}. */
    public static DefinitionBindRequest cancel(String jobId, String requestedBy) {
        return new DefinitionBindRequest(Action.CANCEL, jobId, List.of(), false, false, 0, requestedBy);
    }

    /** Vazão efetiva: {@link #DEFAULT_SERIES_PER_SECOND} quando o pedido traz {@code 0}. */
    public int effectiveSeriesPerSecond() {
        return maxSeriesPerSecond == 0 ? DEFAULT_SERIES_PER_SECOND : maxSeriesPerSecond;
    }
}
