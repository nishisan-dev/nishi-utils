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

package dev.nishisan.utils.oss.cluster.api;

import java.util.Map;

/**
 * Referência a uma definição YAML já analisada pelo cliente do cluster (8.17): o conteúdo, o hash SHA-256, a
 * geometria, o nome e o template da chave de série, calculados uma vez por conteúdo.
 *
 * <p>A única origem válida é {@code NgrrdClusterClient#definition} ({@link NgrrdClusterClient#definition(String)} ou
 * {@link NgrrdClusterClient#definition(java.nio.file.Path)}); a referência é usada em
 * {@link NgrrdClusterClient#open(DefinitionRef, Map, dev.nishisan.utils.oss.Ngrrd.OpenOptions, WriterOptions)}.
 * <strong>Não é para ser implementada pela aplicação:</strong> toda entrada do cliente que recebe uma referência
 * recusa, com {@link IllegalArgumentException}, uma implementação que não foi criada por ele.</p>
 *
 * <p>Imutável, sem estado por série e segura entre threads: a mesma instância pode ser guardada e usada por
 * quantas séries e threads a aplicação quiser, inclusive acima do teto de definições internadas pelo cliente.</p>
 *
 * <p>Com a referência, o {@code OPEN} vai ao dono só com o hash quando o dono anuncia {@code open.definitionRef}; o
 * YAML é reenviado uma vez se o dono não conhecer o hash.</p>
 *
 * <p>Não confundir com o record {@code SeriesHandleRegistry.DefinitionRef} do storage node, que é a referência
 * interna do nó ao vínculo de uma série.</p>
 *
 * @since 8.17.0
 */
public interface DefinitionRef {

    /** SHA-256 em hexadecimal minúsculo do texto YAML. */
    String hash();

    /** {@code metadata.name} da definição. */
    String definitionName();

    /** Id da geometria derivada da definição. */
    String geometryId();

    /**
     * Resolve o template da chave de série da definição com {@code tags}.
     *
     * @throws IllegalArgumentException se faltar uma tag exigida pelo template
     */
    String seriesKey(Map<String, String> tags);
}
