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

package dev.nishisan.utils.oss.cluster.node;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuração da definição persistida das séries ({@code ngrrd.definitions}, 8.16): o nó grava no journal de
 * lifecycle o vínculo série → hash da definição, guarda o YAML no {@link DefinitionStore} e, depois de um restart,
 * reabre a série sozinho, com confirmação de dono no líder.
 *
 * @param persist               liga o vínculo e o repositório; {@code false} volta ao comportamento da 8.14 (botão
 *                              de emergência). Padrão {@code true}
 * @param bindingCommitInterval janela do commit em grupo dos vínculos assíncronos ({@link BindingCommitter}).
 *                              Positiva; padrão {@link #DEFAULT_BINDING_COMMIT_INTERVAL}
 * @param maxEntries            teto de hashes no repositório; acima dele, séries novas não ganham vínculo. Positivo
 * @param maxYamlBytes          tamanho máximo de um YAML, em bytes UTF-8. Positivo
 * @param gcGrace               idade mínima de um hash sem referência antes de a coleta removê-lo. Não negativa
 */
public record DefinitionSettings(boolean persist, Duration bindingCommitInterval, int maxEntries, int maxYamlBytes,
        Duration gcGrace) {

    /** Janela padrão do commit em grupo: 200 ms. */
    public static final Duration DEFAULT_BINDING_COMMIT_INTERVAL = Duration.ofMillis(200);

    public DefinitionSettings {
        Objects.requireNonNull(bindingCommitInterval, "ngrrd.definitions.bindingCommitInterval é obrigatório");
        if (bindingCommitInterval.isNegative() || bindingCommitInterval.isZero()) {
            throw new IllegalArgumentException(
                    "ngrrd.definitions.bindingCommitInterval deve ser > 0: " + bindingCommitInterval);
        }
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("ngrrd.definitions.maxEntries deve ser > 0: " + maxEntries);
        }
        if (maxYamlBytes <= 0) {
            throw new IllegalArgumentException("ngrrd.definitions.maxYamlBytes deve ser > 0: " + maxYamlBytes);
        }
        Objects.requireNonNull(gcGrace, "ngrrd.definitions.gcGrace é obrigatório");
        if (gcGrace.isNegative()) {
            throw new IllegalArgumentException("ngrrd.definitions.gcGrace deve ser >= 0: " + gcGrace);
        }
    }

    /** Padrões da 8.16: ligado, 200 ms, 10 mil hashes, 256 KiB por YAML e 24 h de carência. */
    public static DefinitionSettings defaults() {
        return new DefinitionSettings(true, DEFAULT_BINDING_COMMIT_INTERVAL,
                DefinitionStore.Settings.DEFAULT_MAX_ENTRIES, DefinitionStore.Settings.DEFAULT_MAX_YAML_BYTES,
                DefinitionStore.Settings.DEFAULT_GC_GRACE);
    }

    /** Desligado ({@code persist=false}), com os demais campos no padrão. */
    public static DefinitionSettings disabled() {
        DefinitionSettings defaults = defaults();
        return new DefinitionSettings(false, defaults.bindingCommitInterval(), defaults.maxEntries(),
                defaults.maxYamlBytes(), defaults.gcGrace());
    }

    /** Limites do {@link DefinitionStore} derivados desta configuração. */
    public DefinitionStore.Settings storeSettings() {
        return new DefinitionStore.Settings(maxEntries, maxYamlBytes, gcGrace);
    }
}
