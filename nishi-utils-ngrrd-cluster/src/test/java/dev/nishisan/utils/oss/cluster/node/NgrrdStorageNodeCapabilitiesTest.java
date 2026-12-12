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

import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Cobre as capacidades dinâmicas montadas pelo storage node (8.16.0): {@code series.definition.persisted} acompanha
 * {@code ngrrd.definitions.persist}, e as do registrador de época são lidas a cada status.
 */
class NgrrdStorageNodeCapabilitiesTest {

    @Test
    void persistenciaDesligadaNaoAnunciaDefinicaoPersistida() {
        Set<String> capabilities = NgrrdStorageNode.dynamicCapabilities(DefinitionSettings.disabled(), Set::of).get();

        assertEquals(Set.of(), capabilities);
    }

    @Test
    void persistenciaLigadaAnunciaDefinicaoPersistida() {
        Set<String> capabilities = NgrrdStorageNode.dynamicCapabilities(DefinitionSettings.defaults(), Set::of).get();

        assertEquals(Set.of(StorageCapabilities.SERIES_DEFINITION_PERSISTED, StorageCapabilities.DEFINITIONS_BIND),
                capabilities);
    }

    @Test
    void capacidadesDoRegistradorDeEpocaSaoLidasACadaStatus() {
        AtomicReference<Set<String>> writerEpoch = new AtomicReference<>(Set.of());
        var enabled = NgrrdStorageNode.dynamicCapabilities(DefinitionSettings.defaults(), writerEpoch::get);
        var disabled = NgrrdStorageNode.dynamicCapabilities(DefinitionSettings.disabled(), writerEpoch::get);

        writerEpoch.set(Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER));

        assertEquals(Set.of(StorageCapabilities.SERIES_DEFINITION_PERSISTED, StorageCapabilities.DEFINITIONS_BIND,
                StorageCapabilities.WRITER_EPOCH_PROVIDER), enabled.get());
        assertEquals(Set.of(StorageCapabilities.WRITER_EPOCH_PROVIDER), disabled.get());
    }
}
