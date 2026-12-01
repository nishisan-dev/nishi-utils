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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.MULTI_CHANGE;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_FLOOR;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.mutations;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Regressão determinística da simulação do registrador de época (8.16.0, desenho T14 §11-quater): sementes fixas que
 * reproduzem a violação de {@code sync_sem_piso + mut_multichange}, mutante que o model check limitado esgota sem
 * violação. Cada semente roda com o mutante (vermelho: viola em toda execução) e com as regras (verde). Barata (uma
 * semente de 1.500 passos), roda na suíte padrão.
 */
class WriterEpochSimulationRegressionTest {

    @BeforeAll
    static void quiet() {
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(Level.OFF);
        }
    }

    @AfterAll
    static void restore() {
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(null);
        }
    }

    /** A configuração {@code m-piso-mc} da simulação (amnésica, com mudanças de membro arbitrárias). */
    private static WriterEpochSimulation.Params pisoMultichange() {
        WriterEpochSimulation.Params p = new WriterEpochSimulation.Params().named("m-piso-mc");
        p.amnesic = true;
        p.multi = true;
        return p;
    }

    @ParameterizedTest(name = "semente {0}")
    @ValueSource(longs = {281L, 2362L})
    void sementeFixaReproduzSyncSemPisoComMultichangeENaoViolaComAsRegras(long seed) {
        WriterEpochSimulation.Params red = pisoMultichange();
        red.mutations = mutations(SYNC_NO_FLOOR, MULTI_CHANGE);
        String violation = WriterEpochSimulation.runSeed(red, seed,
                new WriterEpochSimulation.Summary("m-piso-mc"));
        assertNotNull(violation, "a semente " + seed + " deixou de reproduzir sync_sem_piso + mut_multichange");

        String green = WriterEpochSimulation.runSeed(pisoMultichange(), seed,
                new WriterEpochSimulation.Summary("piso-mc-regras"));
        assertNull(green, () -> "a semente " + seed + " viola com as regras: " + green);
    }
}
