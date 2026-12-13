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
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Contrato da entrada do cache de rotas (8.17, §4.2): invariantes do construtor e da recusa guardada. */
class RouteEntryTest {

    private static RouteEntry entry(RouteEntry.State state, String owner, ErrorCode refusal, long refusalEpoch) {
        return new RouteEntry(owner, "gen-1", 10L, true, 20L, state, "def", "geo", refusal, refusalEpoch);
    }

    @Test
    void entradaAtivaSemRecusaNaoTemRecusa() {
        assertFalse(entry(RouteEntry.State.ACTIVE, "n1", null, 0L).hasRefusal());
    }

    @Test
    void recusaDeCercaEQuarentenaSaoAceitas() {
        assertTrue(entry(RouteEntry.State.ACTIVE, "n1", ErrorCode.FENCED, 7L).hasRefusal());
        assertTrue(entry(RouteEntry.State.ACTIVE, "n1", ErrorCode.QUARANTINED, 0L).hasRefusal());
    }

    @Test
    void outroCodigoDeRecusaEEpocaNegativaSaoRecusados() {
        assertThrows(IllegalArgumentException.class,
                () -> entry(RouteEntry.State.ACTIVE, "n1", ErrorCode.TIMEOUT, 0L));
        assertThrows(IllegalArgumentException.class,
                () -> entry(RouteEntry.State.ACTIVE, "n1", ErrorCode.FENCED, -1L));
    }

    @Test
    void entradaAtivaExigeDonoMasLapideNao() {
        assertThrows(NullPointerException.class, () -> entry(RouteEntry.State.ACTIVE, null, null, 0L));
        assertFalse(entry(RouteEntry.State.DELETED, null, null, 0L).hasRefusal());
    }
}
