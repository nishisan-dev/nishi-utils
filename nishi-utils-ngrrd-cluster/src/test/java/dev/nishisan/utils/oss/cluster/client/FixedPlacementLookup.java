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

import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;

import java.time.Duration;
import java.util.Optional;

/** Placement fixo de toda série na geração {@code generation}, com o dono ajustável. Não é uma classe de teste. */
final class FixedPlacementLookup implements PlacementLookup {
    volatile String owner;
    private final String generation;

    FixedPlacementLookup(String owner, String generation) {
        this.owner = owner;
        this.generation = generation;
    }

    private SeriesPlacement placement() {
        return new SeriesPlacement(owner, null, PlacementState.ACTIVE, null, 0L, 0L, null, false, null, generation,
                null);
    }

    @Override
    public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
        return placement();
    }

    @Override
    public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
        return placement();
    }

    @Override
    public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
        return placement();
    }

    @Override
    public Optional<SeriesPlacement> placementCached(String seriesKey) {
        return Optional.of(placement());
    }

    @Override
    public void invalidate(String seriesKey) {
    }

    @Override
    public void noteOwner(String seriesKey, String ownerNodeId) {
        this.owner = ownerNodeId;
    }
}
