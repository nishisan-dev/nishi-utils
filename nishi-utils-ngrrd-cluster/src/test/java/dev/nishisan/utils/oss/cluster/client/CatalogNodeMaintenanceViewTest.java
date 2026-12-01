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

import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.NodeState;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link CatalogNodeMaintenanceView}: lê a réplica local do catálogo com cache de 1 s por nó (T9, §4.3.5). */
class CatalogNodeMaintenanceViewTest {

    private static final MaintenanceInfo INFO = new MaintenanceInfo(7_000L, "storage-leader", "upgrade");

    private final TestClock clock = new TestClock();
    private final Map<String, StorageNodeStatus> statuses = new ConcurrentHashMap<>();
    private final AtomicInteger reads = new AtomicInteger();
    private final CatalogNodeMaintenanceView view = new CatalogNodeMaintenanceView(nodeId -> {
        reads.incrementAndGet();
        return Optional.ofNullable(statuses.get(nodeId));
    }, clock);

    private static StorageNodeStatus active(String nodeId) {
        return new StorageNodeStatus(nodeId, NodeState.ACTIVE, 0, 0, 0, 1L);
    }

    @Test
    void noEmManutencaoDevolveAManutencaoENoForaDelaDevolveVazio() {
        statuses.put("a", active("a").withMaintenance(INFO, 2L));
        statuses.put("b", active("b"));

        assertEquals(Optional.of(INFO), view.maintenance("a"));
        assertEquals(Optional.empty(), view.maintenance("b"));
        assertEquals(Optional.empty(), view.maintenance("desconhecido"));
        assertEquals(Optional.empty(), view.maintenance(null));
    }

    @Test
    void leituraFicaEmCacheUmSegundoPorNo() {
        statuses.put("a", active("a"));
        assertEquals(Optional.empty(), view.maintenance("a"));
        statuses.put("a", active("a").withMaintenance(INFO, 2L));

        clock.advance(999L);
        assertEquals(Optional.empty(), view.maintenance("a"), "dentro de 1 s vale o cache");
        assertEquals(1, reads.get());

        clock.advance(1L);
        assertEquals(Optional.of(INFO), view.maintenance("a"), "depois de 1 s relê a réplica");
        assertEquals(2, reads.get());

        assertEquals(Optional.empty(), view.maintenance("b"), "o cache é por nó");
        assertEquals(3, reads.get());
    }

    @Test
    void falhaNaLeituraDaReplicaViraForaDeManutencao() {
        CatalogNodeMaintenanceView failing = new CatalogNodeMaintenanceView(nodeId -> {
            throw new IllegalStateException("réplica indisponível (simulado)");
        }, clock);

        assertTrue(failing.maintenance("a").isEmpty());
    }

    private static final class TestClock extends Clock {
        private volatile long now = 1_000L;

        void advance(long millis) {
            now += millis;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now);
        }

        @Override
        public long millis() {
            return now;
        }
    }
}
