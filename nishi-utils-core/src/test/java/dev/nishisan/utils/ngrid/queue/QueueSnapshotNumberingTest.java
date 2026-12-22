/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.ngrid.queue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** Um grupo que passa do líder de origem para um nó instalado por snapshot, e volta. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueSnapshotNumberingTest {

    @TempDir
    Path tempDir;

    /** Nenhum item foi descartado pela retenção: os dois nós têm o mesmo conteúdo e têm de numerar igual. */
    @Test
    void grupoNaoPulaNemRepeteNaIdaENaVoltaSemRetencao() throws Exception {
        try (QueueLeaderHarness origin = new QueueLeaderHarness(tempDir.resolve("a"), QueueLeaderHarness.timeBased());
                QueueLeaderHarness installed = new QueueLeaderHarness(tempDir.resolve("b"),
                        QueueLeaderHarness.timeBased())) {
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 60; i++) {
                expected.add("x" + i);
                origin.service.queue().offer("x" + i);
            }
            Group group = new Group();
            group.read(origin, 30);

            installed.service.queue().offer("de antes do snapshot");
            var snapshot = origin.service.getSnapshotChunk(0);
            assertFalse(snapshot.hasMore());
            installed.service.resetState();
            installed.service.installSnapshot(snapshot.data());
            installed.service.onBecameLeader();
            for (int i = 0; i < 20; i++) {
                expected.add("y" + i);
                installed.service.queue().offer("y" + i);
                origin.service.queue().offer("y" + i);
            }
            group.read(installed, 40);

            origin.service.onBecameLeader();
            group.read(origin, 10);
            assertEquals(expected, group.received);
        }
    }

    /** Consumidor num terceiro nó: a cada líder, só leva a posição que recebeu do anterior. */
    private static final class Group {
        private final String key = QueueConsumerCursor.of("group", "c").offsetStoreKey();
        private final List<String> received = new ArrayList<>();
        private long position;

        void read(QueueLeaderHarness leader, int count) {
            for (int i = 0; i < count; i++) {
                QueueClusterService.QueueRecord<String> next = leader.service.pollRecord(key, position).orElseThrow();
                received.add(next.value());
                position = Math.max(position, next.offset() + 1);
            }
        }
    }
}
