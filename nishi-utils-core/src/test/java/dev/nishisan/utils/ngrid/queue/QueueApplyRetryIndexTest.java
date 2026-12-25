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

import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueFaults;
import dev.nishisan.utils.queue.NQueueHeaders;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** A entrada replicada cuja gravação falha é aplicada de novo, em ordem, na mesma fila: o grupo lê todas. */
class QueueApplyRetryIndexTest {

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void repeticaoDaAplicacaoGravaNoIndiceSeguinte(boolean buffer) throws Exception {
        try (QueueClusterService<String> service = new QueueClusterService<>(tempDir, "q", new ReplicationManager() {
            @Override
            public Duration operationTimeout() {
                return Duration.ofSeconds(2);
            }
        }, NQueue.Options.defaults().withMemoryBuffer(buffer)
                .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
                .withRetentionTime(Duration.ofHours(1)))) {
            apply(service, "a");
            NQueueFaults.failNextDataWrite(service.queue());
            assertThrows(IllegalStateException.class, () -> apply(service, "b"));
            apply(service, "b");
            NQueueFaults.clear(service.queue());
            apply(service, "c");

            QueueConsumerCursor group = QueueConsumerCursor.of("group", "consumer");
            assertEquals(Optional.of("a"), service.poll(group));
            assertEquals(Optional.of("b"), service.poll(group));
            assertEquals(Optional.of("c"), service.poll(group));
            assertEquals(Optional.empty(), service.poll(group));
            assertEquals(3L, service.position(group));
        }
    }

    private static void apply(QueueClusterService<String> service, String item) {
        service.apply(UUID.randomUUID(), QueueReplicationCommand.offer(null, NQueueHeaders.empty(), item));
    }
}
