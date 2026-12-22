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
import dev.nishisan.utils.queue.NQueueHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Aplicação do POLL replicado, no líder e nos seguidores. */
// SEPARATE_THREAD: na base, a aplicação fica presa sem responder à interrupção.
@Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class QueueApplyPollTest {

    @TempDir
    Path tempDir;

    @Test
    void pollAplicadoEmFilaVaziaNaoParaAFila() throws Exception {
        QueueClusterService<String> service = service(NQueue.Options.defaults());
        apply(service, QueueReplicationCommand.poll("a"));
        apply(service, QueueReplicationCommand.poll("a"));
        apply(service, QueueReplicationCommand.offer(null, NQueueHeaders.empty(), "b"));
        assertEquals(Optional.of("b"), service.peek(), "o POLL sem item não fica devendo uma remoção");
        service.close();
    }

    private QueueClusterService<String> service(NQueue.Options options) {
        return new QueueClusterService<>(tempDir, "q", new ReplicationManager() {
        }, options.withFsync(false));
    }

    private static void apply(QueueClusterService<String> service, QueueReplicationCommand command) {
        service.apply(UUID.randomUUID(), command);
    }
}
