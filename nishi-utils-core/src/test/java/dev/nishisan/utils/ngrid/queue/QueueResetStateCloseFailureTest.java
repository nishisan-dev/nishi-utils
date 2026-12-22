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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A instalação de snapshot descarta a fila: uma falha ao fechá-la não pode impedir a instalação. */
class QueueResetStateCloseFailureTest {

    @TempDir
    Path tempDir;

    @Test
    void falhaAoGravarOBufferNaoImpedeAInstalacaoDoSnapshot() throws Exception {
        try (QueueClusterService<String> service = new QueueClusterService<>(tempDir, "q", new ReplicationManager() {
        }, NQueue.Options.defaults().withMemoryBuffer(true))) {
            NQueue<String> queue = service.queue();
            queue.offer("antigo");
            NQueueFaults.failDataWrites(queue);
            NQueueFaults.stageInMemory(queue);
            queue.offer("em memória");

            service.resetState();
            NQueueFaults.clear(queue);
            service.installSnapshot(List.of("novo-1", "novo-2"));

            assertEquals(Optional.of("novo-1"), queue.poll(1, TimeUnit.SECONDS));
            assertEquals(Optional.of("novo-2"), queue.poll(1, TimeUnit.SECONDS));
            assertEquals(0L, queue.size());
        }
    }
}
