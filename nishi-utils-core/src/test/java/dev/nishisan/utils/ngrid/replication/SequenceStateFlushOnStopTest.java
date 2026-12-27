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

package dev.nishisan.utils.ngrid.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ObjectInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O nó para enquanto a gravação periódica do estado de sequência está a meio (8.16.0): a parada só é limpa com o estado
 * final no disco.
 *
 * <p>O teste segura a trava do arquivo até a gravação periódica chegar nela, em vez de contar com o instante. Ela corre
 * uma vez por segundo.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class SequenceStateFlushOnStopTest {

    private static final String TOPIC = "queue:orders";

    @TempDir
    Path data;

    private CrashTestNode node;
    private ReentrantLock fileLock;

    @BeforeEach
    void startLeader() throws Exception {
        node = new CrashTestNode(data).register(TOPIC, List.of()).start().lead();
        fileLock = node.manager.sequenceStateFileLock;
    }

    @AfterEach
    void close() throws Exception {
        node.close();
    }

    @Test
    @DisplayName("A parada espera a gravação em curso e só então fica limpa, com o contador final no disco")
    void paradaEsperaAGravacaoEmCurso() throws Exception {
        CompletableFuture<Void> stopping;
        fileLock.lock();
        try {
            node.write(TOPIC, "op-1", "op-2", "op-3");
            stopping = stopDuringPeriodicFlush();

            assertFalse(stopping.isDone(), "o estado ainda não está no disco");
            assertTrue(isUnclean(), "marcador de parada limpa antes de o estado estar no disco");
        } finally {
            fileLock.unlock();
        }

        stopping.get(20, TimeUnit.SECONDS);
        assertEquals(3L, savedCounter());
        assertFalse(isUnclean());
    }

    @Test
    @DisplayName("Se a gravação em curso falha, a parada tenta de novo e não fica limpa sem gravar")
    void gravacaoEmCursoQueFalhaNaoDeixaAParadaLimpa() throws Exception {
        CompletableFuture<Void> stopping;
        fileLock.lock();
        try {
            node.write(TOPIC, "op-1", "op-2", "op-3");
            // Um diretório no lugar do arquivo temporário: nenhum usuário do sistema consegue gravar nele.
            Files.createDirectories(data.resolve("sequence-state.dat.tmp"));
            stopping = stopDuringPeriodicFlush();
        } finally {
            fileLock.unlock();
        }

        stopping.get(20, TimeUnit.SECONDS);
        assertTrue(isUnclean(), "o contador 3 não foi para o disco");
    }

    /**
     * Para o nó com a gravação periódica já à espera da trava, e volta quando a parada também espera por ela ou termina.
     */
    private CompletableFuture<Void> stopDuringPeriodicFlush() throws InterruptedException {
        awaitCondition(() -> fileLock.getQueueLength() == 1, 10_000, "a gravação periódica deve chegar na trava");
        CompletableFuture<Void> stopping = CompletableFuture.runAsync(node.manager::stop);
        awaitCondition(() -> stopping.isDone() || fileLock.getQueueLength() == 2, 10_000,
                "a parada deve chegar na gravação final");
        return stopping;
    }

    private boolean isUnclean() {
        return RelayStore.isUncleanRestart(data.resolve("relay"));
    }

    @SuppressWarnings("unchecked")
    private long savedCounter() throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(data.resolve("sequence-state.dat")))) {
            return ((Map<String, Long>) in.readObject()).get("_topic:" + TOPIC);
        }
    }
}
