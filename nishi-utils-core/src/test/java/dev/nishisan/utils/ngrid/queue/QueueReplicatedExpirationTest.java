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

import dev.nishisan.utils.ngrid.common.OperationStatus;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.ngrid.replication.ReplicationResult;
import dev.nishisan.utils.queue.NQueue;
import dev.nishisan.utils.queue.NQueueFaults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Vencimento numa fila replicada: o líder descarta sem avisar, e o seguidor só pode descartar o que já saiu do líder.
 * Líder e seguidor são serviços reais, ligados por uma replicação simulada que usa o codec do relay. O relógio de
 * cada um é do teste, e nada aqui espera tempo passar.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class QueueReplicatedExpirationTest {

    private static final long TTL_MILLIS = 1_000;

    @TempDir
    Path tempDir;

    private final AtomicLong leaderClock = new AtomicLong(1_000_000);
    private final AtomicLong followerClock = new AtomicLong(1_000_000);
    private final LoopbackReplication toBoth = new LoopbackReplication();
    private final LoopbackReplication toItself = new LoopbackReplication();
    private QueueClusterService<String> leader;
    private QueueClusterService<String> follower;

    @BeforeEach
    void open() {
        leader = service("leader", toBoth, leaderClock);
        follower = service("follower", toItself, followerClock);
        toBoth.local = leader;
        toBoth.remote = follower;
        toItself.local = follower;
    }

    @AfterEach
    void close() throws Exception {
        leader.close();
        follower.close();
    }

    @Test
    void seguidorNaoAcumulaOQueVenceNoLider() throws Exception {
        for (int i = 0; i < 100; i++) {
            leader.offer("vence-" + i);
            advanceBoth(TTL_MILLIS + 1);
            leader.offer("item-" + i);
            assertEquals(Optional.of("item-" + i), leader.poll());
            assertEquals(0, follower.queue().getRecordCount(), "rodada " + i);
        }
    }

    @Test
    void promovidoNaoReentregaOQueOLiderJaEntregou() throws Exception {
        offerAll("vence-0", "vence-1", "vence-2");
        advanceBoth(TTL_MILLIS + 1);
        offerAll("a", "b", "c", "pendente");
        assertEquals(List.of("a", "b", "c"), pollFrom(leader, 3));
        assertEquals(Optional.of("pendente"), follower.poll());
        assertEquals(Optional.empty(), follower.poll());
    }

    /** Dos iguais, sai o primeiro: sobra um repetido, e nenhum item por consumir se perde. */
    @Test
    void conteudoRepetidoNuncaCustaUmItemPorConsumir() throws Exception {
        offerAll("a", "vence");
        advanceBoth(TTL_MILLIS + 1);
        offerAll("a", "c");
        assertEquals(Optional.of("a"), leader.poll());
        assertEquals(3, follower.queue().getRecordCount());
        assertEquals(List.of("a", "c"), pollFrom(follower, 2));
    }

    /** O seguidor aplica as remoções quando tudo já venceu nele, mas o líder ainda entrega. */
    @Test
    void relogioAdiantadoNaoDescartaOQueOLiderAindaVaiEntregar() throws Exception {
        offerAll("a", "b", "c");
        followerClock.addAndGet(10 * TTL_MILLIS);
        assertEquals(Optional.of("a"), leader.poll());
        assertEquals(2, follower.queue().getRecordCount());
        assertEquals(Optional.of("b"), leader.poll());
        assertEquals(1, follower.queue().getRecordCount());
        offerAll("d");
        assertEquals(Optional.of("c"), leader.poll());
        assertEquals(Optional.of("d"), follower.poll());
    }

    /** Enquanto os itens não vencem nele, o seguidor guarda a sobra; quando vencem, ela sai de uma vez. */
    @Test
    void relogioAtrasadoAdiaODescarteEMaisNada() throws Exception {
        offerAll("vence-0", "vence-1", "vence-2");
        leaderClock.addAndGet(TTL_MILLIS + 1);
        offerAll("a", "b");
        assertEquals(Optional.of("a"), leader.poll());
        assertEquals(4, follower.queue().getRecordCount(), "sai só a cabeça");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("c");
        assertEquals(List.of("b", "c"), pollFrom(leader, 2));
        assertEquals(0, follower.queue().getRecordCount());
    }

    /** O relógio do seguidor anda um pouco mais devagar: o vizinho do item entregue nunca está vencido nele. */
    @Test
    void vizinhoAindaValidoNoSeguidorNaoImpedeODescarte() throws Exception {
        for (int i = 0; i < 100; i++) {
            leader.offer("vence-" + i);
            leaderClock.addAndGet(TTL_MILLIS + 1);
            followerClock.addAndGet(TTL_MILLIS);
            leader.offer("item-" + i);
            assertEquals(Optional.of("item-" + i), leader.poll());
            assertTrue(follower.queue().getRecordCount() <= 4, "rodada " + i);
        }
    }

    /**
     * Dois consumidores ao mesmo tempo replicam duas vezes a remoção de "a". A segunda tira "b" do líder, que ainda
     * tem os outros. Aqui "b" e "c" já venceram, porque o seguidor está atrasado, e nenhum dos que o líder ainda vai
     * entregar pode sair antes da hora.
     */
    @Test
    void segundaRemocaoDoMesmoItemNaoLevaOQueOLiderAindaTem() throws Exception {
        offerAll("a", "b", "c");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("d", "e");
        apply(follower, QueueReplicationCommand.poll("a"));
        apply(follower, QueueReplicationCommand.poll("a"));
        assertEquals(3, follower.queue().getRecordCount(), "c, d, e");
        apply(follower, QueueReplicationCommand.poll("c"));
        assertEquals(List.of("d", "e"), pollFrom(follower, 2));
    }

    /** O mesmo, com outro item de conteúdo igual mais adiante: ele não é o que a segunda remoção tirou do líder. */
    @Test
    void segundaRemocaoDoMesmoItemNaoLevaOutroDeConteudoIgual() throws Exception {
        offerAll("a", "b");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("a", "c");
        apply(follower, QueueReplicationCommand.poll("a"));
        apply(follower, QueueReplicationCommand.poll("a"));
        assertEquals(List.of("a", "c"), pollFrom(follower, 2));
    }

    /** Uma remoção repetida, ou que ficou sem o item dela por outro motivo. */
    @Test
    void remocaoDeItemQueNaoEstaMaisLaTiraSoACabeca() throws Exception {
        offerAll("vence-0", "vence-1");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("valido");
        apply(follower, QueueReplicationCommand.poll("ausente"));
        assertEquals(2, follower.queue().getRecordCount());
        assertEquals(Optional.of("valido"), follower.poll());
    }

    @Test
    void comandoSemValorTiraSoACabeca() throws Exception {
        offerAll("vence-0", "vence-1");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("valido");
        apply(follower, QueueReplicationCommand.poll(null));
        assertEquals(2, follower.queue().getRecordCount());
        assertEquals(Optional.of("valido"), follower.poll());
    }

    /** No líder a leitura já descartou os vencidos. O que vence depois dela não foi entregue a ninguém. */
    @Test
    void liderTiraExatamenteACabeca() throws Exception {
        leader.offer("a");
        leader.offer("outro");
        toBoth.beforeApply = () -> {
            assertEquals(Optional.of("a"), leader.queue().poll()); // o segundo consumidor chegou antes
            leaderClock.addAndGet(TTL_MILLIS + 1);
            leader.queue().offer("a");
        };
        assertEquals(Optional.of("a"), leader.poll());
        assertEquals(1, leader.queue().getRecordCount());
        assertEquals(Optional.of("a"), leader.queue().peek());
    }

    @Test
    void falhaNoMeioDoDescarteNaoTiraNadaEARepeticaoTiraUmaVez() throws Exception {
        offerAll("vence-0", "vence-1");
        followerClock.addAndGet(TTL_MILLIS + 1);
        offerAll("a", "b", "c");
        QueueReplicationCommand command = QueueReplicationCommand.poll("a");

        NQueueFaults.failNextMetaWrite(follower.queue());
        assertThrows(IllegalStateException.class, () -> apply(follower, command));
        assertEquals(5, follower.queue().getRecordCount());
        NQueueFaults.failDataReads(follower.queue(), 1);
        assertThrows(IllegalStateException.class, () -> apply(follower, command));
        assertEquals(5, follower.queue().getRecordCount());
        NQueueFaults.clear(follower.queue());

        apply(follower, command);
        assertEquals(2, follower.queue().getRecordCount());
        assertEquals(List.of("b", "c"), pollFrom(follower, 2));
    }

    /** Um tipo que não serializa igual nos dois nós nunca é encontrado, e a sobra dele cresce. */
    @Test
    void conteudoNuncaEncontradoNaoFazCadaRemocaoLerATudo() throws Exception {
        for (int i = 0; i < 800; i++) {
            follower.queue().offer("vence-" + i);
        }
        followerClock.addAndGet(TTL_MILLIS + 1);
        AtomicLong reads = new AtomicLong();
        NQueueFaults.countDataReads(follower.queue(), reads);
        for (int i = 0; i < 50; i++) {
            apply(follower, QueueReplicationCommand.poll("ausente-" + i));
        }
        assertEquals(750, follower.queue().getRecordCount());
        assertTrue(reads.get() < 2_000, "leituras: " + reads.get());
    }

    private void advanceBoth(long millis) {
        leaderClock.addAndGet(millis);
        followerClock.addAndGet(millis);
    }

    private void offerAll(String... items) {
        for (String item : items) {
            leader.offer(item);
        }
    }

    private static List<String> pollFrom(QueueClusterService<String> service, int count) {
        List<String> items = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            items.add(service.poll().orElse("(vazia)"));
        }
        return items;
    }

    private QueueClusterService<String> service(String node, ReplicationManager replication, AtomicLong clock) {
        QueueClusterService<String> service = new QueueClusterService<>(tempDir.resolve(node), "q", replication,
                NQueue.Options.defaults().withFsync(false).withExpireAfterWrite(Duration.ofMillis(TTL_MILLIS)));
        NQueueFaults.setClock(service.queue(), clock::get);
        return service;
    }

    private static void apply(QueueClusterService<String> service, QueueReplicationCommand command) {
        service.apply(UUID.randomUUID(), command);
    }

    private interface Step {
        void run() throws Exception;
    }

    /** Aplica cada comando no nó que o emitiu e, se houver outro, nele também, como ele sai do relay. */
    private static final class LoopbackReplication extends ReplicationManager {
        private QueueClusterService<String> local;
        private QueueClusterService<String> remote;
        private Step beforeApply = () -> {
        };

        @Override
        public CompletableFuture<ReplicationResult> replicate(String topic, Object payload, Integer quorumOverride) {
            QueueReplicationCommand command = (QueueReplicationCommand) payload;
            if (command.type() == QueueReplicationCommandType.POLL) {
                try {
                    beforeApply.run();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }
            QueueReplicatedExpirationTest.apply(local, command);
            if (remote != null) {
                QueueReplicatedExpirationTest.apply(remote,
                        QueueReplicationCodec.decode(QueueReplicationCodec.encode(command)));
            }
            return CompletableFuture.completedFuture(
                    new ReplicationResult(UUID.randomUUID(), OperationStatus.COMMITTED));
        }

        @Override
        public Duration operationTimeout() {
            return Duration.ofSeconds(3);
        }
    }
}
