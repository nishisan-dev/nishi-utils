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

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinatorConfig;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * O que conta e o que não conta como fim do mandato de um líder em
 * {@link ClusterCoordinator#leaderMandateGeneration(NodeId)}, item a item do Javadoc, e a conferência feita ao assumir
 * a liderança numa devolução.
 *
 * <p>Os heartbeats saem só do teste. {@code BYSTANDER} é um nó que o local não segue: um evento dele mostra que a
 * contagem vem do próprio evento, e não da troca de líder que ele causaria se fosse o líder adotado.
 */
@Timeout(30)
class LeaderMandateGenerationTest {

    private static final NodeId LOCAL = NodeId.of("mandate-local");
    private static final NodeId INCUMBENT = NodeId.of("mandate-incumbent");
    private static final NodeId BYSTANDER = NodeId.of("mandate-bystander");
    private static final NodeInfo INCUMBENT_INFO = new NodeInfo(INCUMBENT, "127.0.0.1", 2, Set.of(), 100);
    private static final NodeInfo BYSTANDER_INFO = new NodeInfo(BYSTANDER, "127.0.0.1", 3, Set.of(), 50);
    private static final Duration HEARTBEAT_INTERVAL = Duration.ofMillis(400);
    private static final long WATERMARK = 100L;
    private static final long EPOCH = 7L;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;

    @BeforeEach
    void setUp() throws Exception {
        scheduler = Executors.newScheduledThreadPool(2);
        transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 10),
                List.of(INCUMBENT_INFO, BYSTANDER_INFO));
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(HEARTBEAT_INTERVAL, Duration.ofSeconds(20), Duration.ofSeconds(60), 2, null),
                scheduler);
        coordinator.start();
        heartbeat(BYSTANDER, false, WATERMARK, 1L);
        await(() -> {
            heartbeat(INCUMBENT, true, WATERMARK, EPOCH);
            return follows(INCUMBENT) && coordinator.isAgreedLeaderHealthy();
        }, "o nó local deve seguir o líder");
    }

    @AfterEach
    void tearDown() throws Exception {
        coordinator.close();
        scheduler.shutdownNow();
    }

    // ------------------------------------------------------------------ o que conta

    @Test
    void heartbeatQueNegaALiderancaContaComoFimDoMandato() {
        long before = generation(INCUMBENT);
        heartbeat(INCUMBENT, false, WATERMARK, EPOCH + 1);
        assertTrue(generation(INCUMBENT) > before);
    }

    @Test
    void heartbeatSemMarcaContaComoFimDoMandato() {
        long before = generation(INCUMBENT);
        heartbeat(INCUMBENT, true, -1L, EPOCH);
        assertTrue(generation(INCUMBENT) > before);
    }

    @Test
    void saidaAnunciadaContaComoFimDoMandato() {
        long before = generation(BYSTANDER);
        // A conexão ainda consta de pé: quem conta é o anúncio, não a desconexão confirmada.
        transport.leave(BYSTANDER);
        assertTrue(generation(BYSTANDER) > before);
    }

    @Test
    void desconexaoConfirmadaContaComoFimDoMandato() throws Exception {
        long before = generation(BYSTANDER);
        transport.disconnect(BYSTANDER);
        await(() -> generation(BYSTANDER) > before, "a desconexão confirmada deve contar");
    }

    @Test
    void deixarDeSeguirOLiderPorOutroContaComoFimDoMandato() {
        long before = generation(INCUMBENT);
        coordinator.acceptHandbackWinner(BYSTANDER, EPOCH + 1);
        assertTrue(follows(BYSTANDER));
        assertTrue(generation(INCUMBENT) > before);
    }

    @Test
    void ficarSemLiderContaComoFimDoMandato() throws Exception {
        long bystanderBefore = generation(BYSTANDER);
        transport.disconnect(BYSTANDER);
        await(() -> generation(BYSTANDER) > bystanderBefore, "a saída do outro nó deve ser confirmada");
        long before = generation(INCUMBENT);
        // Só restava o líder: sem ele não há membros ativos suficientes, e o nó local fica sem líder.
        transport.disconnect(INCUMBENT);
        await(() -> coordinator.leaderInfo().isEmpty(), "o nó local deve ficar sem líder");
        // A desconexão confirmada conta uma vez; ficar sem líder, a outra.
        assertEquals(before + 2, generation(INCUMBENT));
    }

    @Test
    void contadorNaoVoltaAZeroQuandoONoSaiERetorna() throws Exception {
        long before = generation(INCUMBENT);
        transport.disconnect(INCUMBENT);
        await(() -> generation(INCUMBENT) > before, "a saída do líder deve ser confirmada");
        long afterLeave = generation(INCUMBENT);

        transport.connect(INCUMBENT_INFO);
        await(() -> {
            heartbeat(INCUMBENT, true, WATERMARK, EPOCH + 2);
            return follows(INCUMBENT) && coordinator.isAgreedLeaderHealthy();
        }, "o nó local deve voltar a seguir o líder");
        assertTrue(generation(INCUMBENT) >= afterLeave, "o contador não pode repetir um valor de um mandato anterior");
    }

    // -------------------------------------------------------------- o que não conta

    @Test
    void reStampDaEpocaNaoContaComoFimDoMandato() {
        long before = generation(INCUMBENT);
        // Outro nó anuncia uma época maior; o líder carimba a dele acima dela e continua líder.
        heartbeat(BYSTANDER, false, WATERMARK, EPOCH + 3);
        heartbeat(INCUMBENT, true, WATERMARK, EPOCH + 4);
        assertEquals(before, generation(INCUMBENT));
        assertTrue(assume(before).isPresent(), "a concessão continua valendo");
    }

    @Test
    void convergenciaDaEpocaNaoContaComoFimDoMandato() {
        long before = generation(INCUMBENT);
        // Com devolução em curso o líder acompanha a época maior sem carimbar acima.
        heartbeat(BYSTANDER, false, WATERMARK, EPOCH + 3);
        heartbeat(INCUMBENT, true, WATERMARK, EPOCH + 3);
        assertEquals(before, generation(INCUMBENT));
        assertTrue(assume(before).isPresent(), "a concessão continua valendo");
    }

    @Test
    void quedaDeConexaoDentroDaToleranciaNaoContaComoFimDoMandato() throws Exception {
        long before = generation(INCUMBENT);
        transport.disconnect(INCUMBENT);
        transport.connect(INCUMBENT_INFO);
        // Passa da tolerância: a confirmação agendada já rodou e encontrou o nó conectado.
        Thread.sleep(HEARTBEAT_INTERVAL.toMillis() * 2);
        assertTrue(follows(INCUMBENT));
        assertEquals(before, generation(INCUMBENT));
        assertTrue(assume(before).isPresent(), "a concessão continua valendo");
    }

    // ---------------------------------------------------------- conferência ao assumir

    @Test
    void naoAssumeQuandoQuemConcedeuPerdeuEReassumiuALideranca() {
        long captured = generation(INCUMBENT);
        heartbeat(INCUMBENT, false, WATERMARK, EPOCH + 1);
        heartbeat(INCUMBENT, true, WATERMARK, EPOCH + 2);
        assertTrue(follows(INCUMBENT) && coordinator.isAgreedLeaderHealthy(), "de novo líder, e saudável");

        assertTrue(assume(captured).isEmpty());
        assertFalse(coordinator.isLeader());
        assertTrue(follows(INCUMBENT));
    }

    @Test
    void naoAssumeQuandoJaNaoSegueQuemConcedeu() {
        coordinator.acceptHandbackWinner(BYSTANDER, EPOCH + 1);
        // Contador atual: só a conferência do líder adotado pode recusar.
        assertTrue(assume(generation(INCUMBENT)).isEmpty());
        assertFalse(coordinator.isLeader());
    }

    @Test
    void assumeAcimaDaEpocaConcedidaComOMandatoEmVigor() {
        OptionalLong epoch = assume(generation(INCUMBENT));
        assertTrue(epoch.isPresent());
        assertTrue(epoch.getAsLong() > EPOCH);
        assertTrue(coordinator.isLeader());
    }

    // ------------------------------------------------------------------ apoio

    private OptionalLong assume(long generation) {
        return coordinator.assumeLeadershipForHandback(EPOCH, INCUMBENT, generation);
    }

    private long generation(NodeId node) {
        return coordinator.leaderMandateGeneration(node);
    }

    private boolean follows(NodeId node) {
        return node.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
    }

    private void heartbeat(NodeId source, boolean leader, long watermark, long epoch) {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", source, null,
                HeartbeatPayload.now(watermark, epoch, leader)));
    }

    private static void await(BooleanSupplier condition, String message) throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < limit) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        fail(message);
    }
}
