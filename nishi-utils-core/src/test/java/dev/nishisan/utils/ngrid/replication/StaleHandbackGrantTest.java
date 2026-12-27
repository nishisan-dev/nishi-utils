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
import dev.nishisan.utils.ngrid.common.HandbackAbortPayload;
import dev.nishisan.utils.ngrid.common.HandbackCompletePayload;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HandbackRequestPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Um GRANT de devolução vale para um mandato de quem o concedeu (8.16.0). Se o líder interino perde a liderança e a
 * reassume enquanto o candidato instala a cópia, a cópia não cobre o que ele confirmou depois: o candidato desfaz a
 * devolução, volta a seguidor e pede de novo. Do outro lado, o interino que perde a liderança avisa o candidato, e não
 * confunde "sigo o candidato" com "o candidato assumiu".
 *
 * <p>O nó sob teste é real; o outro lado é roteirizado pelo {@link ScriptedTransport}. O caso inteiro, com nós reais e
 * escrita contínua, está em {@code StaleHandbackGrantClusterTest}.
 */
@Timeout(60)
class StaleHandbackGrantTest {

    private static final String CATALOG = "map:catalog";
    private static final String NODES = "map:nodes";
    private static final long CATALOG_W = 300L;
    private static final long NODES_W = 40L;
    private static final Map<String, Long> FROZEN = Map.of(CATALOG, CATALOG_W, NODES, NODES_W);
    private static final NodeInfo PREFERRED = new NodeInfo(NodeId.of("grant-preferred"), "127.0.0.1", 1, Set.of(), 100);
    private static final NodeInfo INTERIM = new NodeInfo(NodeId.of("grant-interim"), "127.0.0.1", 2, Set.of(), 50);
    private static final NodeInfo THIRD = new NodeInfo(NodeId.of("grant-third"), "127.0.0.1", 3, Set.of(), 10);
    private static final Duration HEARTBEAT_INTERVAL = Duration.ofMillis(300);
    private static final Duration COOLDOWN = Duration.ofMillis(1_500);
    private static final long EPOCH = 26L;

    @TempDir
    Path directory;

    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private final Map<String, HookedHandler> handlers = Map.of(CATALOG, new HookedHandler(), NODES, new HookedHandler());
    private final Map<String, Integer> servedRequests = new HashMap<>();
    private final List<String> warnings = new CopyOnWriteArrayList<>();
    private final List<String> infos = new CopyOnWriteArrayList<>();
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger managerLogger = Logger.getLogger(ReplicationManager.class.getName());
    private Handler logCapture;
    /** Estado anunciado pelo interino roteirizado. */
    private long interimEpoch = EPOCH;
    private volatile Map<String, Long> interimFrontiers = FROZEN;
    /** O interino lidera, mas anuncia -1: não confia no próprio estado. */
    private volatile boolean bootstrapping;

    @BeforeEach
    void setUp() {
        scheduler = Executors.newScheduledThreadPool(2);
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage() != null) {
                    (record.getLevel().intValue() >= Level.WARNING.intValue() ? warnings : infos).add(record.getMessage());
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        managerLogger.addHandler(logCapture);
    }

    @AfterEach
    void tearDown() throws Exception {
        managerLogger.removeHandler(logCapture);
        manager.close();
        coordinator.close();
        scheduler.shutdownNow();
    }

    // -------------------------------------------------------------- lado do candidato

    @Test
    void mandatoPerdidoDuranteAInstalacaoDesfazADevolucaoEATentativaSeguinteConclui() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);

        // O interino desce e se elege de novo, já escrevendo: a cópia de `catalog` ficou para trás.
        interimHeartbeat(false);
        interimEpoch = EPOCH + 2;
        interimFrontiers = Map.of(CATALOG, CATALOG_W + 5L, NODES, NODES_W);
        interimHeartbeat(true);

        // Desfaz sem esperar a cópia que falta.
        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve desfazer a devolução");
        assertExpired("mandate");
        assertFollowerWithoutCutover();

        // Seguidor completo: o tópico pendente vem pela cópia comum e o nó deixa de anunciar -1.
        serve(NODES, NODES_W);
        await(() -> advertisedWatermark() >= 0L, "o candidato não pode ficar preso anunciando -1");
        assertFalse(coordinator.isLeader());

        // Pede de novo depois da espera, uma vez, e a devolução nova conclui.
        await(() -> sent(MessageType.HANDBACK_REQUEST).size() == 2, "o candidato deve pedir a devolução de novo");
        grant();
        serve(CATALOG, CATALOG_W + 5L);
        serve(NODES, NODES_W);
        await(() -> !sent(MessageType.HANDBACK_COMPLETE).isEmpty(), "a tentativa seguinte deve concluir");
        HandbackCompletePayload complete = sent(MessageType.HANDBACK_COMPLETE).get(0).payload(HandbackCompletePayload.class);
        assertEquals(interimFrontiers, complete.cutoverByTopic());
        assertTrue(complete.newEpoch() > interimEpoch);
        assertTrue(coordinator.isLeader());
        assertEquals(1, expiredWarnings().size(), "um aviso por GRANT vencido: " + expiredWarnings());
    }

    @Test
    void mandatoPerdidoEntreOUltimoTopicoInstaladoEAssumirNaoDeixaAssumir() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        // Depois da última conferência por tópico e antes de assumir: só a conferência do coordenador pega. O interino
        // está à frente nos dois heartbeats; com fronteiras iguais o preferido se elegeria pelo caminho comum.
        handlers.get(NODES).onCommitted = () -> {
            interimFrontiers = Map.of(CATALOG, CATALOG_W + 5L, NODES, NODES_W);
            deliverInterimHeartbeat(false, EPOCH + 1);
            deliverInterimHeartbeat(true, EPOCH + 2);
        };
        interimEpoch = EPOCH + 2;
        serve(NODES, NODES_W);

        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve desfazer a devolução");
        assertExpired("mandate");
        assertFollowerWithoutCutover();
        await(() -> advertisedWatermark() >= 0L, "o candidato não pode ficar preso anunciando -1");
        await(() -> sent(MessageType.HANDBACK_REQUEST).size() == 2, "o candidato deve pedir a devolução de novo");
    }

    @Test
    void reinicioDoInterinoDuranteAInstalacaoDesfazADevolucao() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);

        // O interino some e volta já líder: nenhum heartbeat dele nega a liderança.
        long before = coordinator.leaderMandateGeneration(INTERIM.nodeId());
        transport.disconnect(INTERIM.nodeId());
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (coordinator.leaderMandateGeneration(INTERIM.nodeId()) == before && System.nanoTime() < limit) {
            Thread.sleep(20);
        }
        transport.connect(INTERIM);
        interimEpoch = EPOCH + 1;

        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve desfazer a devolução");
        assertExpired("mandate");
        assertFollowerWithoutCutover();
    }

    @Test
    void mandatoPerdidoEntreOPedidoEOGrantDesfazADevolucao() throws Exception {
        startCandidate();
        awaitRequest();
        interimHeartbeat(false);
        interimEpoch = EPOCH + 2;
        interimHeartbeat(true);
        transport.deliver(grantMessage(EPOCH, FROZEN)); // concedido antes da perda, entregue depois

        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve recusar o GRANT vencido");
        assertExpired("mandate");
        assertFollowerWithoutCutover();
        assertTrue(sent(MessageType.SYNC_REQUEST).isEmpty(), "nenhuma cópia é pedida com GRANT vencido");
    }

    @Test
    void copiaDaConcessaoVencidaNaoEInstalada() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (syncRequests(NODES).isEmpty() && System.nanoTime() < limit) {
            Thread.sleep(20);
        }
        // Mandato encerrado sem trocar o líder adotado, e a cópia pedida antes chega em seguida.
        bootstrapping = true;
        interimHeartbeat(true);
        assertEquals(INTERIM.nodeId(), coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
        respond(syncRequests(NODES).get(0), NODES_W);
        Thread.sleep(500);
        assertEquals(0, handlers.get(NODES).resets, "a cópia da concessão vencida não pode apagar o que o nó tem");
        assertExpired("mandate");
        assertFollowerWithoutCutover();
    }

    /**
     * O vigia de sync parado não derruba um bloco em gravação, mas isso não protege a cópia de uma concessão que venceu:
     * ela morre com o bloco ainda em gravação, com ou sem troca do líder adotado, e o fim do bloco não a retoma.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void blocoLentoEmGravacaoNaoRetomaACopiaDaConcessaoVencida(boolean leaderChanges) throws Exception {
        long savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = 500L;
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        try {
            startCandidate();
            requestAndGrant();
            await(() -> !syncRequests(CATALOG).isEmpty(), "a cópia deve ser pedida");
            handlers.get(CATALOG).onInstall = () -> {
                writing.countDown();
                awaitQuietly(finish);
            };
            ClusterMessage voided = syncRequests(CATALOG).get(0);
            respond(voided, 0, true, CATALOG_W);
            assertTrue(writing.await(10, TimeUnit.SECONDS), "o primeiro bloco deve estar em gravação");

            if (leaderChanges) {
                transport.disconnect(INTERIM.nodeId());
                long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (coordinator.leaderInfo().isPresent()) {
                    assertTrue(System.nanoTime() < limit, "sem conexão, o interino deixa de ser o líder adotado");
                    Thread.sleep(20);
                }
                assertFalse(copying(CATALOG), "a troca de líder derruba a cópia na hora");
                transport.connect(INTERIM);
            } else {
                bootstrapping = true;
                interimHeartbeat(true);
                bootstrapping = false;
            }
            interimEpoch = EPOCH + 2;
            interimFrontiers = Map.of(CATALOG, CATALOG_W + 5L, NODES, NODES_W);
            await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve desfazer a devolução");
            assertExpired("mandate");
            assertFalse(copying(CATALOG), "a cópia da concessão vencida morre com o bloco em gravação");

            // O vigia passa do prazo com o bloco antigo ainda em gravação e solta o tópico: outra cópia é pedida.
            await(() -> syncRequests(CATALOG).size() > 1, "a cópia comum deve ser pedida");
            finish.countDown();
            serve(CATALOG, CATALOG_W + 5L);
            assertEquals(2, handlers.get(CATALOG).resets, "a cópia comum começa do zero");
            assertEquals(List.of(), syncRequests(CATALOG).stream()
                    .filter(m -> m.payload(SyncRequestPayload.class).chunkIndex() > 0).toList(),
                    "a cópia da concessão vencida continuou depois do bloco lento");
            assertFollowerWithoutCutover();
        } finally {
            finish.countDown();
            ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
        }
    }

    /** Um líder que se protege (cópia dele pendente) anuncia -1: o que ele concedeu não vale até isso passar. */
    @Test
    void interinoComAProtecaoArmadaNaoDeixaConcluirEADevolucaoConcluiDepoisQueElaAbre() throws Exception {
        startCandidate();
        requestAndGrant();
        int granted = 1;
        serve(CATALOG, CATALOG_W);
        bootstrapping = true;
        long limit = System.nanoTime() + COOLDOWN.multipliedBy(3).toNanos();
        while (System.nanoTime() < limit) {
            if (sent(MessageType.HANDBACK_REQUEST).size() > granted) {
                granted++;
                grant();
            }
            interimHeartbeat(true);
            // As cópias chegam mesmo assim: o que impede a conclusão é a proteção, não a falta delas.
            answerNewRequest(CATALOG, CATALOG_W);
            answerNewRequest(NODES, NODES_W);
            Thread.sleep(25);
        }
        assertTrue(handlers.get(NODES).commits >= 1, "todos os tópicos foram copiados");
        assertTrue(expiredWarnings().size() >= 1, "a concessão deve vencer");
        assertTrue(sent(MessageType.HANDBACK_COMPLETE).isEmpty(), "não conclui com a proteção armada");
        assertFalse(coordinator.isLeader());

        bootstrapping = false;
        int before = granted;
        await(() -> {
            answerNewRequest(CATALOG, CATALOG_W);
            answerNewRequest(NODES, NODES_W);
            return sent(MessageType.HANDBACK_REQUEST).size() > before;
        }, "o candidato deve pedir de novo");
        grant();
        serve(CATALOG, CATALOG_W);
        serve(NODES, NODES_W);
        await(() -> !sent(MessageType.HANDBACK_COMPLETE).isEmpty(), "a devolução deve concluir");
        assertTrue(coordinator.isLeader());
    }

    /** Nó que o transporte esqueceu de vez: se voltar com o mesmo nome, é outro mandato. */
    @Test
    void noEsquecidoPeloTransporteEncerraOMandato() throws Exception {
        startCandidate();
        awaitRequest();
        transport.disconnect(INTERIM.nodeId());
        long limit = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (coordinator.leaderInfo().map(NodeInfo::nodeId).filter(INTERIM.nodeId()::equals).isPresent()) {
            assertTrue(System.nanoTime() < limit, "sem conexão, deixa de ser o líder adotado");
            Thread.sleep(20);
        }
        long before = coordinator.leaderMandateGeneration(INTERIM.nodeId());
        coordinator.onPeerLeft(INTERIM.nodeId());
        assertTrue(coordinator.leaderMandateGeneration(INTERIM.nodeId()) > before);
    }

    @Test
    void epocaDoInterinoQueSobeSemPerdaDoMandatoNaoDesfazADevolucao() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        for (int i = 0; i < 4; i++) {
            interimEpoch++;
            interimHeartbeat(true);
        }
        serve(NODES, NODES_W);
        assertConcludedInFirstAttempt();
    }

    @Test
    void quedaDeConexaoDentroDaToleranciaNaoDesfazADevolucao() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        transport.disconnect(INTERIM.nodeId());
        transport.connect(INTERIM);
        // Passa da tolerância com o interino líder e congelado: a confirmação da queda já rodou.
        long limit = System.nanoTime() + HEARTBEAT_INTERVAL.multipliedBy(3).toNanos();
        while (System.nanoTime() < limit) {
            interimHeartbeat(true);
            Thread.sleep(50);
        }
        serve(NODES, NODES_W);
        assertConcludedInFirstAttempt();
    }

    @Test
    void topicoAcimaDaFronteiraConcedidaNaoDeixaAssumir() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        // Reeleição que o candidato não percebeu: só o rótulo da cópia mostra que o interino voltou a escrever.
        serve(NODES, NODES_W + 3L);

        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato deve desfazer a devolução");
        assertExpired(NODES);
        assertFollowerWithoutCutover();
    }

    @Test
    void abortRecebidoDuranteAInstalacaoParaADevolucaoNoCandidato() throws Exception {
        startCandidate();
        requestAndGrant();
        serve(CATALOG, CATALOG_W);
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_ABORT, "handback", INTERIM.nodeId(),
                PREFERRED.nodeId(), new HandbackAbortPayload("incumbent lost leadership")));
        await(() -> !manager.isHandbackInProgress(), "o ABORT encerra a tentativa");
        serve(NODES, NODES_W);
        await(() -> advertisedWatermark() >= 0L, "o candidato segue como seguidor completo");
        assertFollowerWithoutCutover();
    }

    @Test
    void abortDeOutroNoNaoDesfazADevolucaoNoCandidato() throws Exception {
        startCandidate();
        awaitRequest();
        ClusterMessage stray = ClusterMessage.request(MessageType.HANDBACK_ABORT, "handback", THIRD.nodeId(),
                PREFERRED.nodeId(), new HandbackAbortPayload("incumbent lost leadership"));
        transport.deliver(stray);
        grant();
        serve(CATALOG, CATALOG_W);
        transport.deliver(stray);
        serve(NODES, NODES_W);
        assertConcludedInFirstAttempt();
    }

    @Test
    void pedidoRecusadoNaoArmaCopiaNemTiraOCandidatoDoStream() throws Exception {
        startCandidate();
        awaitRequest();
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_ABORT, "handback", INTERIM.nodeId(),
                PREFERRED.nodeId(), new HandbackAbortPayload("handback cooling down")));
        await(() -> !manager.isHandbackInProgress(), "a recusa encerra a tentativa");
        await(() -> sent(MessageType.HANDBACK_REQUEST).size() == 2, "o candidato pede de novo na espera de sempre");
        assertTrue(sent(MessageType.SYNC_REQUEST).isEmpty(), "a recusa não refaz a cópia");
        assertTrue(advertisedWatermark() >= 0L, "o candidato continua com o que tem");
    }

    // -------------------------------------------------------------- lado de quem concedeu

    @Test
    void interinoQuePerdeALiderancaAvisaOCandidatoENaoTrataAAdocaoDeleComoConclusao() throws Exception {
        startInterimAndGrant();

        // Sem votantes o interino desce; o candidato, ainda instalando, é o preferido e vira o líder adotado.
        transport.disconnect(THIRD.nodeId());
        await(() -> !coordinator.isLeader(), "o interino deve descer sem a maioria");
        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o interino deve avisar o candidato");
        assertEquals(PREFERRED.nodeId(), sent(MessageType.HANDBACK_ABORT).get(0).destination());
        assertFalse(manager.isHandbackInProgress());
        assertFalse(manager.isHandoverFreezing());

        transport.connect(THIRD);
        await(() -> {
            peerHeartbeat(THIRD, false, 0L, 1L);
            peerHeartbeat(PREFERRED, false, -1L, 1L);
            return PREFERRED.nodeId().equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
        }, "o interino deve adotar o preferido, que ainda não lidera");
        assertNoReanchor();
        assertEquals(1, sent(MessageType.HANDBACK_ABORT).size());
    }

    @Test
    void adocaoDoCandidatoQueNaoAfirmaLiderancaNaoReancora() throws Exception {
        startInterimAndGrant();
        peerHeartbeat(PREFERRED, false, -1L, 1L);
        coordinator.acceptHandbackWinner(PREFERRED.nodeId(), coordinator.getLeaderEpoch() + 1L);

        await(() -> !sent(MessageType.HANDBACK_ABORT).isEmpty(), "o interino deve avisar o candidato");
        assertFalse(manager.isHandbackInProgress());
        assertNoReanchor();
    }

    @Test
    void adocaoDoCandidatoQueAfirmaLiderancaReancoraMesmoSemOComplete() throws Exception {
        startInterimAndGrant();
        long newEpoch = coordinator.getLeaderEpoch() + 1L;
        // O heartbeat registra a afirmação antes de qualquer troca de líder.
        peerHeartbeat(PREFERRED, true, CATALOG_W + NODES_W, newEpoch);
        coordinator.acceptHandbackWinner(PREFERRED.nodeId(), newEpoch);

        assertFalse(manager.isHandbackInProgress());
        assertFalse(manager.isHandoverFreezing());
        assertEquals(1, reanchorLines(), "o ramo de reserva reancora na fronteira congelada");
        assertTrue(sent(MessageType.HANDBACK_ABORT).isEmpty(), "o candidato já assumiu: nada a desfazer");
        assertFrozenFrontiers();
    }

    @Test
    void completePerdidoComQuedaDoInterinoMantemAsFronteirasAoSeguirOCandidato() throws Exception {
        startInterimAndGrant();
        long newEpoch = coordinator.getLeaderEpoch() + 1L;
        // O candidato assumiu, o COMPLETE se perdeu e o interino desce por falta de votantes antes de adotá-lo.
        transport.disconnect(THIRD.nodeId());
        await(() -> !coordinator.isLeader(), "o interino deve descer sem a maioria");
        transport.connect(THIRD);
        await(() -> {
            peerHeartbeat(THIRD, false, 0L, 1L);
            peerHeartbeat(PREFERRED, true, CATALOG_W + NODES_W, newEpoch + 1L);
            return PREFERRED.nodeId().equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
        }, "o interino deve seguir o candidato");
        assertFalse(manager.isHandbackInProgress());
        assertFrozenFrontiers();
    }

    // ------------------------------------------------------------------ apoio

    private void startCandidate() throws Exception {
        // Disco atrás do interino, como o de um nó que ficou fora.
        start(PREFERRED, List.of(INTERIM), 2, Map.of(CATALOG, CATALOG_W - 10L, NODES, NODES_W - 10L));
    }

    /** O interino lidera três nós (mínimo de três) e já concedeu a devolução ao preferido. */
    private void startInterimAndGrant() throws Exception {
        start(INTERIM, List.of(THIRD, PREFERRED), 3, FROZEN);
        await(() -> {
            peerHeartbeat(THIRD, false, 0L, 1L);
            peerHeartbeat(PREFERRED, false, 0L, 1L);
            return coordinator.leaderInfo().isPresent();
        }, "o interino deve ter um líder");
        if (!coordinator.isLeader()) {
            NodeId adopted = coordinator.leaderInfo().orElseThrow().nodeId();
            coordinator.assumeLeadershipForHandback(1L, adopted, coordinator.leaderMandateGeneration(adopted));
        }
        await(() -> !manager.isLeaderSyncing(), "o interino deve terminar a promoção");
        assertTrue(coordinator.isLeader());
        transport.deliver(ClusterMessage.request(MessageType.HANDBACK_REQUEST, "handback", PREFERRED.nodeId(),
                INTERIM.nodeId(), new HandbackRequestPayload(PREFERRED.nodeId(), 0L, 0L)));
        await(() -> !sent(MessageType.HANDBACK_GRANT).isEmpty(), "o interino deve conceder a devolução");
        assertEquals(FROZEN, sent(MessageType.HANDBACK_GRANT).get(0).payload(HandbackGrantPayload.class).frozenByTopic());
        assertTrue(manager.isHandoverFreezing());
    }

    private void start(NodeInfo local, List<NodeInfo> peers, int minClusterSize, Map<String, Long> frontiers)
            throws Exception {
        Map<String, Long> state = new HashMap<>();
        frontiers.forEach((topic, frontier) -> {
            state.put(topic, frontier + 1L);
            state.put("_topic:" + topic, frontier);
        });
        state.put("_global", frontiers.get(CATALOG));
        try (ObjectOutputStream out = new ObjectOutputStream(
                Files.newOutputStream(directory.resolve("sequence-state.dat")))) {
            out.writeObject(state);
        }
        transport = new ScriptedTransport(local, peers);
        coordinator = new ClusterCoordinator(transport,
                ClusterCoordinatorConfig.of(HEARTBEAT_INTERVAL, Duration.ofSeconds(20), Duration.ofSeconds(60),
                        minClusterSize, null), scheduler);
        manager = new ReplicationManager(transport, coordinator,
                ReplicationConfig.builder(1).strictConsistency(false).leaderLocalApply(false)
                        .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                        .operationTimeout(Duration.ofSeconds(5))
                        .affinityHandbackMode(true)
                        .handoverRequestTimeout(Duration.ofSeconds(20))
                        .handoverSnapshotTimeout(Duration.ofSeconds(20))
                        .handoverMaxDuration(Duration.ofSeconds(30))
                        .handoverCooldown(COOLDOWN)
                        .dataDirectory(directory).build());
        handlers.forEach(manager::registerHandler);
        manager.start();
        coordinator.start();
    }

    private void awaitRequest() throws Exception {
        await(() -> !sent(MessageType.HANDBACK_REQUEST).isEmpty(), "o candidato deve pedir a devolução");
    }

    private void requestAndGrant() throws Exception {
        awaitRequest();
        grant();
    }

    private void grant() {
        transport.deliver(grantMessage(interimEpoch, interimFrontiers));
    }

    private static ClusterMessage grantMessage(long epoch, Map<String, Long> frozenByTopic) {
        long total = frozenByTopic.values().stream().mapToLong(Long::longValue).sum();
        return ClusterMessage.request(MessageType.HANDBACK_GRANT, "handback", INTERIM.nodeId(), PREFERRED.nodeId(),
                new HandbackGrantPayload(CATALOG, total, epoch, frozenByTopic));
    }

    /**
     * Serve a cópia do tópico até ela ser instalada. Responde a cada pedido novo: o de uma tentativa desfeita já não
     * vale, e o nó pede outra vez. Não envia heartbeats, para não disputar com os do gancho de {@link HookedHandler}.
     */
    private void serve(String topic, long label) throws Exception {
        int installed = handlers.get(topic).commits;
        long limit = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (handlers.get(topic).commits == installed) {
            assertTrue(System.nanoTime() < limit, "a cópia de " + topic + " deve ser pedida e instalada");
            answerNewRequest(topic, label);
            Thread.sleep(20);
        }
    }

    private void answerNewRequest(String topic, long label) {
        List<ClusterMessage> requests = syncRequests(topic);
        if (requests.size() > servedRequests.getOrDefault(topic, 0)) {
            servedRequests.put(topic, requests.size());
            respond(requests.get(requests.size() - 1), label);
        }
    }

    private void respond(ClusterMessage request, long label) {
        respond(request, 0, false, label);
    }

    private void respond(ClusterMessage request, int chunk, boolean hasMore, long label) {
        transport.deliver(new ClusterMessage(null, request.messageId(), MessageType.SYNC_RESPONSE,
                request.qualifier(), INTERIM.nodeId(), request.source(), new SyncResponsePayload(
                        request.payload(SyncRequestPayload.class).topic(), label, chunk, hasMore, new byte[0]), 5));
    }

    /** Se há uma cópia do tópico em curso. */
    private boolean copying(String topic) throws ReflectiveOperationException {
        Field installs = ReplicationManager.class.getDeclaredField("snapshotInstalls");
        installs.setAccessible(true);
        return ((Map<?, ?>) installs.get(manager)).containsKey(topic);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private List<ClusterMessage> syncRequests(String topic) {
        return sent(MessageType.SYNC_REQUEST).stream()
                .filter(m -> m.payload(SyncRequestPayload.class).topic().equals(topic)).toList();
    }

    private List<ClusterMessage> sent(MessageType type) {
        return transport.sentOfType(type);
    }

    /** Marca do último heartbeat enviado pelo nó sob teste. */
    private long advertisedWatermark() {
        List<ClusterMessage> heartbeats = sent(MessageType.HEARTBEAT);
        return heartbeats.get(heartbeats.size() - 1).payload(HeartbeatPayload.class).leaderHighWatermark();
    }

    private void interimHeartbeat(boolean leader) {
        deliverInterimHeartbeat(leader, interimEpoch);
    }

    private void deliverInterimHeartbeat(boolean leader, long epoch) {
        long total = interimFrontiers.values().stream().mapToLong(Long::longValue).sum();
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", INTERIM.nodeId(), null, bootstrapping
                ? HeartbeatPayload.now(-1L, epoch, leader) : HeartbeatPayload.now(total, epoch, leader, interimFrontiers)));
    }

    private void peerHeartbeat(NodeInfo peer, boolean leader, long watermark, long epoch) {
        transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", peer.nodeId(), null,
                HeartbeatPayload.now(watermark, epoch, leader)));
    }

    private List<String> expiredWarnings() {
        return warnings.stream().filter(w -> w.contains(ReplicationManager.HANDBACK_GRANT_EXPIRED_MARKER)).toList();
    }

    /** O aviso traz o motivo, a época concedida e a atual, e diz o que acontece depois. */
    private void assertExpired(String reason) {
        List<String> expired = expiredWarnings();
        assertEquals(1, expired.size(), "um aviso por GRANT vencido: " + expired);
        String warning = expired.get(0);
        assertTrue(warning.contains(reason), "motivo: " + warning);
        assertTrue(warning.contains("grantedEpoch=" + EPOCH + " "), "época da concessão: " + warning);
        assertTrue(warning.matches("(?s).*currentEpoch=\\d+ .*"), "época atual: " + warning);
        assertTrue(warning.contains("the handback was undone") && warning.contains("requested again"),
                "o que acontece depois: " + warning);
        assertEquals(INTERIM.nodeId(), sent(MessageType.HANDBACK_ABORT).get(0).destination());
    }

    private void assertFollowerWithoutCutover() {
        assertTrue(sent(MessageType.HANDBACK_COMPLETE).isEmpty(), "nenhum COMPLETE com GRANT vencido");
        assertFalse(coordinator.isLeader(), "o candidato fica seguidor");
        assertFalse(manager.isHandbackInProgress(), "a tentativa foi encerrada");
    }

    private void assertConcludedInFirstAttempt() throws Exception {
        await(() -> !sent(MessageType.HANDBACK_COMPLETE).isEmpty(), "a devolução deve concluir");
        assertTrue(coordinator.isLeader());
        assertEquals(1, sent(MessageType.HANDBACK_REQUEST).size(), "na mesma tentativa");
        assertTrue(sent(MessageType.HANDBACK_ABORT).isEmpty());
        assertEquals(List.of(), expiredWarnings());
    }

    private long reanchorLines() {
        return infos.stream().filter(line -> line.contains("demoted incumbent re-anchored")).count();
    }

    private void assertNoReanchor() {
        assertEquals(0L, reanchorLines(), "adotar o candidato não é o candidato ter assumido");
    }

    private void assertFrozenFrontiers() {
        FROZEN.forEach((topic, frontier) -> assertEquals(frontier, manager.appliedFrontiers().frontier(topic), topic));
    }

    /** Espera a condição; no lado do candidato, o interino continua anunciando o próprio estado. */
    private void await(BooleanSupplier condition, String message) throws InterruptedException {
        long limit = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < limit) {
            if (transport.local().equals(PREFERRED)) {
                interimHeartbeat(true);
            }
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        fail(message);
    }

    /** Aceita qualquer cópia e conta as confirmadas; cada ação opcional roda uma vez, no bloco ou dentro do corte. */
    private static final class HookedHandler implements ReplicationHandler {
        private volatile Runnable onInstall;
        private volatile Runnable onCommitted;
        private volatile int commits;
        private volatile int resets;

        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public Object getSnapshot() {
            return new byte[] {1};
        }

        @Override
        public void resetState() {
            resets++;
        }

        @Override
        public void installSnapshot(Object snapshot) {
            Runnable action = onInstall;
            onInstall = null;
            if (action != null) {
                action.run();
            }
        }

        @Override
        public void onSnapshotCommitted() {
            Runnable action = onCommitted;
            onCommitted = null;
            if (action != null) {
                action.run();
            }
            commits++;
        }
    }
}
