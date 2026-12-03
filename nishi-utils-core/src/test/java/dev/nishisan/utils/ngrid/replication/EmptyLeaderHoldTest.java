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
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.RelayStreamFetchPayload;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.ListHandler;
import dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frames;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.frontier;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.payloads;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.status;
import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.syncRequests;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0 (F7): um líder com fronteira 0 no tópico (8.15, ou 8.16 sem a semente) responde a busca de um
 * seguidor que tem o tópico com {@code needSnapshot} e {@code leaderHighWatermark == 0}. O seguidor fica em
 * "hold": não pede {@code SYNC_REQUEST} (o snapshot só poderia ter rótulo 0, que não se instala sobre tópico
 * local), não arma bootstrap, espaça as buscas pelo backoff de recusa e loga o marcador com limite de taxa.
 */
class EmptyLeaderHoldTest {

    private static final String TOPIC = "map:catalog";
    private static final NodeId LOCAL = NodeId.of("aaa-follower");
    private static final NodeId LEADER = NodeId.of("zzz-leader");
    private static final NodeId LEADER2 = NodeId.of("yyy-leader");
    private static final long LEADER_EPOCH = 7L;
    private static final String HOLD_MARKER = "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader=" + LEADER
            + " local=8 action=hold reason=needSnapshot";

    private Path tempDir;
    private ScheduledExecutorService scheduler;
    private long savedCooldown;
    private long savedFaMin;
    private long savedFaCooldown;

    @BeforeEach
    void setUp() throws Exception {
        tempDir = Files.createTempDirectory("empty-leader-hold");
        scheduler = Executors.newScheduledThreadPool(3);
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        savedFaMin = ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS;
        savedFaCooldown = ReplicationManager.FOLLOWER_AHEAD_COOLDOWN_MS;
        // Cooldown curto: se houvesse laço de SYNC, ele apareceria várias vezes na janela do teste.
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
    }

    @AfterEach
    void tearDown() {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS = savedFaMin;
        ReplicationManager.FOLLOWER_AHEAD_COOLDOWN_MS = savedFaCooldown;
        scheduler.shutdownNow();
    }

    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void needSnapshotDeLider815ComFronteiraZeroNaoGeraLacoDeSync() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            int fetchesBefore = f.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size();
            ScheduledFuture<?> leader = f.startEmptyLeader();
            try {
                Thread.sleep(30_000);
            } finally {
                leader.cancel(true);
            }
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum SYNC_REQUEST em 30 s contra o líder vazio");
            assertTrue(f.answered.get() > 0, "o líder vazio respondeu às buscas");
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap(), "o hold não arma bootstrap");
            assertEquals(0, f.handler.resets.get(), "o tópico local não é resetado");
            assertEquals(8L, frontier(f.manager, TOPIC), "a fronteira local fica");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries, "o conteúdo local fica");
            assertTrue(f.manager.isLeadershipEligible(), "em hold o nó segue elegível e anunciando");
            int fetches = f.transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size() - fetchesBefore;
            // Sem backoff o laço de busca rodaria a cada 50 ms (~600 em 30 s); com ele, cerca de 1 por segundo.
            assertTrue(fetches > 0 && fetches <= 100, "buscas espaçadas pelo backoff de recusa: " + fetches);
            assertTrue(log.contains(Level.SEVERE, HOLD_MARKER), "o hold loga o marcador");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void marcadorELimitadoPorTaxa() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            ScheduledFuture<?> leader = f.startEmptyLeader();
            try {
                awaitCondition(() -> f.answered.get() >= 4, 15_000, "o líder vazio deve responder várias buscas");
            } finally {
                leader.cancel(true);
            }
            assertEquals(1, log.count(Level.SEVERE, HOLD_MARKER),
                    "várias respostas em menos de 10 s geram um marcador só");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderOciosoDeFronteiraZeroNaoArmaODetector() throws Exception {
        // Detector do seguidor no modo mais sensível: sem o hold, armaria logo e de novo a cada segundo.
        ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS = 0L;
        ReplicationManager.FOLLOWER_AHEAD_COOLDOWN_MS = 1_000L;
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            ScheduledFuture<?> leader = f.startLeader(false);
            int ineligible = 0;
            try {
                long end = System.currentTimeMillis() + 12_000L;
                while (System.currentTimeMillis() < end) {
                    if (!f.manager.isLeadershipEligible()) {
                        ineligible++;
                    }
                    Thread.sleep(100);
                }
            } finally {
                leader.cancel(true);
            }
            assertTrue(f.answered.get() > 0, "o líder ocioso respondeu às buscas");
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum SYNC_REQUEST contra o líder ocioso");
            assertEquals(0, log.countAny("NGRID_FOLLOWER_AHEAD_OF_LEADER"), "o detector não arma");
            assertEquals(0, log.countAny("action=keep-local"));
            assertEquals(0, ineligible, "o nó nunca fica inelegível");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
            assertTrue(log.contains(Level.WARNING, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader=" + LEADER
                    + " local=8 action=hold reason=idleLeader"), "o hold do líder ocioso loga o marcador, em WARNING");
        }
    }

    /**
     * Regressão permanente (sonda P1 do Refuter, I-R8b'): em hold, o líder passa a produzir em T. k = cursor + 4
     * chega com quadros, k = cursor como lote vazio com hwm = k, k = 1 como {@code needSnapshot}. Hold divergente:
     * nada entra, nada se instala, nenhum SYNC.
     */
    @ParameterizedTest
    @ValueSource(longs = {12L, 8L, 1L})
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderDeFronteiraZeroQueProduzNaoMisturaLinhagens(long k) throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            AtomicLong leaderHwm = new AtomicLong(0L);
            ScheduledFuture<?> leader = f.startProducingLeader(leaderHwm, new ArrayList<>());
            try {
                awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o seguidor entra em hold");
                leaderHwm.set(k);
                awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader="
                        + LEADER + " local=8 action=hold-diverged leaderHwm=" + k), 10_000,
                        "a produção do líder marcado vira hold divergente");
                Thread.sleep(1_500);
            } finally {
                leader.cancel(true);
            }
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC), "nenhum quadro do líder vazio entra");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries, "o conteúdo local fica");
            assertEquals(0, f.handler.resets.get(), "nada se instala");
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum SYNC_REQUEST");
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap(), "nenhum bootstrap armado");
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC), "a marca fica");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void holdDivergenteMantemONoElegivelEAnunciando() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            AtomicLong leaderHwm = new AtomicLong(0L);
            ScheduledFuture<?> leader = f.startProducingLeader(leaderHwm, new ArrayList<>());
            try {
                awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o seguidor entra em hold");
                leaderHwm.set(12L);
                awaitCondition(() -> log.contains(Level.SEVERE, "action=hold-diverged"), 10_000, "hold divergente");
                assertTrue(f.manager.isLeadershipEligible(), "em hold divergente o nó segue elegível");
                assertEquals(8L, f.manager.getAdvertisedHighWatermark(), "e anunciando a própria fronteira");
            } finally {
                leader.cancel(true);
            }
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void holdDivergenteEspacaAsBuscasPeloCooldown() throws Exception {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 500L;
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            AtomicLong leaderHwm = new AtomicLong(0L);
            List<Long> fetchTimes = new java.util.concurrent.CopyOnWriteArrayList<>();
            ScheduledFuture<?> leader = f.startProducingLeader(leaderHwm, fetchTimes);
            try {
                awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o seguidor entra em hold");
                leaderHwm.set(12L);
                awaitCondition(() -> log.contains(Level.SEVERE, "action=hold-diverged"), 10_000, "hold divergente");
                fetchTimes.clear();
                Thread.sleep(5_000);
            } finally {
                leader.cancel(true);
            }
            List<Long> times = new ArrayList<>(fetchTimes);
            // O líder responde toda busca com quadros: sem o espaçamento seria uma busca a cada poll (50 ms).
            assertTrue(times.size() >= 6 && times.size() <= 12, "uma busca por cooldown (500 ms): " + times.size());
            for (int i = 1; i < times.size(); i++) {
                assertTrue(times.get(i) - times.get(i - 1) >= 400L,
                        "intervalo entre buscas abaixo do cooldown: " + (times.get(i) - times.get(i - 1)) + " ms");
            }
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderOciosoLogaUmaVezEmWarningSemSevereRepetido() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            ScheduledFuture<?> leader = f.startLeader(false);
            try {
                // Mais que dois intervalos do limite de taxa (10 s) do marcador SEVERE.
                Thread.sleep(22_000);
            } finally {
                leader.cancel(true);
            }
            assertTrue(f.answered.get() > 3, "o líder ocioso respondeu várias buscas");
            assertEquals(1, log.count(Level.WARNING, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader=" + LEADER
                    + " local=8 action=hold reason=idleLeader"), "uma linha só, quando a marca nasce");
            assertEquals(0, log.count(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC"), "o ocioso não loga em SEVERE");
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void needSnapshotDepoisDoOciosoPassaASevere() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, false);
            awaitCondition(() -> log.contains(Level.WARNING, "action=hold reason=idleLeader"), 10_000,
                    "o ocioso loga em WARNING");
            // needSnapshot com hwm 0: o líder serve T vazio e já produziu no mandato (prova certa).
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> log.contains(Level.SEVERE, "NGRID_LEADER_MISSING_TOPIC topic=" + TOPIC + " leader="
                    + LEADER + " local=8 action=hold reason=needSnapshot"), 10_000, "o needSnapshot loga em SEVERE");
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void topicoQueOLiderNaoServeNuncaArmaBootstrap() throws Exception {
        // Líder que não serve T (sem handler): só lotes vazios com hwm 0. Detector no modo sensível.
        ReplicationManager.FOLLOWER_AHEAD_MIN_DURATION_MS = 500L;
        ReplicationManager.FOLLOWER_AHEAD_COOLDOWN_MS = 1_000L;
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            ScheduledFuture<?> leader = f.startLeader(false);
            int ineligible = 0;
            try {
                long end = System.currentTimeMillis() + 4_000L;
                while (System.currentTimeMillis() < end) {
                    if (!f.manager.isLeadershipEligible()) {
                        ineligible++;
                    }
                    Thread.sleep(50);
                }
            } finally {
                leader.cancel(true);
            }
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap(), "o detector não arma o bootstrap");
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum SYNC_REQUEST, que nunca seria respondido");
            assertEquals(0, log.countAny("NGRID_FOLLOWER_AHEAD_OF_LEADER"));
            assertEquals(0, ineligible, "o nó segue elegível");
            assertEquals(8L, f.manager.getAdvertisedHighWatermark(), "e anunciando a própria fronteira");
            assertTrue(f.manager.getTopicHoldStatuses().get(TOPIC).ambiguous(),
                    "o hold só de lote ocioso fica exposto como ambíguo");
        }
    }

    /** Documenta a decisão do adendo r3.2: o líder que abre o mapa depois, do zero, e produz não mistura linhagens. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderQueAbreOMapaDepoisEProduzFicaEmHoldDivergente() throws Exception {
        try (LogCapture log = LogCapture.attach(); Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, false);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o lote ocioso põe a marca");
            // O líder abre o mapa do zero e produz: a linhagem dele em T não contém os dados do seguidor.
            f.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH, LEADER, 9, 12, "d-"), 12L, false);
            awaitCondition(() -> log.contains(Level.SEVERE, "action=hold-diverged leaderHwm=12"), 10_000,
                    "a produção do líder marcado vira hold divergente");
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC), "nada é ingerido");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
            assertEquals(0, syncRequests(f.transport, TOPIC));
        }
    }

    /**
     * Mata o mutante N4b (sem o reteste da marca sob o lock de ingestão): um lote com quadros é classificado antes
     * de a marca existir e só toma o lock depois que outro lote a põe. Intercalação fixa pelo gancho de teste.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void loteClassificadoAntesDaMarcaNaoIngereDepoisDela() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            java.util.concurrent.atomic.AtomicBoolean fired = new java.util.concurrent.atomic.AtomicBoolean();
            ReplicationManager.BEFORE_RELAY_INGEST_LOCK_FOR_TEST = () -> {
                if (fired.compareAndSet(false, true)) {
                    f.deliver(LEADER, 9L, List.of(), 0L, true); // põe a marca entre a classificação e o lock
                }
            };
            try {
                f.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH, LEADER, 9, 12, "d-"), 12L, false);
            } finally {
                ReplicationManager.BEFORE_RELAY_INGEST_LOCK_FOR_TEST = null;
            }
            assertTrue(fired.get(), "o gancho rodou");
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC), "a marca foi posta no meio");
            Thread.sleep(500);
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC), "o lote atrasado não ingere depois da marca");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
        }
    }

    /**
     * Mata o mutante X3 (sem o reteste da marca em followerAheadSignaledByLeader): um needSnapshot de seguidor à
     * frente é classificado antes de a marca existir, e ela é posta antes de o sinal ser tratado.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void needSnapshotClassificadoAntesDaMarcaNaoArmaOBootstrap() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            java.util.concurrent.atomic.AtomicBoolean fired = new java.util.concurrent.atomic.AtomicBoolean();
            ReplicationManager.BEFORE_FOLLOWER_AHEAD_SIGNAL_FOR_TEST = () -> {
                if (fired.compareAndSet(false, true)) {
                    f.deliver(LEADER, 9L, List.of(), 0L, true); // põe a marca entre a classificação e o sinal
                }
            };
            try {
                f.deliver(LEADER, 9L, List.of(), 4L, true); // seguidor à frente: from - 1 = 8 > hwm 4
            } finally {
                ReplicationManager.BEFORE_FOLLOWER_AHEAD_SIGNAL_FOR_TEST = null;
            }
            assertTrue(fired.get(), "o gancho rodou");
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC), "a marca foi posta no meio");
            Thread.sleep(500);
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap(), "o bootstrap do líder marcado não é armado");
            assertEquals(0, syncRequests(f.transport, TOPIC), "nenhum snapshot é pedido ao líder marcado");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
        }
    }

    /** Mata o mutante N6 (o cutover não limpa a marca): instalado o snapshot do líder, o stream dele volta a entrar. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void instalacaoDoSnapshotTiraAMarca() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "a marca");
            // Um bootstrap armado por outro caminho instala o snapshot do líder (rótulo 4).
            f.manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.FOLLOWER_AHEAD);
            TopicHoldTestSupport.serveSyncRequest(f.transport, LEADER, TOPIC, 1, 4L, payloads(1, 4, "d-"));
            // A cadeia de sync só termina depois de tirar o tópico do bootstrap: espera as duas coisas.
            awaitCondition(() -> !status(f.manager, TOPIC).relayPendingBootstrap() && !status(f.manager, TOPIC).syncing(),
                    10_000, "o snapshot instala e a cadeia de sync termina");
            assertFalse(f.manager.hasEmptyLeaderHold(TOPIC), "o cutover tira a marca do tópico instalado");
            f.deliver(LEADER, 5L, frames(TOPIC, LEADER_EPOCH, LEADER, 5, 6, "d-"), 6L, false);
            awaitCondition(() -> frontier(f.manager, TOPIC) == 6L, 10_000, "o stream do líder volta a entrar");
            assertEquals(payloads(1, 6, "d-"), f.handler.entries);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void holdDivergenteNaoPerdeNadaEExpoeOEstado() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            assertTrue(f.manager.getTopicHoldStatuses().isEmpty(), "sem hold, nada exposto");
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "a marca");
            ReplicationManager.TopicHoldStatus held = f.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(ReplicationManager.TopicHoldState.HELD, held.state());
            assertEquals(LEADER.value(), held.leaderId());
            assertEquals(8L, held.localAtMark());
            assertEquals(0L, held.leaderHighWatermark());
            assertFalse(held.blocksHandback(), "a marca de stream não bloqueia o handback");

            f.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH, LEADER, 9, 12, "d-"), 12L, false);
            awaitCondition(() -> f.manager.getTopicHoldStatuses().get(TOPIC).state()
                    == ReplicationManager.TopicHoldState.DIVERGED, 10_000, "o estado passa a divergente");
            ReplicationManager.TopicHoldStatus diverged = f.manager.getTopicHoldStatuses().get(TOPIC);
            assertEquals(12L, diverged.leaderHighWatermark());
            assertEquals(8L, diverged.localAtMark());
            assertEquals(8L, diverged.localPosition());
            assertTrue(diverged.sinceMs() >= held.sinceMs(), "o divergente conta desde a primeira produção vista");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries, "nada se perde");
            assertEquals(0, f.handler.resets.get());
            assertEquals(8L, frontier(f.manager, TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void marcaSobreviveAoReStampDoMesmoLider() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o hold põe a marca");

            // Mesmo líder, época nova (re-stamp): a linhagem é a mesma e a marca fica.
            f.transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(4L, LEADER_EPOCH + 1L, true, Map.of("map:other", 3L))));
            Thread.sleep(200);
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC), "o re-stamp não tira a marca");
            f.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH + 1L, LEADER, 9, 12, "d-"), 12L, false);
            Thread.sleep(500);
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC), "nenhum quadro do líder marcado entra");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC));
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void marcaSaiNaTrocaDeLider() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o hold põe a marca");

            // Um líder novo, que tem T, assume: a marca do anterior não vale para ele.
            awaitCondition(() -> {
                f.transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER2, null,
                        HeartbeatPayload.now(10L, LEADER_EPOCH + 10L, true, Map.of(TOPIC, 10L))));
                return LEADER2.equals(f.coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o seguidor deve adotar o líder novo");
            assertFalse(f.manager.hasEmptyLeaderHold(TOPIC), "a troca de líder tira a marca");
            f.deliver(LEADER2, 9L, frames(TOPIC, LEADER_EPOCH, LEADER2, 9, 10, "t-"), 10L, false);
            awaitCondition(() -> frontier(f.manager, TOPIC) == 10L, 10_000, "os quadros do líder novo entram");
            assertEquals(payloads(1, 10, "t-"), f.handler.entries);
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void liderDrenandoNaoDecide() throws Exception {
        try (Follower f = new Follower()) {
            f.adoptLeaderAndApply();
            f.deliver(LEADER, 9L, List.of(), 0L, true);
            awaitCondition(() -> f.manager.hasEmptyLeaderHold(TOPIC), 10_000, "o hold põe a marca");

            // Líder drenando (hwm -1): não decide, não ingere, a marca fica.
            f.deliver(LEADER, 9L, List.of(), -1L, false);
            f.deliver(LEADER, 9L, frames(TOPIC, LEADER_EPOCH, LEADER, 9, 11, "d-"), -1L, false);
            Thread.sleep(500);
            assertTrue(f.manager.hasEmptyLeaderHold(TOPIC), "drenando, a marca fica");
            assertEquals(8L, f.manager.getRelayStreamCursor(TOPIC), "nada entra do líder drenando");
            assertEquals(payloads(1, 8, "t-"), f.handler.entries);
            assertEquals(0, syncRequests(f.transport, TOPIC));
            assertFalse(status(f.manager, TOPIC).relayPendingBootstrap());
        }
    }

    /** Seguidor com o tópico aplicado (1..8), diante de um líder sem o tópico. */
    private final class Follower implements AutoCloseable {
        final ScriptedTransport transport;
        final ClusterCoordinator coordinator;
        final ReplicationManager manager;
        final ListHandler handler = new ListHandler();
        final AtomicInteger answered = new AtomicInteger();
        private final AtomicInteger servedFetches = new AtomicInteger();
        private final AtomicInteger servedSyncs = new AtomicInteger();

        Follower() {
            transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1),
                    List.of(new NodeInfo(LEADER, "127.0.0.1", 2), new NodeInfo(LEADER2, "127.0.0.1", 3, Set.of(), 10)));
            coordinator = new ClusterCoordinator(transport,
                    ClusterCoordinatorConfig.of(Duration.ofMillis(100), Duration.ofSeconds(60),
                            Duration.ofSeconds(60), 2, null),
                    scheduler);
            manager = new ReplicationManager(transport, coordinator,
                    ReplicationConfig.builder(1)
                            .strictConsistency(false)
                            .leaderLocalApply(false)
                            .followerIngestMode(FollowerIngestMode.RELAY_STREAM)
                            .operationTimeout(Duration.ofSeconds(5))
                            .dataDirectory(tempDir)
                            .build());
            manager.registerHandler(TOPIC, handler);
            manager.start();
            coordinator.start();
        }

        void adoptLeaderAndApply() throws InterruptedException {
            awaitCondition(() -> {
                transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                        HeartbeatPayload.now(8L, LEADER_EPOCH, true, Map.of(TOPIC, 8L))));
                return LEADER.equals(coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null));
            }, 10_000, "o seguidor deve adotar o líder");
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, 1L, frames(TOPIC, LEADER_EPOCH, LEADER, 1, 8, "t-"), 8L, 1L,
                            false)));
            awaitCondition(() -> frontier(manager, TOPIC) == 8L, 10_000, "o seguidor deve aplicar 1..8");
            servedFetches.set(transport.sentOfType(MessageType.RELAY_STREAM_FETCH).size());
        }

        /**
         * Responde como um líder que começou sem T e depois produz nele até {@code hwm}: busca com {@code from <= hwm}
         * recebe quadros {@code d-from..d-hwm}; acima, lote vazio, com {@code needSnapshot} quando {@code from - 1 >
         * hwm} (o líder já produziu em outro tópico). Anota o instante de cada busca vista.
         */
        ScheduledFuture<?> startProducingLeader(AtomicLong hwm, List<Long> fetchTimes) {
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(3L, LEADER_EPOCH, true, Map.of("map:other", 3L))));
            return scheduler.scheduleWithFixedDelay(() -> {
                List<ClusterMessage> fetches = transport.sentOfType(MessageType.RELAY_STREAM_FETCH);
                for (int i = servedFetches.get(); i < fetches.size(); i++) {
                    fetchTimes.add(System.currentTimeMillis());
                    RelayStreamFetchPayload fetch = fetches.get(i).payload(RelayStreamFetchPayload.class);
                    long from = Math.max(1L, fetch.fromSequence());
                    long h = hwm.get();
                    RelayStreamBatchPayload batch = from <= h
                            ? new RelayStreamBatchPayload(fetch.topic(), from,
                            frames(fetch.topic(), LEADER_EPOCH + 1L, LEADER, (int) from, (int) h, "d-"), h, 1L, false)
                            : new RelayStreamBatchPayload(fetch.topic(), from, List.of(), h, h > 0 ? 1L : -1L,
                            from - 1L > h);
                    transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                            batch));
                    answered.incrementAndGet();
                }
                servedFetches.set(fetches.size());
            }, 0, 20, TimeUnit.MILLISECONDS);
        }

        /** Entrega um lote de stream de {@code from} para T, como se viesse de {@code leader}. */
        void deliver(NodeId leader, long from, List<byte[]> frames, long hwm, boolean needSnapshot) {
            transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", leader, LOCAL,
                    new RelayStreamBatchPayload(TOPIC, from, frames, hwm, hwm > 0 ? 1L : -1L, needSnapshot)));
        }

        /**
         * Passa a responder como o líder 8.15 sem o tópico (fronteira 0, op-log vazio, já produziu em outro
         * tópico): toda busca com {@code from - 1 > 0} recebe {@code needSnapshot} com {@code hwm = 0}, e todo
         * {@code SYNC_REQUEST} recebe um snapshot de rótulo 0.
         */
        ScheduledFuture<?> startEmptyLeader() {
            return startLeader(true);
        }

        /**
         * Responde como um líder sem o tópico; {@code needSnapshotWhenAhead} = o líder já produziu em outro
         * tópico e acusa o seguidor à frente; senão é um líder ocioso, que só devolve lotes vazios com hwm 0.
         */
        ScheduledFuture<?> startLeader(boolean needSnapshotWhenAhead) {
            // Um heartbeat com outro tópico mantém o vetor anunciado: o líder é 8.8.0+ para o seguidor.
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", LEADER, null,
                    HeartbeatPayload.now(3L, LEADER_EPOCH, true, Map.of("map:other", 3L))));
            return scheduler.scheduleWithFixedDelay(() -> {
                List<ClusterMessage> fetches = transport.sentOfType(MessageType.RELAY_STREAM_FETCH);
                for (int i = servedFetches.get(); i < fetches.size(); i++) {
                    RelayStreamFetchPayload fetch = fetches.get(i).payload(RelayStreamFetchPayload.class);
                    long from = Math.max(1L, fetch.fromSequence());
                    boolean ahead = needSnapshotWhenAhead && from - 1L > 0L;
                    transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                            new RelayStreamBatchPayload(fetch.topic(), from, List.of(), 0L, -1L, ahead)));
                    answered.incrementAndGet();
                }
                servedFetches.set(fetches.size());
                List<ClusterMessage> syncs = transport.sentOfType(MessageType.SYNC_REQUEST);
                for (int i = servedSyncs.get(); i < syncs.size(); i++) {
                    ClusterMessage request = syncs.get(i);
                    SyncRequestPayload sync = request.payload(SyncRequestPayload.class);
                    transport.deliver(new ClusterMessage(null, request.messageId(), MessageType.SYNC_RESPONSE,
                            request.qualifier(), LEADER, LOCAL, new SyncResponsePayload(sync.topic(), 0L, List.of()),
                            5));
                }
                servedSyncs.set(syncs.size());
            }, 0, 20, TimeUnit.MILLISECONDS);
        }

        @Override
        public void close() {
            try {
                manager.close();
            } catch (Exception ignored) {
                // teardown best-effort
            }
            try {
                coordinator.close();
            } catch (Exception ignored) {
                // teardown best-effort
            }
        }
    }
}
