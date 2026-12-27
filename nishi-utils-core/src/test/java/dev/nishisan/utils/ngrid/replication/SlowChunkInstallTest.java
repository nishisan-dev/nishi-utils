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
import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.common.RelayStreamBatchPayload;
import dev.nishisan.utils.ngrid.common.SyncRequestPayload;
import dev.nishisan.utils.ngrid.common.SyncResponsePayload;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Level;

import static dev.nishisan.utils.ngrid.replication.TopicHoldTestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 8.16.0: bloco de snapshot que leva mais para gravar do que o prazo do vigia de sync parado (fila com fsync por item
 * num disco lento). O vigia abandonava a cadeia com o bloco ainda em gravação, o bloco seguinte não era pedido e a
 * cópia recomeçava do zero para sempre. Um bloco em mãos não é uma resposta perdida: o vigia só avisa, e o prazo dele
 * conta entre blocos.
 *
 * <p>O líder responde ao pedido de bloco dentro do próprio {@code send}, a resposta mais rápida possível: o bloco
 * seguinte chega antes de a tarefa do anterior terminar.
 */
class SlowChunkInstallTest {

    private static final String TOPIC = "queue:orders";
    private static final NodeId LOCAL = NodeId.of("aaa-local");
    private static final NodeId LEADER = NodeId.of("yyy-leader");
    private static final NodeId OTHER = NodeId.of("zzz-other");
    /** Prazo do vigia nos testes; ele roda a cada segundo. */
    private static final long G_MS = 1_500L;
    /** Duração de um bloco lento: o prazo, mais uma volta do vigia, com folga. */
    private static final long SLOW_MS = 3_500L;
    /** Tempo em que o vigia certamente passou depois do prazo. */
    private static final long JANITOR_PASSED_MS = G_MS + 1_200L;
    private static final int CHUNKS = 3;
    private static final int REPLICATION_WORKERS = 4;
    private static final String NO_THREAD_LOG = "Cannot schedule snapshot chunk";
    private static final String STUCK_LOG = "stuck without a chunk";
    private static final String SLOW_LOG = "NGRID_SNAPSHOT_CHUNK_SLOW topic=" + TOPIC + " chunk=0 ";

    @TempDir
    Path directory;

    private final SlowHandler handler = new SlowHandler();
    private final List<CountDownLatch> latches = new CopyOnWriteArrayList<>();
    /** Decide a resposta de um pedido de bloco; {@code null} é uma resposta perdida. */
    private volatile LeaderScript script = (leader, request) -> chunkOf(leader, request);
    private volatile NodeId assertingLeader = LEADER;
    private volatile long epoch = 7L;
    private ScheduledExecutorService scheduler;
    private ScriptedTransport transport;
    private ClusterCoordinator coordinator;
    private ReplicationManager manager;
    private TopicHoldTestSupport.LogCapture logs;
    private long savedStuck;
    private long savedAlert;
    private long savedCooldown;

    @BeforeEach
    void setUp() throws Exception {
        savedStuck = ReplicationManager.SYNC_STUCK_TIMEOUT_MS;
        savedAlert = ReplicationManager.SLOW_CHUNK_ALERT_MS;
        savedCooldown = ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS;
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = G_MS;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 200L;
        logs = TopicHoldTestSupport.LogCapture.attach();
        scheduler = Executors.newScheduledThreadPool(3);
        transport = new ScriptedTransport(new NodeInfo(LOCAL, "127.0.0.1", 1, Set.of(), 50),
                List.of(new NodeInfo(LEADER, "127.0.0.1", 2, Set.of(), 100),
                        new NodeInfo(OTHER, "127.0.0.1", 3, Set.of(), 100)));
        Transport answering = answeringTransport();
        coordinator = new ClusterCoordinator(answering, ClusterCoordinatorConfig.of(Duration.ofMillis(100),
                Duration.ofSeconds(60), Duration.ofSeconds(60), 2, null), scheduler);
        manager = new ReplicationManager(answering, coordinator, ReplicationConfig.builder(1)
                .strictConsistency(false).leaderLocalApply(false).affinityHandbackMode(true)
                .handoverCooldown(Duration.ofSeconds(60)).handoverSnapshotTimeout(Duration.ofSeconds(60))
                .dataDirectory(directory).build());
        manager.registerHandler(TOPIC, handler);
        manager.start();
        coordinator.start();
        scheduler.scheduleWithFixedDelay(this::heartbeats, 0, 100, TimeUnit.MILLISECONDS);
        awaitCondition(() -> LEADER.equals(currentLeader()), 10_000, "adota o líder");
    }

    @AfterEach
    void tearDown() throws Exception {
        latches.forEach(CountDownLatch::countDown);
        try {
            manager.close();
            coordinator.close();
        } finally {
            scheduler.shutdownNow();
            logs.close();
            ReplicationManager.SYNC_STUCK_TIMEOUT_MS = savedStuck;
            ReplicationManager.SLOW_CHUNK_ALERT_MS = savedAlert;
            ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = savedCooldown;
        }
    }

    /** O defeito: três blocos, cada um mais lento que o prazo, terminam numa volta só. */
    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void blocoMaisLentoQueOPrazoNaoRecomecaACopia() throws Exception {
        handler.beforeWrite = chunk -> sleep(SLOW_MS);

        needSnapshot(TOPIC);

        awaitCondition(() -> frontier() == 50L || handler.resets.get() > 1, 60_000, "a cópia termina ou recomeça");
        assertEquals(1, handler.resets.get(), "a cópia recomeçou do zero");
        assertEquals(chunksOf(LEADER), handler.entries);
        assertEquals(1, chunkRequests(LEADER, 0));
        assertEquals(0, logs.countAny(STUCK_LOG));
    }

    /**
     * A premissa da correção: abandonar a cadeia com o bloco em gravação não adianta a cópia seguinte. O vigia pode
     * até pedir outra, mas ela espera o mesmo lock de instalação: nada é apagado nem gravado até o bloco terminar.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void abandonarComBlocoEmGravacaoNaoAdiantaACopiaSeguinte() throws Exception {
        Gate gate = holdOnce("yyy-leader-0");
        needSnapshot(TOPIC);
        gate.awaitEntered();

        invoke("abandonSyncChain", new Class<?>[]{String.class}, TOPIC);
        awaitCondition(() -> chunkRequests(LEADER, 0) >= 2, 10_000, "o vigia libera o tópico e outra cópia é pedida");
        Thread.sleep(JANITOR_PASSED_MS);

        assertEquals(1, handler.resets.get(), "a cópia seguinte começou com o bloco antigo ainda em gravação");
        assertEquals(List.of(), handler.entries);
        gate.open();
        awaitCondition(() -> frontier() == 50L, 20_000, "a cópia seguinte conclui");
        assertEquals(2, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** O bloco lento não protege a cadeia da troca de líder: ela morre na hora e a cópia do líder novo conclui. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void trocaDeLiderNoMeioDoBlocoLentoMataACadeiaEANovaConclui() throws Exception {
        Gate gate = holdOnce("yyy-leader-0");
        needSnapshot(TOPIC);
        gate.awaitEntered();

        assertingLeader = OTHER;
        epoch = 8L;
        coordinator.acceptHandbackWinner(OTHER, 8L);
        awaitCondition(() -> !hasChain(), 5_000, "a cadeia do líder antigo morre com o bloco ainda em gravação");
        Thread.sleep(JANITOR_PASSED_MS);
        assertEquals(OTHER, currentLeader());
        assertEquals(1, handler.resets.get());
        gate.open();

        awaitCondition(() -> frontier() == 60L, 20_000, "a cópia do líder novo conclui");
        assertEquals(chunksOf(OTHER), handler.entries);
        assertEquals(2, handler.resets.get());
        assertEquals(0, chunkRequests(LEADER, 1), "a cadeia antiga continuou depois da troca");
        assertEquals(1, chunkRequests(OTHER, 0), "a cadeia nova foi abandonada por atividade da antiga");
    }

    /** O bloco lento não protege a cadeia do aborto da devolução: ela morre na hora e a cópia comum conclui. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void abortoDaDevolucaoNoMeioDoBlocoLentoMataACadeiaEANovaConclui() throws Exception {
        becomeHandbackCandidate();
        Gate gate = holdOnce("yyy-leader-0");
        needSnapshot(TOPIC);
        gate.awaitEntered();

        invoke("clearCandidateHandback", new Class<?>[]{String.class, boolean.class}, "aborto do teste", true);
        assertFalse(hasChain(), "a cadeia da devolução morre com o bloco ainda em gravação");
        Thread.sleep(JANITOR_PASSED_MS);
        assertEquals(1, handler.resets.get());
        gate.open();

        awaitCondition(() -> frontier() == 50L, 20_000, "a cópia comum conclui");
        assertEquals(chunksOf(LEADER), handler.entries);
        assertEquals(2, handler.resets.get());
        assertEquals(2, chunkRequests(LEADER, 0), "a cadeia nova foi abandonada por atividade da antiga");
        assertEquals(1, chunkRequests(LEADER, 1), "a cadeia da devolução continuou depois do aborto");
        assertTrue(transport.sentOfType(MessageType.HANDBACK_COMPLETE).isEmpty());
        assertFalse(coordinator.isLeader());
    }

    /** Resposta perdida entre blocos: o vigia ainda solta a cadeia, contado o prazo do fim do bloco. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void respostaPerdidaDepoisDeBlocoLentoAindaSoltaACadeiaNoPrazo() throws Exception {
        AtomicLong lostAt = loseFirstAnswerOfChunkOne();
        AtomicLong restartedAt = new AtomicLong();
        AtomicInteger passes = new AtomicInteger();
        handler.beforeReset = () -> {
            if (passes.incrementAndGet() == 2) {
                restartedAt.set(System.currentTimeMillis());
            }
        };
        sleepOnce("yyy-leader-0");

        needSnapshot(TOPIC);

        awaitCondition(() -> frontier() == 50L, 30_000, "a cópia recomeça e conclui");
        assertEquals(1, logs.count(Level.WARNING, STUCK_LOG));
        assertEquals(2, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
        long waited = restartedAt.get() - lostAt.get();
        assertTrue(waited >= G_MS - 50L, "o vigia não esperou o prazo depois do fim do bloco: " + waited + " ms");
    }

    /** Falha no meio de um bloco lento: a cadeia é refeita na hora, sem passar pelo vigia. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void falhaNoMeioDoBlocoLentoRefazACadeiaSemOVigia() throws Exception {
        AtomicInteger writes = new AtomicInteger();
        handler.beforeWrite = chunk -> {
            if (chunk.equals("yyy-leader-1") && writes.getAndIncrement() == 0) {
                sleep(SLOW_MS);
                throw new IllegalStateException("gravação interrompida pelo teste");
            }
        };

        needSnapshot(TOPIC);

        awaitCondition(() -> frontier() == 50L, 30_000, "a cópia refeita conclui");
        assertEquals(1, logs.count(Level.SEVERE, "Failed to install snapshot chunk"));
        assertEquals(0, logs.countAny(STUCK_LOG), "o vigia agiu sobre uma cadeia que a falha já refez");
        assertEquals(2, handler.resets.get());
        assertEquals(2, chunkRequests(LEADER, 0));
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** Bloco recebido que espera uma thread livre (as outras filas gravam) também está em mãos, não perdido. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void blocoQueEsperaThreadLivreNaoRecomecaACopia() throws Exception {
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = 2 * G_MS;
        CountDownLatch release = latch();
        CountDownLatch writing = new CountDownLatch(REPLICATION_WORKERS);
        for (int i = 0; i < REPLICATION_WORKERS; i++) {
            SlowHandler busy = new SlowHandler();
            busy.beforeWrite = chunk -> {
                writing.countDown();
                await(release);
            };
            manager.registerHandler("queue:busy-" + i, busy);
        }
        AtomicReference<ClusterMessage> held = new AtomicReference<>();
        script = (leader, request) -> {
            SyncRequestPayload payload = request.payload(SyncRequestPayload.class);
            if (payload.topic().equals(TOPIC) && payload.chunkIndex() == 1) {
                held.set(request);
                return null;
            }
            return chunkOf(leader, request);
        };
        needSnapshot(TOPIC);
        awaitCondition(() -> held.get() != null, 10_000, "o bloco 1 é pedido");
        script = (leader, request) -> chunkOf(leader, request);
        for (int i = 0; i < REPLICATION_WORKERS; i++) {
            needSnapshot("queue:busy-" + i);
        }
        assertTrue(writing.await(10, TimeUnit.SECONDS), "as outras filas ocupam todas as threads");
        answer(held.get(), chunkOf(LEADER, held.get()));

        Thread.sleep(2 * G_MS + 1_200L);
        release.countDown();

        awaitCondition(() -> frontier() == 50L || handler.resets.get() > 1, 20_000, "a cópia termina ou recomeça");
        assertEquals(1, handler.resets.get(), "a cópia recomeçou do zero");
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** Um bloco lento é progresso enquanto grava e quando termina: a instalação que avança não aparece como parada. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void instalacaoComBlocosLentosNaoApareceComoParada() throws Exception {
        handler.beforeWrite = chunk -> sleep(SLOW_MS);
        script = (leader, request) -> {
            if (request.payload(SyncRequestPayload.class).chunkIndex() == 0) {
                return chunkOf(leader, request);
            }
            scheduler.schedule(() -> answer(request, chunkOf(leader, request)), G_MS / 2, TimeUnit.MILLISECONDS);
            return null;
        };

        needSnapshot(TOPIC);

        long deadline = System.currentTimeMillis() + 40_000L;
        while (frontier() != 50L && System.currentTimeMillis() < deadline) {
            assertNull(manager.getTopicHoldStatuses().get(TOPIC), "instalação que avança exposta como parada");
            Thread.sleep(20);
        }
        assertEquals(50L, frontier());
        assertEquals(1, handler.resets.get());
    }

    /** O progresso conta por arme: numa segunda cópia, o primeiro bloco lento volta a ser progresso. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void primeiroBlocoLentoDeOutraCopiaNaoApareceComoParado() throws Exception {
        needSnapshot(TOPIC);
        awaitCondition(() -> frontier() == 50L, 10_000, "a primeira cópia conclui");
        Thread.sleep(2 * ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS);
        sleepOnce("yyy-leader-0");

        needSnapshot(TOPIC);

        long deadline = System.currentTimeMillis() + SLOW_MS + 10_000L;
        while (!(handler.resets.get() == 2 && handler.entries.equals(chunksOf(LEADER)))
                && System.currentTimeMillis() < deadline) {
            assertNull(manager.getTopicHoldStatuses().get(TOPIC), "cópia que avança exposta como parada");
            Thread.sleep(20);
        }
        assertEquals(2, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** Gravação que não termina: o vigia avisa, espaçado, e o tópico aparece como parado, mas a cadeia fica. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void blocoQueNaoTerminaAvisaEVoltaAAparecerSemPerderACadeia() throws Exception {
        long alertMs = 3_000L;
        ReplicationManager.SLOW_CHUNK_ALERT_MS = alertMs;
        Gate gate = holdOnce("yyy-leader-0");
        long start = System.currentTimeMillis();
        needSnapshot(TOPIC);
        gate.awaitEntered();

        awaitCondition(() -> logs.count(Level.WARNING, SLOW_LOG) == 1, 10_000, "o primeiro aviso sai");
        long firstWarning = System.currentTimeMillis();
        assertTrue(firstWarning - start >= G_MS, "aviso antes do prazo do vigia");
        awaitCondition(() -> manager.getTopicHoldStatuses().containsKey(TOPIC), 10_000, "o tópico volta a aparecer");
        assertTrue(System.currentTimeMillis() - start >= alertMs, "bloco em gravação exposto cedo demais");
        assertEquals(ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING,
                manager.getTopicHoldStatuses().get(TOPIC).state());
        awaitCondition(() -> logs.count(Level.WARNING, SLOW_LOG) == 2, 10_000, "o segundo aviso sai");
        long spacing = System.currentTimeMillis() - firstWarning;
        assertTrue(spacing >= alertMs - 200L, "avisos com menos que o espaçamento: " + spacing + " ms");
        gate.open();

        awaitCondition(() -> frontier() == 50L, 10_000, "a cópia continua do ponto em que estava");
        assertEquals(1, handler.resets.get());
        assertTrue(manager.getTopicHoldStatuses().isEmpty());
    }

    /** Bloco já instalado desde o arme, gravado de novo porque a cópia recomeçou: não é progresso, e aparece. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void blocoRegravadoDepoisDeRecomecoNaoContaComoProgresso() throws Exception {
        loseFirstAnswerOfChunkOne();
        Gate gate = new Gate("yyy-leader-0", 2);
        handler.beforeWrite = gate;

        needSnapshot(TOPIC);
        gate.awaitEntered();

        assertEquals(2, handler.resets.get());
        awaitCondition(() -> manager.getTopicHoldStatuses().containsKey(TOPIC), G_MS + 1_000L,
                "o bloco regravado aparece");
        gate.open();
        awaitCondition(() -> frontier() == 50L, 20_000, "a cópia conclui");
    }

    /**
     * Um bloco novo que chega e falha não devolve a vez aos anteriores: a cópia recomeça, e o bloco 0 gravado de novo
     * continua não sendo progresso.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void blocoRegravadoDepoisDeFalhaDoSeguinteNaoContaComoProgresso() throws Exception {
        Gate gate = new Gate("yyy-leader-0", 2);
        AtomicInteger writesOfChunkOne = new AtomicInteger();
        handler.beforeWrite = chunk -> {
            if (chunk.equals("yyy-leader-1") && writesOfChunkOne.getAndIncrement() == 0) {
                throw new IllegalStateException("gravação interrompida pelo teste");
            }
            gate.accept(chunk);
        };

        needSnapshot(TOPIC);
        gate.awaitEntered();

        assertEquals(2, handler.resets.get());
        awaitCondition(() -> manager.getTopicHoldStatuses().containsKey(TOPIC), 2 * G_MS + 1_000L,
                "o bloco regravado aparece");
        gate.open();
        awaitCondition(() -> frontier() == 50L, 20_000, "a cópia conclui");
    }

    /** Bloco que sempre falha, mais rápido que G: a cópia recomeça para sempre e o tópico não some do alerta. */
    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void copiaEmLacoPorBlocoQueSempreFalhaFicaVisivelOTempoTodo() throws Exception {
        assertLoopStaysVisible(1_200L);
    }

    /** O mesmo laço, com o bloco mais lento que G: só a primeira chegada dele conta como progresso. */
    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void copiaEmLacoPorBlocoLentoQueSempreFalhaFicaVisivelOTempoTodo() throws Exception {
        assertLoopStaysVisible(2 * G_MS);
    }

    /**
     * Sem thread nativa para gravar o primeiro bloco: a cadeia é abandonada na hora, e a cópia pedida depois conclui
     * sem esperar o vigia. O nó não fica marcado com uma instalação falha, porque nada foi apagado.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void semThreadParaOPrimeiroBlocoACopiaRecomecaEConclui() throws Exception {
        ClusterMessage request = holdFirstRequestOf(0);

        answerWithoutThreads(request);

        assertFalse(hasChain(), "a cadeia ficou presa sem ninguém para gravar o bloco");
        assertFalse(((Set<?>) field("failedSnapshotInstalls").get(manager)).contains(TOPIC));
        long deadline = System.currentTimeMillis() + 10_000L;
        while (frontier() != 50L && System.currentTimeMillis() < deadline) {
            needSnapshot(TOPIC);
            Thread.sleep(100);
        }
        assertEquals(50L, frontier(), "a cópia não recomeçou");
        assertEquals(0, logs.countAny(STUCK_LOG), "a cópia só recomeçou pelo vigia");
        assertEquals(1, logs.count(Level.SEVERE, NO_THREAD_LOG + " 0 for " + TOPIC), "a falha não foi registrada");
        assertEquals(1, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /**
     * Sem thread nativa no meio da cópia: nem a restauração do tópico pode ser agendada, então o vigia o libera no
     * prazo dele, e a cópia recomeça sozinha e conclui.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void semThreadNoMeioDaCopiaOVigiaLiberaEACopiaConclui() throws Exception {
        ClusterMessage request = holdFirstRequestOf(1);

        answerWithoutThreads(request);

        assertFalse(hasChain(), "a cadeia ficou presa sem ninguém para gravar o bloco");
        awaitCondition(() -> frontier() == 50L, 4 * G_MS + 5_000L, "a cópia recomeça e conclui");
        assertEquals(1, logs.count(Level.SEVERE, NO_THREAD_LOG + " 1 for " + TOPIC), "a falha não foi registrada");
        assertEquals(2, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /**
     * Falta de thread que dura, com o tópico armado: cada pedido abre uma captura no líder, então só o primeiro novo
     * pedido é imediato e os seguintes esperam o intervalo. Quando as threads voltam, a cópia conclui.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void faltaDeThreadQueDuraEspacaOsPedidosAoLider() throws Exception {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 1_000L;
        answerLikeTheTransport();
        AtomicInteger failures = failThreadCreation(Integer.MAX_VALUE);

        manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
        Thread.sleep(3_500L);
        int asked = chunkRequests(LEADER, 0);
        failThreadCreation(0);

        assertTrue(failures.get() >= 3, "a cópia deixou de ser pedida: " + failures.get());
        assertTrue(asked <= 6, "pedidos do bloco 0 em 3,5 s: " + asked);
        awaitCondition(() -> frontier() == 50L, 5_000L, "a cópia conclui quando as threads voltam");
        assertEquals(1, handler.resets.get());
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** Falha isolada: o novo pedido é imediato, e também na próxima cópia, porque a conclusão zera a conta. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void faltaDeThreadIsoladaNaoAtrasaACopia() throws Exception {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 20_000L;
        Set<?> armed = (Set<?>) field("relayPendingBootstrap").get(manager);
        answerLikeTheTransport();
        for (int copy = 1; copy <= 2; copy++) {
            AtomicInteger failures = failThreadCreation(1);
            manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
            awaitCondition(() -> !armed.contains(TOPIC), 5_000L, "a cópia " + copy + " conclui");
            assertEquals(1, failures.get());
            assertEquals(copy, logs.count(Level.SEVERE, NO_THREAD_LOG + " 0 for " + TOPIC),
                    "a cópia " + copy + " não passou pela falha");
            assertEquals(copy, handler.resets.get());
            assertEquals(chunksOf(LEADER), handler.entries);
        }
    }

    /**
     * Enquanto espera o intervalo, o tópico não fica marcado como em sincronização: não há pedido em voo. A cópia é
     * pedida no fim do intervalo, muito antes do prazo do vigia.
     */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void esperaEntrePedidosDeixaOTopicoSoltoENaoDependeDoVigia() throws Exception {
        ReplicationManager.SYNC_STUCK_TIMEOUT_MS = 30_000L;
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 1_500L;
        Set<?> syncing = (Set<?>) field("syncingTopics").get(manager);
        answerLikeTheTransport();
        failThreadCreation(2);
        manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
        awaitCondition(() -> logs.count(Level.SEVERE, NO_THREAD_LOG + " 0 for " + TOPIC) == 2, 5_000L,
                "a segunda falha abre a espera");
        long waitingSince = System.currentTimeMillis();

        // O laço de aplicação marca e solta o tópico a cada volta (~100 ms): conta a maioria das leituras.
        Thread.sleep(300);
        int readings = 0;
        int held = 0;
        while (System.currentTimeMillis() - waitingSince < 900L) {
            readings++;
            if (syncing.contains(TOPIC)) {
                held++;
            }
            Thread.sleep(5);
        }
        assertTrue(held < readings / 2, "tópico preso na espera em " + held + " de " + readings + " leituras");
        assertEquals(2, chunkRequests(LEADER, 0));

        awaitCondition(() -> frontier() == 50L, 6_000L, "a cópia é pedida no fim do intervalo e conclui");
        assertEquals(0, logs.countAny(STUCK_LOG), "a cópia só recomeçou pelo vigia");
        assertEquals(3, chunkRequests(LEADER, 0));
        assertEquals(chunksOf(LEADER), handler.entries);
    }

    /** A espera é de cada tópico: com um esperando, o outro pede a cópia na hora e conclui. */
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void esperaDeUmTopicoNaoSeguraOutro() throws Exception {
        ReplicationManager.SNAPSHOT_REQUEST_COOLDOWN_MS = 20_000L;
        String otherTopic = "queue:other";
        SlowHandler other = new SlowHandler();
        manager.registerHandler(otherTopic, other);
        answerLikeTheTransport();
        failThreadCreation(2);
        manager.armBootstrap(TOPIC, ReplicationManager.BootstrapReason.UNCLEAN);
        awaitCondition(() -> logs.count(Level.SEVERE, NO_THREAD_LOG + " 0 for " + TOPIC) == 2, 5_000L,
                "a segunda falha abre a espera");

        manager.armBootstrap(otherTopic, ReplicationManager.BootstrapReason.UNCLEAN);

        awaitCondition(() -> other.entries.equals(chunksOf(LEADER)), 5_000L, "o outro tópico conclui a cópia");
        assertEquals(1, other.resets.get());
        assertEquals(2, chunkRequests(LEADER, 0), "o primeiro tópico deve continuar esperando");
        assertEquals(0, handler.resets.get());
    }

    // ------------------------------------------------------------------ apoio

    private interface LeaderScript {
        SyncResponsePayload answer(NodeId leader, ClusterMessage request);
    }

    /** Transporte cujo líder responde ao pedido de bloco dentro do {@code send}, conforme {@link #script}. */
    private Transport answeringTransport() {
        return (Transport) Proxy.newProxyInstance(Transport.class.getClassLoader(), new Class<?>[]{Transport.class},
                (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(transport, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (method.getName().equals("send")) {
                        ClusterMessage message = (ClusterMessage) args[0];
                        if (message.type() == MessageType.SYNC_REQUEST) {
                            answer(message, script.answer(message.destination(), message));
                        }
                    }
                    return result;
                });
    }

    private void answer(ClusterMessage request, SyncResponsePayload payload) {
        if (payload != null) {
            transport.deliver(new ClusterMessage(UUID.randomUUID(), request.messageId(), MessageType.SYNC_RESPONSE,
                    request.qualifier(), request.destination(), LOCAL, payload, 5));
        }
    }

    private static SyncResponsePayload chunkOf(NodeId leader, ClusterMessage request) {
        SyncRequestPayload payload = request.payload(SyncRequestPayload.class);
        int chunk = payload.chunkIndex();
        return new SyncResponsePayload(payload.topic(), labelOf(leader), chunk, chunk < CHUNKS - 1,
                List.of(leader.value() + "-" + chunk));
    }

    private static long labelOf(NodeId leader) {
        return leader.equals(OTHER) ? 60L : 50L;
    }

    private static List<String> chunksOf(NodeId leader) {
        List<String> all = new ArrayList<>();
        for (int chunk = 0; chunk < CHUNKS; chunk++) {
            all.add(leader.value() + "-" + chunk);
        }
        return all;
    }

    /** Perde a primeira resposta do bloco 1 e devolve o instante do pedido dela. */
    private AtomicLong loseFirstAnswerOfChunkOne() {
        AtomicLong lostAt = new AtomicLong();
        script = (leader, request) -> request.payload(SyncRequestPayload.class).chunkIndex() == 1
                && lostAt.compareAndSet(0L, System.currentTimeMillis()) ? null : chunkOf(leader, request);
        return lostAt;
    }

    /**
     * O bloco 1 leva {@code blockMs} e falha toda vez. Na primeira chegada ele é progresso; passados G dela e o fim da
     * gravação, toda leitura do status, por vários recomeços, mostra o tópico parado.
     */
    private void assertLoopStaysVisible(long blockMs) throws Exception {
        AtomicLong firstArrival = new AtomicLong();
        AtomicInteger failures = new AtomicInteger();
        handler.beforeWrite = chunk -> {
            if (chunk.equals("yyy-leader-1")) {
                firstArrival.compareAndSet(0L, System.currentTimeMillis());
                sleep(blockMs);
                failures.incrementAndGet();
                throw new IllegalStateException("bloco que sempre falha");
            }
        };

        needSnapshot(TOPIC);
        awaitCondition(() -> firstArrival.get() > 0L, 10_000, "o bloco 1 chega");
        while (failures.get() == 0) {
            boolean shown = manager.getTopicHoldStatuses().containsKey(TOPIC);
            assertTrue(!shown || System.currentTimeMillis() - firstArrival.get() >= blockMs - 50L,
                    "bloco lento que chegou pela primeira vez exposto como parado");
            Thread.sleep(5);
        }
        long visibleFrom = firstArrival.get() + Math.max(G_MS, blockMs) + 300L;
        while (System.currentTimeMillis() < visibleFrom) {
            Thread.sleep(5);
        }

        int readings = 0;
        int hidden = 0;
        while (failures.get() < 5) {
            ReplicationManager.TopicHoldStatus status = manager.getTopicHoldStatuses().get(TOPIC);
            readings++;
            if (status == null || status.state() != ReplicationManager.TopicHoldState.BOOTSTRAP_PENDING) {
                hidden++;
            }
            Thread.sleep(5);
        }
        assertEquals(0, hidden, "leituras sem o tópico parado, de " + readings);
        assertTrue(handler.resets.get() >= 4, "a cópia deve ter recomeçado várias vezes");
    }

    /** Pede a cópia e devolve o primeiro pedido do bloco dado, ainda sem resposta. */
    private ClusterMessage holdFirstRequestOf(int chunk) throws InterruptedException {
        AtomicReference<ClusterMessage> held = new AtomicReference<>();
        script = (leader, request) -> request.payload(SyncRequestPayload.class).chunkIndex() == chunk
                && held.compareAndSet(null, request) ? null : chunkOf(leader, request);
        needSnapshot(TOPIC);
        awaitCondition(() -> held.get() != null, 10_000, "o bloco " + chunk + " é pedido");
        return held.get();
    }

    /** Entrega a resposta com o pool da replicação sem conseguir criar threads. */
    private void answerWithoutThreads(ClusterMessage request) throws ReflectiveOperationException {
        ThreadPoolExecutor pool = (ThreadPoolExecutor) field("executor").get(manager);
        assertTrue(pool.getPoolSize() < REPLICATION_WORKERS, "o pool já criou todas as threads: nada falharia");
        ThreadFactory original = pool.getThreadFactory();
        pool.setThreadFactory(task -> {
            throw new OutOfMemoryError("sem thread nativa (teste)");
        });
        try {
            assertThrows(OutOfMemoryError.class, () -> answer(request, chunkOf(LEADER, request)));
        } finally {
            pool.setThreadFactory(original);
        }
    }

    /** Responde fora do {@code send} e descarta o que o tratamento da resposta lança, como o transporte real. */
    private void answerLikeTheTransport() {
        script = (leader, request) -> {
            scheduler.submit(() -> answer(request, chunkOf(leader, request)));
            return null;
        };
    }

    /** Faz falhar as próximas {@code times} criações de thread do pool da replicação; devolve o contador de falhas. */
    private AtomicInteger failThreadCreation(int times) throws ReflectiveOperationException {
        ThreadPoolExecutor pool = (ThreadPoolExecutor) field("executor").get(manager);
        // Uma vaga além das threads que o pool já tem: a próxima tarefa tenta criar uma.
        int size = Math.max(REPLICATION_WORKERS, pool.getPoolSize() + 1);
        pool.setMaximumPoolSize(size);
        pool.setCorePoolSize(size);
        AtomicInteger failures = new AtomicInteger();
        pool.setThreadFactory(task -> {
            if (failures.get() < times) {
                failures.incrementAndGet();
                throw new OutOfMemoryError("sem thread nativa (teste)");
            }
            Thread worker = new Thread(task, "ngrid-replication");
            worker.setDaemon(true);
            return worker;
        });
        return failures;
    }

    private void heartbeats() {
        for (NodeId peer : List.of(LEADER, OTHER)) {
            transport.deliver(ClusterMessage.lightweight(MessageType.HEARTBEAT, "hb", peer, null,
                    HeartbeatPayload.now(labelOf(assertingLeader), epoch, peer.equals(assertingLeader),
                            Map.of(TOPIC, labelOf(assertingLeader)))));
        }
    }

    /** O líder responde que o seguidor está abaixo da janela retida: o tópico pede um snapshot. */
    private void needSnapshot(String topic) {
        transport.deliver(ClusterMessage.request(MessageType.RELAY_STREAM_BATCH, "stream", LEADER, LOCAL,
                new RelayStreamBatchPayload(topic, 1L, List.of(), 50L, 30L, true)));
    }

    private NodeId currentLeader() {
        return coordinator.leaderInfo().map(NodeInfo::nodeId).orElse(null);
    }

    private long frontier() {
        return manager.appliedFrontiers().byTopic().getOrDefault(TOPIC, 0L);
    }

    private int chunkRequests(NodeId leader, int chunk) {
        return (int) transport.sentOfType(MessageType.SYNC_REQUEST).stream()
                .filter(m -> leader.equals(m.destination()))
                .map(m -> m.payload(SyncRequestPayload.class))
                .filter(p -> p.topic().equals(TOPIC) && p.chunkIndex() == chunk).count();
    }

    private boolean hasChain() {
        try {
            return ((Map<?, ?>) field("snapshotInstalls").get(manager)).containsKey(TOPIC);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static Field field(String name) throws ReflectiveOperationException {
        Field field = ReplicationManager.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private void invoke(String name, Class<?>[] types, Object... args) throws ReflectiveOperationException {
        Method method = ReplicationManager.class.getDeclaredMethod(name, types);
        method.setAccessible(true);
        method.invoke(manager, args);
    }

    /** Põe o nó no papel de candidato instalando a devolução, como depois de um GRANT. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void becomeHandbackCandidate() throws ReflectiveOperationException {
        field("handbackAttempt").set(manager, 1L);
        field("handbackPeer").set(manager, LEADER);
        field("handbackStartedMs").set(manager, System.currentTimeMillis());
        field("handbackGrantedEpoch").set(manager, epoch);
        field("handbackRequiredTopics").set(manager, Set.of(TOPIC));
        Class role = Class.forName(ReplicationManager.class.getName() + "$HandbackRole");
        ((AtomicReference) field("handbackRole").get(manager)).set(Enum.valueOf(role, "CANDIDATE_INSTALLING"));
    }

    private CountDownLatch latch() {
        CountDownLatch latch = new CountDownLatch(1);
        latches.add(latch);
        return latch;
    }

    /** Segura a primeira gravação do bloco dado até o teste abrir. */
    private Gate holdOnce(String chunk) {
        Gate gate = new Gate(chunk, 1);
        handler.beforeWrite = gate;
        return gate;
    }

    /** A primeira gravação do bloco dado leva {@link #SLOW_MS}. */
    private void sleepOnce(String chunk) {
        AtomicInteger writes = new AtomicInteger();
        handler.beforeWrite = written -> {
            if (written.equals(chunk) && writes.getAndIncrement() == 0) {
                sleep(SLOW_MS);
            }
        };
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Segura a gravação número {@code nth} de um bloco, com o disco parado do ponto de vista do nó. */
    private final class Gate implements Consumer<String> {
        private final String chunk;
        private final int nth;
        private final AtomicInteger writes = new AtomicInteger();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch opened = latch();

        Gate(String chunk, int nth) {
            this.chunk = chunk;
            this.nth = nth;
        }

        @Override
        public void accept(String written) {
            if (written.equals(chunk) && writes.incrementAndGet() == nth) {
                entered.countDown();
                await(opened);
            }
        }

        void awaitEntered() throws InterruptedException {
            assertTrue(entered.await(15, TimeUnit.SECONDS), "a gravação do bloco " + chunk + " começa");
        }

        void open() {
            opened.countDown();
        }
    }

    /** Handler como o de uma fila: sem rollback, grava cada bloco no próprio {@code installSnapshot}. */
    private static final class SlowHandler implements ReplicationHandler {
        final List<String> entries = new CopyOnWriteArrayList<>();
        final AtomicInteger resets = new AtomicInteger();
        volatile Runnable beforeReset;
        volatile Consumer<String> beforeWrite = chunk -> {
        };

        @Override
        public boolean usesTransactionalSnapshotInstallation() {
            return false;
        }

        @Override
        public void apply(UUID operationId, Object payload) {
        }

        @Override
        public void resetState() {
            Runnable hook = beforeReset;
            if (hook != null) {
                hook.run();
            }
            resets.incrementAndGet();
            entries.clear();
        }

        @Override
        public void installSnapshot(Object snapshot) {
            for (Object item : (List<?>) snapshot) {
                beforeWrite.accept(String.valueOf(item));
                entries.add(String.valueOf(item));
            }
        }
    }
}
