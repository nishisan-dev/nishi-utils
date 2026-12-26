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
package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.map.NMapPersistenceMode;
import dev.nishisan.utils.ngrid.ClusterTestUtils;
import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.cluster.transport.TransportListener;
import dev.nishisan.utils.ngrid.common.ClusterMessage;
import dev.nishisan.utils.ngrid.common.HandbackGrantPayload;
import dev.nishisan.utils.ngrid.common.HeartbeatPayload;
import dev.nishisan.utils.ngrid.common.MessageType;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.ngrid.common.NodeInfo;
import dev.nishisan.utils.ngrid.map.MapClusterService;
import dev.nishisan.utils.ngrid.replication.ReplicationHandler;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Devolução orquestrada de liderança com GRANT vencido, em três nós reais no mesmo processo (afinidade
 * X &gt; B &gt; C) e escrita contínua, cada escrita com chave própria.
 *
 * <p>Sequência comum: X liderou, saiu e volta com o disco antigo; B, líder interino, congela a escrita e
 * concede a devolução na época {@code N}; X começa a instalar a cópia do catálogo e fica preso no meio da
 * instalação. Nos dois casos do defeito, B perde o mandato enquanto X instala, elege-se de novo em época
 * maior com a escrita liberada e confirma escritas. O GRANT da época {@code N} deixou de valer: se X
 * assumir com aquela cópia, as escritas confirmadas pelo novo mandato de B somem na cessão que se segue.
 *
 * <ul>
 *   <li><b>Reinício:</b> C e B reiniciam em sequência, como numa atualização nó a nó. C sai antes de B para
 *       que ninguém mais possa assumir no intervalo.</li>
 *   <li><b>Falta de votantes:</b> B deixa de receber os heartbeats (o coordenador sai da lista de ouvintes
 *       do transporte), desce como isolado e volta a ouvir. X segue vivo e preso na instalação, anunciando
 *       {@code -1}.</li>
 *   <li><b>Seguidor depois do aborto:</b> como a falta de votantes, mas sem nova tentativa durante o teste: X
 *       volta a seguidor completo de B, com todas as escritas confirmadas, sem reinício.</li>
 *   <li><b>Controle:</b> a mesma espera, sem troca de mandato; a devolução conclui na primeira
 *       tentativa.</li>
 * </ul>
 *
 * <p>A instalação é presa por trava, não por tempo: o handler do catálogo em X é substituído por um proxy
 * que espera em {@code onSnapshotInstalled()}, onde a réplica grava o checkpoint da cópia (a etapa longa em
 * produção). Se a liderança vista por X mudar e ele pedir outra cópia dentro da mesma tentativa, ela também
 * é presa até B confirmar mais escritas.
 *
 * <p>Duas provas, com mensagens próprias. {@link #STALE_PROMOTION}: X nunca assume sem as escritas já confirmadas, o
 * que o defeito viola sempre. {@link #LOST_WRITES}: no fim, nenhuma escrita confirmada sumiu. Um líder que ainda não
 * produziu nada cede ao par que tem mais estado, e isso às vezes desfaz a tempo a promoção indevida; por isso, nos
 * dois casos, a aplicação em X escreve dentro do aviso de liderança, como quem retoma o trabalho ao assumir. Uma
 * variante sem essa escrita confere só a promoção.
 *
 * <p>Os escritores param antes de a última cópia ser solta: a devolução que conclui não concorre com escritas, e o que
 * falta no fim só pode vir da concessão vencida.
 *
 * <p>Se a troca de mandato não acontecer, ou se B não confirmar nada depois dela, o teste falha com
 * {@link #SETUP_FAILURE}: o cenário não foi montado, o que é diferente de o defeito não existir.
 */
class StaleHandbackGrantClusterTest {

    private static final Logger LOGGER = Logger.getLogger(StaleHandbackGrantClusterTest.class.getName());

    /** Prefixo das falhas de montagem do cenário, que não dizem nada sobre o defeito. */
    private static final String SETUP_FAILURE = "PREPARAÇÃO: o cenário não aconteceu — ";
    /** X assumiu com cópia velha. */
    private static final String STALE_PROMOTION = "X assumiu a liderança sem escritas já confirmadas";
    /** O efeito para quem escreveu. */
    private static final String LOST_WRITES = "escritas confirmadas ausentes ou com valor errado no fim";
    /** Prefixo da linha com as épocas e contagens de cada execução. */
    private static final String EVIDENCE_MARKER = "STALE_HANDBACK_GRANT_EVIDENCE";

    private static final String CATALOG_MAP = "catalog";
    private static final String CATALOG_TOPIC = MapClusterService.TOPIC_PREFIX + CATALOG_MAP;
    /** Registrado depois do catálogo: na barreira dele, o handler do catálogo já existe. */
    private static final String TRAILING_MAP = "trailing";

    private static final int WARMUP_OPS = 100;
    private static final int MIN_CONFIRMED_WRITES = 50;
    private static final long WRITE_PACE_MS = 5L;
    private static final long STABLE_LEADER_MS = 2_000L;
    private static final long HOLD_LIMIT_SECONDS = 240L;
    private static final Pattern YIELD_WINNER = Pattern.compile("yielding leadership to higher-affinity (\\S+) and");

    private final List<NGridNode> running = new CopyOnWriteArrayList<>();
    private final Map<String, NodeSlot> slots = new ConcurrentHashMap<>();
    private final List<Thread> writers = new ArrayList<>();
    private final AtomicBoolean writing = new AtomicBoolean(true);
    /** Escritas confirmadas ao chamador: chave para valor. */
    private final Map<String, String> confirmed = new ConcurrentHashMap<>();
    private final Queue<ConfirmedWrite> confirmations = new ConcurrentLinkedQueue<>();
    /** Época de cada GRANT recebido por X, na ordem de chegada. */
    private final List<Long> grantedEpochs = new CopyOnWriteArrayList<>();
    /** Cessões em que o vencedor não tinha escritas já confirmadas. */
    private final List<String> discardingYields = new CopyOnWriteArrayList<>();
    /** Vezes em que X, de volta, assumiu sem ter todas as escritas já confirmadas. */
    private final List<String> stalePromotions = new CopyOnWriteArrayList<>();
    private final AtomicInteger promotions = new AtomicInteger();
    /** Se a aplicação em X escreve dentro do aviso de liderança. */
    private boolean writesOnPromotion = true;
    private final List<String> leadershipLog = new CopyOnWriteArrayList<>();
    /** Marca do último heartbeat de X recebido por B; {@code -1} enquanto X não tem estado para servir. */
    private final AtomicLong watermarkHeardFromX = new AtomicLong(Long.MIN_VALUE);
    private final InstallGate installGate = new InstallGate();
    private Duration handoverCooldown = Duration.ofSeconds(3);
    // Referência forte: o LogManager guarda os loggers por referência fraca.
    private final Logger coordinatorLogger = Logger.getLogger(ClusterCoordinator.class.getName());
    private final Logger managerLogger = Logger.getLogger(ReplicationManager.class.getName());
    private Handler logCapture;

    private NodeInfo infoX;
    private NodeInfo infoB;
    private NodeInfo infoC;
    private Path baseDir;
    private NodeSlot slotX;
    private NodeSlot slotB;
    private NodeSlot slotC;

    @BeforeEach
    void setUp() throws IOException {
        Set<Integer> ports = new HashSet<>();
        infoX = new NodeInfo(NodeId.of("grant-x"), "127.0.0.1", allocateFreeLocalPort(ports), Set.of(), 100);
        infoB = new NodeInfo(NodeId.of("grant-b"), "127.0.0.1", allocateFreeLocalPort(ports), Set.of(), 50);
        infoC = new NodeInfo(NodeId.of("grant-c"), "127.0.0.1", allocateFreeLocalPort(ports), Set.of(), 10);
        baseDir = Files.createTempDirectory("ngrid-stale-grant");
        slotX = newSlot(infoX);
        slotB = newSlot(infoB);
        slotC = newSlot(infoC);
        logCapture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                captureLog(record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        coordinatorLogger.addHandler(logCapture);
        managerLogger.addHandler(logCapture);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        writing.set(false);
        installGate.open();
        for (Thread writer : writers) {
            writer.interrupt();
            writer.join(TimeUnit.SECONDS.toMillis(10));
        }
        for (NGridNode node : running) {
            closeQuietly(node);
        }
        coordinatorLogger.removeHandler(logCapture);
        managerLogger.removeHandler(logCapture);
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void grantVencidoPeloReinicioDoInterinoNaoDescartaEscritaConfirmada() throws Exception {
        startCatalogHandback();
        long grantedEpoch = grantedEpochs.get(0);

        // C sai antes: sem ele, ninguém além de B pode assumir enquanto B reinicia.
        stop(slotC);
        stop(slotB);
        start(slotB, name -> { });
        long reelectedEpoch = awaitReelection(grantedEpoch);
        start(slotC, name -> { });
        NGridNode c = slotC.node();
        awaitSetup(() -> follows(c, infoB.nodeId()), 60_000, "C voltou, mas não passou a seguir B");

        finishStaleHandback("reinicio", grantedEpoch, reelectedEpoch);
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void grantVencidoPelaDescidaDoInterinoSemVotantesNaoDescartaEscritaConfirmada() throws Exception {
        startCatalogHandback();
        long grantedEpoch = grantedEpochs.get(0);

        long reelectedEpoch = loseMandateWithoutVoters(grantedEpoch);

        finishStaleHandback("sem-votantes", grantedEpoch, reelectedEpoch);
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void candidatoVoltaASeguidorCompletoDepoisDeDesfazerADevolucao() throws Exception {
        handoverCooldown = Duration.ofMinutes(10); // nenhuma tentativa nova dentro do teste
        startCatalogHandback();
        long grantedEpoch = grantedEpochs.get(0);
        long reelectedEpoch = loseMandateWithoutVoters(grantedEpoch);
        NGridNode x = slotX.node();
        NGridNode b = slotB.node();
        awaitSetup(() -> countLedWrites(b, reelectedEpoch) >= MIN_CONFIRMED_WRITES, 60_000,
                "B não confirmou escritas no mandato novo (época " + reelectedEpoch + ")");
        b.transport().addListener(new HeartbeatWatermarkRecorder());

        installGate.open();
        boolean undone = awaitCondition(() -> !x.replicationManager().isHandbackInProgress(), 60_000);
        boolean advertises = awaitCondition(() -> watermarkHeardFromX.get() >= 0L, 60_000);
        stopWriters();
        Map<String, List<String>> lost = awaitConfirmedWritesEverywhere();
        logEvidence("seguidor", grantedEpoch, reelectedEpoch, countLedWrites(b, reelectedEpoch), 0L, lost);
        assertAll(
                () -> assertTrue(undone, "X deve desfazer a devolução"),
                () -> assertTrue(advertises, "X não pode ficar preso anunciando -1"),
                () -> assertTrue(b.coordinator().isLeader() && follows(x, infoB.nodeId()),
                        () -> "X deve seguir B: " + describe()),
                () -> assertEquals(List.of(grantedEpoch), grantedEpochs, "nenhuma tentativa nova"),
                () -> assertEquals(0, promotions.get(), "X não assume"),
                () -> assertEquals(Map.of(), summarize(lost), LOST_WRITES));
    }

    /** B continua de pé e enviando, mas não ouve ninguém por mais que o heartbeatTimeout; devolve a época nova. */
    private long loseMandateWithoutVoters(long grantedEpoch) throws InterruptedException {
        NGridNode b = slotB.node();
        b.transport().removeListener(b.coordinator());
        awaitSetup(() -> !b.coordinator().isLeader(), 30_000, "B não desceu sem ouvir votantes");
        assertTrue(leadershipLog.stream().anyMatch(line -> line.contains("[" + infoB.nodeId() + "]")
                        && line.contains("heard no voter")),
                () -> SETUP_FAILURE + "B desceu por outro motivo, não por falta de votantes: " + leadershipLog);
        b.transport().addListener(b.coordinator());
        return awaitReelection(grantedEpoch);
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void grantVencidoNaoPromoveOCandidatoMesmoSemEscritaDaAplicacaoAoAssumir() throws Exception {
        writesOnPromotion = false;
        startCatalogHandback();
        long grantedEpoch = grantedEpochs.get(0);
        long reelectedEpoch = loseMandateWithoutVoters(grantedEpoch);
        NGridNode b = slotB.node();
        awaitSetup(() -> countLedWrites(b, reelectedEpoch) >= MIN_CONFIRMED_WRITES, 60_000,
                "B não confirmou escritas no mandato novo (época " + reelectedEpoch + ")");

        ageCopyAndReleaseInstall(reelectedEpoch);
        // X assume uma vez, na devolução que vale; com o defeito, assume antes com a cópia velha.
        assertTrue(awaitCondition(() -> promotions.get() >= 1, 180_000), () -> "X não voltou a assumir: " + describe());
        logEvidence("sem-escrita-ao-assumir", grantedEpoch, reelectedEpoch, countLedWrites(b, reelectedEpoch), 0L, Map.of());
        assertEquals(List.of(), stalePromotions, STALE_PROMOTION);
    }

    @Test
    @Timeout(value = 480, unit = TimeUnit.SECONDS)
    void devolucaoSemTrocaDeMandatoConcluiNaPrimeiraTentativaSemPerda() throws Exception {
        startCatalogHandback();
        long grantedEpoch = grantedEpochs.get(0);
        NGridNode b = slotB.node();
        // A instalação fica presa por vários intervalos de heartbeat; o mandato de B é o mesmo do GRANT.
        long heldSince = System.nanoTime();
        awaitSetup(() -> System.nanoTime() - heldSince > TimeUnit.SECONDS.toNanos(3)
                || !b.coordinator().isLeader(), 10_000, "a espera do controle não terminou");
        assertTrue(b.coordinator().isLeader() && b.replicationManager().isHandoverFreezing(),
                SETUP_FAILURE + "B perdeu o mandato ou descongelou no caso de controle");
        assertEquals(grantedEpoch, b.coordinator().getLeaderEpoch(),
                SETUP_FAILURE + "a época de B mudou no caso de controle");

        stopWriters();
        installGate.open();
        boolean preferredLeads = awaitPreferredLeaderStable();
        writeFromEveryNode();
        long confirmedByX = countLedWrites(slotX.node(), grantedEpoch);
        Map<String, List<String>> lost = awaitConfirmedWritesEverywhere();
        logEvidence("controle", grantedEpoch, -1L, 0L, confirmedByX, lost);
        assertAll(
                () -> assertTrue(preferredLeads, () -> "X deve ser o único líder, seguido por todos: " + describe()),
                () -> assertEquals(1, grantedEpochs.size(), "a devolução conclui na primeira tentativa"),
                () -> assertTrue(confirmedByX > 0, "X deve confirmar escritas depois de assumir"),
                () -> assertEquals(List.of(), stalePromotions, STALE_PROMOTION),
                () -> assertEquals(List.of(), discardingYields, "nenhuma cessão descarta escrita confirmada"),
                () -> assertEquals(Map.of(), summarize(lost), LOST_WRITES));
    }

    // ---- roteiro comum ----

    /**
     * Leva o cluster até o ponto de interesse: B lidera com a escrita congelada pelo GRANT e X está preso no
     * meio da instalação da cópia do catálogo.
     */
    private void startCatalogHandback() throws Exception {
        start(slotX, name -> { });
        start(slotB, name -> { });
        start(slotC, name -> { });
        awaitSetup(() -> isReadyLeader(slotX.node()), 60_000, "X não assumiu a liderança inicial");
        ClusterTestUtils.awaitClusterConsensus(Duration.ofSeconds(60), slotX.node(), slotB.node(), slotC.node());
        for (int i = 0; i < WARMUP_OPS; i++) {
            putWarmup("warm-" + i);
        }
        long warmFrontier = frontier(slotX.node());
        awaitSetup(() -> frontier(slotB.node()) >= warmFrontier && frontier(slotC.node()) >= warmFrontier, 60_000,
                "B e C não alcançaram o aquecimento");

        // X sai; B assume como interino e segue escrevendo, deixando o disco de X para trás.
        stop(slotX);
        awaitSetup(() -> isReadyLeader(slotB.node()), 60_000, "B não assumiu como líder interino");
        startWriters();
        NGridNode b = slotB.node();
        awaitSetup(() -> countLedWrites(b, 0L) >= MIN_CONFIRMED_WRITES, 60_000, "B não confirmou escritas");

        // X volta, pede a devolução e fica preso no meio da instalação do catálogo.
        start(slotX, name -> {
            if (TRAILING_MAP.equals(name)) {
                holdCatalogInstall(slotX.starting());
                recordGrants(slotX.starting());
                writeOnPromotion(slotX.starting());
            }
        });
        awaitSetup(() -> installGate.arrivals() >= 1, 60_000, "X não começou a instalar a cópia do catálogo");
        assertEquals(1, grantedEpochs.size(), SETUP_FAILURE + "X deveria ter recebido um único GRANT");
        assertTrue(b.coordinator().isLeader() && b.replicationManager().isHandoverFreezing(),
                SETUP_FAILURE + "B deveria estar liderando com a escrita congelada");
    }

    /** Espera B liderar de novo, com a escrita liberada, acima da época do GRANT; devolve a época nova. */
    private long awaitReelection(long grantedEpoch) throws InterruptedException {
        NGridNode b = slotB.node();
        awaitSetup(() -> isReadyLeader(b) && b.coordinator().getLeaderEpoch() > grantedEpoch, 60_000,
                "B não se elegeu de novo acima da época " + grantedEpoch);
        return b.coordinator().getLeaderEpoch();
    }

    /**
     * Com B já reeleito: exige escritas confirmadas pelo mandato novo, solta a instalação de X e confere o
     * estado final.
     */
    private void finishStaleHandback(String scenario, long grantedEpoch, long reelectedEpoch) throws Exception {
        NGridNode x = slotX.node();
        NGridNode b = slotB.node();
        long reelectedAt = System.nanoTime();
        // Entre as confirmadas, ao menos uma feita a partir de X: o escritor de X está ativo e será o
        // primeiro a escrever se X assumir, como a aplicação que roda no nó.
        awaitSetup(() -> countLedWrites(b, reelectedEpoch) >= MIN_CONFIRMED_WRITES
                        && confirmations.stream().anyMatch(w -> w.node() == x && w.confirmedAtNanos() > reelectedAt),
                60_000, "B não confirmou escritas no mandato novo (época " + reelectedEpoch + ")");
        assertTrue(installGate.isHolding() && !x.coordinator().isLeader(),
                SETUP_FAILURE + "X deixou a instalação antes da reeleição de B");
        assertEquals(List.of(grantedEpoch), grantedEpochs,
                SETUP_FAILURE + "X recebeu outro GRANT antes da reeleição de B");

        ageCopyAndReleaseInstall(reelectedEpoch);

        boolean preferredLeads = awaitPreferredLeaderStable();
        writeFromEveryNode();
        long confirmedByNewMandate = countLedWrites(b, reelectedEpoch);
        long confirmedByX = countLedWrites(x, grantedEpoch);
        Map<String, List<String>> lost = awaitConfirmedWritesEverywhere();
        logEvidence(scenario, grantedEpoch, reelectedEpoch, confirmedByNewMandate, confirmedByX, lost);
        assertAll(
                () -> assertTrue(preferredLeads, () -> "X deve ser o único líder, seguido por todos: " + describe()),
                () -> assertTrue(grantedEpochs.size() >= 2
                                && grantedEpochs.get(grantedEpochs.size() - 1) >= reelectedEpoch,
                        () -> "a devolução deve concluir numa tentativa seguinte, concedida pelo mandato novo"
                                + " (época " + reelectedEpoch + "); GRANTs recebidos: " + grantedEpochs),
                () -> assertEquals(List.of(), stalePromotions, STALE_PROMOTION),
                () -> assertEquals(List.of(), discardingYields, "nenhuma cessão descarta escrita confirmada"),
                () -> assertEquals(Map.of(), summarize(lost), LOST_WRITES));
    }

    /**
     * Solta só a primeira cópia. Se X a descartou (a liderança vista por ele mudou) e pediu outra dentro da mesma
     * tentativa, essa também envelhece até B confirmar mais escritas. Os escritores param antes de a última ser solta.
     */
    private void ageCopyAndReleaseInstall(long reelectedEpoch) throws InterruptedException {
        NGridNode x = slotX.node();
        NGridNode b = slotB.node();
        installGate.releaseOne();
        awaitCondition(() -> x.coordinator().isLeader() || !x.replicationManager().isHandbackInProgress()
                || installGate.arrivals() >= 2, 60_000);
        if (installGate.arrivals() >= 2 && x.replicationManager().isHandbackInProgress()
                && grantedEpochs.size() == 1) {
            long before = countLedWrites(b, reelectedEpoch);
            awaitCondition(() -> countLedWrites(b, reelectedEpoch) >= before + MIN_CONFIRMED_WRITES
                    || !b.coordinator().isLeader() || !x.replicationManager().isHandbackInProgress(), 60_000);
        }
        stopWriters();
        installGate.open();
    }

    /** O cluster volta a aceitar escrita vinda de qualquer nó, e ela também é conferida no fim. */
    private void writeFromEveryNode() throws InterruptedException {
        for (NodeSlot slot : List.of(slotX, slotB, slotC)) {
            String key = "after-" + slot.info().nodeId();
            assertTrue(awaitCondition(() -> tryWrite(slot.node(), key), 60_000),
                    () -> "a escrita " + key + " não foi aceita depois da devolução. " + describe());
        }
    }

    /** Registra épocas e contagens da execução, e se a reeleição de B veio pelo escape do impasse. */
    private void logEvidence(String scenario, long grantedEpoch, long reelectedEpoch, long confirmedByNewMandate,
            long confirmedByX, Map<String, List<String>> lost) {
        boolean stalemateEscape = leadershipLog.stream().anyMatch(line -> line.contains("[" + infoB.nodeId() + "]")
                && line.contains("refuses leadership and is not ahead"));
        LOGGER.info(EVIDENCE_MARKER + " scenario=" + scenario + " grantedEpoch=" + grantedEpoch + " reelectedEpoch="
                + reelectedEpoch + " confirmedByNewMandate=" + confirmedByNewMandate + " confirmedByX=" + confirmedByX
                + " confirmedTotal=" + confirmed.size() + " stalemateEscape=" + stalemateEscape + " copiesHeld="
                + installGate.arrivals() + " grants=" + grantedEpochs + " lost=" + summarize(lost)
                + " stalePromotions=" + stalePromotions + " discardingYields=" + discardingYields + " leadership=" + leadershipLog);
    }

    // ---- instrumentação ----

    /** Prende {@code onSnapshotInstalled()} do catálogo em {@link #installGate}; o resto segue para a réplica. */
    @SuppressWarnings("unchecked")
    private void holdCatalogInstall(NGridNode node) {
        try {
            Field field = ReplicationManager.class.getDeclaredField("handlers");
            field.setAccessible(true);
            Map<String, ReplicationHandler> handlers =
                    (Map<String, ReplicationHandler>) field.get(node.replicationManager());
            ReplicationHandler delegate = handlers.get(CATALOG_TOPIC);
            if (delegate == null) {
                throw new IllegalStateException("catalog handler not registered yet");
            }
            handlers.put(CATALOG_TOPIC, (ReplicationHandler) Proxy.newProxyInstance(
                    ReplicationHandler.class.getClassLoader(), new Class<?>[] {ReplicationHandler.class},
                    (proxy, method, args) -> {
                        if ("onSnapshotInstalled".equals(method.getName())) {
                            installGate.hold();
                        }
                        try {
                            return method.invoke(delegate, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("cannot wrap the catalog handler", e);
        }
    }

    /**
     * A cada promoção de X, confere o estado com que ele assumiu e escreve antes de devolver o controle, como uma
     * aplicação que retoma o trabalho no aviso de liderança. Roda na thread que promove.
     */
    private void writeOnPromotion(NGridNode node) {
        node.coordinator().addLeadershipListener(newLeader -> {
            if (!node.transport().local().nodeId().equals(newLeader)) {
                return;
            }
            int promotion = promotions.incrementAndGet();
            List<String> missing = missingWrites(node);
            if (!missing.isEmpty()) {
                stalePromotions.add("promoção " + promotion + " sem " + missing.size() + " escritas confirmadas");
            }
            if (!writesOnPromotion) {
                return;
            }
            try {
                awaitCondition(() -> tryWrite(node, "on-promotion-" + promotion), 5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private void recordGrants(NGridNode node) {
        node.transport().addListener(new TransportListener() {
            @Override
            public void onPeerConnected(NodeInfo peer) {
            }

            @Override
            public void onPeerDisconnected(NodeId peerId) {
            }

            @Override
            public void onMessage(ClusterMessage message) {
                if (message.type() == MessageType.HANDBACK_GRANT) {
                    grantedEpochs.add(message.payload(HandbackGrantPayload.class).leaderEpoch());
                }
            }
        });
    }

    /** Guarda a marca de cada heartbeat de X que chega ao nó em que é registrado. */
    private final class HeartbeatWatermarkRecorder implements TransportListener {
        @Override
        public void onPeerConnected(NodeInfo peer) {
        }

        @Override
        public void onPeerDisconnected(NodeId peerId) {
        }

        @Override
        public void onMessage(ClusterMessage message) {
            if (message.type() == MessageType.HEARTBEAT && message.source().equals(infoX.nodeId())) {
                watermarkHeardFromX.set(message.payload(HeartbeatPayload.class).leaderHighWatermark());
            }
        }
    }

    /**
     * Guarda as linhas de liderança e, na cessão, compara as escritas já confirmadas com a cópia do
     * vencedor. A linha sai antes de o perdedor marcar o descarte, então o que falta ao vencedor aqui é o
     * que vai ser descartado.
     */
    private void captureLog(String message) {
        if (message == null) {
            return;
        }
        if (message.contains("Leader epoch changed") || message.contains("heard no voter")
                || message.contains("refuses leadership and is not ahead") || message.contains("cutover complete at")
                || message.contains("Yielding fresh leadership") || message.contains("Dual-leader resolved")
                || message.contains("NGRID_HANDBACK_GRANT_EXPIRED") || message.contains("its GRANT is void")
                || message.contains("Affinity handback aborted") || message.contains("Affinity handback (candidate)")) {
            leadershipLog.add(message);
        }
        Matcher winner = YIELD_WINNER.matcher(message);
        if (winner.find()) {
            NodeSlot slot = slots.get(winner.group(1));
            NGridNode node = slot == null ? null : slot.node();
            if (node != null) {
                List<String> missing = missingWrites(node);
                if (!missing.isEmpty()) {
                    discardingYields.add("cessão para " + winner.group(1) + " com " + missing.size()
                            + " escritas confirmadas que ele não tem");
                }
            }
        }
    }

    /** Trava da instalação: cada chegada espera uma liberação até a trava ser aberta de vez. */
    private static final class InstallGate {
        private final Semaphore permits = new Semaphore(0);
        private final AtomicInteger arrivals = new AtomicInteger();
        private final AtomicInteger holding = new AtomicInteger();
        private volatile boolean open;

        void hold() throws InterruptedException {
            holding.incrementAndGet();
            arrivals.incrementAndGet();
            try {
                if (!open && !permits.tryAcquire(HOLD_LIMIT_SECONDS, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("install gate not released in time");
                }
            } finally {
                holding.decrementAndGet();
            }
        }

        void releaseOne() {
            permits.release();
        }

        void open() {
            open = true;
            permits.release(1_000);
        }

        int arrivals() {
            return arrivals.get();
        }

        boolean isHolding() {
            return holding.get() > 0;
        }
    }

    // ---- escrita contínua ----

    /**
     * Escrita confirmada ao chamador.
     *
     * @param node             nó a partir do qual se escreveu
     * @param ledByNode        se o próprio nó liderava antes e depois da confirmação
     * @param epoch            época vista pelo nó antes da escrita
     * @param confirmedAtNanos instante da confirmação
     */
    private record ConfirmedWrite(NGridNode node, boolean ledByNode, long epoch, long confirmedAtNanos) {
    }

    private void startWriters() {
        for (NodeSlot slot : List.of(slotX, slotB, slotC)) {
            for (int lane = 0; lane < 2; lane++) {
                String prefix = "live-" + slot.info().nodeId() + "-" + lane + "-";
                Thread writer = new Thread(() -> writeLoop(slot, prefix), "writer-" + prefix);
                writer.setDaemon(true);
                writers.add(writer);
                writer.start();
            }
        }
    }

    /** Uma chave por escrita; a mesma chave é repetida até confirmar ou até o nó sair. */
    private void writeLoop(NodeSlot slot, String prefix) {
        long next = 0;
        try {
            while (writing.get()) {
                NGridNode node = slot.node();
                if (node == null) {
                    Thread.sleep(WRITE_PACE_MS);
                    continue;
                }
                String key = prefix + next++;
                while (writing.get() && slot.node() == node && !tryWrite(node, key)) {
                    Thread.sleep(1L);
                }
                Thread.sleep(WRITE_PACE_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean tryWrite(NGridNode node, String key) {
        try {
            boolean ledBefore = node.coordinator().isLeader();
            long epoch = node.coordinator().getLeaderEpoch();
            catalog(node).put(key, valueOf(key));
            confirmed.put(key, valueOf(key));
            confirmations.add(new ConfirmedWrite(node, ledBefore && node.coordinator().isLeader(), epoch,
                    System.nanoTime()));
            return true;
        } catch (RuntimeException e) {
            return false; // líder em transição, drenando ou congelado: a escrita não foi confirmada
        }
    }

    private void stopWriters() throws InterruptedException {
        writing.set(false);
        for (Thread writer : writers) {
            writer.join(TimeUnit.SECONDS.toMillis(60));
            assertFalse(writer.isAlive(), () -> "o escritor " + writer.getName() + " não terminou");
        }
    }

    private void putWarmup(String key) throws InterruptedException {
        NGridNode x = slotX.node();
        awaitSetup(() -> tryWrite(x, key), 30_000, "a escrita de aquecimento " + key + " não foi confirmada");
    }

    /** Escritas confirmadas localmente por {@code node} como líder, em mandato de época &gt;= {@code minEpoch}. */
    private long countLedWrites(NGridNode node, long minEpoch) {
        return confirmations.stream().filter(w -> w.node() == node && w.ledByNode() && w.epoch() >= minEpoch).count();
    }

    private static String valueOf(String key) {
        return "value-of-" + key;
    }

    // ---- estado final ----

    /** Espera X liderar sozinho, seguido por B e C, sem interrupção por {@link #STABLE_LEADER_MS}. */
    private boolean awaitPreferredLeaderStable() throws InterruptedException {
        AtomicReference<Long> stableSince = new AtomicReference<>();
        return awaitCondition(() -> {
            boolean onlyX = isReadyLeader(slotX.node()) && follows(slotB.node(), infoX.nodeId())
                    && follows(slotC.node(), infoX.nodeId()) && !slotX.node().replicationManager().isHandbackInProgress();
            if (!onlyX) {
                stableSince.set(null);
                return false;
            }
            stableSince.compareAndSet(null, System.nanoTime());
            return System.nanoTime() - stableSince.get() >= TimeUnit.MILLISECONDS.toNanos(STABLE_LEADER_MS);
        }, 180_000);
    }

    /**
     * Escritas confirmadas que faltam (ou têm valor errado) em cada nó. O que falta ao líder não volta de
     * lugar nenhum, então a espera longa de convergência só vale quando ele tem tudo.
     */
    private Map<String, List<String>> awaitConfirmedWritesEverywhere() throws InterruptedException {
        boolean leaderComplete = awaitCondition(() -> missingWrites(slotX.node()).isEmpty(), 10_000);
        Map<String, List<String>> lost = new TreeMap<>();
        awaitCondition(() -> {
            lost.clear();
            for (NodeSlot slot : List.of(slotX, slotB, slotC)) {
                List<String> missing = missingWrites(slot.node());
                if (!missing.isEmpty()) {
                    lost.put(slot.info().nodeId().toString(), missing);
                }
            }
            return lost.isEmpty();
        }, leaderComplete ? 60_000 : 0);
        return lost;
    }

    private List<String> missingWrites(NGridNode node) {
        DistributedMap<String, String> map = catalog(node);
        List<String> missing = new ArrayList<>();
        confirmed.forEach((key, value) -> {
            Optional<String> stored = map.getOptional(key, Consistency.EVENTUAL);
            if (stored.isEmpty() || !stored.get().equals(value)) {
                missing.add(key);
            }
        });
        return missing;
    }

    private static Map<String, String> summarize(Map<String, List<String>> lost) {
        Map<String, String> summary = new TreeMap<>();
        lost.forEach((node, keys) -> summary.put(node, keys.size() + " chaves, ex.: "
                + keys.subList(0, Math.min(3, keys.size()))));
        return summary;
    }

    private String describe() {
        StringBuilder state = new StringBuilder();
        for (NodeSlot slot : List.of(slotX, slotB, slotC)) {
            NGridNode node = slot.node();
            state.append(slot.info().nodeId()).append('=').append(node == null ? "fora"
                    : "líder visto " + node.coordinator().leaderInfo().map(NodeInfo::nodeId).orElse(null)
                            + ", época " + node.coordinator().getLeaderEpoch() + ", fronteira " + frontier(node))
                    .append("; ");
        }
        return state + "eventos: " + leadershipLog;
    }

    // ---- nós ----

    /** Lugar de um nó no cluster: a mesma identidade, porta e diretório entre reinícios. */
    private static final class NodeSlot {
        private final NodeInfo info;
        private final Path dir;
        private volatile NGridNode node;
        private volatile NGridNode starting;

        NodeSlot(NodeInfo info, Path dir) {
            this.info = info;
            this.dir = dir;
        }

        NodeInfo info() {
            return info;
        }

        /** Nó no ar, ou {@code null} enquanto está fora ou subindo. */
        NGridNode node() {
            return node;
        }

        /** Nó em construção, para a barreira de registro de mapas chamada dentro do {@code start()}. */
        NGridNode starting() {
            return starting;
        }
    }

    private NodeSlot newSlot(NodeInfo info) throws IOException {
        NodeSlot slot = new NodeSlot(info, Files.createDirectories(baseDir.resolve(info.nodeId().toString())));
        slots.put(info.nodeId().toString(), slot);
        return slot;
    }

    private void start(NodeSlot slot, Consumer<String> mapRegistrationBarrier) {
        NGridConfig.Builder builder = NGridConfig.builder(slot.info())
                .dataDirectory(slot.dir)
                .replicationFactor(1)
                .replicationOperationTimeout(Duration.ofSeconds(5))
                .requestTimeout(Duration.ofSeconds(6))
                .heartbeatInterval(Duration.ofMillis(300))
                .minClusterSize(1)
                .bootDiscoveryWindow(Duration.ofSeconds(2))
                .affinityHandbackMode(true)
                // Bem acima do cenário inteiro: o prazo da tentativa não pode ser o que a encerra.
                .handoverMaxDuration(Duration.ofSeconds(150))
                .handoverSnapshotTimeout(Duration.ofSeconds(150))
                .handoverRequestTimeout(Duration.ofSeconds(5))
                .handoverCooldown(handoverCooldown);
        for (String mapName : List.of(CATALOG_MAP, TRAILING_MAP)) {
            builder.addMap(MapConfig.builder(mapName).persistenceMode(NMapPersistenceMode.ASYNC_WITH_FSYNC).build());
        }
        for (NodeInfo peer : List.of(infoX, infoB, infoC)) {
            if (!peer.nodeId().equals(slot.info().nodeId())) {
                builder.addPeer(peer);
            }
        }
        NGridNode node = new NGridNode(builder.build(), mapRegistrationBarrier);
        slot.starting = node;
        running.add(node);
        node.start();
        slot.node = node;
    }

    private void stop(NodeSlot slot) throws IOException {
        NGridNode node = slot.node();
        slot.node = null;
        running.remove(node);
        node.close();
    }

    private static DistributedMap<String, String> catalog(NGridNode node) {
        return node.getMap(CATALOG_MAP, String.class, String.class);
    }

    private static long frontier(NGridNode node) {
        ReplicationManager.TopicReplicationStatus status = node.replicationManager().getTopicReplicationStatuses()
                .get(CATALOG_TOPIC);
        return status == null ? -1L : status.nextExpectedSequence() - 1L;
    }

    private static boolean isReadyLeader(NGridNode node) {
        return node.coordinator().isLeader() && !node.replicationManager().isLeaderSyncing()
                && !node.replicationManager().isHandoverFreezing();
    }

    private static boolean follows(NGridNode node, NodeId leaderId) {
        return !node.coordinator().isLeader()
                && node.coordinator().leaderInfo().map(NodeInfo::nodeId).filter(leaderId::equals).isPresent();
    }

    private void awaitSetup(BooleanSupplier condition, long timeoutMs, String failure) throws InterruptedException {
        assertTrue(awaitCondition(condition, timeoutMs), () -> SETUP_FAILURE + failure + ". " + describe());
    }

    private static boolean awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20L);
        }
        return condition.getAsBoolean();
    }

    private static void closeQuietly(NGridNode node) {
        try {
            node.close();
        } catch (IOException | RuntimeException ignored) {
            // encerramento de melhor esforço
        }
    }

    /**
     * Fora da faixa de portas efêmeras: enquanto um nó está fora, os outros dois insistem em conectar nele, e uma dessas
     * conexões podia tomar justamente a porta dele como origem e impedir a volta.
     */
    private static int allocateFreeLocalPort(Set<Integer> used) throws IOException {
        for (int attempt = 0; attempt < 50; attempt++) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true);
                int port = ThreadLocalRandom.current().nextInt(10_240, 32_000);
                socket.bind(new InetSocketAddress("127.0.0.1", port));
                if (used.add(port)) {
                    return port;
                }
            } catch (BindException taken) {
                // tenta outra
            }
        }
        throw new IOException("no free local port");
    }
}
