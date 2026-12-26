/*
 *  Copyright (C) 2020-2025 Lucas Nishimura <lucas.nishimura at gmail.com>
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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.BufferLimit;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.BufferFullPolicy;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeLeader;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.FakeNodes;
import dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.Gate;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.A;
import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.B;
import static dev.nishisan.utils.oss.cluster.client.UnreachableOwnerFixture.placement;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Leitura, comando e abertura de um handle cujo dono não responde: quando ele pergunta ao líder e o que faz. */
@Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RemoteSeriesUnreachableOwnerTest {

    private static final long RPC_TIMEOUT_MS = 1_000L;
    /** Em {@link #hints}: o nó responde {@code MIGRATING}. */
    private static final String MIGRATING = "migrating";

    private Duration requestTimeout = Duration.ofMillis(RPC_TIMEOUT_MS);
    private Duration retryTimeout = Duration.ofSeconds(10);
    private final TestClock clock = new TestClock();
    private final List<String> calls = new ArrayList<>();
    /** Prazo de cada tentativa, por comando. */
    private final Map<String, List<Duration>> attemptBudgets = new HashMap<>();
    /** Nós em manutenção: estendem o prazo de {@code open}, {@code flush} e {@code checkpoint} a 10 min. */
    private final Set<String> inMaintenance = new TreeSet<>();
    private final List<Duration> leaderBudgets = new ArrayList<>();
    private final Set<String> down = new TreeSet<>();
    private final RecordingReachability reachability = new RecordingReachability();
    private ErrorCode downCode = ErrorCode.TIMEOUT;
    /** Placement da réplica local, que a abertura usa. */
    private String replicaOwner = A;
    /** Resposta do líder; {@code null} = ausente. */
    private SeriesPlacement atLeader = placement(B, PlacementState.ACTIVE);
    private RuntimeException leaderFailure;
    /** Quantas consultas o líder responde antes de sair do ar. */
    private int leaderAnswers = Integer.MAX_VALUE;
    /**
     * Dicas de {@code WRONG_OWNER} que cada nó ainda vai dar às leituras, na ordem, ou {@link #MIGRATING} no lugar de
     * uma; sem nenhuma, ele responde.
     */
    private final Map<String, Deque<String>> hints = new HashMap<>();
    private NodeCapabilities capabilities = CapabilityFixtures.advertisingAll();
    /** Os nós devolvem o eco da época no {@code OPEN}. */
    private boolean epochEchoed = true;
    /** {@code client.requireFencing}: o dispatcher exige o eco. */
    private boolean fencingRequired;

    @Test
    void leituraComPrazoEstouradoPerguntaAoLiderESegueParaODonoNovo() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);

        handle.read("day");
        handle.read("day");

        assertEquals(List.of(A, B, B), callsTo(Commands.READ_PRESET), "a segunda leitura já vai ao dono novo");
        assertEquals(List.of(Duration.ofMillis(RPC_TIMEOUT_MS)), leaderBudgets);
        assertEquals(List.of("leader " + B), reachability.events, "o dispatcher é avisado para levar as escritas");
    }

    /** B, com a réplica atrasada, aponta A de volta; o líder, que acabou de dizer B, já não responde. */
    @Test
    void donoVindoDoLiderVenceADicaComOLiderFora() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        leaderAnswers = 1;
        hints.put(B, new ArrayDeque<>(List.of(A)));

        handle.read("day");

        assertEquals(List.of(A, B, B), callsTo(Commands.READ_PRESET));
        assertEquals(2, leaderBudgets.size(), "a dica contraditória é conferida no líder");
        assertEquals(B, replicaOwner, "a dica não fica anotada");
    }

    /** O mesmo com o dono confirmado no desempate de dicas (#177), e não por falta de resposta. */
    @Test
    void donoConfirmadoNoDesempateVenceADicaSeguinteComOLiderFora() {
        RemoteSeriesHandle handle = openHandle(true);
        leaderAnswers = 1;
        hints.put(A, new ArrayDeque<>(List.of(B)));
        hints.put(B, new ArrayDeque<>(List.of(A, A)));

        handle.read("day");

        assertEquals(List.of(A, B, B, B), callsTo(Commands.READ_PRESET));
        assertEquals(2, leaderBudgets.size());
    }

    @Test
    void semDonoConfirmadoADicaValeComOLiderFora() {
        RemoteSeriesHandle handle = openHandle(true);
        leaderAnswers = 0;
        hints.put(A, new ArrayDeque<>(List.of(B)));
        hints.put(B, new ArrayDeque<>(List.of(A)));

        handle.read("day");

        assertEquals(List.of(A, B, A), callsTo(Commands.READ_PRESET));
    }

    /** A origem da migração responde B depois da virada: ela não conta como dono confirmado contra a própria dica. */
    @Test
    void origemEmMigracaoNaoPrendeAOperacaoComOLiderFora() {
        RemoteSeriesHandle handle = openHandle(true);
        atLeader = placement(A, PlacementState.MIGRATING);
        leaderAnswers = 1;
        hints.put(A, new ArrayDeque<>(List.of(B, B)));
        hints.put(B, new ArrayDeque<>(List.of(A)));

        handle.read("day");

        assertEquals(List.of(A, B, A, B), callsTo(Commands.READ_PRESET));
    }

    /** O líder confirmou B, que depois respondeu {@code MIGRATING}: na virada, a dica que B dá vale com o líder fora. */
    @Test
    void donoConfirmadoQueRespondeMigrandoDeixaDeValerContraADicaDele() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        leaderAnswers = 1;
        hints.put(B, new ArrayDeque<>(List.of(MIGRATING, "storage-c")));

        handle.read("day");

        assertEquals(List.of(A, B, B, "storage-c"), callsTo(Commands.READ_PRESET));
        assertEquals(1, leaderBudgets.size());
    }

    /**
     * Com a conferência de {@code write.fencing} de B presa, a leitura chega a B na hora; as escritas com época só saem
     * de A quando a conferência termina.
     */
    @Test
    void leituraChegaAoDonoNovoComAConferenciaDaCercaPresa() throws Exception {
        retryTimeout = Duration.ofSeconds(60);
        FakeNodes nodes = new FakeNodes();
        nodes.down.put(A, ErrorCode.REMOTE_ERROR);
        FakeLeader leader = new FakeLeader();
        leader.rule = key -> {
            throw new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
        };
        RecordingClusterRpc writes = new RecordingClusterRpc(NodeId.of("client"));
        writes.respondByTarget(nodes::respond);
        WriteDispatcher dispatcher = new WriteDispatcher(writes, leader,
                new RetryPolicy(Duration.ofSeconds(5), Duration.ofMillis(5), Duration.ofMillis(40)), 100,
                Duration.ofMillis(10), new BufferLimit.Samples(1_000), BufferFullPolicy.BLOCK, Duration.ofSeconds(20),
                key -> true, (key, owner) -> { }, Clock.systemUTC(), null, null, WriteFailureReporting.BARRIER, 4,
                null);
        Gate check = new Gate();
        try {
            dispatcher.fencingPolicy(false, nodeId -> {
                check.pass();
                return null;
            });
            dispatcher.beginGeneration("series", "g", A, new Object(), 5L);
            dispatcher.enqueue(A, new SeriesWrite("series", "in", 1L, 1d, "g"));
            RemoteSeriesHandle handle = newHandle(true);
            handle.reachability(dispatcher.reachability());
            handle.open();
            calls.clear();
            down.add(A);

            long startedAt = System.nanoTime();
            handle.read("day");
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);

            check.awaitEntered();
            assertTrue(elapsedMs < 2_000L, "a leitura voltou em " + elapsedMs + " ms");
            assertEquals(B, callsTo(Commands.READ_PRESET).getLast());
            assertTrue(nodes.delivered(B, "series").isEmpty(), "sem a conferência, a escrita não sai de A");

            check.open();
            Await.untilTrue("escrita em B", Duration.ofSeconds(30),
                    () -> nodes.delivered(B, "series").equals(List.of(1L)));
        } finally {
            check.open();
            dispatcher.close(Duration.ofSeconds(1));
        }
    }

    @Test
    void leituraComONoSuspeitoPerguntaAntesDaPrimeiraTentativa() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        reachability.unreachable.add(A);

        handle.read("day");

        assertEquals(List.of(B), callsTo(Commands.READ_PRESET));
        assertEquals(1, leaderBudgets.size());
    }

    @Test
    void leituraComONoSuspeitoEOMesmoDonoTentaOProprioNo() {
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        atLeader = placement(A, PlacementState.ACTIVE);

        handle.read("day");

        assertEquals(List.of(A), callsTo(Commands.READ_PRESET));
        assertEquals(List.of("leader " + A), reachability.events, "o dono atual também cancela um movimento anotado");
    }

    /** Dos 2 s da leitura, a consulta prévia recebe no máximo 500 ms. */
    @Test
    void consultaPreviaGastaSoUmaParteDoPrazo() {
        retryTimeout = Duration.ofSeconds(2);
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        atLeader = placement(A, PlacementState.ACTIVE);

        handle.read("day");

        assertEquals(List.of(Duration.ofMillis(500)), leaderBudgets);
        assertEquals(List.of(A), callsTo(Commands.READ_PRESET));
    }

    @Test
    void semAVezDaConsultaPreviaALeituraTentaONoSuspeito() {
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        reachability.claimDenied = true;

        handle.read("day");
        assertEquals(List.of(A), callsTo(Commands.READ_PRESET));
        assertTrue(leaderBudgets.isEmpty(), "outros handles ocupam as vagas");

        down.add(A);
        handle.read("day");
        assertEquals(List.of(A, A, B), callsTo(Commands.READ_PRESET), "a falha da própria chamada ainda consulta");
        assertEquals(1, leaderBudgets.size());
    }

    /** {@code retryTimeout} de 800 ms e {@code requestTimeout} de 1 s: a tentativa em A não pode gastar o prazo todo. */
    @Test
    void semAVezEComPrazoCurtoALeituraAchaODonoNovoNaMesmaOperacao() {
        retryTimeout = Duration.ofMillis(800);
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        reachability.claimDenied = true;
        down.add(A);

        handle.read("day");

        assertEquals(List.of(A, B), callsTo(Commands.READ_PRESET));
        assertEquals(List.of(Duration.ofMillis(200)), leaderBudgets, "600 ms em A deixam 200 ms para a pergunta");
    }

    /**
     * Ninguém deu A como inalcançável (um handle só de leitura, sem escrita pendente que abra o episódio): com o prazo
     * curto, a tentativa em A ainda deixa à operação o tempo de perguntar.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void comPrazoCurtoONoMudoAindaNaoSuspeitoNaoGastaOPrazoTodo(boolean writable) {
        retryTimeout = Duration.ofMillis(800);
        RemoteSeriesHandle handle = openHandle(writable);
        down.add(A);

        handle.read("day");

        assertEquals(List.of(A, B), callsTo(Commands.READ_PRESET));
        assertEquals(Duration.ofMillis(600), attemptBudgets.get(Commands.READ_PRESET).getFirst());
        assertEquals(List.of(Duration.ofMillis(200)), leaderBudgets);
    }

    /** Com os prazos padrão do cliente, a reserva da pergunta não encurta a primeira tentativa. */
    @Test
    void comOsPrazosPadraoAPrimeiraTentativaTemORequestTimeoutInteiro() {
        requestTimeout = Duration.ofSeconds(20);
        retryTimeout = Duration.ofMinutes(5);
        RemoteSeriesHandle handle = openHandle(true);

        handle.read("day");

        assertEquals(List.of(Duration.ofSeconds(20)), attemptBudgets.get(Commands.READ_PRESET));
        assertTrue(leaderBudgets.isEmpty());
    }

    /** Com 399 ms a reserva seria de 99 ms, abaixo do piso; com 400 ms ela sai. */
    @ParameterizedTest
    @CsvSource({"399, 399", "400, 300"})
    void reservaDaPerguntaComecaEmQuatrocentosMilissegundos(long retryTimeoutMs, long firstAttemptMs) {
        retryTimeout = Duration.ofMillis(retryTimeoutMs);
        RemoteSeriesHandle handle = openHandle(true);

        handle.read("day");

        assertEquals(List.of(Duration.ofMillis(firstAttemptMs)), attemptBudgets.get(Commands.READ_PRESET));
    }

    @Test
    void comPrazoCurtoAAberturaTambemReservaTempoParaPerguntar() {
        retryTimeout = Duration.ofMillis(800);
        down.add(A);

        newHandle(true).open();

        assertEquals(List.of(A, B), callsTo(Commands.OPEN));
        assertEquals(Duration.ofMillis(600), attemptBudgets.get(Commands.OPEN).getFirst());
        assertEquals(List.of(Duration.ofMillis(200)), leaderBudgets);
    }

    @Test
    void comPrazoCurtoOCheckpointTambemReservaTempoParaPerguntar() {
        retryTimeout = Duration.ofMillis(800);
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);

        handle.checkpoint();

        assertEquals(List.of(A, B), callsTo(Commands.CHECKPOINT));
        assertEquals(Duration.ofMillis(600), attemptBudgets.get(Commands.CHECKPOINT).getFirst());
        assertEquals(List.of(Duration.ofMillis(200)), leaderBudgets);
    }

    /**
     * O release dá ao checkpoint um orçamento de 30 s, mas as retentativas param nos 15 s do {@code retryTimeout}: a
     * reserva sai deles, senão a tentativa de 20 s os gastaria inteiros e a operação falharia sem perguntar.
     */
    @Test
    void checkpointDoReleaseComOrcamentoMaiorQueORetryTimeoutAchaODonoNovo() {
        requestTimeout = Duration.ofSeconds(20);
        retryTimeout = Duration.ofSeconds(15);
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        assertTrue(handle.closeForRelease());

        handle.checkpointForRelease(Duration.ofSeconds(30));

        assertEquals(List.of(A, B), callsTo(Commands.CHECKPOINT));
        assertEquals(Duration.ofMillis(11_250), attemptBudgets.get(Commands.CHECKPOINT).getFirst());
        assertEquals(1, leaderBudgets.size());
    }

    /** A consulta prévia do mesmo checkpoint também é parte do {@code retryTimeout}: 1 s de 4 s, e não de 30 s. */
    @Test
    void consultaPreviaDoReleaseTambemSaiDoRetryTimeout() {
        retryTimeout = Duration.ofSeconds(4);
        requestTimeout = Duration.ofSeconds(20);
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        atLeader = placement(A, PlacementState.ACTIVE);
        assertTrue(handle.closeForRelease());

        handle.checkpointForRelease(Duration.ofSeconds(30));

        assertEquals(List.of(Duration.ofSeconds(1)), leaderBudgets);
        assertEquals(List.of(A), callsTo(Commands.CHECKPOINT));
    }

    /** Com o prazo estendido pela manutenção do dono, o {@code retryTimeout} não corta nada: a reserva não o usa. */
    @Test
    void comPrazoEstendidoPorManutencaoOCheckpointTemORequestTimeoutInteiro() {
        retryTimeout = Duration.ofMillis(800);
        inMaintenance.add(A);
        RemoteSeriesHandle handle = openHandle(true);
        attemptBudgets.clear();

        handle.checkpoint();

        assertEquals(List.of(Duration.ofMillis(RPC_TIMEOUT_MS)), attemptBudgets.get(Commands.CHECKPOINT));
    }

    /** Outra operação do handle pergunta entre a vaga obtida por esta e a vez do handle: esta devolve a vaga. */
    @Test
    void operacaoQuePerdeAVezDoHandleDevolveAVaga() {
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        atLeader = placement(A, PlacementState.ACTIVE);
        reachability.onClaim = () -> handle.read("day");

        handle.read("day");

        assertEquals(1, leaderBudgets.size(), "só uma das duas pergunta");
        assertEquals(0, reachability.claimsHeld);
        assertEquals(List.of(A, A), callsTo(Commands.READ_PRESET));
    }

    /** O handle pergunta antes da tentativa uma vez a cada 2 s, e devolve a vaga também quando o líder falha. */
    @Test
    void consultaPreviaDoHandleTemIntervaloEDevolveAVaga() {
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);
        atLeader = placement(A, PlacementState.ACTIVE);

        handle.read("day");
        handle.read("day");
        clock.advance(1_999L);
        handle.read("day");
        assertEquals(1, leaderBudgets.size(), "dentro do intervalo do handle");
        clock.advance(1L);
        leaderFailure = new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");
        handle.read("day");

        assertEquals(2, leaderBudgets.size());
        assertEquals(0, reachability.claimsHeld);
        assertEquals(List.of(A, A, A, A), callsTo(Commands.READ_PRESET));
    }

    @Test
    void handleSomenteLeituraTambemSegue() {
        RemoteSeriesHandle handle = openHandle(false);
        down.add(A);

        handle.read("day");

        assertEquals(List.of(A, B), callsTo(Commands.READ_PRESET));
    }

    @Test
    void checkpointSegueParaODonoNovo() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);

        handle.checkpoint();

        assertEquals(List.of(A, B), callsTo(Commands.CHECKPOINT));
    }

    @Test
    void falhaImediataSoPerguntaDepoisDaSegundaComUmSegundoDeFalhaContinua() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        downCode = ErrorCode.REMOTE_ERROR;

        handle.read("day");

        List<String> reads = callsTo(Commands.READ_PRESET);
        assertEquals(B, reads.get(reads.size() - 1));
        assertTrue(reads.size() >= 3, "pelo menos duas falhas em A: " + reads);
        assertEquals(1, leaderBudgets.size());
        assertTrue(clock.millis() >= 1_000L, "consultou depois de " + clock.millis() + " ms");
    }

    @Test
    void semRespostaDoLiderAOperacaoSegueNoDonoAtualAteOPrazo() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        leaderFailure = new NgrrdClusterException(ErrorCode.NO_LEADER, "sem líder");

        assertThrows(NgrrdClusterException.class, () -> handle.read("day"));

        assertFalse(callsTo(Commands.READ_PRESET).contains(B));
        assertTrue(leaderBudgets.size() >= 2, "repete a consulta: " + leaderBudgets.size());
        assertTrue(leaderBudgets.size() <= 6, "no máximo uma a cada 2 s: " + leaderBudgets.size());
        assertTrue(reachability.events.isEmpty());
        assertTrue(clock.millis() <= 11_000L, "prazo da operação: " + clock.millis());
    }

    @Test
    void ausenteOuMigrandoNoLiderNaoFechaOHandleNemMudaODono() {
        RemoteSeriesHandle handle = openHandle(true);
        down.add(A);
        atLeader = null;
        assertThrows(NgrrdClusterException.class, () -> handle.read("day"));
        assertEquals(Set.of("without owner"), Set.copyOf(reachability.events), "o dispatcher sabe da resposta");
        reachability.events.clear();
        atLeader = placement(A, PlacementState.MIGRATING);
        assertThrows(NgrrdClusterException.class, () -> handle.read("day"));
        assertEquals(Set.of("without owner"), Set.copyOf(reachability.events));
        assertFalse(callsTo(Commands.READ_PRESET).contains(B));

        down.clear();
        handle.read("day");
        List<String> reads = callsTo(Commands.READ_PRESET);
        assertEquals(A, reads.get(reads.size() - 1));
    }

    @Test
    void aberturaUsaOPlacementDoLiderEAvisaODispatcher() {
        down.add(A);
        RemoteSeriesHandle handle = newHandle(true);

        handle.open();

        assertEquals(List.of(A, B), callsTo(Commands.OPEN), "a réplica local ainda aponta A");
        // Antes do primeiro OPEN aceito não há geração: só o OPEN avisa.
        assertEquals(List.of("opened " + B), reachability.events);
        handle.read("day");
        assertEquals(List.of(B), callsTo(Commands.READ_PRESET));
    }

    /** A leitura abre sem conferir a cerca do dono novo: não pode levar para ele a rota de escrita da série. */
    @Test
    void aberturaSomenteLeituraNaoMoveARotaDeEscrita() {
        newHandle(false).open();

        assertEquals(1, callsTo(Commands.OPEN).size());
        assertTrue(reachability.events.isEmpty(), "avisos: " + reachability.events);
    }

    /** B abriu sem devolver o eco da época: com a cerca exigida, a série termina ali e nenhuma escrita vai para B. */
    @Test
    void reaberturaSemEcoComACercaExigidaNaoLevaAsEscritas() {
        RemoteSeriesHandle handle = openHandleWithEpoch();
        replicaOwner = B;
        epochEchoed = false;
        fencingRequired = true;

        assertFalse(handle.reopen());

        assertEquals(List.of(B), callsTo(Commands.OPEN));
        assertTrue(reachability.events.isEmpty(), "avisos: " + reachability.events);
        assertFalse(handle.isOpen());
    }

    /** Sem a exigência, a falta do eco só avisa, e as escritas seguem. */
    @Test
    void reaberturaSemEcoSemACercaExigidaLevaAsEscritas() {
        RemoteSeriesHandle handle = openHandleWithEpoch();
        replicaOwner = B;
        epochEchoed = false;

        assertTrue(handle.reopen());

        assertEquals(List.of("opened " + B), reachability.events);
    }

    /** Reabertura com época: a cerca do dono informado pelo líder é conferida antes de o OPEN sair para ele. */
    @Test
    void reaberturaComEpocaNaoSegueParaDonoNovoSemACerca() {
        capabilities = CapabilityFixtures.advertisingByNode(Map.of(A, StorageCapabilities.ALL,
                B, Set.of(StorageCapabilities.OPEN_CREATE_IF_MISSING)));
        RemoteSeriesHandle handle = openHandleWithEpoch();
        down.add(A);

        assertFalse(handle.reopen());

        assertEquals(List.of(A), callsTo(Commands.OPEN), "nenhum OPEN com época em B");
        assertFalse(handle.isOpen(), "a recusa da cerca é terminal");
        NgrrdClusterException refused = assertThrows(NgrrdClusterException.class, () -> handle.read("day"));
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, refused.code());
    }

    @Test
    void reaberturaComEpocaSegueParaDonoNovoComACerca() {
        RemoteSeriesHandle handle = openHandleWithEpoch();
        down.add(A);

        assertTrue(handle.reopen());

        assertEquals(List.of(A, B), callsTo(Commands.OPEN));
        assertEquals(List.of("leader " + B, "opened " + B), reachability.events);
        assertTrue(handle.isOpen());
        assertEquals(5L, handle.writerEpoch());
    }

    @Test
    void fechamentoPulaOCloseDeNoInalcancavel() {
        RemoteSeriesHandle handle = openHandle(true);
        reachability.unreachable.add(A);

        handle.close(Duration.ofSeconds(5));

        assertTrue(callsTo(Commands.CLOSE).isEmpty());
        assertTrue(leaderBudgets.isEmpty(), "o fechamento não consulta o líder");
    }

    private RemoteSeriesHandle openHandle(boolean writable) {
        RemoteSeriesHandle handle = newHandle(writable);
        handle.open();
        calls.clear();
        reachability.events.clear();
        return handle;
    }

    private RemoteSeriesHandle openHandleWithEpoch() {
        RemoteSeriesHandle handle = newHandle(true);
        handle.initialWriterEpoch(5L);
        handle.open();
        calls.clear();
        reachability.events.clear();
        return handle;
    }

    private RemoteSeriesHandle newHandle(boolean writable) {
        MaintenanceInfo info = new MaintenanceInfo(0L, "leader", "parada programada");
        ClientMaintenance maintenance = new ClientMaintenance(
                nodeId -> inMaintenance.contains(nodeId) ? Optional.of(info) : Optional.empty(), Duration.ofMinutes(10));
        RemoteSeriesHandle handle = new RemoteSeriesHandle("series", "yaml", "hash", Map.of(),
                Ngrrd.OpenOptions.defaults().withCreateIfMissing(writable), new Lookup(), new Rpc(), new Buffer(),
                new RetryPolicy(retryTimeout, Duration.ofMillis(5), Duration.ofMillis(10)),
                requestTimeout, Duration.ofSeconds(5), clock, (key, closed) -> { },
                capabilities, () -> false, null, null, maintenance);
        handle.reachability(reachability);
        return handle;
    }

    private List<String> callsTo(String command) {
        return calls.stream().filter(call -> call.startsWith(command + " "))
                .map(call -> call.substring(command.length() + 1)).toList();
    }

    private final class Rpc implements ClusterRpc {
        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type) {
            throw new AssertionError("toda chamada tem prazo explícito");
        }

        @Override
        public <R> R call(NodeId target, String command, Object body, Class<R> type, Duration timeout) {
            calls.add(command + " " + target.value());
            attemptBudgets.computeIfAbsent(command, ignored -> new ArrayList<>()).add(timeout);
            if (down.contains(target.value())) {
                // Estouro de prazo gasta o prazo da tentativa; falha imediata, 300 ms.
                clock.advance(downCode == ErrorCode.TIMEOUT ? timeout.toMillis() : 300L);
                // A causa de I/O é o que distingue a falha de transporte de um erro respondido pelo nó.
                throw new NgrrdClusterException(downCode, "nó fora do ar: " + target.value(),
                        new IOException("sem conexão"));
            }
            if (type == ReadPresetResponse.class) {
                Deque<String> pending = hints.get(target.value());
                if (pending != null && !pending.isEmpty()) {
                    String hint = pending.remove();
                    SeriesStatus status = hint.equals(MIGRATING) ? SeriesStatus.MIGRATING : SeriesStatus.WRONG_OWNER;
                    return type.cast(new ReadPresetResponse(status, hint.equals(MIGRATING) ? null : hint, Map.of(),
                            null));
                }
                return type.cast(new ReadPresetResponse(SeriesStatus.OK, target.value(), Map.of(), null));
            }
            Long epoch = body instanceof OpenRequest open ? open.writerEpoch() : null;
            return type.cast(new SeriesStatusResponse(SeriesStatus.OK, target.value(), null, Boolean.TRUE,
                    epoch == null || !epochEchoed ? null : Boolean.TRUE, epoch));
        }

        @Override
        public NodeId localId() {
            return NodeId.of("client");
        }

        @Override
        public Optional<NodeId> leaderId() {
            return Optional.of(NodeId.of("leader"));
        }
    }

    private final class Lookup implements PlacementLookup {
        @Override
        public SeriesPlacement resolve(String seriesKey, String definitionHashHex) {
            return placement(replicaOwner, PlacementState.ACTIVE);
        }

        @Override
        public SeriesPlacement resolveExisting(String seriesKey, Duration maxWait) {
            return placement(replicaOwner, PlacementState.ACTIVE);
        }

        @Override
        public SeriesPlacement resolveExistingAtLeader(String seriesKey, Duration maxWait) {
            leaderBudgets.add(maxWait);
            if (leaderFailure != null) {
                throw leaderFailure;
            }
            if (leaderBudgets.size() > leaderAnswers) {
                throw new NgrrdClusterException(ErrorCode.NO_LEADER, "líder fora do ar");
            }
            if (atLeader == null) {
                throw new SeriesNotFoundException(seriesKey, SeriesNotFoundException.Reason.NOT_PLACED);
            }
            return atLeader;
        }

        @Override
        public Optional<SeriesPlacement> placementCached(String seriesKey) {
            return Optional.of(placement(replicaOwner, PlacementState.ACTIVE));
        }

        @Override
        public void invalidate(String seriesKey) {
        }

        @Override
        public void noteOwner(String seriesKey, String ownerNodeId) {
            replicaOwner = ownerNodeId;
        }
    }

    private final class Buffer implements WriteBuffer {
        @Override
        public boolean noteUnfenced(String key, String generation, String owner, long writerEpoch, String via) {
            return fencingRequired;
        }

        @Override
        public void enqueue(String ownerNodeId, SeriesWrite write) {
        }

        @Override
        public void flushNodeSync(String ownerNodeId) {
        }

        @Override
        public void flushNodeSync(String ownerNodeId, Duration maxWait) {
        }
    }

    private static final class RecordingReachability implements OwnerReachability {
        final Set<String> unreachable = new TreeSet<>();
        final List<String> events = new ArrayList<>();
        /** Nenhuma vaga para a consulta prévia: outros handles as ocupam. */
        private boolean claimDenied;
        /** Vagas dadas e ainda não devolvidas. */
        private int claimsHeld;
        /** Executado uma vez, com a vaga já dada e antes de quem a pediu continuar. */
        private Runnable onClaim;
        private long asks;

        @Override
        public boolean unreachable(String nodeId) {
            return unreachable.contains(nodeId);
        }

        @Override
        public boolean claimAsk(String nodeId) {
            boolean claimed = !claimDenied && unreachable(nodeId);
            claimsHeld += claimed ? 1 : 0;
            Runnable next = onClaim;
            if (next != null) {
                onClaim = null;
                next.run();
            }
            return claimed;
        }

        @Override
        public void releaseAsk(String nodeId) {
            claimsHeld--;
        }

        @Override
        public long nextAsk() {
            return ++asks;
        }

        @Override
        public void leaderWithoutOwner(String seriesKey, String generation, long ask) {
            events.add("without owner");
        }

        @Override
        public void leaderConfirmed(String seriesKey, String generation, String ownerNodeId, long ask) {
            events.add("leader " + ownerNodeId);
        }

        @Override
        public void opened(String seriesKey, String generation, String ownerNodeId, long ask) {
            events.add("opened " + ownerNodeId);
        }
    }

    private static final class TestClock extends Clock {
        private long now;

        void advance(long millis) {
            now += millis;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now);
        }

        @Override
        public long millis() {
            return now;
        }
    }
}
