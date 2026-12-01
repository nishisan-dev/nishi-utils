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

package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochTestCluster.to;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Líder do registrador de época (8.16.0, desenho T14 rev. 2.2, §4 e §10-6): {@code init}, {@code admit},
 * {@code reset}, {@code forget}, alocação, a regra de uma mudança por slot e as mensagens acionáveis, sobre os nós
 * de produção em memória.
 */
class WriterEpochLeaderTest {

    private static final List<String> ABC = List.of("A", "B", "C");

    private static NgrrdClusterException fails(ErrorCode code, Executable call) {
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class, call);
        assertEquals(code, failure.code(), failure.getMessage());
        return failure;
    }

    private static void assertMessage(NgrrdClusterException failure, String... parts) {
        for (String part : parts) {
            assertTrue(failure.getMessage().contains(part), "mensagem sem '" + part + "': " + failure.getMessage());
        }
    }

    private static WriterEpochTestCluster.LeaderView formed(WriterEpochTestCluster cluster) {
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(cluster.ids(), Set.of());
        return view;
    }

    // ------------------------------------------------------------------------------------------------ init

    @Test
    void semInitAAlocacaoDizRodeWriterEpochInit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
        assertTrue(failure instanceof WriterEpochLeader.NotInitializedException);
        assertMessage(failure, "não inicializado", "rode writer-epoch-init");
    }

    @Test
    void initFormaOSlotUmEAAlocacaoComecaAcimaDoBallot() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        cluster.node("B").prepare(new WriterEpochPrepareRequest(new WriterEpochLineage(40, 1), 1, 40, cluster.inc("B")));
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        WriterEpochLeader.InitResult result = view.leader().init(Set.of("A", "B", "C"), Set.of());
        WriterEpochConfig cfg = result.config();
        assertEquals(1, cfg.mv());
        assertEquals(41, cfg.ballot(), "ballot acima de todo teto lido (o de B)");
        assertEquals(Set.of("A", "B", "C"), cfg.voters().keySet());
        for (String id : ABC) {
            assertTrue(cluster.reg(id).committed());
            assertTrue(cluster.mirrored(id), "espelho marcado depois do init");
        }
        WriterEpochTestCluster.Allocation allocation = view.allocate(2);
        assertNotNull(allocation);
        assertEquals(42, allocation.start());
        assertEquals(43, allocation.end());
    }

    @Test
    void initComNoInalcancavelRecusaESoSegueComAbsent() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        cluster.kill("C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "nó inalcançável: [C]", "liste em --absent");
        WriterEpochLeader.InitResult result = view.leader().init(Set.of("A", "B"), Set.of("C"));
        assertEquals(Set.of("C"), result.absent());
        assertEquals(Set.of("A", "B"), result.config().voters().keySet());
    }

    @Test
    void absentComNoAlcancavelRecusa() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of("C"))),
                "--absent com nó alcançável: [C]");
    }

    @Test
    void initComNoDeVersaoAnteriorDaUnsupportedSemEnviarNada() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        cluster.legacy("C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "nó de versão anterior: [C]");
        assertThrows(AssertionError.class, () -> cluster.lastDelivered(sent -> true), "nada enviado");
    }

    @Test
    void initDuplicadoOuComNoDeLinhagemAlcancavelRecusaComReset() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        WriterEpochTestCluster.LeaderView other = cluster.leader("M", "B", ABC);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> other.leader().init(Set.of("B", "C"), Set.of())),
                "já inicializado ou init anterior incompleto", "writer-epoch-reset --expect A,B,C");
        assertNotNull(view.allocate(1));
    }

    @Test
    void initComEspelhoMarcadoRecusa() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        cluster.mirror("B", true);
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "espelho indica registrador formado em [B]", "writer-epoch-reset --expect B");
    }

    @Test
    void initComTetoCorrompidoEmExpectRecusa() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochState corrupt = WriterEpochState.inMemory("B",
                dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister.blank(77L, 0L, true), () -> 78L, Set.of());
        cluster.add("B", 0L);
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        // Troca o nó B pelo corrompido.
        replace(cluster, "B", corrupt);
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "teto corrompido em [B]", "writer-epoch-reset --expect B");
    }

    @Test
    void initQueFalhaNaCercaPedeParaRepetirSemReset() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        cluster.hold(to("L", Commands.WRITER_EPOCH_PREPARE, "C"));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "init não formou na cerca", "C: sem resposta", "repita writer-epoch-init (não precisa de reset)");
        // Os cercados aceitam um init novo (ballot maior).
        WriterEpochLeader.InitResult again = view.leader().init(Set.of("A", "B"), Set.of());
        assertEquals(1, again.config().mv());
    }

    @Test
    void initQueFalhaDepoisDoAcceptPedeResetDosNosEmSlotUmEReset_InitFunciona() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        cluster.hold(to("L", Commands.WRITER_EPOCH_ACCEPT, "B"));
        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE,
                () -> view.leader().init(Set.of("A", "B"), Set.of()));
        assertMessage(failure, "init não formou depois do ACCEPT", "rode writer-epoch-reset --expect A,B");
        // O init seguinte recusa (A ficou em mv = 1 pendente) e manda o reset.
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "já inicializado ou init anterior incompleto em [A]");
        view.leader().reset(Set.of("A", "B"), "r1");
        assertEquals(1, view.leader().init(Set.of("A", "B"), Set.of()).config().mv());
    }

    @Test
    void verificacaoDaEtapaDoisPegaEncarnacaoTrocadaEmSForaDeE() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        // C perde o arquivo depois da cerca e antes da verificação.
        cluster.before(to("L", Commands.WRITER_EPOCH_ACCEPT, "A"), () -> cluster.loseFile("C"));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().init(Set.of("A", "B"), Set.of())),
                "init não formou depois do ACCEPT", "C: encarnação trocada");
    }

    @Test
    void noCercadoPorInitAbortadoAceitaInitNovo() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochLineage aborted = new WriterEpochLineage(7, 9);
        for (String id : ABC) {
            cluster.node(id).prepare(new WriterEpochPrepareRequest(aborted, 1, 7, cluster.inc(id)));
        }
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", ABC);
        WriterEpochConfig cfg = view.leader().init(Set.of("A", "B", "C"), Set.of()).config();
        assertTrue(cfg.lineage().ballot() > 7);
    }

    // ------------------------------------------------------------------------------------------------ decide

    @Test
    void decideRecusaMaisDeUmaMudancaDeMembroPorSlot() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D", "E");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        WriterEpochConfig c1 = view.leader().init(Set.of("A", "B", "C"), Set.of()).config();
        Map<String, Long> p = c1.voters();
        Map<String, Long> twoAdds = with(p, "D", cluster.inc("D"), "E", cluster.inc("E"));
        Map<String, Long> twoRemovals = without(p, "B", "C");
        Map<String, Long> addAndRemove = without(with(p, "D", cluster.inc("D")), "B");
        Map<String, Long> reincarnationAndAdd = with(p, "B", cluster.inc("B") + 1, "D", cluster.inc("D"));
        for (Map<String, Long> proposal : List.of(twoAdds, twoRemovals, addAndRemove, reincarnationAndAdd)) {
            assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE,
                    () -> view.leader().decide(c1.lineage(), 2, p, proposal, 0)), "uma mudança de membro por slot");
        }
        assertEquals(1, cluster.reg("A").mv(), "nenhuma recusa chega aos nós");
        WriterEpochConfig c2 = view.leader().decide(c1.lineage(), 2, p, with(p, "D", cluster.inc("D")), 0);
        assertEquals(Set.of("A", "B", "C", "D"), c2.voters().keySet());
        assertEquals(2, WriterEpochLeader.changes(p, reincarnationAndAdd));
    }

    // ------------------------------------------------------------------------------------------------ admit

    @Test
    void admitDeNoNovoDecideOSlotSeguinteEJaMembroENoOp() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        WriterEpochLeader.AdmitResult admitted = view.leader().admit("D", false);
        assertEquals("admitido", admitted.action());
        assertEquals(2, admitted.config().mv());
        assertTrue(cluster.reg("D").committed());
        assertEquals("jaMembro", view.leader().admit("D", false).action());
    }

    @Test
    void admitDeMembroAtrasadoComAMesmaEncarnacaoFazSync() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        cluster.hold(to("L", Commands.WRITER_EPOCH_SYNC, "C"));
        view.leader().admit("D", false);
        // C aceitou o slot 2 mas não recebeu o SYNC: atrasado com a mesma encarnação (mv = 2 não comprometido).
        assertEquals(2, cluster.reg("C").mv());
        assertFalse(cluster.reg("C").committed(), "C ficou atrasado");
        assertEquals("sync", view.leader().admit("C", false).action());
        assertEquals(2, cluster.reg("C").mv());
        assertTrue(cluster.reg("C").committed(), "o admit instalou a configuração vigente em C");
    }

    @Test
    void admitDeNoDeOutraLinhagemRecusaComReset() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", List.of("A", "B", "C"));
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        WriterEpochTestCluster.LeaderView other = cluster.leader("M", "D", List.of("D"));
        other.leader().init(Set.of("D"), Set.of());
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("D", false)),
                "D tem registrador de outra linhagem", "writer-epoch-reset --expect D");
    }

    @Test
    void admitDeNoCercadoPorOutroInitRecusaAntesDoDecide() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A"), Set.of());
        cluster.node("Y").prepare(new WriterEpochPrepareRequest(new WriterEpochLineage(90, 3), 1, 90, cluster.inc("Y")));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false)),
                "nó cercado por outro init", "writer-epoch-reset --expect Y");
        assertEquals(1, cluster.reg("A").mv(), "o decide não rodou");
    }

    @Test
    void admitDeReparoFalhaComMembroNaoUtilizavelEDizQual() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.loseFile("B");
        cluster.loseFile("C");
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("B", false)),
                "reencarnação de B exige todos os outros membros utilizáveis", "C: encarnação nova");
    }

    @Test
    void admitComMembroInalcancavelRecusaSemForceEForceNaoDispensaOQuorum() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        cluster.kill("C");
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("D", false)),
                "membro inalcançável: [C]", "--force");
        // Com um membro fora, o --force segue e a maioria {A,B} decide.
        assertEquals("admitido", view.leader().admit("D", true).action());
        // Com dois membros fora de {A,B,C,D}, o --force não dispensa a maioria do decide.
        cluster.kill("B");
        WriterEpochTestCluster.LeaderView fresh = cluster.leader("L2", "A", cluster.ids());
        cluster.add("E", 0L);
        fresh.catalog.add("E");
        NgrrdClusterException failure = assertThrows(NgrrdClusterException.class,
                () -> fresh.leader().admit("E", true));
        assertTrue(failure.getMessage().contains("sem maioria"), failure.getMessage());
        assertFalse(cluster.reg("E").committed(), "E não entrou sem a maioria");
    }

    @Test
    void membroReencarnadoGeraInfoEPendenteDeAdmit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.loseFile("C");
        List<String> logged = capture(WriterEpochLeader.class, () -> assertNotNull(view.allocate(1)));
        assertEquals(List.of("C"), view.leader().pendingAdmit());
        assertTrue(logged.stream().anyMatch(line -> line.contains("NGRRD_WRITER_EPOCH_MEMBER_REINCARNATED node=C")
                && line.contains("writer-epoch-admit C")), String.valueOf(logged));
        view.leader().admit("C", false);
        assertEquals(List.of(), view.leader().pendingAdmit());
    }

    // ------------------------------------------------------------------------------------------------ reset

    @Test
    void resetApagaOsRegistradoresELimpaOEspelhoEAAlocacaoPedeInit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        WriterEpochTestCluster.Allocation before = view.allocate(1);
        view.leader().reset(Set.of("A", "B", "C"), "r");
        for (String id : ABC) {
            assertEquals(0, cluster.reg(id).mv());
            assertFalse(cluster.mirrored(id));
            assertTrue(cluster.reg(id).ceiling() >= before.end(), "teto preservado");
        }
        assertTrue(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1))
                instanceof WriterEpochLeader.NotInitializedException);
        WriterEpochConfig again = view.leader().init(Set.of("A", "B", "C"), Set.of()).config();
        assertTrue(again.ballot() > before.end(), "linhagem nova acima das épocas anteriores");
    }

    @Test
    void resetReentregueNaoTemEfeito() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        view.leader().reset(Set.of("A"), "r");
        WriterEpochTestCluster.Sent ghost = cluster.lastDelivered(to("L", Commands.WRITER_EPOCH_RESET, "A"));
        long inc = cluster.inc("A");
        assertEquals(Outcome.STALE, cluster.deliver("A", ghost.command(), ghost.body()).outcome());
        assertEquals(inc, cluster.inc("A"));
    }

    @Test
    void resetComNoMortoNoCatalogoDeixaOInitSeguirComAbsent() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.kill("C");
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().reset(Set.of("A", "B", "C"), "r")),
                "nó inalcançável: [C]", "tire-o do --expect");
        view.leader().reset(Set.of("A", "B"), "r");
        assertFalse(cluster.mirrored("C"), "o reset limpa a marca do inalcançável");
        assertEquals(Set.of("A", "B"), view.leader().init(Set.of("A", "B"), Set.of("C")).config().voters().keySet());
    }

    @Test
    void noAntigoQueVoltaDepoisDeResetEInitEForeignEVoltaPorResetEAdmit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        // C fica parado durante o reset e o init (está em --absent), depois volta com a linhagem antiga.
        view.unreachable.add("C");
        view.leader().reset(Set.of("A", "B"), "r");
        view.leader().init(Set.of("A", "B"), Set.of("C"));
        view.unreachable.clear();
        assertNotNull(view.allocate(1));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("C", false)),
                "C tem registrador de outra linhagem", "writer-epoch-reset --expect C");
        view.leader().reset(Set.of("C"), "r2");
        assertEquals("admitido", view.leader().admit("C", false).action());
    }

    // ------------------------------------------------------------------------------------------------ forget

    @Test
    void forgetDeMembroDecideSemEleEForaDeCsNaoMexeEmNada() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        view.leader().forget("D");
        assertEquals(1, cluster.reg("A").mv(), "D fora de C_s: nenhum decide");
        cluster.kill("C");
        view.leader().forget("C");
        assertEquals(Set.of("A", "B"), cluster.reg("A").voters().keySet());
        assertEquals(2, cluster.reg("A").mv());
    }

    @Test
    void forgetDoUnicoVotanteRecusaESemRegistradorNaoFazNada() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().forget("B");
        view.leader().init(Set.of("B"), Set.of());
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().forget("B")),
                "único votante", "writer-epoch-reset");
    }

    // ------------------------------------------------------------------------------------------------ alocação

    @Test
    void linhagemMortaDepoisDeResetRefazOEnsureConfigNaMesmaChamada() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView old = formed(cluster);
        assertNotNull(old.allocate(1));
        WriterEpochTestCluster.LeaderView admin = cluster.leader("M", "B", ABC);
        admin.leader().reset(Set.of("A", "B", "C"), "r");
        admin.leader().init(Set.of("A", "B", "C"), Set.of());
        // O líder antigo tem a linhagem morta em cache: refaz o ensureConfig e aloca na nova.
        WriterEpochTestCluster.Allocation allocation = old.allocate(1);
        assertNotNull(allocation, String.valueOf(old.lastFailure));
        assertEquals(cluster.reg("A").lineage(), allocation.lineage());
        assertFalse(cluster.repeated());
    }

    @Test
    void membroSemRespostaEmKOndasViraUnsupportedComAAcao() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.kill("B");
        cluster.kill("C");
        NgrrdClusterException first = fails(ErrorCode.TIMEOUT, () -> view.leader().allocate(1));
        assertMessage(first, "tente de novo");
        fails(ErrorCode.TIMEOUT, () -> view.leader().allocate(1));
        NgrrdClusterException stable = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
        // Sem maioria possível, forget-node B não decide (precisa da maioria de {A,B,C}): a saída é subir os nós ou,
        // se estão parados para sempre, reset dos vivos e init com eles em --absent.
        assertMessage(stable, "B: sem resposta em 3 ondas seguidas", "saída: suba B,C",
                "rode writer-epoch-reset --expect A e writer-epoch-init --expect A --absent B,C");
        assertFalse(stable.getMessage().contains("forget-node B"), stable.getMessage());
        assertFalse(stable.getMessage().contains("forget-node C"), stable.getMessage());

        view.leader().reset(Set.of("A"), "parados");
        assertEquals(Set.of("A"), view.leader().init(Set.of("A"), Set.of("B", "C")).config().voters().keySet());
        assertNotNull(view.allocate(1), String.valueOf(view.lastFailure));
    }

    /**
     * Com maioria ainda possível sem o nó parado, {@code forget-node} dele decide: a sugestão continua na recusa
     * transitória, e segui-la funciona.
     */
    @Test
    void forgetNodeDoParadoContinuaSugeridoEnquantoHaMaioriaSemEle() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.kill("C");
        for (int i = 0; i < WriterEpochLeader.K_MISSES; i++) {
            assertNotNull(view.allocate(1), String.valueOf(view.lastFailure));
        }
        assertTrue(view.leader().snapshot().misses().getOrDefault("C", 0) >= WriterEpochLeader.K_MISSES,
                String.valueOf(view.leader().snapshot().misses()));
        view.unreachable.add("B");
        NgrrdClusterException failure = fails(ErrorCode.TIMEOUT, () -> view.leader().allocate(1));
        assertMessage(failure, "C: sem resposta em", "rode forget-node C", "sem resposta útil: [B]");

        view.unreachable.clear();
        view.leader().forget("C");
        assertEquals(Set.of("A", "B"), cluster.reg("A").voters().keySet());
        assertNotNull(view.allocate(1), String.valueOf(view.lastFailure));
    }

    @Test
    void empateDeBallotEntreLinhagensDaUnsupportedESevere() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B");
        WriterEpochTestCluster.LeaderView a = cluster.leader("LA", "A", List.of("A"));
        a.leader().init(Set.of("A"), Set.of());
        WriterEpochTestCluster.LeaderView b = cluster.leader("LB", "B", List.of("B"));
        b.leader().init(Set.of("B"), Set.of());
        assertEquals(cluster.reg("A").lineage().ballot(), cluster.reg("B").lineage().ballot());
        WriterEpochTestCluster.LeaderView both = cluster.leader("L", "A", List.of("A", "B"));
        List<String> logged = capture(WriterEpochLeader.class, () -> assertMessage(
                fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> both.leader().allocate(1)),
                "duas linhagens com o mesmo ballot", "writer-epoch-reset"));
        assertTrue(logged.stream().anyMatch(line -> line.contains("NGRRD_WRITER_EPOCH_LINEAGE_TIE")), String.valueOf(logged));
    }

    @Test
    void loteDeKPedidosReservaKValoresConsecutivosELinearizaveis() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        WriterEpochTestCluster.Allocation first = view.allocate(5);
        WriterEpochTestCluster.Allocation second = view.allocate(1);
        assertEquals(first.start() + 4, first.end());
        assertTrue(second.start() > first.end());
        WriterEpochTestCluster.LeaderView other = cluster.leader("M", "B", ABC);
        WriterEpochTestCluster.Allocation third = other.allocate(1);
        assertTrue(third.start() > second.end(), "outro líder começa acima");
    }

    // ------------------------------------------------------------------------------------------------ apoio

    private static Map<String, Long> with(Map<String, Long> base, Object... pairs) {
        Map<String, Long> out = new TreeMap<>(base);
        for (int i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], ((Number) pairs[i + 1]).longValue());
        }
        return out;
    }

    private static Map<String, Long> without(Map<String, Long> base, String... ids) {
        Map<String, Long> out = new TreeMap<>(base);
        for (String id : ids) {
            out.remove(id);
        }
        return out;
    }

    private static void replace(WriterEpochTestCluster cluster, String id, WriterEpochState state) {
        try {
            java.lang.reflect.Field field = WriterEpochTestCluster.class.getDeclaredField("nodes");
            field.setAccessible(true);
            @SuppressWarnings("unchecked")
            Map<String, WriterEpochState> nodes = (Map<String, WriterEpochState>) field.get(cluster);
            nodes.put(id, state);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    static List<String> capture(Class<?> source, Runnable action) {
        Logger logger = Logger.getLogger(source.getName());
        List<String> lines = new java.util.concurrent.CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getLevel() + " " + record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(handler);
        try {
            action.run();
        } finally {
            logger.removeHandler(handler);
        }
        return lines;
    }

    // ------------------------------------------------------------------------------------------------ revisão do Refuter

    /**
     * M-1: votantes sem resposta não são "registrador não inicializado". C_s = {A,B,C,T}, T morto, líder D fora de
     * C_s e sem resposta de A, B e C: o {@code forget} de T não pode seguir só com o catálogo, e a alocação é
     * transitória, não UNSUPPORTED.
     */
    @Test
    void silencioDosVotantesNaoEAusenciaDeRegistradorNoForgetNemNaAlocacao() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "T", "D");
        WriterEpochTestCluster.LeaderView first = cluster.leader("L", "A", cluster.ids());
        first.leader().init(Set.of("A", "B", "C", "T"), Set.of());
        cluster.kill("T");
        WriterEpochTestCluster.LeaderView d = cluster.leader("LD", "D", cluster.ids());
        d.unreachable.addAll(Set.of("A", "B", "C"));

        NgrrdClusterException forget = fails(ErrorCode.TIMEOUT, () -> d.leader().forget("T"));
        assertTrue(forget instanceof WriterEpochLeader.UnknownConfigException, forget.toString());
        assertMessage(forget, "sem resposta de [A, B, C, T]", "não dá para saber",
                "writer-epoch-init --expect <nós vivos> --absent A,B,C,T");
        assertEquals(Set.of("A", "B", "C", "T"), cluster.reg("A").voters().keySet(), "nada foi decidido");
        assertMessage(fails(ErrorCode.TIMEOUT, () -> d.leader().allocate(1)), "sem resposta de");

        // Com os votantes de volta, o forget decide C_s sem T.
        d.unreachable.clear();
        d.leader().forget("T");
        assertEquals(Set.of("A", "B", "C"), cluster.reg("A").voters().keySet());
    }

    /** Sem silêncio e sem registrador formado, continua "não inicializado" (e o forget é só catálogo). */
    @Test
    void semSilencioESemRegistradorContinuaNaoInicializado() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
        assertTrue(failure instanceof WriterEpochLeader.NotInitializedException, failure.toString());
        view.leader().forget("B");
    }

    /** Ondas que param assim que {@code enough} aceita o prefixo das respostas, na ordem dos alvos (como a de produção). */
    private static WriterEpochLeader.Waves stoppingEarly(WriterEpochLeader.Waves inner) {
        return (calls, enough) -> {
            Map<String, WriterEpochReply> all = inner.send(calls, enough);
            Map<String, WriterEpochReply> prefix = new TreeMap<>();
            for (Map.Entry<String, WriterEpochReply> entry : all.entrySet()) {
                if (enough.test(prefix)) {
                    break;
                }
                prefix.put(entry.getKey(), entry.getValue());
            }
            return prefix;
        };
    }

    /**
     * B-1: alvo que a onda nem esperou (parou na maioria) não conta como falta para o K, e a mensagem de onda sem
     * maioria não lista resposta útil como "sem resposta útil".
     */
    @Test
    void faltaSoContaParaQuemFoiEsperadoEMensagemNaoListaRespostaUtil() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        WriterEpochLeader leader = new WriterEpochLeader(stoppingEarly(view.waves()), view.environment("A"), Set.of());
        leader.init(cluster.ids(), Set.of());
        for (int i = 0; i < 2 * WriterEpochLeader.K_MISSES; i++) {
            leader.allocate(1);
        }
        assertFalse(leader.snapshot().misses().containsKey("C"),
                "C, lento mas sadio, nunca foi esperado: " + leader.snapshot().misses());

        cluster.kill("B");
        cluster.kill("C");
        NgrrdClusterException failure = fails(ErrorCode.TIMEOUT, () -> leader.allocate(1));
        assertMessage(failure, "sem resposta útil: [B, C]");
        assertFalse(failure.getMessage().contains("ACCEPTED"), failure.getMessage());
    }

    /** B-2: reencarnação do único votante não é decidível; a recusa manda reset + init, não admit. */
    @Test
    void reencarnacaoDoUnicoVotanteMandaResetEInit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("B"), Set.of());
        cluster.loseFile("B");
        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("B", false));
        assertMessage(failure, "único votante", "writer-epoch-reset --expect B", "writer-epoch-init");
        assertFalse(failure.getMessage().contains("rode writer-epoch-admit B"), failure.getMessage());
    }

    /** B-3: o admit de um membro atrasado confere a resposta do SYNC. */
    @Test
    void admitDeMembroAtrasadoConfereARespostaDoSync() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "D");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C"), Set.of());
        cluster.hold(to("L", Commands.WRITER_EPOCH_SYNC, "C"));
        view.leader().admit("D", false);
        cluster.hold(to("L", Commands.WRITER_EPOCH_SYNC, "C"));
        assertMessage(fails(ErrorCode.TIMEOUT, () -> view.leader().admit("C", false)), "SYNC do admit",
                "writer-epoch-admit C");
        assertFalse(cluster.reg("C").committed(), "C continua atrasado");
        assertEquals("sync", view.leader().admit("C", false).action());
        assertTrue(cluster.reg("C").committed());
    }

    /** Init de E = {A,B}, S = {A,B,X}, com um init concorrente cercando X entre a etapa 1 e a etapa 2. */
    private static Object initWithForeignFence(Set<WriterEpochMutation> leaderMutations) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids(), leaderMutations);
        cluster.before(to("L", Commands.WRITER_EPOCH_ACCEPT, "A"), () -> assertEquals(Outcome.PROMISED,
                cluster.node("X").prepare(new WriterEpochPrepareRequest(new WriterEpochLineage(1_000_000L, 77L), 1,
                        1_000_000L, cluster.inc("X"))).outcome()));
        try {
            view.leader().init(Set.of("A", "B"), Set.of());
        } catch (NgrrdClusterException e) {
            return e;
        }
        try {
            return view.leader().admit("X", false);
        } catch (NgrrdClusterException e) {
            return "formou; admit de X: " + e.getMessage();
        }
    }

    /**
     * M-2, decisão 20: a etapa 2 do init confere a cerca própria em S ∖ E. Verde: o init falha fechado ("cerca de
     * outro init"). Vermelho (gancho {@code INIT_NO_OWN_FENCE_CHECK}): o init forma com X cercado por outro init, e
     * X não entra por admit (o H2 na formação).
     */
    @Test
    void decisaoVinteEtapaDoisConfereACercaPropriaEmSForaDeE() {
        Object green = initWithForeignFence(Set.of());
        assertTrue(green instanceof NgrrdClusterException, String.valueOf(green));
        assertMessage((NgrrdClusterException) green, "init não formou depois do ACCEPT", "X: cerca de outro init");

        Object red = initWithForeignFence(Set.of(WriterEpochMutation.INIT_NO_OWN_FENCE_CHECK));
        assertTrue(red instanceof String && ((String) red).contains("nó cercado por outro init"),
                "sem a conferência da cerca própria o init forma com X cercado: " + red);
    }

    /**
     * B-7: o comando de admin tem prazo total (lock e ondas), passado a cada onda, para terminar com a recusa da
     * etapa antes de o cliente desistir; a alocação comum não tem prazo total.
     */
    @Test
    void comandoDeAdminPassaOPrazoTotalATodasAsOndas() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        WriterEpochLeader.Waves inner = view.waves();
        List<Long> deadlines = new java.util.ArrayList<>();
        WriterEpochLeader.Waves recording = new WriterEpochLeader.Waves() {
            @Override
            public Map<String, WriterEpochReply> send(Map<String, WriterEpochLeader.Call> calls,
                    java.util.function.Predicate<Map<String, WriterEpochReply>> enough) {
                return send(calls, enough, 0L);
            }

            @Override
            public Map<String, WriterEpochReply> send(Map<String, WriterEpochLeader.Call> calls,
                    java.util.function.Predicate<Map<String, WriterEpochReply>> enough, long deadlineNanos) {
                deadlines.add(deadlineNanos);
                return inner.send(calls, enough);
            }
        };
        WriterEpochAllocator allocator = new WriterEpochAllocator(
                new WriterEpochLeader(recording, view.environment("A"), Set.of()));
        long started = System.nanoTime();
        allocator.init(cluster.ids(), Set.of(), java.time.Duration.ofSeconds(5), java.time.Duration.ofMillis(800));
        assertTrue(deadlines.size() >= 4, "as quatro ondas do init: " + deadlines);
        for (long deadline : deadlines) {
            assertTrue(deadline > 0 && deadline - started <= 850_000_000L, "prazo total em cada onda: " + deadlines);
        }
        // B-b: as ondas antes do SYNC usam 75% do prazo; o SYNC (a última onda do init) tem a fatia reservada.
        long sync = deadlines.get(deadlines.size() - 1);
        for (long deadline : deadlines.subList(0, deadlines.size() - 1)) {
            assertTrue(deadline < sync && deadline - started <= 650_000_000L, "antes do SYNC: " + deadlines);
        }
        deadlines.clear();
        allocator.acquire("t", java.time.Duration.ofSeconds(5));
        assertTrue(deadlines.stream().allMatch(deadline -> deadline == 0L), "alocação sem prazo total: " + deadlines);
    }

    /**
     * M-1, antes do init: um nó do catálogo parado faz o acquire e o forget pedirem o init com {@code --absent}; a
     * saída indicada funciona.
     */
    @Test
    void antesDoInitNoParadoPedeInitComAbsentEASaidaFunciona() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        cluster.kill("X");
        String exit = "writer-epoch-init --expect <nós vivos> --absent X";
        assertMessage(fails(ErrorCode.TIMEOUT, () -> view.leader().allocate(1)), "sem resposta de [X]", exit);
        assertMessage(fails(ErrorCode.TIMEOUT, () -> view.leader().forget("X")), "sem resposta de [X]", exit);

        view.unreachable.add("X");
        view.leader().init(Set.of("A", "B"), Set.of("X"));
        view.leader().forget("X");
        assertNotNull(view.allocate(1));
    }

    /** {@code PREPARE{1}} de um init abortado (linhagem estranha) entregue agora a {@code node}. */
    private static void lateForeignPrepare(WriterEpochTestCluster cluster, String node) {
        assertEquals(Outcome.PROMISED, cluster.node(node).prepare(new WriterEpochPrepareRequest(
                new WriterEpochLineage(1_000_000L, 77L), 1, 1_000_000L, cluster.inc(node))).outcome());
    }

    /**
     * M-4 (B), resíduo de ponta a ponta: C_s = {A} e um {@code PREPARE{1}} de init abortado chega a Y entre a
     * releitura e o SYNC do admit. A configuração {A,Y} fica escolhida com Y cercado; a recusa dá a saída exata
     * (reset dos dois e init), que é aplicada aqui e leva a {A,Y} funcional, com acquire, forget e admit.
     */
    @Test
    void m4CercaAtrasadaAntesDoSyncDaSaidaExataEASaidaRecuperaOsDois() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A"), Set.of());
        cluster.before(to("L", Commands.WRITER_EPOCH_SYNC, "Y"), () -> lateForeignPrepare(cluster, "Y"));

        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false));
        assertMessage(failure, "Y foi cercado por outro init antes do SYNC", "não há saída por admit nem por forget",
                "rode writer-epoch-reset --expect A,Y e writer-epoch-init --expect A,Y");
        // O estado do resíduo: {A,Y} escolhida, Y cercado, nenhuma alocação possível.
        assertEquals(Set.of("A", "Y"), cluster.reg("A").voters().keySet());
        assertEquals(0, cluster.reg("Y").mv());
        assertEquals(new WriterEpochLineage(1_000_000L, 77L), cluster.reg("Y").fenceLineage());
        assertEquals(null, view.allocate(1));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false)), "nó cercado");

        // A saída exata da mensagem.
        view.leader().reset(Set.of("A", "Y"), "m4");
        view.leader().init(Set.of("A", "Y"), Set.of());
        assertNotNull(view.allocate(1));
        view.leader().forget("Y");
        assertEquals(Set.of("A"), cluster.reg("A").voters().keySet());
        assertEquals("admitido", view.leader().admit("Y", false).action());
        assertNotNull(view.allocate(1));
        assertEquals(Set.of("A", "Y"), cluster.reg("Y").voters().keySet());
    }

    /**
     * M-4 (C): a cerca estranha chega entre a pré-checagem e o ACCEPT; a releitura (só um READ) recusa antes do
     * ACCEPT, sem mudar a configuração, e a saída indicada (reset de Y e admit) funciona.
     */
    @Test
    void m4CercaAtrasadaAntesDoAcceptERecusadaPelaReleituraSemMudarAConfiguracao() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A"), Set.of());
        cluster.before(to("L", Commands.WRITER_EPOCH_PREPARE, "A"), () -> lateForeignPrepare(cluster, "Y"));

        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false));
        assertMessage(failure, "durante o admit, antes do ACCEPT", "nada foi aceito",
                "rode writer-epoch-reset --expect Y e repita writer-epoch-admit Y");
        assertEquals(1, cluster.reg("A").mv(), "a configuração não mudou");
        assertTrue(cluster.reg("A").committed());
        assertNotNull(view.allocate(1));

        view.leader().reset(Set.of("Y"), "m4c");
        assertEquals("admitido", view.leader().admit("Y", false).action());
        assertNotNull(view.allocate(1));
    }

    /**
     * M-4 (B) com mais de um membro: a configuração {A,B,Y} vale sem Y, a recusa manda reset de Y e admit, e essa
     * saída funciona (reencarnação com os outros membros utilizáveis).
     */
    @Test
    void m4CercaAtrasadaComDoisMembrosMandaResetDoNoEAdmit() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "Y");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B"), Set.of());
        cluster.before(to("L", Commands.WRITER_EPOCH_SYNC, "Y"), () -> lateForeignPrepare(cluster, "Y"));

        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false)),
                "instalada na maioria", "rode writer-epoch-reset --expect Y e writer-epoch-admit Y");
        assertNotNull(view.allocate(1), "{A,B,Y} aloca sem Y");

        view.leader().reset(Set.of("Y"), "m4b");
        assertEquals("admitido", view.leader().admit("Y", false).action());
        assertNotNull(view.allocate(1));
        assertTrue(cluster.reg("Y").committed());
    }

    /**
     * Espelho autorreparável: uma marca de votante apagada por um status gravado fora do lock do nó (reporter no
     * caminho da 8.15) volta na alocação seguinte, sem esperar uma troca de configuração.
     */
    @Test
    void marcaDeVotantePerdidaNoEspelhoVoltaNaAlocacaoSeguinte() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        assertTrue(cluster.mirrored("B"));
        cluster.mirror("B", false);
        assertNotNull(view.allocate(1));
        assertTrue(cluster.mirrored("B"), "a alocação reafirma o espelho");
    }

    /** M-c: o admit de quem já é membro ("jaMembro") também reafirma a marca de votante apagada. */
    @Test
    void admitDeQuemJaEMembroReafirmaAMarcaDeVotante() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C");
        WriterEpochTestCluster.LeaderView view = formed(cluster);
        cluster.mirror("B", false);
        assertEquals("jaMembro", view.leader().admit("B", false).action());
        assertTrue(cluster.mirrored("B"), "o admit jaMembro reafirma o espelho");
    }

    private static final String M4_EXACT_EXIT = "rode writer-epoch-reset --expect A,Y e writer-epoch-init --expect A,Y";

    /** Estado do resíduo da M-4: C_s = {A}, admit de Y com a cerca estranha chegando antes do SYNC. */
    private static WriterEpochTestCluster.LeaderView m4Residue(WriterEpochTestCluster cluster) {
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A"), Set.of());
        cluster.before(to("L", Commands.WRITER_EPOCH_SYNC, "Y"), () -> lateForeignPrepare(cluster, "Y"));
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false)), M4_EXACT_EXIT);
        return view;
    }

    /** Segue a saída exata e confere {A,Y} funcional: acquire, forget e admit. */
    private static void followExactExit(WriterEpochTestCluster cluster, WriterEpochTestCluster.LeaderView view) {
        view.leader().reset(Set.of("A", "Y"), "m4");
        view.leader().init(Set.of("A", "Y"), Set.of());
        assertNotNull(view.allocate(1));
        view.leader().forget("Y");
        assertEquals("admitido", view.leader().admit("Y", false).action());
        assertNotNull(view.allocate(1));
        assertEquals(Set.of("A", "Y"), cluster.reg("Y").voters().keySet());
    }

    /**
     * M-a: depois do resíduo, toda resposta dá a saída exata, e não só a primeira (o acquire não fica em TIMEOUT
     * falso: o FENCED do SYNC no lugar não conta como reinstalado). Seguir a saída a partir de qualquer uma delas
     * recupera {A,Y}.
     */
    @Test
    void m4DepoisDoResiduoTodaRespostaDaASaidaExataESeguiLaDeQualquerUmaRecupera() {
        for (String entry : List.of("acquire", "admit", "segunda chamada", "forget")) {
            WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
            WriterEpochTestCluster.LeaderView view = m4Residue(cluster);
            NgrrdClusterException failure = switch (entry) {
                case "acquire" -> fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
                case "admit" -> fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false));
                case "forget" -> fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().forget("Y"));
                default -> {
                    fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
                    yield fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
                }
            };
            assertMessage(failure, M4_EXACT_EXIT, "não há saída por admit nem por forget");
            assertFalse(failure.getMessage().contains("writer-epoch-admit Y"), entry + ": " + failure.getMessage());
            followExactExit(cluster, view);
        }
    }

    /**
     * M-a, o laço antigo (vermelho no código anterior): seguir "reset de Y e admit Y" deixava Y reencarnado numa
     * configuração de dois, e a recusa seguinte mandava de novo "writer-epoch-admit Y". Agora a resposta depois
     * desse passo também dá a saída exata, que recupera.
     */
    @Test
    void m4SaidaAntigaDeResetDeYEAdmitNaoEntraEmLaco() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
        WriterEpochTestCluster.LeaderView view = m4Residue(cluster);
        view.leader().reset(Set.of("Y"), "antiga");
        for (Executable call : List.<Executable>of(() -> view.leader().admit("Y", false),
                () -> view.leader().allocate(1))) {
            NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, call);
            assertMessage(failure, M4_EXACT_EXIT);
            assertFalse(failure.getMessage().contains("rode writer-epoch-admit Y"), failure.getMessage());
        }
        followExactExit(cluster, view);
    }

    private static final String STOPPED_Y_EXIT =
            "rode writer-epoch-reset --expect A e writer-epoch-init --expect A --absent Y";

    /**
     * Resíduo da M-4 com Y parado: forget e acquire repetidos recusam sem mandar {@code forget-node Y} (o forget
     * decide com a maioria de {A,Y}, impossível sem Y) e dão a saída que funciona: subir Y ou, se ele está parado
     * para sempre, reset de A e init com Y em --absent.
     */
    private static void assertStoppedResidue(WriterEpochTestCluster.LeaderView view, String entry) {
        view.unreachable.add("Y");
        NgrrdClusterException last = null;
        int unsupported = 0;
        for (int i = 0; i < 4; i++) {
            boolean forget = entry.equals("forget") || (entry.equals("alternado") && i % 2 == 1);
            Executable call = forget ? () -> view.leader().forget("Y") : () -> view.leader().allocate(1);
            last = assertThrows(NgrrdClusterException.class, call);
            String message = last.getMessage();
            assertFalse(message.contains("forget-node Y"), entry + " #" + i + ": " + message);
            if (last.code() == ErrorCode.UNSUPPORTED_BY_NODE) {
                unsupported++;
                assertMessage(last, "Y: sem resposta em", "saída: suba Y", STOPPED_Y_EXIT);
            } else {
                assertEquals(ErrorCode.TIMEOUT, last.code(), message);
            }
        }
        assertEquals(ErrorCode.UNSUPPORTED_BY_NODE, last.code(), last.getMessage());
        assertTrue(unsupported >= 3, entry + ": " + unsupported + " recusas estáveis em 4");
    }

    /**
     * Resíduo da M-4 com Y parado: a recusa, com forget e acquire repetidos, manda subir Y e não rodar
     * {@code forget-node Y}; seguindo a saída (Y sobe), a resposta seguinte é a saída exata do resíduo, que recupera
     * {A,Y}.
     */
    @Test
    void m4ResiduoComYParadoMandaSubirYENaoForgetNodeESubirRecupera() {
        for (String entry : List.of("acquire", "forget", "alternado")) {
            WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
            WriterEpochTestCluster.LeaderView view = m4Residue(cluster);
            assertStoppedResidue(view, entry);

            view.unreachable.clear();
            NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().allocate(1));
            assertMessage(failure, M4_EXACT_EXIT, "não há saída por admit nem por forget");
            followExactExit(cluster, view);
        }
    }

    /**
     * Resíduo da M-4 com Y parado para sempre: a alternativa da recusa (reset de A e init com Y em --absent) forma
     * {A}, que aloca; Y, quando volta, entra por reset dele e admit.
     */
    @Test
    void m4ResiduoComYParadoParaSempreSaiPorResetEInitComAbsent() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "Y");
        WriterEpochTestCluster.LeaderView view = m4Residue(cluster);
        assertStoppedResidue(view, "alternado");

        view.leader().reset(Set.of("A"), "parado");
        assertEquals(Set.of("A"), view.leader().init(Set.of("A"), Set.of("Y")).config().voters().keySet());
        assertNotNull(view.allocate(1), String.valueOf(view.lastFailure));

        view.unreachable.clear();
        assertMessage(fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> view.leader().admit("Y", false)),
                "writer-epoch-reset --expect Y");
        view.leader().reset(Set.of("Y"), "volta");
        assertEquals("admitido", view.leader().admit("Y", false).action());
        assertNotNull(view.allocate(1), String.valueOf(view.lastFailure));
        assertEquals(Set.of("A", "Y"), cluster.reg("Y").voters().keySet());
        assertFalse(cluster.repeated());
    }

    /** B-b: o backoff de uma rodada recusada respeita o prazo total do comando (não dorme depois dele). */
    @Test
    void backoffRespeitaOPrazoTotalDoComando() {
        List<Long> seen = new java.util.ArrayList<>();
        WriterEpochLeader.Environment env = new WriterEpochLeader.Environment() {
            @Override public String self() { return "A"; }
            @Override public Set<String> catalogNodes() { return Set.of(); }
            @Override public Set<String> meshStorageNodes() { return Set.of(); }
            @Override public boolean reachable(String node) { return false; }
            @Override public boolean supportsRegister(String node) { return false; }
            @Override public boolean mirrorVoter(String node) { return false; }
            @Override public boolean mirrorHistory() { return false; }
            @Override public void mirror(Map<String, Long> voters) { }
            @Override public void clearMirror(java.util.Collection<String> nodes) { }
            @Override public boolean caughtUp() { return true; }
            @Override public long nowMillis() { return 0L; }
            @Override public long jitter() { return 0L; }
            @Override public long nonce() { return 1L; }
            @Override public void backoff() { seen.add(-1L); }
        };
        env.backoff(System.nanoTime() - 1L);
        assertEquals(List.of(), seen, "com o prazo vencido não há backoff");
        env.backoff(0L);
        env.backoff(System.nanoTime() + 1_000_000_000L);
        assertEquals(List.of(-1L, -1L), seen);
    }

    // ------------------------------------------------------------------------------------------------ B-a

    /** B-a: sem a flag, o forget de nó parado antes do init recusa com o motivo e as duas saídas. */
    @Test
    void forgetDeNoParadoAntesDoInitSemAFlagRecusaComAsDuasSaidas() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        cluster.kill("X");
        NgrrdClusterException failure = fails(ErrorCode.TIMEOUT, () -> view.leader().forget("X", false));
        assertMessage(failure, "não dá para saber se o registrador foi inicializado",
                "writer-epoch-init --expect <nós vivos> --absent X", "forget-node X --assume-uninitialized",
                "só é seguro nesse caso", "nunca rodou writer-epoch-init");
    }

    /** B-a: com a flag, segue só com o catálogo, com WARN e métrica. */
    @Test
    void forgetComAssumeUninitializedSegueComWarnEMetrica() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        cluster.kill("X");
        WriterEpochAllocator allocator = new WriterEpochAllocator(view.leader());
        List<String> logged = capture(WriterEpochLeader.class, () -> assertEquals("removido", allocator.forget("X",
                true, () -> "removido", java.time.Duration.ofSeconds(5), null)));
        assertTrue(logged.stream().anyMatch(line -> line.contains("NGRRD_WRITER_EPOCH_FORGET_ASSUMED_UNINITIALIZED")
                && line.contains("node=X")), String.valueOf(logged));
        assertEquals(1L, allocator.metrics().get("writerEpoch.forgetAssumedUninitialized"));
    }

    /** B-a: com a marca de votante no espelho, a flag não basta; a saída é init/reset. */
    @Test
    void forgetComAssumeUninitializedRecusaQuandoOEspelhoMarcaOAlvo() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        cluster.kill("X");
        cluster.mirror("X", true);
        WriterEpochAllocator allocator = new WriterEpochAllocator(view.leader());
        NgrrdClusterException failure = fails(ErrorCode.UNSUPPORTED_BY_NODE, () -> allocator.forget("X", true,
                () -> "removido", java.time.Duration.ofSeconds(5), null));
        assertMessage(failure, "o espelho marca X como votante", "--assume-uninitialized não basta",
                "writer-epoch-reset", "writer-epoch-init");
        assertEquals(0L, allocator.metrics().get("writerEpoch.forgetAssumedUninitialized"));
    }

    /** B-a: com o registrador inicializado, a flag não muda nada: o forget de um votante segue pelo decide. */
    @Test
    void assumeUninitializedNaoMudaOForgetComRegistradorInicializado() {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster("A", "B", "C", "X");
        WriterEpochTestCluster.LeaderView view = cluster.leader("L", "A", cluster.ids());
        view.leader().init(Set.of("A", "B", "C", "X"), Set.of());
        cluster.kill("X");
        WriterEpochAllocator allocator = new WriterEpochAllocator(view.leader());
        allocator.forget("X", true, () -> "removido", java.time.Duration.ofSeconds(5), null);
        assertEquals(Set.of("A", "B", "C"), cluster.reg("A").voters().keySet(), "decidiu C_s sem X");
        assertEquals(0L, allocator.metrics().get("writerEpoch.forgetAssumedUninitialized"));
    }
}
