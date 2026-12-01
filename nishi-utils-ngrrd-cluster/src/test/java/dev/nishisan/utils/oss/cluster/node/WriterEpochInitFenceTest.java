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

import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ADMIT_NO_PRECHECK;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.FENCE_BY_BALLOT;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.INIT_NO_VERIFY;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.MULTI_CHANGE;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.PREPARE_NO_INCARNATION;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.RESET_NO_EXPECTED;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_FLOOR;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochTestCluster.to;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Roteiros determinísticos do registrador de época (8.16.0, desenho T14 rev. 2.2, §10-2): portes de
 * {@code sync_tardio2.py}, {@code ghost_prepare.py}, {@code toctou2.py} (variantes a, b, c, c2, d e e), {@code h2.py}
 * e {@code multichange.py}, com os nós e os líderes de produção. Cada roteiro roda com as regras (verde) e com o
 * mutante ligado por gancho de teste (vermelho); o vermelho é afirmado como detecção.
 */
class WriterEpochInitFenceTest {

    private static final String READ = Commands.WRITER_EPOCH_READ;
    private static final String PREPARE = Commands.WRITER_EPOCH_PREPARE;
    private static final String PROMISE = Commands.WRITER_EPOCH_PROMISE;
    private static final String SYNC = Commands.WRITER_EPOCH_SYNC;

    @BeforeAll
    static void quiet() {
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(Level.WARNING);
        }
    }

    private static Set<WriterEpochMutation> none() {
        return EnumSet.noneOf(WriterEpochMutation.class);
    }

    private static Set<WriterEpochMutation> of(WriterEpochMutation... mutations) {
        return EnumSet.copyOf(List.of(mutations));
    }

    /** Alocações da linhagem antiga devolvidas depois de {@code tStar} que repetem uma época da linhagem nova. */
    private static boolean lateRepeat(WriterEpochTestCluster cluster, String oldLeader, int tStar) {
        List<WriterEpochTestCluster.Allocation> all = cluster.allocations;
        for (int i = tStar; i < all.size(); i++) {
            WriterEpochTestCluster.Allocation late = all.get(i);
            if (!late.leader().equals(oldLeader)) {
                continue;
            }
            for (WriterEpochTestCluster.Allocation other : all) {
                if (!other.leader().equals(oldLeader) && !other.lineage().equals(late.lineage())
                        && other.overlaps(late)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void log(String scenario, Set<WriterEpochMutation> mutations, Object result,
            WriterEpochTestCluster cluster) {
        List<String> allocations = new ArrayList<>();
        for (WriterEpochTestCluster.Allocation a : cluster.allocations) {
            allocations.add(a.leader() + "[" + a.start() + "," + a.end() + "]");
        }
        System.out.println("WRITER_EPOCH_ROTEIRO " + scenario + " mutantes=" + mutations + " resultado=" + result
                + " alocações=" + allocations);
    }

    // ------------------------------------------------------------------------------------------------ H1

    /**
     * H1 ({@code sync_tardio2.py}): a linhagem antiga {@code {A}} admite N com o SYNC e o PROMISE do slot 2 em
     * trânsito; A perde o arquivo (ou morre, com {@code --absent}); um {@code init} forma a linhagem nova; os pedidos
     * em trânsito chegam a N. Devolve se a linhagem antiga repetiu época depois de {@code t*}.
     */
    static boolean syncTardio(Set<WriterEpochMutation> mutations, boolean absent) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(mutations);
        // Espelho com escritas perdidas: só as regras do nó protegem (o espelho é defesa conservadora do init).
        cluster.mirrorLost = true;
        cluster.add("A", 100L);
        cluster.add("N", 0L);
        cluster.add("M", 0L);
        WriterEpochTestCluster.LeaderView l0 = cluster.leader("L0", "A", List.of("A"), mutations);
        l0.leader().init(Set.of("A"), Set.of());
        assertNotNull(l0.allocate(49));
        cluster.hold(to("L0", SYNC, "N"));
        try {
            l0.leader().admit("N", false);
        } catch (RuntimeException expected) {
            // o SYNC em N ficou em trânsito: a configuração {A, N} está escolhida, mas o decide não confirmou
        }
        int[] tStar = {0};
        cluster.before(to("L0", PROMISE, "N"), () -> {
            WriterEpochTestCluster.LeaderView l1 = cluster.leader("L1", "M", List.of("A", "N", "M"), mutations);
            if (absent) {
                cluster.kill("A");
                l1.unreachable.add("A");
                l1.leader().init(Set.of("M"), Set.of("A"));
            } else {
                cluster.loseFile("A");
                l1.leader().reset(Set.of("A"), "r");
                l1.leader().init(Set.of("A"), Set.of());
            }
            tStar[0] = cluster.allocations.size();
            l1.allocate(159);
            cluster.releaseHeld(to("L0", SYNC, "N"));
        });
        l0.allocate(2);
        boolean late = lateRepeat(cluster, "L0", tStar[0]);
        log("sync_tardio" + (absent ? "-absent" : ""), mutations, late, cluster);
        return late;
    }

    @Test
    void h1SyncTardioNaoRepeteEpocaDepoisDeTEstrelaEOMutanteDaCercaPorBallotRepete() {
        assertFalse(syncTardio(none(), false));
        assertFalse(syncTardio(none(), true));
        assertTrue(syncTardio(of(FENCE_BY_BALLOT), false), "mut_fence_ballot deveria repetir [152,153]");
        assertTrue(syncTardio(of(FENCE_BY_BALLOT), true), "mut_fence_ballot (--absent) deveria repetir");
    }

    // ------------------------------------------------------------------------------------------------ PREPARE reentregue

    /** {@code ghost_prepare.py}: o {@code PREPARE{1}} de um {@code init} antigo reentregue a N depois da perda do arquivo. */
    static boolean ghostPrepare(Set<WriterEpochMutation> mutations) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(mutations);
        // Espelho com escritas perdidas: só as regras do nó protegem (o espelho é defesa conservadora do init).
        cluster.mirrorLost = true;
        cluster.add("A", 100L);
        cluster.add("N", 0L);
        cluster.add("M", 0L);
        WriterEpochTestCluster.LeaderView l0 = cluster.leader("L0", "A", List.of("A", "N"), mutations);
        l0.leader().init(Set.of("A"), Set.of());
        WriterEpochTestCluster.Sent ghost = cluster.lastDelivered(to("L0", PREPARE, "N"));
        assertNotNull(l0.allocate(49));
        cluster.loseFile("N");
        cluster.hold(to("L0", SYNC, "N"));
        try {
            l0.leader().admit("N", false);
        } catch (RuntimeException expected) {
            // SYNC em N em trânsito
        }
        int[] tStar = {0};
        Outcome[] ghostOutcome = new Outcome[1];
        cluster.before(to("L0", PROMISE, "N"), () -> {
            cluster.loseFile("A");
            WriterEpochTestCluster.LeaderView l1 = cluster.leader("L1", "M", List.of("A", "N", "M"), mutations);
            l1.leader().reset(Set.of("A"), "r");
            l1.leader().init(Set.of("A"), Set.of());
            tStar[0] = cluster.allocations.size();
            l1.allocate(159);
            ghostOutcome[0] = cluster.deliver("N", ghost.command(), ghost.body()).outcome();
            cluster.releaseHeld(to("L0", SYNC, "N"));
        });
        l0.allocate(2);
        boolean late = lateRepeat(cluster, "L0", tStar[0]);
        log("ghost_prepare reentrega=" + ghostOutcome[0], mutations, late, cluster);
        if (mutations.isEmpty()) {
            assertEquals(Outcome.STALE, ghostOutcome[0], "PREPARE{1} reentregue de encarnação antiga");
        }
        return late;
    }

    @Test
    void prepareUmReentregueNaoTrocaACercaEOMutanteSemEncarnacaoAlvoRepete() {
        assertFalse(ghostPrepare(none()));
        assertTrue(ghostPrepare(of(PREPARE_NO_INCARNATION)), "mut_prepare_noinc deveria repetir [152,153]");
    }

    // ------------------------------------------------------------------------------------------------ G1 (toctou2)

    /** Estado de um roteiro do {@code toctou2.py}. */
    private static final class Toctou {
        final WriterEpochTestCluster cluster;
        final Set<WriterEpochMutation> mutations;
        final WriterEpochTestCluster.LeaderView l0;
        final WriterEpochTestCluster.LeaderView admin;
        final WriterEpochTestCluster.LeaderView l1;
        WriterEpochConfig conf0;

        Toctou(Set<WriterEpochMutation> mutations) {
            this.mutations = mutations;
            cluster = new WriterEpochTestCluster(mutations, "A", "B", "C", "D", "E");
            // Espelho com escritas perdidas, como nos roteiros do revisor: a cerca e a verificação é que protegem.
            cluster.mirrorLost = true;
            Set<WriterEpochMutation> l0Mutations = EnumSet.copyOf(mutations);
            l0Mutations.remove(INIT_NO_VERIFY);
            l0 = cluster.leader("L0", "A", cluster.ids(), l0Mutations);
            admin = cluster.leader("R", "C", cluster.ids());
            l1 = cluster.leader("L1", "B", cluster.ids(), mutations);
            l1.now = 1L;
            // lin0: init histórico com a cerca em todos, E = {A, D, E}; aloca [2, 10].
            conf0 = l0.leader().init(Set.of("A", "D", "E"), Set.of()).config();
            assertNotNull(l0.allocate(9));
        }

        void reset(String node) {
            admin.leader().reset(Set.of(node), "r-" + node);
        }

        void readmit(String node, boolean mustWork) {
            try {
                WriterEpochLeader.AdmitResult result = l0.leader().admit(node, false);
                conf0 = result.config();
            } catch (RuntimeException e) {
                if (mustWork) {
                    throw new AssertionError("lin0 deveria seguir viva para readmitir " + node, e);
                }
            }
        }

        /** Roda o init de {@code l1} com a ordem de entrega {@code order}; devolve se formou. */
        boolean init(List<String> order, Set<String> expect) {
            l1.order = order;
            try {
                l1.leader().init(expect, Set.of());
                return true;
            } catch (RuntimeException e) {
                System.out.println("WRITER_EPOCH_ROTEIRO init recusado: " + e.getMessage());
                return false;
            } finally {
                l1.order = null;
            }
        }

        /** Depois do init: lin1 aloca; o líder de lin0 tenta alocar com a configuração em cache (pior caso). */
        boolean finish(boolean formed) {
            if (formed) {
                l1.allocate(2);
            }
            long hi = cluster.allocations.stream().mapToLong(WriterEpochTestCluster.Allocation::end).max()
                    .orElse(0L);
            long a0 = conf0.voters().keySet().stream().mapToLong(x -> cluster.reg(x).ceiling()).max()
                    .orElse(0L) + 1;
            long e0 = Math.max(hi, a0) + 3;
            Set<String> accepted = new LinkedHashSet<>();
            for (String x : conf0.voters().keySet()) {
                if (cluster.deliver(x, PROMISE, new WriterEpochPromiseRequest(conf0.lineage(), conf0.mv(), a0, e0))
                        .outcome() == Outcome.ACCEPTED) {
                    accepted.add(x);
                }
            }
            if (accepted.size() >= conf0.majority()) {
                cluster.allocations.add(new WriterEpochTestCluster.Allocation("L0", conf0.lineage(), a0, e0,
                        accepted));
            }
            return cluster.repeated();
        }
    }

    private static final List<String> DEABC = List.of("D", "E", "A", "B", "C");
    private static final Set<String> ABC = Set.of("A", "B", "C");

    /** (a) roteiro original do G1: reset em trânsito e admits de lin0 intercalados com o READ do init. */
    static boolean toctouA(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        r.reset("D");
        r.cluster.before(to("L1", READ, "E"), () -> {
            r.readmit("D", false);
            r.reset("E");
        });
        r.cluster.before(to("L1", READ, "A"), () -> {
            r.readmit("E", false);
            r.reset("A");
        });
        boolean dup = r.finish(r.init(DEABC, ABC));
        log("toctou2-a", mutations, dup, r.cluster);
        return dup;
    }

    /** (b) admits de lin0 durante a cerca, depois do PREPARE em cada nó. */
    static boolean toctouB(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        for (String x : List.of("D", "E", "A")) {
            r.reset(x);
        }
        r.cluster.before(to("L1", PREPARE, "E"), () -> r.readmit("D", false));
        r.cluster.before(to("L1", PREPARE, "A"), () -> r.readmit("E", false));
        boolean dup = r.finish(r.init(DEABC, ABC));
        log("toctou2-b", mutations, dup, r.cluster);
        return dup;
    }

    /** (c) perda de arquivo depois da cerca e admit em lin0: a verificação de {@code S ∖ E} tem de pegar. */
    static boolean toctouC(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        for (String x : List.of("D", "E", "A")) {
            r.reset(x);
        }
        r.cluster.before(to("L1", PREPARE, "E"), () -> {
            r.cluster.loseFile("D");
            r.readmit("D", false);
        });
        boolean dup = r.finish(r.init(List.of("A", "D", "E", "B", "C"), Set.of("B", "C")));
        log("toctou2-c", mutations, dup, r.cluster);
        return dup;
    }

    /**
     * (c2) rotação completa: lin0 mantém maioria utilizável o tempo todo, cada membro passa por {@code mv = 0} na
     * leitura e na cerca e perde o arquivo logo depois da cerca, para ser readmitido.
     */
    static boolean toctouC2(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        r.reset("D");
        r.cluster.before(to("L1", READ, "E"), () -> {
            r.readmit("D", true);
            r.reset("E");
        });
        r.cluster.before(to("L1", READ, "A"), () -> {
            r.readmit("E", true);
            r.reset("A");
        });
        r.cluster.before(to("L1", READ, "B"), () -> {
            r.readmit("A", true);
            r.reset("D");
        });
        r.cluster.before(to("L1", PREPARE, "E"), () -> {
            r.cluster.loseFile("D");
            r.readmit("D", true);
            r.reset("E");
        });
        r.cluster.before(to("L1", PREPARE, "A"), () -> {
            r.cluster.loseFile("E");
            r.readmit("E", true);
            r.reset("A");
        });
        r.cluster.before(to("L1", PREPARE, "B"), () -> {
            r.cluster.loseFile("A");
            r.readmit("A", true);
        });
        boolean dup = r.finish(r.init(DEABC, Set.of("B", "C")));
        Map<String, String> lin0 = new TreeMap<>();
        for (String x : List.of("A", "D", "E")) {
            lin0.put(x, r.cluster.reg(x).mv() + (r.cluster.reg(x).committed() ? "c" : "p"));
        }
        log("toctou2-c2 lin0=" + lin0, mutations, dup, r.cluster);
        return dup;
    }

    /** (d) RESET reentregue depois da formação (G4): não zera membro da linhagem nova. */
    static boolean toctouD(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        Map<String, WriterEpochRegister> before = new HashMap<>();
        for (String x : r.cluster.ids()) {
            before.put(x, r.cluster.reg(x));
        }
        for (String x : List.of("A", "D", "E")) {
            r.reset(x);
        }
        assertTrue(r.init(List.of("A", "B", "C", "D", "E"), ABC));
        List<Outcome> ghosts = new ArrayList<>();
        for (String x : r.cluster.ids()) {
            ghosts.add(r.cluster.deliver(x, Commands.WRITER_EPOCH_RESET,
                    WriterEpochResetRequest.expecting("fantasma", before.get(x))).outcome());
        }
        boolean intact = ABC.stream().allMatch(x -> r.cluster.reg(x).committed());
        log("toctou2-d resets=" + ghosts, mutations, intact ? "intactos" : "ZERADOS", r.cluster);
        return !intact;
    }

    /** (e) H3: RESET de uma onda abandonada que casa com membro estável; o teto no estado esperado o recusa. */
    static boolean toctouE(Set<WriterEpochMutation> mutations) {
        Toctou r = new Toctou(mutations);
        for (String x : List.of("A", "D", "E")) {
            r.reset(x);
        }
        assertTrue(r.init(List.of("A", "B", "C", "D", "E"), ABC));
        Map<String, WriterEpochRegister> stale = new HashMap<>();
        for (String x : ABC) {
            stale.put(x, r.cluster.reg(x));
        }
        assertNotNull(r.l1.allocate(5));
        List<Outcome> late = new ArrayList<>();
        for (String x : new java.util.TreeSet<>(ABC)) {
            late.add(r.cluster.deliver(x, Commands.WRITER_EPOCH_RESET,
                    WriterEpochResetRequest.expecting("abandonado", stale.get(x))).outcome());
        }
        boolean intact = ABC.stream().allMatch(x -> r.cluster.reg(x).committed());
        log("toctou2-e resets=" + late, mutations, intact ? "intactos" : "ZERADOS", r.cluster);
        return !intact;
    }

    @Test
    void g1VarianteAOriginalNaoRepete() {
        assertFalse(toctouA(none()));
    }

    @Test
    void g1VarianteBAdmitsDuranteACercaNaoRepete() {
        assertFalse(toctouB(none()));
    }

    @Test
    void g1VarianteCPerdaDepoisDaCercaNaoRepete() {
        assertFalse(toctouC(none()));
    }

    @Test
    void g1VarianteC2SoRepeteSemAVerificacaoESemAEncarnacaoAlvo() {
        assertFalse(toctouC2(none()), "c2 com as regras");
        assertFalse(toctouC2(of(INIT_NO_VERIFY)), "redundância do Lema 6: só mut_noverify não basta");
        assertFalse(toctouC2(of(PREPARE_NO_INCARNATION)), "redundância do Lema 6: só mut_prepare_noinc não basta");
        assertTrue(toctouC2(of(INIT_NO_VERIFY, PREPARE_NO_INCARNATION)), "controle c2 deveria repetir época");
    }

    @Test
    void g1VariantesDEResetReentregueOuAtrasadoNaoZeramMembrosEOMutanteZera() {
        assertFalse(toctouD(none()));
        assertFalse(toctouE(none()));
        assertTrue(toctouD(of(RESET_NO_EXPECTED)), "mut_reset_noexpect deveria zerar membros (d)");
        assertTrue(toctouE(of(RESET_NO_EXPECTED)), "mut_reset_noexpect deveria zerar membros (e)");
    }

    // ------------------------------------------------------------------------------------------------ H2

    /** {@code h2.py}: devolve se o registrador ficou travado (alocação impossível) depois do {@code admit}. */
    static boolean h2(Set<WriterEpochMutation> mutations) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(mutations, "A", "Y");
        WriterEpochTestCluster.LeaderView l1 = cluster.leader("L1", "A", cluster.ids(), mutations);
        l1.leader().init(Set.of("A"), Set.of());
        WriterEpochLineage lin2 = new WriterEpochLineage(9, 7);
        Outcome late = cluster.node("Y").prepare(new WriterEpochPrepareRequest(lin2, 1, 9, cluster.inc("Y")))
                .outcome();
        String admit;
        try {
            admit = l1.leader().admit("Y", false).action();
        } catch (RuntimeException e) {
            admit = "recusado: " + e.getMessage();
        }
        boolean stuck = true;
        for (int i = 0; i < 2 && stuck; i++) {
            stuck = l1.allocate(1) == null;
        }
        log("h2 prepareAtrasado=" + late + " admit=" + admit, mutations, stuck ? "TRAVADO" : "aloca", cluster);
        return stuck;
    }

    @Test
    void h2AdmitDeNoCercadoERecusadoAntesDoDecideEOMutanteTrava() {
        assertFalse(h2(none()));
        assertTrue(h2(of(ADMIT_NO_PRECHECK)), "mut_admit_noprecheck deveria travar o registrador");
    }

    // ------------------------------------------------------------------------------------------------ mudança dupla

    /**
     * {@code multichange.py}: nós fora de S (fora do catálogo e da malha) recebem SYNC atrasado da linhagem antiga;
     * devolve se a linhagem antiga alocou depois de {@code t*} repetindo época.
     */
    static boolean multichange(Set<WriterEpochMutation> mutations) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(mutations);
        // Espelho com escritas perdidas: só as regras do nó protegem (o espelho é defesa conservadora do init).
        cluster.mirrorLost = true;
        cluster.add("A", 100L);
        cluster.add("N1", 0L);
        cluster.add("N2", 0L);
        cluster.add("M", 0L);
        WriterEpochTestCluster.LeaderView l0 = cluster.leader("L0", "A", List.of("A"), mutations);
        WriterEpochConfig c1 = l0.leader().init(Set.of("A"), Set.of()).config();
        assertNotNull(l0.allocate(49));
        cluster.hold(to("L0", SYNC, "N1"));
        cluster.hold(to("L0", SYNC, "N2"));
        Map<String, Long> both = new TreeMap<>(c1.voters());
        both.put("N1", cluster.inc("N1"));
        both.put("N2", cluster.inc("N2"));
        List<String> steps = new ArrayList<>();
        try {
            l0.leader().decide(c1.lineage(), 2, c1.voters(), both, 0);
            steps.add("dupla escolhida");
        } catch (RuntimeException e) {
            steps.add("dupla: " + e.getMessage());
        }
        if (!mutations.contains(MULTI_CHANGE)) {
            for (String n : List.of("N1", "N2")) {
                try {
                    steps.add("admit " + n + ": " + l0.leader().admit(n, false).action());
                } catch (RuntimeException e) {
                    steps.add("admit " + n + ": " + e.getMessage());
                }
            }
        }
        cluster.loseFile("A");
        WriterEpochTestCluster.LeaderView l1 = cluster.leader("L1", "M", List.of("A", "M"), mutations);
        l1.leader().reset(Set.of("A"), "r");
        l1.leader().init(Set.of("A", "M"), Set.of());
        int tStar = cluster.allocations.size();
        assertNotNull(l1.allocate(200));
        List<Outcome> synced = cluster.releaseHeld(sent -> sent.command().equals(SYNC));
        // Líder da linhagem antiga com o catálogo antigo e sem alcançar A (pior caso: não vê o teto da linhagem nova).
        WriterEpochTestCluster.LeaderView late = cluster.leader("L0", "N1", List.of("N1", "N2"), mutations);
        late.unreachable.add("A");
        late.allocate(2);
        boolean repeated = lateRepeat(cluster, "L0", tStar);
        log("multichange " + steps + " syncsAtrasados=" + synced, mutations, repeated, cluster);
        return repeated;
    }

    @Test
    void mudancaDuplaERecusadaESoUmRevividoEOMutanteAlocaDepoisDeTEstrela() {
        assertFalse(multichange(none()));
        assertTrue(multichange(of(MULTI_CHANGE)), "mut_multichange deveria alocar depois de t*");
    }

    // ------------------------------------------------------------------------------------------------ piso do SYNC

    /**
     * {@code sync_sem_piso} combinado com {@code mut_multichange} (roteiro dirigido; o model check limitado esgota
     * esse par sem violação). C_1 = {A,B,C} aloca; o slot 2 troca para {C,D,E} de uma vez; um líder novo em D, que só
     * ouve D e E, aloca no slot 2. Com o piso do SYNC, D e E herdam o teto do slot anterior e a alocação nova começa
     * acima; sem ele, D e E ficam com teto 0 e a alocação repete época. Devolve se houve repetição.
     */
    static Object syncFloorMultichange(Set<WriterEpochMutation> nodeMutations,
            Set<WriterEpochMutation> leaderMutations) {
        WriterEpochTestCluster cluster = new WriterEpochTestCluster(nodeMutations, "A", "B", "C", "D", "E");
        WriterEpochTestCluster.LeaderView l0 = cluster.leader("L0", "A", cluster.ids(), leaderMutations);
        WriterEpochConfig c1 = l0.leader().init(Set.of("A", "B", "C"), Set.of()).config();
        assertNotNull(l0.allocate(5));
        Map<String, Long> next = new TreeMap<>();
        for (String node : List.of("C", "D", "E")) {
            next.put(node, cluster.inc(node));
        }
        try {
            l0.leader().decide(c1.lineage(), 2, c1.voters(), next, 0);
        } catch (RuntimeException e) {
            return e.getMessage();
        }
        WriterEpochTestCluster.LeaderView l1 = cluster.leader("L1", "D", List.of("D", "E"), leaderMutations);
        l1.unreachable.add("C");
        assertNotNull(l1.allocate(5), () -> String.valueOf(l1.lastFailure));
        boolean repeated = false;
        for (WriterEpochTestCluster.Allocation a : cluster.allocations) {
            for (WriterEpochTestCluster.Allocation b : cluster.allocations) {
                repeated |= a != b && a.overlaps(b);
            }
        }
        log("sync_sem_piso+multichange", nodeMutations, repeated, cluster);
        return repeated;
    }

    @Test
    void pisoDoSyncSoESuperfluoComUmaMudancaPorSlotEOMutanteComMultichangeRepete() {
        // Regras completas: a mudança dupla nem é decidida.
        Object rules = syncFloorMultichange(none(), none());
        assertTrue(rules instanceof String && ((String) rules).contains("uma mudança de membro por slot"),
                String.valueOf(rules));
        // Só mut_multichange: o piso do SYNC ainda protege.
        assertEquals(false, syncFloorMultichange(none(), of(MULTI_CHANGE)));
        // sync_sem_piso + mut_multichange: repete época, em toda execução.
        assertEquals(true, syncFloorMultichange(of(SYNC_NO_FLOOR), of(MULTI_CHANGE)));
    }
}
