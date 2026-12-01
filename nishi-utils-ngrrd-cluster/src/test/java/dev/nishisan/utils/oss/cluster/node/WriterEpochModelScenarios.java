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
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.admit;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.alloc;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.decide;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.forget;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.incarnation;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.init;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.loss;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.reset;

/**
 * Cenários obrigatórios do model check (8.16.0, desenho T14 rev. 2.2, §10-2, (a)–(k)). Cada um monta proponentes com
 * roteiros finitos sobre o líder de produção; o prelúdio é executado de forma atômica antes da exploração.
 */
final class WriterEpochModelScenarios {

    private WriterEpochModelScenarios() {
    }

    static WriterEpochWorld.Proponent async(String name, String home, Set<String> catalog, List<WriterEpochWorld.Step> prelude,
            List<WriterEpochWorld.Step> ops) {
        return new WriterEpochWorld.Proponent(name, home, catalog, Set.of(), prelude, ops, false, -1);
    }

    static WriterEpochWorld.Proponent async(String name, String home, Set<String> catalog, Set<String> unreachable,
            List<WriterEpochWorld.Step> prelude, List<WriterEpochWorld.Step> ops, int after) {
        return new WriterEpochWorld.Proponent(name, home, catalog, unreachable, prelude, ops, false, after);
    }

    static WriterEpochWorld.Proponent atomic(String name, String home, Set<String> catalog,
            List<WriterEpochWorld.Step> prelude, List<WriterEpochWorld.Step> ops) {
        return new WriterEpochWorld.Proponent(name, home, catalog, Set.of(), prelude, ops, true, -1);
    }

    private static final Set<String> ABC = Set.of("A", "B", "C");

    private static WriterEpochWorld.Config base(String name, List<String> nodes) {
        WriterEpochWorld.Config c = new WriterEpochWorld.Config();
        c.name = name;
        c.nodes = nodes;
        return c;
    }

    /** (a) dois {@code init} concorrentes com {@code E} que se intersectam, com uma perda de arquivo. */
    static WriterEpochWorld.Config a() {
        WriterEpochWorld.Config c = base("a-init-concorrentes", List.of("A", "B", "C"));
        c.proponents = List.of(
                async("P1", "A", ABC, List.of(), List.of(init(Set.of("A", "B"), Set.of()), alloc(1))),
                async("P2", "C", ABC, List.of(), List.of(init(Set.of("B", "C"), Set.of()), alloc(1))));
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_PREPARE, Commands.WRITER_EPOCH_ACCEPT);
        return c;
    }

    /** (b) {@code init} formado, {@code admit} × {@code forget} concorrentes no slot 2. */
    static WriterEpochWorld.Config b() {
        WriterEpochWorld.Config c = base("b-admit-x-forget", List.of("A", "B", "C", "D"));
        Set<String> all = Set.of("A", "B", "C", "D");
        c.proponents = List.of(
                async("P1", "A", all, List.of(init(ABC, Set.of())), List.of(admit("D", false), alloc(1))),
                async("P2", "B", all, List.of(), List.of(forget("C"), alloc(1))));
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_ACCEPT);
        c.crash = false;
        return c;
    }

    /** (c) bump parcial do slot 2 com queda do proponente em qualquer ponto; outro proponente recupera e aloca. */
    static WriterEpochWorld.Config c() {
        WriterEpochWorld.Config c = base("c-bump-parcial", List.of("A", "B", "C"));
        c.proponents = List.of(
                async("P1", "A", ABC, List.of(init(ABC, Set.of()), alloc(1)), List.of(forget("C"))),
                async("P2", "B", ABC, Set.of(), List.of(), List.of(alloc(1), alloc(1)), 0));
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_ACCEPT);
        return c;
    }

    /** (d) {@code reset} + {@code init} com o proponente antigo ainda alocando. */
    static WriterEpochWorld.Config d() {
        WriterEpochWorld.Config c = base("d-reset-init-x-antigo", List.of("A", "B", "C"));
        c.proponents = List.of(
                async("P0", "A", ABC, List.of(init(ABC, Set.of()), alloc(1)), List.of(alloc(1), alloc(1))),
                async("P1", "B", ABC, List.of(), List.of(reset(ABC), init(ABC, Set.of()), alloc(1))));
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_PROMISE, Commands.WRITER_EPOCH_SYNC);
        c.crash = false;
        return c;
    }

    /** (d) com uma perda de arquivo (sensibilidade de {@code sync_sem_encarnacao}). */
    static WriterEpochWorld.Config dWithLoss() {
        return d().with(c -> {
            c.name = "d-reset-init-x-antigo-perda";
            c.maxLosses = 1;
            c.lossNodes = Set.of("A", "B", "C");
        });
    }

    /**
     * (e) G1: rotação membro a membro da linhagem antiga ({@code reset}, readmissão e perda de arquivo depois da
     * cerca) intercalada com cada entrega do {@code init} novo — variante c2 do {@code toctou2.py}.
     */
    static WriterEpochWorld.Config e() {
        List<String> nodes = List.of("A", "B", "D", "E");
        Set<String> all = Set.copyOf(nodes);
        WriterEpochWorld.Config c = base("e-g1-rotacao", nodes);
        List<WriterEpochWorld.Step> rotation = List.of(
                reset(Set.of("D")), admit("D", false), reset(Set.of("E")), admit("E", false), reset(Set.of("A")),
                admit("A", false), reset(Set.of("D")), loss("D"), admit("D", false), reset(Set.of("E")), loss("E"),
                admit("E", false), reset(Set.of("A")), loss("A"), admit("A", false), alloc(3));
        c.proponents = List.of(
                atomic("P0", "A", all, List.of(init(Set.of("A", "D", "E"), Set.of()), alloc(9)), rotation),
                async("P1", "B", all, List.of(), List.of(init(Set.of("B"), Set.of()), alloc(2))));
        c.redelivery = false;
        c.earlyProceed = false;
        c.crash = false;
        return c;
    }

    /** (e) com mudança: variante b do {@code toctou2.py} (admits da linhagem antiga durante a cerca). */
    static WriterEpochWorld.Config eAdmitDuringFence() {
        List<String> nodes = List.of("A", "B", "D", "E");
        Set<String> all = Set.copyOf(nodes);
        WriterEpochWorld.Config c = base("e-g1-admit-na-cerca", nodes);
        c.proponents = List.of(
                atomic("P0", "A", all, List.of(init(Set.of("A", "D", "E"), Set.of()), alloc(9),
                        reset(Set.of("D", "E", "A"))), List.of(admit("D", false), admit("E", false), alloc(3))),
                async("P1", "B", all, List.of(), List.of(init(Set.of("A", "B"), Set.of()), alloc(2))));
        c.redelivery = false;
        c.crash = false;
        return c;
    }

    /** (f) H1 ({@code sync_tardio2.py}): SYNC e PROMISE da linhagem antiga em trânsito, com perda de arquivo. */
    static WriterEpochWorld.Config f() {
        WriterEpochWorld.Config c = base("f-h1-perda", List.of("A", "N", "M"));
        c.ceilings = Map.of("A", 100L);
        c.proponents = List.of(
                async("P0", "A", Set.of("A"), List.of(init(Set.of("A"), Set.of()), alloc(49)),
                        List.of(admit("N", false), alloc(2))),
                async("P1", "M", Set.of("A", "N", "M"), List.of(), List.of(reset(Set.of("A")),
                        init(Set.of("A"), Set.of()), alloc(159))));
        c.maxLosses = 1;
        c.lossNodes = Set.of("A");
        c.redeliverCommands = Set.of();
        c.maxHeld = 2;
        c.crash = false;
        return c;
    }

    /** (f) H1 variante {@code --absent}: A morre e o {@code init} forma com {@code E = {M}}. */
    static WriterEpochWorld.Config fAbsent() {
        WriterEpochWorld.Config c = base("f-h1-absent", List.of("A", "N", "M"));
        c.ceilings = Map.of("A", 100L);
        WriterEpochWorld.Proponent p1 = new WriterEpochWorld.Proponent(
                async("P1", "M", Set.of("A", "N", "M"), Set.of("A"), List.of(), List.of(
                        init(Set.of("M"), Set.of("A")), alloc(159)), -1), "A");
        c.proponents = List.of(
                async("P0", "A", Set.of("A"), List.of(init(Set.of("A"), Set.of()), alloc(49)),
                        List.of(admit("N", false), alloc(2))),
                p1);
        c.maxKills = 1;
        c.killNodes = Set.of("A");
        c.redeliverCommands = Set.of();
        c.maxHeld = 2;
        c.crash = false;
        return c;
    }

    /** (g) {@code PREPARE{1}} reentregue depois de perda de arquivo ({@code ghost_prepare.py}). */
    static WriterEpochWorld.Config g() {
        WriterEpochWorld.Config c = base("g-prepare-reentregue", List.of("A", "N", "M"));
        c.ceilings = Map.of("A", 100L);
        c.proponents = List.of(
                async("P0", "A", Set.of("A", "N"), List.of(init(Set.of("A"), Set.of()), alloc(49)),
                        List.of(admit("N", false), alloc(2))),
                async("P1", "M", Set.of("A", "N", "M"), List.of(), List.of(reset(Set.of("A")),
                        init(Set.of("A"), Set.of()), alloc(159))));
        c.preludeLosses = List.of("N");
        c.maxLosses = 1;
        c.lossNodes = Set.of("A");
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_PREPARE);
        c.maxHeld = 2;
        c.crash = false;
        return c;
    }

    /** {@code PREPARE{1}} de um {@code init} abortado (lin2, ballot 9) com a encarnação de Y. */
    private static WriterEpochWorld.Ghost abortedPrepare() {
        return new WriterEpochWorld.Ghost("Y", Commands.WRITER_EPOCH_PREPARE,
                new WriterEpochPrepareRequest(new WriterEpochLineage(9, 7), 1, 9, incarnation(1, 0, 1)));
    }

    /** (h) H2 ({@code h2.py}): {@code admit} de nó cercado por outro {@code init}; a configuração nunca trava. */
    static WriterEpochWorld.Config h() {
        WriterEpochWorld.Config c = base("h-h2-admit-cercado", List.of("A", "Y"));
        c.proponents = List.of(async("P1", "A", Set.of("A", "Y"), List.of(init(Set.of("A"), Set.of())),
                List.of(admit("Y", false), alloc(1))));
        c.preludeDeliveries = List.of(abortedPrepare());
        c.checkStuck = true;
        return c;
    }

    /**
     * (h) corrida: o {@code PREPARE{1}} atrasado chega a qualquer momento, inclusive entre a pré-checagem do
     * {@code admit} e o {@code SYNC} — resíduo de vivacidade medido.
     */
    static WriterEpochWorld.Config hRace() {
        WriterEpochWorld.Config c = h().with(x -> {
            x.name = "h-h2-corrida";
            x.preludeDeliveries = List.of();
            x.ghosts = List.of(abortedPrepare());
        });
        return c;
    }

    /** (i) nó morto ({@code --absent}) e partição durante o {@code reset} e o {@code init}. */
    static WriterEpochWorld.Config i() {
        WriterEpochWorld.Config c = base("i-morto-e-particao", List.of("A", "B", "C"));
        WriterEpochWorld.Proponent p1 = new WriterEpochWorld.Proponent(async("P1", "A", ABC, Set.of("C"), List.of(),
                List.of(reset(Set.of("A", "B")), init(Set.of("A", "B"), Set.of("C")), alloc(1)), -1), "C");
        c.proponents = List.of(
                async("P0", "B", ABC, List.of(init(ABC, Set.of()), alloc(1)), List.of(alloc(1), alloc(1))),
                p1);
        c.maxKills = 1;
        c.killNodes = Set.of("C");
        c.maxCuts = 1;
        c.cutPairs = Set.of("0:A", "1:B");
        c.redeliverCommands = Set.of();
        c.crash = false;
        return c;
    }

    /**
     * (j) mudança dupla recusada e nós fora de S revividos por SYNC atrasado ({@code multichange.py}, Corolário
     * 6.2): os SYNC a N1 e N2 só chegam depois do {@code init} novo.
     */
    static WriterEpochWorld.Config j() {
        List<String> nodes = List.of("A", "N1", "N2", "M");
        WriterEpochWorld.Config c = base("j-mudanca-dupla", nodes);
        c.ceilings = Map.of("A", 100L);
        Map<String, Long> both = WriterEpochWorld.map("N1", incarnation(1, 0, 1), "N2", incarnation(2, 0, 1));
        Set<String> old = Set.of("A", "N1", "N2");
        c.proponents = List.of(
                async("P0", "A", Set.of("A"), List.of(init(Set.of("A"), Set.of()), alloc(49)),
                        List.of(decide(both, Set.of()), admit("N1", false), admit("N2", false))),
                async("P1", "M", Set.of("A", "M"), List.of(), List.of(reset(Set.of("A")),
                        init(Set.of("A", "M"), Set.of()), alloc(2))),
                async("P2", "A", old, Set.of(), List.of(), List.of(alloc(2)), 1));
        c.lateTargets = Set.of("N1", "N2");
        c.lateAfter = 1;
        c.maxLosses = 1;
        c.lossNodes = Set.of("A");
        c.maxHeld = 0;
        c.redeliverCommands = Set.of();
        c.crash = false;
        return c;
    }

    /** (k) {@code RESET} de onda abandonada entregue depois (variantes d e e do {@code toctou2.py}). */
    static WriterEpochWorld.Config k() {
        WriterEpochWorld.Config c = base("k-reset-abandonado", List.of("A", "B", "C"));
        c.proponents = List.of(
                async("P2", "C", ABC, List.of(init(ABC, Set.of()), alloc(1)), List.of(reset(ABC))),
                async("P1", "A", ABC, List.of(), List.of(reset(ABC), init(ABC, Set.of()), alloc(1))));
        c.redeliverCommands = Set.of(Commands.WRITER_EPOCH_RESET);
        return c;
    }

    /**
     * Mudança dupla (só com {@code mut_multichange}): {@code {A,B,C} → {C,D,E}} decidida enquanto um líder antigo
     * aloca com a configuração em cache e um líder novo lê só parte dos nós.
     */
    static WriterEpochWorld.Config multiChange() {
        List<String> nodes = List.of("A", "B", "C", "D", "E");
        Set<String> all = Set.copyOf(nodes);
        WriterEpochWorld.Config c = base("mc-mudanca-dupla", nodes);
        Map<String, Long> add = WriterEpochWorld.map("D", incarnation(3, 0, 1), "E", incarnation(4, 0, 1));
        c.proponents = List.of(
                async("P1", "C", all, List.of(init(ABC, Set.of())), List.of(decide(add, Set.of("A", "B")))),
                async("P2", "A", all, List.of(alloc(1)), List.of(alloc(1))),
                async("P3", "D", all, Set.of(), List.of(), List.of(alloc(1)), 0));
        c.redelivery = false;
        c.crash = false;
        return c;
    }

    /** Todos os cenários com as regras da rev. 2.2. */
    static List<WriterEpochWorld.Config> all() {
        List<WriterEpochWorld.Config> all = new ArrayList<>();
        all.add(a());
        all.add(b());
        all.add(c());
        all.add(d());
        all.add(e());
        all.add(eAdmitDuringFence());
        all.add(f());
        all.add(fAbsent());
        all.add(g());
        all.add(h());
        all.add(i());
        all.add(j());
        all.add(k());
        all.add(multiChange());
        return all;
    }
}
