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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Mundo do registrador de época para o model check exaustivo limitado e para a simulação (8.16.0, desenho T14 §10-2
 * e §10-3). Os nós aplicam as regras de produção ({@link WriterEpochState} em memória) e os proponentes rodam o
 * líder de produção ({@link WriterEpochLeader}) sobre uma rede que guarda todo pedido enviado.
 *
 * <p><b>Proponentes.</b> Cada proponente executa um roteiro de operações ({@code init}, {@code admit}, {@code forget},
 * {@code reset}, alocação). Um proponente assíncrono é retomado por <i>replay</i>: o estado dele é o instantâneo do
 * líder depois da última operação concluída mais as respostas das ondas já completadas da operação corrente; cada
 * passo reexecuta a operação corrente sobre essas respostas até a onda seguinte. Um proponente atômico executa cada
 * operação num passo, com entrega imediata.</p>
 *
 * <p><b>Ações:</b> entregar qualquer pedido guardado, quantas vezes for (reentrega); o proponente seguir com as
 * respostas que tem (prazo) ou parar (queda); perda de arquivo, nó morto e partição, dentro dos limites do
 * cenário.</p>
 *
 * <p><b>Invariantes:</b> nenhuma época repetida (I1, com o classificador estrito do "piso" entre linhagens), ordem de
 * tempo real (I3), uma configuração por {@code (linhagem, mv)} (I2), teto monotônico por encarnação, {@code RESET}
 * só no estado lido e, onde o cenário pede, configuração nunca travada.</p>
 */
final class WriterEpochWorld {

    // ================================================================================ configuração

    /** Contexto de uma operação de roteiro. */
    interface Ctx {
        /** Perda de arquivo de {@code node} (só em proponente atômico: ação de ambiente roteirizada). */
        void loseFile(String node);

        /** Encarnações dos nós no início da operação (para montar propostas de {@code decide}). */
        Map<String, Long> incarnations();
    }

    /** Operação de um roteiro, executada sobre o líder de produção. */
    interface Op {
        void run(WriterEpochLeader leader, Ctx ctx);
    }

    /** Operação com rótulo (para rastros). */
    record Step(String label, Op op) {
    }

    static Step init(Set<String> expect, Set<String> absent) {
        return new Step("init" + new TreeSet<>(expect) + (absent.isEmpty() ? "" : "-" + new TreeSet<>(absent)),
                (leader, ctx) -> leader.init(expect, absent));
    }

    static Step alloc(int k) {
        return new Step("alloc" + k, (leader, ctx) -> leader.allocate(k));
    }

    static Step admit(String node, boolean force) {
        return new Step("admit " + node, (leader, ctx) -> leader.admit(node, force));
    }

    static Step forget(String node) {
        return new Step("forget " + node, (leader, ctx) -> leader.forget(node));
    }

    static Step reset(Set<String> expect) {
        return new Step("reset" + new TreeSet<>(expect), (leader, ctx) -> leader.reset(expect, "r"));
    }

    static Step decide(Map<String, Long> proposalDelta, Set<String> removals) {
        return new Step("decide+" + proposalDelta.keySet() + "-" + removals, (leader, ctx) -> {
            WriterEpochConfig conf = leader.ensureConfig();
            Map<String, Long> proposal = new TreeMap<>(conf.voters());
            proposal.putAll(proposalDelta);
            removals.forEach(proposal::remove);
            leader.decide(conf.lineage(), conf.mv() + 1, conf.voters(), proposal, 0);
        });
    }

    /** {@code decide} de uma proposta montada a partir da configuração e dos registradores lidos (incarnações). */
    static Step decideWith(String label, java.util.function.BiFunction<WriterEpochConfig, Map<String, Long>,
            Map<String, Long>> proposal) {
        return new Step(label, (leader, ctx) -> {
            WriterEpochConfig conf = leader.ensureConfig();
            leader.decide(conf.lineage(), conf.mv() + 1, conf.voters(), proposal.apply(conf, ctx.incarnations()), 0);
        });
    }

    static Step loss(String node) {
        return new Step("loss " + node, (leader, ctx) -> ctx.loseFile(node));
    }

    /** Proponente do cenário. */
    static final class Proponent {
        final String name;
        final String home;
        final Set<String> catalog;
        final Set<String> unreachable;
        final List<Step> prelude;
        final List<Step> ops;
        final boolean atomic;
        /** Índice do proponente que precisa terminar (ou cair) antes de este começar; {@code -1} = nenhum. */
        final int after;
        /** Nó que precisa estar morto antes de este começar (o operador só passa {@code --absent} de nó parado). */
        final String afterDead;
        /**
         * Storage nodes ativos na malha vistos por este proponente; {@code null} = o catálogo menos os inalcançáveis
         * (cenários do model check). A simulação usa todos os nós vivos: o catálogo pode perder escritas, a malha não.
         */
        final Set<String> mesh;

        Proponent(String name, String home, Collection<String> catalog, Collection<String> unreachable,
                List<Step> prelude, List<Step> ops, boolean atomic, int after) {
            this.name = name;
            this.home = home;
            this.catalog = Set.copyOf(new TreeSet<>(catalog));
            this.unreachable = Set.copyOf(new TreeSet<>(unreachable));
            this.prelude = List.copyOf(prelude);
            this.ops = List.copyOf(ops);
            this.atomic = atomic;
            this.after = after;
            this.afterDead = null;
            this.mesh = null;
        }

        Proponent(Proponent base, String afterDead) {
            this.name = base.name;
            this.home = base.home;
            this.catalog = base.catalog;
            this.unreachable = base.unreachable;
            this.prelude = base.prelude;
            this.ops = base.ops;
            this.atomic = base.atomic;
            this.after = base.after;
            this.afterDead = afterDead;
            this.mesh = base.mesh;
        }

        private Proponent(Proponent base, Set<String> mesh) {
            this.name = base.name;
            this.home = base.home;
            this.catalog = base.catalog;
            this.unreachable = base.unreachable;
            this.prelude = base.prelude;
            this.ops = base.ops;
            this.atomic = base.atomic;
            this.after = base.after;
            this.afterDead = base.afterDead;
            this.mesh = Set.copyOf(new TreeSet<>(mesh));
        }

        /** Cópia com a malha {@code mesh} (independente do catálogo). */
        Proponent withMesh(Collection<String> mesh) {
            return new Proponent(this, Set.copyOf(mesh));
        }
    }

    /** Pedido bruto colocado na rede antes da exploração (por exemplo, o {@code PREPARE{1}} de um init abortado). */
    record Ghost(String target, String command, Object body) {
    }

    /** Cenário. */
    static final class Config {
        String name;
        List<String> nodes = List.of("A", "B", "C");
        Map<String, Long> ceilings = Map.of();
        Set<WriterEpochMutation> mutations = Set.of();
        List<Proponent> proponents = new ArrayList<>();
        /** Pedidos que chegam a um nó antes da exploração (ação de prelúdio). */
        List<Ghost> preludeDeliveries = new ArrayList<>();
        /** Pedidos colocados na rede, para entrega a qualquer momento. */
        List<Ghost> ghosts = new ArrayList<>();
        /** Perdas de arquivo depois do prelúdio. */
        List<String> preludeLosses = new ArrayList<>();
        int maxLosses;
        Set<String> lossNodes = Set.of();
        int maxKills;
        Set<String> killNodes = Set.of();
        int maxCuts;
        /** Pares {@code proponente:nó} que podem ser cortados. */
        Set<String> cutPairs = Set.of();
        boolean redelivery = true;
        /**
         * Comandos que podem ser reentregues ({@code null} = todos). Um pedido de comando fora da lista sai da rede
         * na primeira entrega (limite do cenário: só a reentrega que o cenário estuda).
         */
        Set<String> redeliverCommands;
        /**
         * {@code READ} respondido no envio da onda (instantâneo), em vez de entregue a qualquer momento: o {@code READ}
         * não muda o nó, e o momento da resposta multiplica o espaço sem mudar as regras exercidas. Limite do model
         * check; os roteiros determinísticos cobrem a leitura fora de ordem do G1.
         */
        boolean readsImmediate = true;
        /**
         * Granularidade de onda: a onda de um proponente assíncrono é entregue de uma vez (os nós são independentes
         * entre si), salvo até {@link #maxHeld} pedidos retidos em trânsito no cenário, entregáveis a qualquer
         * momento depois (inclusive com o proponente já em outra onda). Intercala proponentes por onda e mantém as
         * mensagens em trânsito da convenção da rev. 2.2; sem isso o espaço cresce com a ordem de cada resposta.
         */
        boolean waveAtomic = true;
        /** Pedidos retidos em trânsito no cenário (granularidade de onda). */
        int maxHeld = 1;
        boolean earlyProceed = true;
        /** Reentregas de pedidos já entregues, no total do cenário. */
        int maxRedeliveries = 1;
        /** Prazos (o proponente segue sem a maioria das respostas), no total do cenário. */
        int maxTimeouts = 1;
        /** Quedas de proponente, no total do cenário. */
        int maxCrashes = 1;
        boolean crash = true;
        boolean checkStuck;
        /** Nós que só recebem pedidos depois de o proponente {@link #lateAfter} terminar (SYNC atrasado). */
        Set<String> lateTargets = Set.of();
        int lateAfter = -1;
        long maxStates = 16_000_000L;
        boolean trace;

        Config copy() {
            Config c = new Config();
            c.name = name;
            c.nodes = nodes;
            c.ceilings = ceilings;
            c.mutations = mutations;
            c.proponents = proponents;
            c.preludeDeliveries = preludeDeliveries;
            c.ghosts = ghosts;
            c.preludeLosses = preludeLosses;
            c.maxLosses = maxLosses;
            c.lossNodes = lossNodes;
            c.maxKills = maxKills;
            c.killNodes = killNodes;
            c.maxCuts = maxCuts;
            c.cutPairs = cutPairs;
            c.redelivery = redelivery;
            c.redeliverCommands = redeliverCommands;
            c.readsImmediate = readsImmediate;
            c.waveAtomic = waveAtomic;
            c.maxHeld = maxHeld;
            c.earlyProceed = earlyProceed;
            c.maxRedeliveries = maxRedeliveries;
            c.maxTimeouts = maxTimeouts;
            c.maxCrashes = maxCrashes;
            c.crash = crash;
            c.checkStuck = checkStuck;
            c.lateTargets = lateTargets;
            c.lateAfter = lateAfter;
            c.maxStates = maxStates;
            c.trace = trace;
            return c;
        }

        Config with(Consumer<Config> change) {
            Config c = copy();
            change.accept(c);
            return c;
        }
    }

    // ================================================================================ estado

    enum Status { WAITING, RUNNING, DONE, CRASHED }

    /** Pedido guardado na rede, com a impressão digital pré-calculada. */
    static final class Msg {
        private final int proponent;
        private final int wave;
        private final String target;
        private final String command;
        private final Object body;
        private final String key;
        final long ha;
        final long hb;

        Msg(int proponent, int wave, String target, String command, Object body) {
            this.proponent = proponent;
            this.wave = wave;
            this.target = target;
            this.command = command;
            this.body = body;
            this.key = String.format("%03d|%06d|%s", proponent + 1, wave, target);
            if (body != null) {
                Fingerprint h = new Fingerprint();
                h.put(proponent);
                h.put(wave);
                h.put(target);
                h.put(command);
                h.body(body);
                ha = h.a;
                hb = h.b;
            } else {
                ha = 0L;
                hb = 0L;
            }
        }

        int proponent() {
            return proponent;
        }

        int wave() {
            return wave;
        }

        String target() {
            return target;
        }

        String command() {
            return command;
        }

        Object body() {
            return body;
        }

        String key() {
            return key;
        }
    }

    /** Alocação devolvida: {@code returnedBefore} = quantas alocações já tinham voltado quando a operação começou. */
    record Alloc(WriterEpochLineage lineage, long start, long end, int returnedBefore, Map<String, Integer> quorum,
            int acceptedAtChosen) {
    }

    /** {@code init} cuja configuração do slot 1 foi escolhida: geração de arquivo de cada nó de S na cerca. */
    record Chosen(WriterEpochLineage lineage, Map<String, Integer> snapshot) {
    }

    static final class Prop {
        WriterEpochLeader.Snapshot snapshot = WriterEpochLeader.Snapshot.INITIAL;
        int op;
        List<Map<String, WriterEpochReply>> replies = new ArrayList<>();
        /** Impressões digitais das ondas completadas (mesma ordem de {@link #replies}). */
        List<Fp> replyFps = new ArrayList<>();
        int wave = -1;
        TreeMap<String, WriterEpochLeader.Call> calls = new TreeMap<>();
        TreeMap<String, WriterEpochReply> got = new TreeMap<>();
        int waveSeq;
        Status status = Status.WAITING;
        int opStartAllocs;
        /** Encarnações dos nós no início da operação corrente (determinístico no replay). */
        Map<String, Long> opIncarnations = Map.of();
        /** Alvos da onda corrente cuja resposta se perdeu (só a simulação usa). */
        TreeSet<String> lost = new TreeSet<>();
        /**
         * Granularidade de onda: o passo de onda já entregou a onda corrente e o proponente espera os pedidos retidos
         * (entregues um a um depois, com a resposta contando para esta onda) ou segue a qualquer momento (prazo).
         */
        boolean stepped;
        /** Critério de parada da onda corrente (o do líder; determinístico no replay, fora da impressão digital). */
        Predicate<Map<String, WriterEpochReply>> enough;

        Prop copy() {
            Prop p = new Prop();
            p.snapshot = snapshot;
            p.op = op;
            p.replies = new ArrayList<>(replies);
            p.replyFps = new ArrayList<>(replyFps);
            p.wave = wave;
            p.calls = new TreeMap<>(calls);
            p.got = new TreeMap<>(got);
            p.waveSeq = waveSeq;
            p.status = status;
            p.opStartAllocs = opStartAllocs;
            p.opIncarnations = opIncarnations;
            p.lost = new TreeSet<>(lost);
            p.stepped = stepped;
            p.enough = enough;
            return p;
        }
    }

    static final class State {
        WriterEpochRegister[] regs;
        int[] gens;
        int[] seqs;
        boolean[] dead;
        TreeMap<String, Msg> net = new TreeMap<>();
        Prop[] props;
        List<Alloc> allocs = new ArrayList<>();
        TreeMap<String, Map<String, Long>> committed = new TreeMap<>();
        List<Chosen> chosen = new ArrayList<>();
        TreeMap<String, Integer> acceptGen = new TreeMap<>();
        /** Linhagens escolhidas ({@link #chosen}) já existentes quando o nó aceitou o intervalo. */
        TreeMap<String, Integer> acceptChosen = new TreeMap<>();
        int losses;
        int kills;
        int cuts;
        TreeSet<String> cut = new TreeSet<>();
        /** Pedidos já entregues pelo menos uma vez (a próxima entrega é reentrega). */
        TreeSet<String> delivered = new TreeSet<>();
        int redeliveries;
        int timeouts;
        int crashes;
        int held;
        String violation;

        State copy() {
            State s = new State();
            s.regs = regs.clone();
            s.gens = gens.clone();
            s.seqs = seqs.clone();
            s.dead = dead.clone();
            s.net = new TreeMap<>(net);
            s.props = new Prop[props.length];
            for (int i = 0; i < props.length; i++) {
                s.props[i] = props[i].copy();
            }
            s.allocs = new ArrayList<>(allocs);
            s.committed = new TreeMap<>(committed);
            s.chosen = new ArrayList<>(chosen);
            s.acceptGen = new TreeMap<>(acceptGen);
            s.acceptChosen = new TreeMap<>(acceptChosen);
            s.losses = losses;
            s.kills = kills;
            s.cuts = cuts;
            s.cut = new TreeSet<>(cut);
            s.delivered = new TreeSet<>(delivered);
            s.redeliveries = redeliveries;
            s.timeouts = timeouts;
            s.crashes = crashes;
            s.held = held;
            s.violation = violation;
            return s;
        }
    }

    // ================================================================================ mundo

    final Config config;
    final List<String> nodes;
    final Map<String, Integer> index = new HashMap<>();
    /** Contagem de alocações entre linhagens desculpadas como "piso" (resíduo do Lema 5). */
    long floorExcused;
    /** <i>Backoffs</i> pedidos pelo líder depois de rodada recusada (só relatório). */
    long backoffs;
    /** <i>Backoff</i> pedido e ainda não seguido de onda nova (o replay reexecuta os anteriores). */
    private boolean backoffPending;

    WriterEpochWorld(Config config) {
        this.config = config;
        this.nodes = List.copyOf(config.nodes);
        for (int i = 0; i < nodes.size(); i++) {
            index.put(nodes.get(i), i);
        }
    }

    /** Encarnação determinística: nó, geração de arquivo e sequência. */
    static long incarnation(int node, int gen, int seq) {
        return ((long) (node + 1) << 40) | ((long) gen << 20) | seq;
    }

    static int genOf(long incarnation) {
        return (int) ((incarnation >>> 20) & 0xFFFFF);
    }

    /** Estado inicial: nós blank, prelúdios atômicos, entregas e perdas do prelúdio, fantasmas e proponentes. */
    State initial() {
        State s = new State();
        int n = nodes.size();
        s.regs = new WriterEpochRegister[n];
        s.gens = new int[n];
        s.seqs = new int[n];
        s.dead = new boolean[n];
        for (int i = 0; i < n; i++) {
            s.seqs[i] = 1;
            s.regs[i] = WriterEpochRegister.blank(incarnation(i, 0, 1),
                    config.ceilings.getOrDefault(nodes.get(i), 0L), false);
        }
        s.props = new Prop[config.proponents.size()];
        for (int p = 0; p < s.props.length; p++) {
            s.props[p] = new Prop();
        }
        for (int p = 0; p < s.props.length; p++) {
            Proponent spec = config.proponents.get(p);
            for (Step step : spec.prelude) {
                runAtomic(s, p, step, false);
            }
        }
        for (Ghost delivery : config.preludeDeliveries) {
            deliver(s, new Msg(-1, 0, delivery.target(), delivery.command(), delivery.body()));
        }
        for (String node : config.preludeLosses) {
            lose(s, index.get(node));
        }
        int g = 0;
        for (Ghost ghost : config.ghosts) {
            Msg msg = new Msg(-1, g++, ghost.target(), ghost.command(), ghost.body());
            s.net.put(msg.key(), msg);
        }
        for (int p = 0; p < s.props.length; p++) {
            s.props[p].opStartAllocs = s.allocs.size();
            if (config.proponents.get(p).ops.isEmpty()) {
                s.props[p].status = Status.DONE;
            }
        }
        return s;
    }

    // ---------------------------------------------------------------------------------- transições

    /** Sucessor rotulado. */
    record Next(String label, State state) {
    }

    List<Next> successors(State s) {
        List<Next> out = new ArrayList<>();
        // 1) entrega (e reentrega) de qualquer pedido guardado
        for (Msg msg : s.net.values()) {
            int t = index.get(msg.target());
            if (s.dead[t] || (msg.proponent() >= 0 && s.cut.contains(msg.proponent() + ":" + msg.target()))) {
                continue;
            }
            if (late(s, msg)) {
                continue;
            }
            if (config.waveAtomic && msg.proponent() >= 0 && !config.proponents.get(msg.proponent()).atomic) {
                Prop owner = s.props[msg.proponent()];
                if (owner.status == Status.RUNNING && owner.wave == msg.wave() && !owner.stepped
                        && !s.delivered.contains(msg.key())) {
                    continue;   // entregue pelo passo de onda abaixo
                }
            }
            boolean again = s.delivered.contains(msg.key());
            if (again && (!config.redelivery || s.redeliveries >= config.maxRedeliveries)) {
                continue;
            }
            if (again && !changes(s, msg)) {
                continue;
            }
            State next = s.copy();
            boolean changed = deliver(next, msg);
            if (!redeliverable(msg)) {
                next.net.remove(msg.key());
                changed = true;
            } else if (again) {
                next.redeliveries++;
            } else {
                next.delivered.add(msg.key());
                changed = true;
            }
            if (changed) {
                out.add(new Next((again ? "reentrega " : "entrega ") + label(msg), next));
            }
        }
        // 2) proponentes
        for (int p = 0; p < s.props.length; p++) {
            Prop prop = s.props[p];
            Proponent spec = config.proponents.get(p);
            if (prop.status == Status.WAITING) {
                boolean deadOk = spec.afterDead == null || s.dead[index.get(spec.afterDead)];
                if (deadOk && (spec.after < 0 || s.props[spec.after].status == Status.DONE
                        || s.props[spec.after].status == Status.CRASHED)) {
                    State next = s.copy();
                    next.props[p].status = Status.RUNNING;
                    next.props[p].opStartAllocs = next.allocs.size();
                    if (spec.atomic) {
                        out.add(new Next("início " + spec.name, next));
                    } else {
                        replay(next, p);
                        out.add(new Next("início " + spec.name, next));
                    }
                }
                continue;
            }
            if (prop.status != Status.RUNNING) {
                continue;
            }
            if (spec.atomic) {
                State next = s.copy();
                Step step = spec.ops.get(prop.op);
                runAtomic(next, p, step, true);
                out.add(new Next(spec.name + " " + step.label(), next));
                continue;
            }
            if (config.waveAtomic) {
                waveSteps(s, p, spec, out);
                if (config.crash && s.crashes < config.maxCrashes) {
                    State next = s.copy();
                    next.crashes++;
                    next.props[p].status = Status.CRASHED;
                    out.add(new Next("queda " + spec.name, next));
                }
                continue;
            }
            boolean complete = prop.got.size() == prop.calls.size();
            boolean enough = complete || (prop.enough != null && prop.enough.test(prop.got));
            if (enough || (config.earlyProceed && s.timeouts < config.maxTimeouts)) {
                State next = s.copy();
                if (!enough) {
                    next.timeouts++;
                }
                advance(next, p);
                out.add(new Next(spec.name + (complete ? " segue" : enough ? " basta" : " prazo") + " ("
                        + prop.got.keySet() + "/" + prop.calls.keySet() + ")", next));
            }
            if (config.crash && s.crashes < config.maxCrashes) {
                State next = s.copy();
                next.crashes++;
                next.props[p].status = Status.CRASHED;
                out.add(new Next("queda " + spec.name, next));
            }
        }
        // 3) ambiente
        if (s.losses < config.maxLosses) {
            for (String node : config.lossNodes) {
                int i = index.get(node);
                if (!s.dead[i]) {
                    State next = s.copy();
                    next.losses++;
                    lose(next, i);
                    out.add(new Next("perda " + node, next));
                }
            }
        }
        if (s.kills < config.maxKills) {
            for (String node : config.killNodes) {
                int i = index.get(node);
                if (!s.dead[i]) {
                    State next = s.copy();
                    next.kills++;
                    next.dead[i] = true;
                    out.add(new Next("morte " + node, next));
                }
            }
        }
        if (s.cuts < config.maxCuts) {
            for (String pair : config.cutPairs) {
                if (!s.cut.contains(pair)) {
                    State next = s.copy();
                    next.cuts++;
                    next.cut.add(pair);
                    out.add(new Next("partição " + pair, next));
                }
            }
        }
        if (config.checkStuck) {
            for (Next next : out) {
                checkStuck(next.state());
            }
        }
        return out;
    }

    private boolean late(State s, Msg msg) {
        return config.lateTargets.contains(msg.target()) && config.lateAfter >= 0
                && s.props[config.lateAfter].status != Status.DONE;
    }

    /**
     * Passos de onda de um proponente assíncrono: entrega de uma vez os pedidos da onda corrente ainda na rede,
     * retendo em trânsito cada subconjunto {@code H} com {@code |H|} dentro do orçamento, e segue com as respostas.
     */
    private void waveSteps(State s, int p, Proponent spec, List<Next> out) {
        Prop prop = s.props[p];
        if (prop.stepped) {
            // Esperando os retidos: segue quando quiser (com todas as respostas ou por prazo).
            State next = s.copy();
            advance(next, p);
            out.add(new Next(spec.name + " segue (" + prop.got.keySet() + "/" + prop.calls.keySet() + ")", next));
            return;
        }
        List<Msg> pending = new ArrayList<>();
        List<Msg> holdable = new ArrayList<>();
        for (String target : prop.calls.keySet()) {
            Msg msg = s.net.get(new Msg(p, prop.wave, target, "", null).key());
            if (msg == null || s.delivered.contains(msg.key())) {
                continue;
            }
            int t = index.get(target);
            if (s.dead[t] || s.cut.contains(p + ":" + target) || late(s, msg)) {
                continue;   // sem resposta agora; o pedido fica na rede
            }
            pending.add(msg);
            if (!Commands.WRITER_EPOCH_READ.equals(msg.command())) {
                holdable.add(msg);
            }
        }
        int budget = Math.min(config.maxHeld - s.held, holdable.size());
        List<List<Msg>> holds = new ArrayList<>();
        holds.add(List.of());
        for (int size = 1; size <= budget; size++) {
            combinations(holdable, size, 0, new ArrayList<>(), holds);
        }
        for (List<Msg> hold : holds) {
            State next = s.copy();
            next.held += hold.size();
            Set<String> heldKeys = new TreeSet<>();
            hold.forEach(m -> heldKeys.add(m.key()));
            for (Msg msg : pending) {
                if (heldKeys.contains(msg.key())) {
                    continue;
                }
                deliver(next, msg);
                if (!redeliverable(msg)) {
                    next.net.remove(msg.key());
                } else {
                    next.delivered.add(msg.key());
                }
            }
            List<String> heldTargets = hold.stream().map(Msg::target).toList();
            String label = spec.name + " onda " + prop.calls.firstEntry().getValue().command()
                    .substring(prop.calls.firstEntry().getValue().command().lastIndexOf('.') + 1) + " "
                    + prop.calls.keySet() + (heldTargets.isEmpty() ? "" : " retidos=" + heldTargets);
            if (!hold.isEmpty()) {
                // variante: o proponente espera os retidos (a resposta tardia conta para esta onda)
                State waiting = next.copy();
                waiting.props[p].stepped = true;
                out.add(new Next(label + " espera", waiting));
            }
            if (next.violation == null) {
                advance(next, p);
            }
            out.add(new Next(label, next));
        }
    }

    private static void combinations(List<Msg> from, int size, int start, List<Msg> current, List<List<Msg>> out) {
        if (current.size() == size) {
            out.add(List.copyOf(current));
            return;
        }
        for (int i = start; i < from.size(); i++) {
            current.add(from.get(i));
            combinations(from, size, i + 1, current, out);
            current.remove(current.size() - 1);
        }
    }

    private boolean redeliverable(Msg msg) {
        return config.redelivery && (config.redeliverCommands == null
                || config.redeliverCommands.contains(msg.command()));
    }

    private String label(Msg msg) {
        String who = msg.proponent() < 0 ? "fantasma" : config.proponents.get(msg.proponent()).name + "#" + msg.wave();
        return who + " " + msg.command().substring(msg.command().lastIndexOf('.') + 1) + "→" + msg.target();
    }

    void lose(State s, int i) {
        s.gens[i]++;
        s.seqs[i]++;
        s.regs[i] = WriterEpochRegister.blank(incarnation(i, s.gens[i], s.seqs[i]), 0L, false);
    }

    /** Se entregar {@code msg} agora mudaria o registrador do nó ou guardaria uma resposta (sem mudar {@code s}). */
    private boolean changes(State s, Msg msg) {
        int i = index.get(msg.target());
        if (msg.proponent() >= 0) {
            Prop prop = s.props[msg.proponent()];
            if (prop.status == Status.RUNNING && prop.wave == msg.wave() && prop.calls.containsKey(msg.target())
                    && !prop.got.containsKey(msg.target())) {
                return true;
            }
        }
        WriterEpochRegister before = s.regs[i];
        int[] seq = {s.seqs[i]};
        WriterEpochState node = WriterEpochState.inMemory(msg.target(), before,
                () -> incarnation(i, s.gens[i], ++seq[0]), config.mutations);
        apply(node, msg.command(), msg.body());
        return !node.register().equals(before);
    }

    /** Entrega {@code msg}; devolve se o estado mudou (registrador do nó ou resposta guardada pelo proponente). */
    boolean deliver(State s, Msg msg) {
        return deliver(s, msg, true);
    }

    /** Como {@link #deliver(State, Msg)}; sem {@code recordReply}, a resposta se perde (o nó aplica mesmo assim). */
    boolean deliver(State s, Msg msg, boolean recordReply) {
        int i = index.get(msg.target());
        WriterEpochRegister before = s.regs[i];
        int[] seqHolder = {s.seqs[i]};
        WriterEpochState node = WriterEpochState.inMemory(msg.target(), before,
                () -> incarnation(i, s.gens[i], ++seqHolder[0]), config.mutations);
        WriterEpochReply reply = apply(node, msg.command(), msg.body());
        WriterEpochRegister after = node.register();
        s.seqs[i] = seqHolder[0];
        boolean changed = !after.equals(before);
        if (reply.outcome() == Outcome.ACCEPTED && msg.body() instanceof WriterEpochPromiseRequest promise) {
            s.acceptGen.put(msg.target() + "|" + promise.rangeStart() + "|" + promise.rangeEnd(), s.gens[i]);
            s.acceptChosen.put(msg.target() + "|" + promise.rangeStart() + "|" + promise.rangeEnd(), s.chosen.size());
        }
        checkNode(s, msg, before, after, reply);
        s.regs[i] = after;
        if (msg.proponent() >= 0 && recordReply) {
            Prop prop = s.props[msg.proponent()];
            if (prop.status == Status.RUNNING && prop.wave == msg.wave() && prop.calls.containsKey(msg.target())
                    && !prop.got.containsKey(msg.target())) {
                prop.got.put(msg.target(), reply);
                changed = true;
            }
        }
        return changed;
    }

    static WriterEpochReply apply(WriterEpochState node, String command, Object body) {
        return switch (command) {
            case Commands.WRITER_EPOCH_READ -> node.read((WriterEpochReadRequest) body);
            case Commands.WRITER_EPOCH_PROMISE -> node.promise((WriterEpochPromiseRequest) body);
            case Commands.WRITER_EPOCH_PREPARE -> node.prepare((WriterEpochPrepareRequest) body);
            case Commands.WRITER_EPOCH_ACCEPT -> node.accept((WriterEpochAcceptRequest) body);
            case Commands.WRITER_EPOCH_SYNC -> node.sync((WriterEpochSyncRequest) body);
            case Commands.WRITER_EPOCH_RESET -> node.reset((WriterEpochResetRequest) body);
            default -> throw new IllegalArgumentException(command);
        };
    }

    private void checkNode(State s, Msg msg, WriterEpochRegister before, WriterEpochRegister after,
            WriterEpochReply reply) {
        if (s.violation != null) {
            return;
        }
        if (before.incarnation() == after.incarnation() && after.ceiling() < before.ceiling()) {
            s.violation = "teto regrediu em " + msg.target() + ": " + before.ceiling() + " -> " + after.ceiling();
            return;
        }
        if (after.committed() && (!before.committed() || before.mv() != after.mv()
                || !before.lineage().equals(after.lineage()))) {
            String key = after.lineage() + "|" + after.mv();
            Map<String, Long> previous = s.committed.get(key);
            if (previous == null) {
                s.committed.put(key, after.voters());
            } else if (!previous.equals(after.voters())) {
                s.violation = "I2 duas configurações comprometidas em " + key + ": " + previous + " x "
                        + after.voters();
                return;
            }
        }
        if (msg.body() instanceof WriterEpochResetRequest reset && reply.outcome() == Outcome.OK) {
            boolean expected = before.incarnation() == reset.incarnation()
                    && before.lineage().equals(reset.lineage()) && before.mv() == reset.mv()
                    && before.committed() == reset.committed() && before.ceiling() == reset.ceiling();
            if (!expected && before.mv() >= 1) {
                s.violation = "RESET apagou " + msg.target() + " fora do estado lido (membro de " + before.lineage()
                        + " mv=" + before.mv() + ")";
            }
        }
    }

    /** Configuração travada: a configuração comprometida mais nova sem maioria de membros possivelmente utilizáveis. */
    void checkStuck(State s) {
        if (s.violation != null || s.committed.isEmpty()) {
            return;
        }
        WriterEpochRegister newest = null;
        for (WriterEpochRegister reg : s.regs) {
            if (reg.committed() && (newest == null || reg.lineage().ballot() > newest.lineage().ballot()
                    || (reg.lineage().equals(newest.lineage()) && reg.mv() > newest.mv()))) {
                newest = reg;
            }
        }
        if (newest == null) {
            return;
        }
        int possible = 0;
        for (Map.Entry<String, Long> member : newest.voters().entrySet()) {
            int i = index.get(member.getKey());
            WriterEpochRegister reg = s.regs[i];
            boolean fencedAway = reg.mv() == 0 && !reg.fenceLineage().none()
                    && !reg.fenceLineage().equals(newest.lineage());
            boolean lineageOk = reg.lineage().none() || reg.lineage().equals(newest.lineage());
            if (!s.dead[i] && reg.incarnation() == member.getValue() && !fencedAway && lineageOk) {
                possible++;
            }
        }
        if (possible < newest.voters().size() / 2 + 1) {
            s.violation = "configuração travada: " + newest.lineage() + " mv=" + newest.mv() + " votantes="
                    + newest.voters().keySet() + " com só " + possible + " possivelmente utilizáveis";
        }
    }

    // ---------------------------------------------------------------------------------- proponentes

    /** Pedido de onda além das respostas conhecidas: suspende o replay. */
    private static final class Suspend extends RuntimeException {
        final Map<String, WriterEpochLeader.Call> calls;
        final Predicate<Map<String, WriterEpochReply>> enough;

        Suspend(Map<String, WriterEpochLeader.Call> calls, Predicate<Map<String, WriterEpochReply>> enough) {
            super(null, null, false, false);
            this.calls = calls;
            this.enough = enough;
        }
    }

    /** Ganchos do replay: registram o que a operação produziu e em que ponto das ondas. */
    private static final class Recorder implements WriterEpochLeader.Hooks {
        final int[] consumed;
        final List<Object[]> promises = new ArrayList<>();
        final List<Object[]> inits = new ArrayList<>();

        Recorder(int[] consumed) {
            this.consumed = consumed;
        }

        @Override
        public void afterPromiseQuorum(long start, long end, Set<String> acceptedBy) {
            promises.add(new Object[] {consumed[0], start, end, Set.copyOf(acceptedBy)});
        }

        @Override
        public void afterInitChosen(WriterEpochConfig config, Map<String, Long> snapshot) {
            inits.add(new Object[] {consumed[0], config, Map.copyOf(snapshot)});
        }
    }

    private WriterEpochLeader.Environment environment(Proponent spec, int p, int op) {
        long[] nonces = {0};
        return new WriterEpochLeader.Environment() {
            @Override
            public String self() {
                return spec.home;
            }

            @Override
            public Set<String> catalogNodes() {
                return spec.catalog;
            }

            @Override
            public Set<String> meshStorageNodes() {
                Set<String> mesh = new TreeSet<>(spec.mesh != null ? spec.mesh : spec.catalog);
                mesh.removeAll(spec.unreachable);
                return mesh;
            }

            @Override
            public boolean reachable(String node) {
                return index.containsKey(node) && !spec.unreachable.contains(node);
            }

            @Override
            public boolean supportsRegister(String node) {
                return true;
            }

            @Override
            public boolean mirrorVoter(String node) {
                return false;
            }

            @Override
            public boolean mirrorHistory() {
                return false;
            }

            @Override
            public void mirror(Map<String, Long> voters) {
            }

            @Override
            public void clearMirror(Collection<String> cleared) {
            }

            @Override
            public boolean caughtUp() {
                return true;
            }

            @Override
            public long nowMillis() {
                return 0L;
            }

            @Override
            public long jitter() {
                return 0L;
            }

            @Override
            public long nonce() {
                return ((long) (p + 1) << 48) | ((long) (op + 1) << 16) | ++nonces[0];
            }

            @Override
            public void backoff() {
                backoffPending = true;
            }
        };
    }

    /** Proponente assíncrono: completa a onda corrente com as respostas que tem e retoma o roteiro. */
    void advance(State s, int p) {
        Prop prop = s.props[p];
        prop.replies.add(Collections.unmodifiableMap(new TreeMap<>(prop.got)));
        Fingerprint h = new Fingerprint();
        h.replies(prop.got);
        prop.replyFps.add(new Fp(h.a, h.b));
        prop.wave = -1;
        prop.calls = new TreeMap<>();
        prop.got = new TreeMap<>();
        prop.lost = new TreeSet<>();
        prop.stepped = false;
        replay(s, p);
    }

    /** Reexecuta a operação corrente sobre as respostas conhecidas até a próxima onda ou o fim do roteiro. */
    void replay(State s, int p) {
        Proponent spec = config.proponents.get(p);
        Prop prop = s.props[p];
        while (prop.op < spec.ops.size()) {
            Step step = spec.ops.get(prop.op);
            if (prop.replies.isEmpty()) {
                prop.opIncarnations = incarnations(s);
            }
            Map<String, Long> opIncarnations = prop.opIncarnations;
            List<Map<String, WriterEpochReply>> known = prop.replies;
            int[] consumed = {0};
            WriterEpochLeader.Waves waves = (calls, enough) -> {
                if (consumed[0] < known.size()) {
                    backoffPending = false;
                    return known.get(consumed[0]++);
                }
                countBackoff();
                throw new Suspend(calls, enough);
            };
            WriterEpochLeader leader = new WriterEpochLeader(waves, environment(spec, p, prop.op), config.mutations);
            leader.restore(prop.snapshot);
            Recorder recorder = new Recorder(consumed);
            leader.hooks(recorder);
            Map<String, WriterEpochLeader.Call> pending = null;
            Predicate<Map<String, WriterEpochReply>> pendingEnough = null;
            boolean failure = false;
            try {
                step.op().run(leader, new Ctx() {
                    @Override
                    public void loseFile(String node) {
                        throw new IllegalStateException("perda roteirizada só em proponente atômico");
                    }

                    @Override
                    public Map<String, Long> incarnations() {
                        return opIncarnations;
                    }
                });
            } catch (Suspend suspend) {
                pending = suspend.calls;
                pendingEnough = suspend.enough;
            } catch (NgrrdClusterException | IllegalArgumentException expected) {
                count(step, expected);
                failure = true;
            }
            for (Object[] init : recorder.inits) {
                if ((int) init[0] == known.size()) {
                    recordChosen(s, (WriterEpochConfig) init[1], castMap(init[2]));
                }
            }
            if (pending != null) {
                prop.waveSeq++;
                prop.wave = prop.waveSeq;
                prop.calls = new TreeMap<>(pending);
                prop.got = new TreeMap<>();
                prop.enough = pendingEnough;
                for (Map.Entry<String, WriterEpochLeader.Call> call : pending.entrySet()) {
                    Msg msg = new Msg(p, prop.wave, call.getKey(), call.getValue().command(), call.getValue().body());
                    if (config.readsImmediate && Commands.WRITER_EPOCH_READ.equals(msg.command())) {
                        int t = index.get(msg.target());
                        boolean late = config.lateTargets.contains(msg.target()) && config.lateAfter >= 0
                                && s.props[config.lateAfter].status != Status.DONE;
                        if (!s.dead[t] && !s.cut.contains(p + ":" + msg.target()) && !late) {
                            deliver(s, msg);
                        }
                        continue;
                    }
                    s.net.put(msg.key(), msg);
                }
                return;
            }
            for (Object[] promise : recorder.promises) {
                recordAlloc(s, leader.cachedConfig(), (long) promise[1], (long) promise[2], castSet(promise[3]),
                        prop.opStartAllocs);
            }
            if (!failure) {
                count(step, null);
            }
            prop.snapshot = leader.snapshot();
            prop.op++;
            prop.replies = new ArrayList<>();
            prop.replyFps = new ArrayList<>();
            prop.opStartAllocs = s.allocs.size();
        }
        prop.status = Status.DONE;
    }

    /** Proponente atômico (ou prelúdio): roda {@code step} inteiro com entrega imediata. */
    private void runAtomic(State s, int p, Step step, boolean scripted) {
        Proponent spec = config.proponents.get(p);
        Prop prop = s.props[p];
        WriterEpochLeader.Waves waves = (calls, enough) -> {
            countBackoff();
            prop.waveSeq++;
            Map<String, WriterEpochReply> replies = new TreeMap<>();
            for (Map.Entry<String, WriterEpochLeader.Call> call : calls.entrySet()) {
                int t = index.get(call.getKey());
                if (s.dead[t] || s.cut.contains(p + ":" + call.getKey())) {
                    continue;
                }
                Msg msg = new Msg(p, prop.waveSeq, call.getKey(), call.getValue().command(), call.getValue().body());
                WriterEpochRegister before = s.regs[t];
                int[] seqHolder = {s.seqs[t]};
                WriterEpochState node = WriterEpochState.inMemory(call.getKey(), before,
                        () -> incarnation(t, s.gens[t], ++seqHolder[0]), config.mutations);
                WriterEpochReply reply = apply(node, msg.command(), msg.body());
                s.seqs[t] = seqHolder[0];
                if (reply.outcome() == Outcome.ACCEPTED && msg.body() instanceof WriterEpochPromiseRequest promise) {
                    s.acceptGen.put(msg.target() + "|" + promise.rangeStart() + "|" + promise.rangeEnd(), s.gens[t]);
                    s.acceptChosen.put(msg.target() + "|" + promise.rangeStart() + "|" + promise.rangeEnd(),
                            s.chosen.size());
                }
                checkNode(s, msg, before, node.register(), reply);
                s.regs[t] = node.register();
                replies.put(call.getKey(), reply);
                if (redeliverable(msg) && !Commands.WRITER_EPOCH_READ.equals(msg.command())) {
                    s.net.put(msg.key(), msg);
                    s.delivered.add(msg.key());
                }
            }
            return replies;
        };
        int opIndex = scripted ? prop.op : 10_000 + spec.prelude.indexOf(step);
        WriterEpochLeader leader = new WriterEpochLeader(waves, environment(spec, p, opIndex), config.mutations);
        leader.restore(prop.snapshot);
        int[] consumed = {0};
        Recorder recorder = new Recorder(consumed);
        leader.hooks(recorder);
        int startAllocs = s.allocs.size();
        Map<String, Long> incarnations = incarnations(s);
        boolean failed = false;
        try {
            step.op().run(leader, new Ctx() {
                @Override
                public void loseFile(String node) {
                    lose(s, index.get(node));
                }

                @Override
                public Map<String, Long> incarnations() {
                    return incarnations;
                }
            });
        } catch (NgrrdClusterException | IllegalArgumentException expected) {
            failed = true;
            count(step, expected);
        }
        if (!failed) {
            count(step, null);
        }
        for (Object[] init : recorder.inits) {
            recordChosen(s, (WriterEpochConfig) init[1], castMap(init[2]));
        }
        for (Object[] promise : recorder.promises) {
            recordAlloc(s, leader.cachedConfig(), (long) promise[1], (long) promise[2], castSet(promise[3]),
                    startAllocs);
        }
        prop.snapshot = leader.snapshot();
        if (scripted) {
            prop.op++;
            if (prop.op >= spec.ops.size()) {
                prop.status = Status.DONE;
            }
        }
    }

    private void countBackoff() {
        if (backoffPending) {
            backoffs++;
            backoffPending = false;
        }
    }

    private Map<String, Long> incarnations(State s) {
        Map<String, Long> incarnations = new TreeMap<>();
        for (int i = 0; i < nodes.size(); i++) {
            incarnations.put(nodes.get(i), s.regs[i].incarnation());
        }
        return Collections.unmodifiableMap(incarnations);
    }

    /** Estatística por operação concluída (rótulo sem argumentos e motivo da recusa); só para relatório. */
    final Map<String, Long> stats = new TreeMap<>();
    boolean countStats;

    private void count(Step step, RuntimeException failure) {
        if (!countStats) {
            return;
        }
        String label = step.label().split("[ \\[+]")[0];
        String outcome = failure == null ? "ok" : "recusa:" + reason(failure.getMessage());
        stats.merge(label + " " + outcome, 1L, Long::sum);
    }

    private static String reason(String message) {
        if (message == null) {
            return "-";
        }
        for (String known : List.of("uma mudança de membro por slot", "nó cercado por outro init", "reencarnação",
                "não formou na cerca", "não formou depois do ACCEPT", "já inicializado", "não inicializado",
                "sem maioria possível", "sem maioria nesta onda", "inalcançável", "outra linhagem", "SYNC chegou",
                "recusado em", "recusada em", "sem resposta", "único votante", "reset incompleto", "mesmo ballot", "perseguição")) {
            if (message.contains(known)) {
                return known;
            }
        }
        return message.length() > 40 ? message.substring(0, 40) : message;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Long> castMap(Object value) {
        return (Map<String, Long>) value;
    }

    @SuppressWarnings("unchecked")
    private static Set<String> castSet(Object value) {
        return (Set<String>) value;
    }

    private void recordChosen(State s, WriterEpochConfig config, Map<String, Long> snapshot) {
        Map<String, Integer> gens = new TreeMap<>();
        snapshot.forEach((node, inc) -> gens.put(node, genOf(inc)));
        s.chosen.add(new Chosen(config.lineage(), Collections.unmodifiableMap(gens)));
    }

    /** I1 (com o classificador estrito do "piso" entre linhagens) e I3 numa alocação devolvida. */
    private void recordAlloc(State s, WriterEpochConfig conf, long start, long end, Set<String> acceptedBy,
            int returnedBefore) {
        WriterEpochLineage lineage = conf != null ? conf.lineage() : WriterEpochLineage.NONE;
        Map<String, Integer> quorum = new TreeMap<>();
        int acceptedAtChosen = 0;
        for (String node : acceptedBy) {
            Integer gen = s.acceptGen.get(node + "|" + start + "|" + end);
            quorum.put(node, gen != null ? gen : s.gens[index.get(node)]);
            acceptedAtChosen = Math.max(acceptedAtChosen,
                    s.acceptChosen.getOrDefault(node + "|" + start + "|" + end, s.chosen.size()));
        }
        for (int k = 0; k < s.allocs.size() && s.violation == null; k++) {
            Alloc old = s.allocs.get(k);
            boolean overlap = !(end < old.start() || old.end() < start);
            if (overlap) {
                if (old.lineage().equals(lineage)) {
                    s.violation = "I1 época repetida na linhagem " + lineage + ": [" + start + "," + end + "] x ["
                            + old.start() + "," + old.end() + "]";
                    break;
                }
                int fa = firstChosen(s, lineage);
                int fb = firstChosen(s, old.lineage());
                Map<String, Integer> olderQuorum;
                WriterEpochLineage newer;
                int olderAcceptedAt;
                if (fb < fa) {
                    olderQuorum = old.quorum();
                    newer = lineage;
                    olderAcceptedAt = old.acceptedAtChosen();
                } else {
                    olderQuorum = quorum;
                    newer = old.lineage();
                    olderAcceptedAt = acceptedAtChosen;
                }
                if (olderAcceptedAt > firstChosen(s, newer)) {
                    // Corolários 6.1 e 6.2: a linhagem antiga não aceita PROMISE depois de t*; o "piso" (Lema 5) só
                    // desculpa intervalo aceito antes da linhagem nova ser escolhida.
                    s.violation = "X1 época repetida entre linhagens, aceita depois de t*: [" + start + "," + end
                            + "] (" + lineage + ") x [" + old.start() + "," + old.end() + "] (" + old.lineage() + ")";
                    break;
                }
                boolean seen = false;
                for (Chosen chosen : s.chosen) {
                    if (!chosen.lineage().equals(newer)) {
                        continue;
                    }
                    for (Map.Entry<String, Integer> member : olderQuorum.entrySet()) {
                        if (Objects.equals(chosen.snapshot().get(member.getKey()), member.getValue())) {
                            seen = true;
                        }
                    }
                }
                if (!olderQuorum.isEmpty() && !seen) {
                    floorExcused++;
                    continue;
                }
                s.violation = "X1 época repetida entre linhagens: [" + start + "," + end + "] (" + lineage + ") x ["
                        + old.start() + "," + old.end() + "] (" + old.lineage() + ")";
                break;
            }
            if (k < returnedBefore && old.lineage().equals(lineage) && !(old.end() < start)) {
                s.violation = "I3 ordem de tempo real: [" + start + "," + end + "] pedido depois de [" + old.start()
                        + "," + old.end() + "] voltar";
            }
        }
        s.allocs.add(new Alloc(lineage, start, end, returnedBefore, Collections.unmodifiableMap(quorum),
                acceptedAtChosen));
    }

    private static int firstChosen(State s, WriterEpochLineage lineage) {
        for (int i = 0; i < s.chosen.size(); i++) {
            if (s.chosen.get(i).lineage().equals(lineage)) {
                return i;
            }
        }
        return Integer.MAX_VALUE;
    }

    // ================================================================================ busca

    /** Resultado de uma exploração. */
    record Result(String scenario, long states, long transitions, String violation, List<String> trace,
            long floorExcused, int maxDepth) {
        boolean violated() {
            return violation != null;
        }

        @Override
        public String toString() {
            return "cenário=" + scenario + " estados=" + states + " transições=" + transitions + " profundidade="
                    + maxDepth + " piso=" + floorExcused + (violation != null ? " VIOLAÇÃO=" + violation : "");
        }
    }

    /** Quadro da busca: estado, sucessores e o próximo a visitar. */
    private record Frame(State state, List<Next> successors, int[] next, String label) {
    }

    /**
     * Busca exaustiva com conjunto de visitados (impressão digital de 128 bits do estado canônico). A ordem é em
     * profundidade, com pilha explícita: visita o mesmo conjunto de estados e transições que a busca em largura, com
     * memória limitada pela profundidade, e o rastro da violação é o caminho da pilha.
     */
    Result explore() {
        State start = initial();
        if (start.violation != null) {
            return new Result(config.name, 1, 0, start.violation, List.of("prelúdio"), floorExcused, 0);
        }
        FingerprintSet visited = new FingerprintSet();
        Fp startFp = Fingerprint.of(start);
        visited.add(startFp.a(), startFp.b());
        ArrayDeque<Frame> stack = new ArrayDeque<>();
        stack.push(new Frame(start, successors(start), new int[] {0}, "início"));
        long transitions = 0;
        int maxDepth = 0;
        while (!stack.isEmpty()) {
            Frame frame = stack.peek();
            if (frame.next()[0] >= frame.successors().size()) {
                stack.pop();
                continue;
            }
            Next next = frame.successors().get(frame.next()[0]++);
            transitions++;
            State t = next.state();
            if (t.violation != null) {
                List<String> trace = new ArrayList<>();
                trace.add(next.label());
                for (Frame f : stack) {
                    trace.add(f.label());
                }
                Collections.reverse(trace);
                return new Result(config.name, visited.size(), transitions, t.violation, trace, floorExcused,
                        stack.size());
            }
            Fp fp = Fingerprint.of(t);
            if (visited.add(fp.a(), fp.b())) {
                if (visited.size() > config.maxStates) {
                    throw new IllegalStateException("cenário " + config.name + " passou de " + config.maxStates
                            + " estados");
                }
                stack.push(new Frame(t, successors(t), new int[] {0}, next.label()));
                maxDepth = Math.max(maxDepth, stack.size());
            }
        }
        return new Result(config.name, visited.size(), transitions, null, List.of(), floorExcused, maxDepth);
    }

    /** Passeio aleatório determinístico pela semente (simulação). */
    Result walk(java.util.Random random, int steps, Predicate<Next> filter) {
        State s = initial();
        long transitions = 0;
        for (int i = 0; i < steps; i++) {
            List<Next> options = successors(s);
            options.removeIf(next -> !filter.test(next));
            if (options.isEmpty()) {
                break;
            }
            Next next = options.get(random.nextInt(options.size()));
            transitions++;
            s = next.state();
            if (s.violation != null) {
                return new Result(config.name, i + 1, transitions, s.violation, List.of(next.label()), floorExcused,
                        i + 1);
            }
        }
        return new Result(config.name, steps, transitions, null, List.of(), floorExcused, steps);
    }

    // ================================================================================ impressão digital

    record Fp(long a, long b) {
    }

    /** Conjunto aberto de impressões digitais de 128 bits. */
    static final class FingerprintSet {
        private long[] keys = new long[1 << 16];
        private int size;

        int size() {
            return size;
        }

        boolean add(long a, long b) {
            if (a == 0L && b == 0L) {
                a = 1L;
            }
            if ((size + 1) * 4L > (long) keys.length * 3 / 2) {
                grow();
            }
            int mask = keys.length / 2 - 1;
            int slot = (int) (mix(a ^ b) & mask);
            while (true) {
                long ka = keys[slot * 2];
                long kb = keys[slot * 2 + 1];
                if (ka == 0L && kb == 0L) {
                    keys[slot * 2] = a;
                    keys[slot * 2 + 1] = b;
                    size++;
                    return true;
                }
                if (ka == a && kb == b) {
                    return false;
                }
                slot = (slot + 1) & mask;
            }
        }

        private void grow() {
            long[] old = keys;
            keys = new long[old.length * 2];
            size = 0;
            for (int i = 0; i < old.length; i += 2) {
                if (old[i] != 0L || old[i + 1] != 0L) {
                    add(old[i], old[i + 1]);
                }
            }
        }
    }

    static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    /** Impressão digital canônica do estado: dois acumuladores de 64 bits independentes. */
    static final class Fingerprint {
        long a = 0x9E3779B97F4A7C15L;
        long b = 0xC2B2AE3D27D4EB4FL;

        static Fp of(State s) {
            Fingerprint h = new Fingerprint();
            h.state(s);
            return new Fp(h.a, h.b);
        }

        void put(long v) {
            a = mix(a ^ v) * 31 + 7;
            b = mix(b + v * 0x632BE59BD9B4E019L) ^ (b >>> 17);
        }

        void put(boolean v) {
            put(v ? 1L : 2L);
        }

        void put(String v) {
            if (v == null) {
                put(-1L);
                return;
            }
            put(v.length());
            for (int i = 0; i < v.length(); i++) {
                put(v.charAt(i));
            }
        }

        void lineage(WriterEpochLineage l) {
            put(l.ballot());
            put(l.nonce());
        }

        void members(Map<String, Long> m) {
            put(m.size());
            for (Map.Entry<String, Long> e : new TreeMap<>(m).entrySet()) {
                put(e.getKey());
                put(e.getValue());
            }
        }

        void register(WriterEpochRegister r) {
            if (r == null) {
                put(-3L);
                return;
            }
            put(r.incarnation());
            lineage(r.lineage());
            lineage(r.fenceLineage());
            put(r.ceiling());
            put(r.mv());
            put(r.ballot());
            put(r.committed());
            put(r.corruptOrigin());
            members(r.voters());
            members(r.priorVoters());
        }

        void config(WriterEpochConfig c) {
            if (c == null) {
                put(-4L);
                return;
            }
            lineage(c.lineage());
            put(c.mv());
            put(c.ballot());
            members(c.voters());
            members(c.priorVoters());
        }

        void reply(WriterEpochReply r) {
            put(r.outcome().ordinal());
            put(r.ceiling());
            register(r.register());
        }

        void body(Object body) {
            switch (body) {
                case WriterEpochReadRequest r -> {
                    put(1);
                    lineage(r.lineage());
                    put(r.mv());
                }
                case WriterEpochPromiseRequest r -> {
                    put(2);
                    lineage(r.lineage());
                    put(r.mv());
                    put(r.rangeStart());
                    put(r.rangeEnd());
                }
                case WriterEpochPrepareRequest r -> {
                    put(3);
                    lineage(r.lineage());
                    put(r.slot());
                    put(r.ballot());
                    put(r.targetIncarnation());
                }
                case WriterEpochAcceptRequest r -> {
                    put(4);
                    put(r.slot());
                    put(r.ballot());
                    config(r.config());
                }
                case WriterEpochSyncRequest r -> {
                    put(5);
                    config(r.config());
                    put(r.floor());
                }
                case WriterEpochResetRequest r -> {
                    put(6);
                    put(r.incarnation());
                    lineage(r.lineage());
                    put(r.mv());
                    put(r.committed());
                    put(r.ceiling());
                }
                default -> throw new IllegalArgumentException(String.valueOf(body));
            }
        }

        void replies(Map<String, WriterEpochReply> replies) {
            put(replies.size());
            for (Map.Entry<String, WriterEpochReply> e : replies.entrySet()) {
                put(e.getKey());
                reply(e.getValue());
            }
        }

        void snapshot(WriterEpochLeader.Snapshot s) {
            put(s.maxSeen());
            config(s.conf());
            config(s.chaseConfig());
            put(s.chaseCommitted());
            config(s.lastMirrored());
            put(s.misses().size());
            new TreeMap<>(s.misses()).forEach((k, v) -> {
                put(k);
                put(v);
            });
            for (Set<String> set : List.of(s.pendingAdmit(), s.reincarnationLogged(), s.foreign())) {
                put(set.size());
                new TreeSet<>(set).forEach(this::put);
            }
        }

        void state(State s) {
            put(s.regs.length);
            for (int i = 0; i < s.regs.length; i++) {
                register(s.regs[i]);
                put(s.gens[i]);
                put(s.seqs[i]);
                put(s.dead[i]);
            }
            put(s.net.size());
            for (Msg m : s.net.values()) {
                put(m.ha);
                put(m.hb);
            }
            put(s.props.length);
            for (Prop p : s.props) {
                snapshot(p.snapshot);
                put(p.op);
                put(p.replyFps.size());
                for (Fp fp : p.replyFps) {
                    put(fp.a());
                    put(fp.b());
                }
                put(p.wave);
                put(p.calls.size());
                p.calls.forEach((k, v) -> {
                    put(k);
                    put(v.command());
                    body(v.body());
                });
                replies(p.got);
                put(p.waveSeq);
                put(p.status.ordinal());
                put(p.stepped);
                put(p.opStartAllocs);
                members(p.opIncarnations);
            }
            put(s.allocs.size());
            for (Alloc al : s.allocs) {
                lineage(al.lineage());
                put(al.start());
                put(al.end());
                put(al.returnedBefore());
                put(al.acceptedAtChosen());
                al.quorum().forEach((k, v) -> {
                    put(k);
                    put(v);
                });
            }
            put(s.committed.size());
            s.committed.forEach((k, v) -> {
                put(k);
                members(v);
            });
            put(s.chosen.size());
            for (Chosen c : s.chosen) {
                lineage(c.lineage());
                c.snapshot().forEach((k, v) -> {
                    put(k);
                    put(v);
                });
            }
            put(s.acceptGen.size());
            s.acceptGen.forEach((k, v) -> {
                put(k);
                put(v);
            });
            s.acceptChosen.forEach((k, v) -> {
                put(k);
                put(v);
            });
            put(s.losses);
            put(s.kills);
            put(s.cuts);
            put(s.cut.size());
            s.cut.forEach(this::put);
            put(s.delivered.size());
            s.delivered.forEach(this::put);
            put(s.redeliveries);
            put(s.timeouts);
            put(s.crashes);
            put(s.held);
            put(s.violation);
        }
    }

    static Set<WriterEpochMutation> mutations(WriterEpochMutation... mutations) {
        return mutations.length == 0 ? Set.of() : EnumSet.copyOf(Arrays.asList(mutations));
    }

    static Map<String, Long> map(Object... pairs) {
        Map<String, Long> out = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            out.put((String) pairs[i], ((Number) pairs[i + 1]).longValue());
        }
        return out;
    }
}
