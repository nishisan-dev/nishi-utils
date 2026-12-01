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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Simulação aleatória determinística do registrador de época (8.16.0, desenho T14 §10-3, R-E0): porte da
 * {@code sim5.py} sobre o {@link WriterEpochWorld}, com o líder e as regras de nó de produção. Cada semente gera
 * roteiros aleatórios para os líderes ({@code init}, {@code reset}, alocação, {@code admit}, {@code forget}, mudança de
 * membros, troca de liderança) e um escalonador aleatório entrega pedidos, reentrega pedidos antigos, perde respostas
 * e arquivos, mata nós, corta e cura partições. O catálogo de cada líder é uma visão atrasada (perde escritas) e o
 * espelho perde todas as escritas.
 */
final class WriterEpochSimulation {

    /** Parâmetros de uma configuração da matriz (os da {@code sim5.py}, mais nó morto e partição). */
    static final class Params {
        String name;
        int nodes = 5;
        int leaders = 3;
        int steps = 1500;
        double loss;
        /** {@code fixed}: {@code init} com os três primeiros; {@code subset}: subconjunto aleatório (maioria). */
        boolean subset;
        boolean amnesic;
        boolean multi;
        double resetP = 0.003;
        /** Probabilidade, por passo, de um nó morrer para sempre (no máximo um por semente). */
        double kill = 0.0005;
        /** Probabilidade, por passo, de cortar (e de curar) a partição de um líder com um nó. */
        double cut = 0.002;
        /** Probabilidade de cada nó faltar no catálogo de um líder (escrita perdida). */
        double catalogLag = 0.2;
        /** Probabilidade de a semente começar com um nó morto para sempre (passado em {@code --absent}). */
        double deadAtStart = 0.3;
        java.util.Set<WriterEpochMutation> mutations = Set.of();

        Params named(String name) {
            this.name = name;
            return this;
        }
    }

    /** Resultado agregado de uma configuração. */
    static final class Summary {
        final String name;
        long seeds;
        long steps;
        long allocations;
        long violations;
        long floorExcused;
        final Map<String, Long> stats = new TreeMap<>();
        final List<String> examples = new ArrayList<>();

        Summary(String name) {
            this.name = name;
        }

        @Override
        public String toString() {
            return name + " sementes=" + seeds + " passos=" + steps + " alocações=" + allocations + " violações="
                    + violations + " piso=" + floorExcused + " ops=" + stats + (examples.isEmpty() ? ""
                    : " exemplos=" + examples);
        }
    }

    private WriterEpochSimulation() {
    }

    private static final String[] IDS = {"A", "B", "C", "D", "E"};

    /** Roteiro aleatório de um líder (as probabilidades de {@code start_op} da {@code sim5.py}). */
    private static List<WriterEpochWorld.Step> script(Random rnd, Params p, List<String> nodes, Set<String> dead) {
        List<WriterEpochWorld.Step> ops = new ArrayList<>();
        int majority = nodes.size() / 2 + 1;
        for (int i = 0; i < 400; i++) {
            double r = rnd.nextDouble();
            if (r < 0.04) {
                Set<String> expect = new TreeSet<>();
                if (!p.subset) {
                    expect.addAll(nodes.subList(0, Math.min(3, nodes.size())));
                } else {
                    List<String> shuffled = new ArrayList<>(nodes);
                    java.util.Collections.shuffle(shuffled, rnd);
                    expect.addAll(shuffled.subList(0, majority + rnd.nextInt(nodes.size() - majority + 1)));
                }
                expect.removeAll(dead);
                if (expect.isEmpty()) {
                    expect.add(nodes.stream().filter(n -> !dead.contains(n)).findFirst().orElseThrow());
                }
                ops.add(WriterEpochWorld.init(expect, dead));
            } else if (r < 0.04 + p.resetP) {
                Set<String> alive = new TreeSet<>(nodes);
                alive.removeAll(dead);
                ops.add(WriterEpochWorld.reset(alive));
            } else if (p.multi && r < 0.12) {
                long pick = rnd.nextLong();
                ops.add(WriterEpochWorld.decideWith("reconf", (conf, incarnations) -> {
                    Random local = new Random(pick);
                    Map<String, Long> proposal;
                    if (local.nextBoolean()) {
                        // metade das vezes, uma mudança só; as demais o decide recusa, salvo mut_multichange
                        proposal = new TreeMap<>(conf.voters());
                        String x = nodes.get(local.nextInt(nodes.size()));
                        if (proposal.containsKey(x) && proposal.size() > 1 && local.nextBoolean()) {
                            proposal.remove(x);
                        } else {
                            proposal.put(x, incarnations.get(x));
                        }
                    } else {
                        proposal = new TreeMap<>();
                        List<String> shuffled = new ArrayList<>(nodes);
                        java.util.Collections.shuffle(shuffled, local);
                        for (String x : shuffled.subList(0, 1 + local.nextInt(nodes.size()))) {
                            proposal.put(x, incarnations.get(x));
                        }
                    }
                    return proposal;
                }));
            } else if (r < 0.6) {
                ops.add(WriterEpochWorld.alloc(1 + rnd.nextInt(3)));
            } else if (r < 0.8) {
                ops.add(WriterEpochWorld.admit(nodes.get(rnd.nextInt(nodes.size())), rnd.nextInt(10) == 0));
            } else if (r < (p.amnesic ? 0.86 : 0.93)) {
                ops.add(WriterEpochWorld.forget(nodes.get(rnd.nextInt(nodes.size()))));
            } else if (p.amnesic) {
                ops.add(new WriterEpochWorld.Step("troca-amnesica", (leader, ctx) ->
                        leader.restore(WriterEpochLeader.Snapshot.INITIAL)));
            } else {
                ops.add(new WriterEpochWorld.Step("troca", (leader, ctx) -> leader.leadershipChanged()));
            }
        }
        return ops;
    }

    /** Roda uma semente; devolve a violação ou {@code null}. */
    static String runSeed(Params p, long seed, Summary summary) {
        Random rnd = new Random(seed);
        List<String> nodes = List.of(IDS).subList(0, p.nodes);
        Set<String> deadAtStart = new TreeSet<>();
        if (rnd.nextDouble() < p.deadAtStart) {
            deadAtStart.add(nodes.get(rnd.nextInt(nodes.size())));
        }
        WriterEpochWorld.Config config = new WriterEpochWorld.Config();
        config.name = p.name + "#" + seed;
        config.nodes = nodes;
        config.mutations = p.mutations;
        // Na simulação a leitura chega a qualquer momento (passeio aleatório: sem explosão de estados).
        config.readsImmediate = false;
        config.waveAtomic = false;
        List<WriterEpochWorld.Proponent> proponents = new ArrayList<>();
        for (int l = 0; l < p.leaders; l++) {
            Set<String> catalog = new TreeSet<>();
            for (String node : nodes) {
                if (rnd.nextDouble() >= p.catalogLag) {
                    catalog.add(node);
                }
            }
            String home = nodes.get(l % nodes.size());
            catalog.add(home);
            // O catálogo do líder pode ter perdido escritas; a malha mostra todo storage node vivo (O1: nó com
            // registrador fica alcançável ou parado para sempre, e o parado vai em --absent).
            Set<String> mesh = new TreeSet<>(nodes);
            mesh.removeAll(deadAtStart);
            proponents.add(new WriterEpochWorld.Proponent("L" + l, home, catalog, deadAtStart, List.of(),
                    script(rnd, p, nodes, deadAtStart), false, -1).withMesh(mesh));
        }
        config.proponents = proponents;
        WriterEpochWorld world = new WriterEpochWorld(config);
        world.countStats = true;
        WriterEpochWorld.State s = world.initial();
        for (String dead : deadAtStart) {
            s.dead[world.index.get(dead)] = true;
            s.kills++;
        }
        for (int i = 0; i < s.props.length; i++) {
            s.props[i].status = WriterEpochWorld.Status.RUNNING;
            world.replay(s, i);
        }
        List<String> keys = new ArrayList<>();
        int steps = 0;
        for (; steps < p.steps && s.violation == null; steps++) {
            double r = rnd.nextDouble();
            if (r < p.loss) {
                int i = rnd.nextInt(nodes.size());
                if (!s.dead[i]) {
                    world.lose(s, i);
                    summary.stats.merge("perda", 1L, Long::sum);
                }
                continue;
            }
            if (r < p.loss + p.kill && s.kills == 0) {
                int i = rnd.nextInt(nodes.size());
                s.dead[i] = true;
                s.kills++;
                summary.stats.merge("morte", 1L, Long::sum);
                continue;
            }
            if (r < p.loss + p.kill + p.cut) {
                String pair = rnd.nextInt(p.leaders) + ":" + nodes.get(rnd.nextInt(nodes.size()));
                if (!s.cut.remove(pair)) {
                    s.cut.add(pair);
                    summary.stats.merge("partição", 1L, Long::sum);
                }
                continue;
            }
            if (r < 0.05 && !s.net.isEmpty()) {
                // reentrega de um pedido antigo qualquer
                keys.clear();
                keys.addAll(s.net.keySet());
                WriterEpochWorld.Msg msg = s.net.get(keys.get(rnd.nextInt(keys.size())));
                if (deliverable(world, s, msg)) {
                    world.deliver(s, msg);
                    summary.stats.merge("reentrega", 1L, Long::sum);
                }
                continue;
            }
            List<WriterEpochWorld.Msg> pending = pending(world, s);
            if (!pending.isEmpty() && r < 0.85) {
                WriterEpochWorld.Msg msg = pending.get(rnd.nextInt(pending.size()));
                if (rnd.nextDouble() < 0.07) {
                    // a resposta se perde: o nó aplica, o líder não fica sabendo
                    world.deliver(s, msg, false);
                    s.props[msg.proponent()].lost.add(msg.target());
                } else {
                    world.deliver(s, msg);
                }
                continue;
            }
            List<Integer> waiting = new ArrayList<>();
            for (int i = 0; i < s.props.length; i++) {
                if (s.props[i].status == WriterEpochWorld.Status.RUNNING && s.props[i].wave >= 0) {
                    waiting.add(i);
                }
            }
            if (!waiting.isEmpty()) {
                int i = waiting.get(rnd.nextInt(waiting.size()));
                WriterEpochWorld.Prop prop = s.props[i];
                boolean done = prop.got.size() + prop.lost.size() >= prop.calls.size()
                        || pendingFor(world, s, i).isEmpty();
                if (done || rnd.nextDouble() < 0.15) {
                    world.advance(s, i);
                }
            }
        }
        summary.seeds++;
        summary.steps += steps;
        summary.allocations += s.allocs.size();
        summary.floorExcused += world.floorExcused;
        if (world.backoffs > 0) {
            summary.stats.merge("backoff", world.backoffs, Long::sum);
        }
        world.stats.forEach((k, v) -> summary.stats.merge(k, v, Long::sum));
        if (s.violation != null) {
            summary.violations++;
            if (summary.examples.size() < 3) {
                summary.examples.add("semente " + seed + " passo " + steps + ": " + s.violation);
            }
        }
        return s.violation;
    }

    private static boolean deliverable(WriterEpochWorld world, WriterEpochWorld.State s, WriterEpochWorld.Msg msg) {
        int t = world.index.get(msg.target());
        return !s.dead[t] && !(msg.proponent() >= 0 && s.cut.contains(msg.proponent() + ":" + msg.target()));
    }

    /** Pedidos da onda corrente de algum líder ainda sem resposta, entregáveis agora. */
    private static List<WriterEpochWorld.Msg> pending(WriterEpochWorld world, WriterEpochWorld.State s) {
        List<WriterEpochWorld.Msg> out = new ArrayList<>();
        for (int i = 0; i < s.props.length; i++) {
            out.addAll(pendingFor(world, s, i));
        }
        return out;
    }

    private static List<WriterEpochWorld.Msg> pendingFor(WriterEpochWorld world, WriterEpochWorld.State s, int i) {
        List<WriterEpochWorld.Msg> out = new ArrayList<>();
        WriterEpochWorld.Prop prop = s.props[i];
        if (prop.status != WriterEpochWorld.Status.RUNNING || prop.wave < 0) {
            return out;
        }
        for (String target : prop.calls.keySet()) {
            if (prop.got.containsKey(target) || prop.lost.contains(target)) {
                continue;
            }
            WriterEpochWorld.Msg msg = s.net.get(new WriterEpochWorld.Msg(i, prop.wave, target, "", null).key());
            if (msg != null && deliverable(world, s, msg)) {
                out.add(msg);
            }
        }
        return out;
    }
}
