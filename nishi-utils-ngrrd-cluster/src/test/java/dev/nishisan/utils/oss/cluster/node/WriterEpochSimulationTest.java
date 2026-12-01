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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ACCEPT_IGNORES_CEILING;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ADOPT_UNCOMMITTED;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.MULTI_CHANGE;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.PROMISE_NO_MV;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_FLOOR;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_INCARNATION;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.mutations;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Simulação aleatória determinística do registrador de época (8.16.0, desenho T14 §10-3, R-E0): a matriz de
 * configurações da {@code sim5.py} (com nó morto, partição, catálogo atrasado e espelho perdido), com o líder e as
 * regras de produção. Fora da suíte padrão: {@code -Pwriter-epoch-model}, com {@code -DwriterEpoch.sim.seeds=N}
 * sementes por configuração (padrão 2000) a partir de {@code -DwriterEpoch.sim.seed0}.
 */
@EnabledIfSystemProperty(named = "writerEpoch.model", matches = "true",
        disabledReason = "minutos de CPU e -Xmx8g: só no perfil writer-epoch-model")
class WriterEpochSimulationTest {

    private static final int SEEDS = Integer.getInteger("writerEpoch.sim.seeds", 2000);
    private static final long SEED0 = Long.getLong("writerEpoch.sim.seed0", 0L);
    private static final int MUTANT_SEEDS = Integer.getInteger("writerEpoch.sim.mutantSeeds", 2000);
    private static final int RATE_SEEDS = Integer.getInteger("writerEpoch.sim.rateSeeds", 20000);
    private static ExecutorService executor;

    @BeforeAll
    static void quiet() {
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(Level.OFF);
        }
        executor = Executors.newFixedThreadPool(Math.max(1, Runtime.getRuntime().availableProcessors() - 1));
    }

    @AfterAll
    static void stop() {
        executor.shutdownNow();
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(null);
        }
    }

    private static WriterEpochSimulation.Params params(String name, Consumer<WriterEpochSimulation.Params> change) {
        WriterEpochSimulation.Params p = new WriterEpochSimulation.Params().named(name);
        change.accept(p);
        return p;
    }

    /** Matriz da §11-quater (15 configurações), mais nó morto e partição em todas. */
    static Stream<Arguments> matrix() {
        List<WriterEpochSimulation.Params> all = new ArrayList<>();
        all.add(params("base", p -> { }));
        all.add(params("loss", p -> p.loss = 0.004));
        all.add(params("loss3", p -> {
            p.nodes = 3;
            p.leaders = 2;
            p.loss = 0.004;
        }));
        all.add(params("subset", p -> p.subset = true));
        all.add(params("subset+loss", p -> {
            p.subset = true;
            p.loss = 0.004;
        }));
        all.add(params("amnesic", p -> p.amnesic = true));
        all.add(params("amnesic+loss", p -> {
            p.amnesic = true;
            p.loss = 0.004;
        }));
        all.add(params("n4-amnesic+loss", p -> {
            p.nodes = 4;
            p.amnesic = true;
            p.loss = 0.002;
            p.steps = 3000;
        }));
        all.add(params("multi", p -> {
            p.amnesic = true;
            p.multi = true;
        }));
        all.add(params("multi4", p -> {
            p.nodes = 4;
            p.leaders = 2;
            p.amnesic = true;
            p.multi = true;
        }));
        all.add(params("multi+loss", p -> {
            p.amnesic = true;
            p.multi = true;
            p.loss = 0.003;
        }));
        all.add(params("subset+amnesic+multi+loss", p -> {
            p.subset = true;
            p.amnesic = true;
            p.multi = true;
            p.loss = 0.004;
            p.resetP = 0.02;
        }));
        all.add(params("subset+amnesic+reset", p -> {
            p.subset = true;
            p.amnesic = true;
            p.resetP = 0.03;
        }));
        all.add(params("fixed+amnesic+reset", p -> {
            p.amnesic = true;
            p.resetP = 0.03;
        }));
        all.add(params("n4-subset+amnesic+reset+loss", p -> {
            p.nodes = 4;
            p.subset = true;
            p.amnesic = true;
            p.resetP = 0.02;
            p.loss = 0.001;
        }));
        return all.stream().map(p -> Arguments.of(p.name, p));
    }

    private static WriterEpochSimulation.Summary run(WriterEpochSimulation.Params p, int seeds, boolean stopAtFirst) {
        int chunks = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
        List<Future<WriterEpochSimulation.Summary>> parts = new ArrayList<>();
        for (int c = 0; c < chunks; c++) {
            int chunk = c;
            parts.add(executor.submit(() -> {
                WriterEpochSimulation.Summary part = new WriterEpochSimulation.Summary(p.name);
                for (long seed = SEED0 + chunk; seed < SEED0 + seeds; seed += chunks) {
                    if (WriterEpochSimulation.runSeed(p, seed, part) != null && stopAtFirst) {
                        break;
                    }
                }
                return part;
            }));
        }
        WriterEpochSimulation.Summary total = new WriterEpochSimulation.Summary(p.name);
        for (Future<WriterEpochSimulation.Summary> part : parts) {
            try {
                WriterEpochSimulation.Summary s = part.get();
                total.seeds += s.seeds;
                total.steps += s.steps;
                total.allocations += s.allocations;
                total.violations += s.violations;
                total.floorExcused += s.floorExcused;
                s.stats.forEach((k, v) -> total.stats.merge(k, v, Long::sum));
                total.examples.addAll(s.examples);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } catch (ExecutionException e) {
                throw new AssertionError(p.name + ": " + e.getCause(), e.getCause());
            }
        }
        System.out.println("WRITER_EPOCH_SIM " + total + " mutantes=" + p.mutations);
        return total;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("matrix")
    void matrizSemViolacaoComAsRegrasDaRevisaoDoisPontoDois(String name, WriterEpochSimulation.Params params) {
        WriterEpochSimulation.Summary summary = run(params, SEEDS, false);
        assertEquals(SEEDS, summary.seeds);
        assertEquals(0, summary.violations, summary::toString);
        assertTrue(summary.allocations > 0, "a simulação precisa alocar: " + summary);
    }

    /**
     * Taxa de detecção de {@code sync_sem_piso + mut_multichange} (o model check limitado não o pega): roda
     * {@value #RATE_SEEDS} sementes sem parar na primeira e registra violações por semente. A detecção determinística
     * fica no roteiro dirigido
     * {@code WriterEpochInitFenceTest#pisoDoSyncSoESuperfluoComUmaMudancaPorSlotEOMutanteComMultichangeRepete}.
     */
    @org.junit.jupiter.api.Test
    void taxaDeDeteccaoDeSyncSemPisoComMultichange() {
        WriterEpochSimulation.Params p = params("m-piso-mc-taxa", x -> {
            x.amnesic = true;
            x.multi = true;
        });
        p.mutations = mutations(SYNC_NO_FLOOR, MULTI_CHANGE);
        WriterEpochSimulation.Summary summary = run(p, RATE_SEEDS, false);
        System.out.println("WRITER_EPOCH_SIM_TAXA m-piso-mc violações=" + summary.violations + " sementes="
                + summary.seeds + " taxa=" + String.format(java.util.Locale.ROOT, "%.5f",
                        (double) summary.violations / Math.max(1, summary.seeds)));
        assertTrue(summary.violations > 0, summary::toString);
    }

    static Stream<Arguments> mutants() {
        List<Arguments> out = new ArrayList<>();
        out.add(Arguments.of("accept_ignora_teto", params("m-accept", p -> {
            p.amnesic = true;
            p.multi = true;
        }), mutations(ACCEPT_IGNORES_CEILING)));
        out.add(Arguments.of("sync_sem_encarnacao", params("m-sync-inc", p -> {
            p.amnesic = true;
            p.multi = true;
            p.loss = 0.004;
        }), mutations(SYNC_NO_INCARNATION)));
        out.add(Arguments.of("naive", params("m-naive", p -> {
            p.amnesic = true;
            p.multi = true;
        }), mutations(ADOPT_UNCOMMITTED)));
        out.add(Arguments.of("sync_sem_piso+multichange", params("m-piso-mc", p -> {
            p.amnesic = true;
            p.multi = true;
        }), mutations(SYNC_NO_FLOOR, MULTI_CHANGE)));
        out.add(Arguments.of("promise_sem_mv+multichange", params("m-mv-mc", p -> {
            p.amnesic = true;
            p.multi = true;
        }), mutations(PROMISE_NO_MV, MULTI_CHANGE)));
        return out.stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("mutants")
    void mutanteESensivelNaSimulacao(String name, WriterEpochSimulation.Params params,
            Set<WriterEpochMutation> mutations) {
        params.mutations = mutations;
        WriterEpochSimulation.Summary summary = run(params, MUTANT_SEEDS, true);
        assertTrue(summary.violations > 0, () -> "mutante " + name + " não detectado em " + MUTANT_SEEDS
                + " sementes: " + summary);
    }
}
