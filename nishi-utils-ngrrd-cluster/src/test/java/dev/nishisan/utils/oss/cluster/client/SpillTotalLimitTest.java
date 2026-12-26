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

import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.ModelNode;
import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.Report;
import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.SharedTotal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Soma física de vários spills sob um teto total, com todos varrendo ao mesmo tempo. A varredura não passa pela
 * admissão nem espera espaço no total, então a soma pode passar dele; o que se confere é o limite calculado do excesso
 * ({@link SharedTotal#limit}).
 */
@Timeout(180)
class SpillTotalLimitTest {

    private static final int BATCH = SpillClusterModel.BATCH;
    private static final int SPILLS = 20;
    private static final int LANES = NodeSpill.MAX_LANES;
    private static final long TOTAL = 2L << 20;
    /** Cerca de 157 B cada, com o cabeçalho: físico e vivo dos 20 spills somam perto de 96% do total na carga. */
    private static final int BLOCKS_PER_SPILL = 10 * LANES;
    /** Passada em que as 32 faixas de cada spill começam a varrer, com a principal já vazia. */
    private static final long SWEEP_STEP = 450L;
    /** Passadas do cenário em que tudo muda de faixa. */
    private static final long MOVING_STEPS = 2_500L;

    @TempDir
    Path tempDir;

    /**
     * A forma do pior caso da conta: a carga vai quase até o fim da admissão, cada faixa cabe num pedaço, que só sai do
     * disco com o último bloco lido, e todas as faixas de todos os spills regravam quase tudo juntas. Pela conta, a soma
     * chega aqui a uns 86% do total: o teste confere o limite, mas não chega a mostrar o excesso.
     */
    @Test
    void comTodasAsFaixasVarrendoJuntasASomaFisicaFicaNoLimiteCalculado() throws Exception {
        List<SpillClusterModel> models = new ArrayList<>();
        for (int i = 0; i < SPILLS; i++) {
            models.add(sweepingInEveryLane());
        }
        SharedTotal total = new SharedTotal(TOTAL, models);
        List<Report> reports = runTogether(models, model -> releasedPending(model) == 0L);
        String context = "contado=" + total.maxCounted + " disco=" + total.maxOnDisk + " limite=" + total.limit()
                + " total=" + total.max + " " + reports.get(0);
        assertAll(
                () -> reports.forEach(report -> assertTrue(report.goalReached(), "séries soltas: " + report)),
                () -> reports.forEach(report -> assertEquals(LANES, report.sweeps(), "varreduras: " + report)),
                () -> assertTrue(total.maxCounted > total.max * 3L / 4L, "varreduras não coincidiram: " + context),
                () -> assertTrue(total.maxCounted <= total.limit(), "soma contada acima do limite: " + context),
                () -> assertTrue(total.maxOnDisk <= total.limit(), "soma no disco acima do limite: " + context));
    }

    /**
     * Soma medida com o que ela tem de pior depois da admissão: o total cheio só de dado vivo, tudo passando ao mesmo
     * tempo para uma faixa de cada spill, em blocos desalinhados dos de origem, e depois regravado. Cada nó fica no
     * teto dele; a soma não tem quem a segure.
     */
    @ParameterizedTest
    @CsvSource({"8, 1, 10", "30, 2, 10", "30, 1, 10", "8, 1, 500"})
    void comTudoMudandoDeFaixaASomaFicaNoLimiteCalculado(int spills, int nodesPerTotal, int batch) throws Exception {
        long max = 8L << 20;
        List<SpillClusterModel> models = new ArrayList<>();
        for (int i = 0; i < spills; i++) {
            models.add(movingEverything(max / nodesPerTotal, batch, max / spills));
        }
        SharedTotal total = new SharedTotal(max, models);
        List<Report> reports = runTogether(models, model -> model.steps >= MOVING_STEPS);
        String context = "MEDIDA spills=" + spills + " totalPorTetoDoNo=" + nodesPerTotal + " lote=" + batch
                + " maiorSoma=" + total.maxOnDisk + " total=" + max + " razao=" + (double) total.maxOnDisk / max
                + " razaoPrevista=" + (double) total.limit() / max + " " + reports.get(0);
        assertAll(
                () -> reports.forEach(report -> assertTrue(report.sweeps() > 0L, "varreduras: " + report)),
                () -> assertTrue(total.maxOnDisk > max * 2L / 5L, "total cheio: " + context),
                () -> assertTrue(total.maxOnDisk <= total.limit(), "soma no disco acima do limite: " + context));
    }

    /**
     * Cada bloco da carga é de uma série, com um dicionário de uns 2 KB: quase o bloco inteiro com lote 10, um quarto
     * dele com lote 500. O terceiro tem meio lote de y: daí em diante, cada bloco de faixa junta metades de dois, com
     * o dicionário dos dois. A está parado, e a principal passa toda para a faixa de B. Depois, B para, metade das
     * séries passa para C, no ar e sem espaço, e a faixa é regravada.
     */
    private static SpillClusterModel movingEverything(long nodeCeiling, int batch, long expectedBytes) {
        int prefix = 2_000;
        int series = (int) (expectedBytes / (prefix + 12L * batch)) + 8;
        SpillClusterModel model = new SpillClusterModel(Integer.MAX_VALUE, 1.0, series);
        model.batch = batch;
        model.generationPrefix = "g".repeat(prefix);
        int headBlocks = 2;
        model.loadPlan = i -> {
            int block = i / batch;
            if (block < headBlocks) {
                return i == 0 ? 1 : 0;
            }
            if (block == headBlocks) {
                return i % batch < batch / 2 ? 0 : 1;
            }
            return 1 + (block - headBlocks) % series;
        };
        // Cada spill com a parte dele do total: sem isso, os primeiros a carregar deixariam os outros quase vazios.
        model.fillTo(nodeCeiling, (double) expectedBytes / nodeCeiling);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.period = Integer.MAX_VALUE;
        model.nodeC.memory = model.nodeC.capacity;
        model.nodeC.period = Integer.MAX_VALUE;
        model.onStep = () -> {
            if (model.steps == 1_000L) {
                model.nodeB.stopped = true;
                for (int i = 2; i < model.current.size(); i += 2) {
                    model.current.get(i).owner = model.nodeC;
                }
            }
        };
        return model;
    }

    /** Todos os modelos ao mesmo tempo, cada um na thread dele. */
    private List<Report> runTogether(List<SpillClusterModel> models, Predicate<SpillClusterModel> goal)
            throws Exception {
        List<Report> reports = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(models.size())) {
            List<Future<Report>> runs = new ArrayList<>();
            for (int i = 0; i < models.size(); i++) {
                SpillClusterModel model = models.get(i);
                Path root = tempDir.resolve("no-" + i);
                runs.add(pool.submit(() -> model.run(root, () -> goal.test(model))));
            }
            for (Future<Report> run : runs) {
                reports.add(run.get());
            }
        }
        return reports;
    }

    /**
     * A no ar e 32 destinos parados, cada um com nove blocos de uma série e um, no fim, de outra. Na mesma passada,
     * essas outras 32 passam para C, no ar, e as 32 faixas têm o que soltar.
     */
    private static SpillClusterModel sweepingInEveryLane() {
        SpillClusterModel model = new SpillClusterModel(BLOCKS_PER_SPILL, 1.0, 2 * LANES);
        model.ceiling = TOTAL;
        int stuckBlocks = BLOCKS_PER_SPILL - LANES;
        model.loadPlan = i -> {
            int block = i / BATCH;
            return block < stuckBlocks ? 1 + block % LANES : 1 + LANES + block - stuckBlocks;
        };
        for (int i = 0; i < LANES; i++) {
            ModelNode stopped = new ModelNode("parado-" + i);
            stopped.memory = stopped.capacity;
            stopped.stopped = true;
            model.nodes.add(stopped);
            model.current.get(1 + i).owner = stopped;
            model.current.get(1 + LANES + i).owner = stopped;
        }
        model.nodeC.capacity = 2 * LANES * BATCH;
        model.onStep = () -> {
            if (model.steps == SWEEP_STEP) {
                // As faixas consultam as rotas delas em instantes diferentes, a cada 100 ms: o salto alinha todas.
                model.clock.millis.addAndGet(200L);
                for (int i = 0; i < LANES; i++) {
                    model.current.get(1 + LANES + i).owner = model.nodeC;
                }
            }
        };
        return model;
    }

    private static long releasedPending(SpillClusterModel model) {
        long pending = 0L;
        for (int i = 0; i < LANES; i++) {
            pending += model.current.get(1 + LANES + i).pending;
        }
        return pending;
    }
}
