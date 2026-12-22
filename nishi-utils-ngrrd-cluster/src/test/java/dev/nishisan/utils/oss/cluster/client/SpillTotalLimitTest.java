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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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
        List<Report> reports = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(SPILLS)) {
            List<Future<Report>> runs = new ArrayList<>();
            for (int i = 0; i < SPILLS; i++) {
                SpillClusterModel model = models.get(i);
                Path root = tempDir.resolve("no-" + i);
                runs.add(pool.submit(() -> model.run(root, () -> releasedPending(model) == 0L)));
            }
            for (Future<Report> run : runs) {
                reports.add(run.get());
            }
        }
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
