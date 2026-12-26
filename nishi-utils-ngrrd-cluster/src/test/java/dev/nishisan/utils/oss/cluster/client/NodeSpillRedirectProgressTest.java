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

import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.Fault;
import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.ModelNode;
import dev.nishisan.utils.oss.cluster.client.SpillClusterModel.Report;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

import static dev.nishisan.utils.oss.cluster.client.SpillClusterModel.BATCH;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Trabalho e progresso do {@link NodeSpill} com séries redirecionadas, medidos em entregas, ordem, amostras gravadas e
 * passadas da thread do spill, nunca em tempo de relógio. O cluster é o {@link SpillClusterModel}, que confere ordem,
 * perda e teto em toda execução.
 */
@Timeout(90)
class NodeSpillRedirectProgressTest {

    /** Limite de passadas seguidas sem entrega de y havendo espaço em A. */
    private static final long MAX_OWN_STALL = 20L;
    private static final long CEILING = 1L << 20;

    @TempDir
    Path tempDir;

    // ------------------------------------------------------------------ nó do spill saudável

    /** Com A drenando e B vivo, cada amostra é gravada na admissão e no máximo mais uma vez. */
    @Test
    void comONoSaudavelOTrabalhoEProporcionalAoDado() throws Exception {
        SpillClusterModel model = healthyNode();
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(0L, report));
    }

    /** Com A drenando, y não fica sem entrega enquanto há espaço na memória de A. */
    @Test
    void comONoSaudavelASerieDeleNaoFicaSemEntregaHavendoEspaco() throws Exception {
        SpillClusterModel model = healthyNode();
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertOwnStallBounded(report));
    }

    /** A parado, com x saindo para B, volta no meio disso: y volta a ser entregue sem esperar x terminar. */
    @Test
    void comONoDeVoltaASerieDeleAndaSemEsperarARedirecionada() throws Exception {
        SpillClusterModel model = new SpillClusterModel(400, 0.2, 1);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.onStep = () -> {
            if (model.nodeA.stopped && model.redirectedDelivered >= 2 * BATCH) {
                model.nodeA.stopped = false;
            }
        };
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertOwnStallBounded(report));
    }

    // ------------------------------------------------------------------ nó do spill parado

    /** A parado e B vivo, com memória pequena: x sai toda com trabalho proporcional ao dado, seja qual for a fatia. */
    @ParameterizedTest
    @ValueSource(doubles = {0.05, 0.5, 0.95})
    void comONoParadoODonoNovoVivoRecebeTudoComTrabalhoProporcional(double redirectedShare) throws Exception {
        SpillClusterModel model = stoppedNode(200, redirectedShare, 1, 4);
        Report report = run(model, () -> model.redirectedPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x entregue com A parado: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(1L, report));
    }

    /** A parado e o spill dele perto do teto: x, com B vivo, sai mesmo sem espaço para copiar o spill inteiro. */
    @ParameterizedTest
    @ValueSource(doubles = {0.6, 1.0})
    void comONoParadoEOSpillPertoDoTetoARedirecionadaSai(double fill) throws Exception {
        SpillClusterModel model = stoppedNode(Integer.MAX_VALUE, 0.2, 1, 1);
        model.nodeB.capacity = 10 * BATCH;
        model.fillTo(CEILING, fill);
        model.stepBudget = 10_000L;
        Report report = run(model, () -> model.redirectedPending() == 0L);
        assertTrue(report.goalReached(), "x entregue com A parado e o spill em " + fill + " do teto: " + report);
    }

    /**
     * A vivo, mas lento, com pouco no spill: no ritmo dele a principal esvazia em poucos segundos, então não há
     * varredura nem regravação, e x sai junto com y.
     */
    @Test
    void comONoLentoEPoucoNoSpillNaoHaVarredura() throws Exception {
        SpillClusterModel model = new SpillClusterModel(50, 0.2, 1);
        model.nodeA.period = 50;
        Report report = run(model, () -> model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(0L, report));
    }

    /**
     * A lento, mas não parado (um lote por segundo), com muito no spill e mais entrando o tempo todo: x, de B,
     * saudável, sai em segundos, e não no ritmo de A, que levaria minutos. Uma varredura basta, dure quanto durar a
     * lentidão, porque com x fora da principal as amostras novas dela não entram mais lá.
     */
    @Test
    void comONoLentoPorMuitoTempoARedirecionadaNaoAndaNoRitmoDeleEAVarreduraNaoSeRepete() throws Exception {
        SpillClusterModel model = new SpillClusterModel(400, 0.2, 1);
        model.nodeA.period = 1_000;
        model.admit(0.2, 10, 2_000);
        Report report = run(model, () -> model.steps >= 30_000L && model.redirectedPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x entregue com A em um lote por segundo: " + report),
                () -> assertTrue(model.nodeB.maxWait <= 2_000L, "espera de x: " + model.nodeB.maxWait + " " + report),
                () -> assertTrue(report.ownLeft() > 0L, "y segue no ritmo de A: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(1L, report));
    }

    /**
     * A lento por muito tempo, com uma série dele passando para B a cada 20 passadas: cada uma pede varredura, e a
     * pausa limita quantas há e quanto se regrava.
     */
    @Test
    void comONoLentoRedirecionamentosSeguidosFicamLimitadosPelaPausa() throws Exception {
        SpillClusterModel model = new SpillClusterModel(400, 0.0, 200);
        model.current.forEach(route -> route.owner = model.nodeA);
        model.spreadLoad = true;
        model.nodeA.period = 1_000;
        model.onStep = () -> {
            int index = (int) (model.steps / 20);
            if (model.steps % 20 == 0 && index <= 200) {
                model.current.get(index).owner = model.nodeB;
            }
        };
        Report report = run(model, () -> model.steps >= 20_000L);
        long rewritten = report.samplesWritten() - report.dataSamples();
        assertAll(
                () -> assertEquals(0L, model.redirectedPending(), "x entregue: " + report),
                () -> assertTrue(report.sweeps() >= 2L && report.sweeps() <= 6L, "no máximo uma por pausa de 1 s: "
                        + report),
                () -> assertTrue(rewritten <= report.sweeps() * report.dataSamples(), "cada varredura regrava cada"
                        + " amostra no máximo uma vez: " + report));
    }

    /**
     * A parado e B no ar, mas sempre com a memória cheia: a varredura tira x da principal mesmo assim, para a faixa de
     * B, e não se repete, nem com x nova chegando.
     */
    @Test
    void comONoParadoEODonoNovoSempreCheioUmaVarreduraBasta() throws Exception {
        SpillClusterModel model = stoppedNode(200, 0.2, 1, 1_000_000);
        model.nodeB.memory = model.nodeB.capacity;
        model.admit(0.2, 10, 200);
        Report report = run(model, () -> model.steps >= 10_000L);
        assertAll(
                () -> assertTrue(report.redirectedLeft() > 0L, "B não absorve x: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(1L, report));
    }

    /**
     * Faixa de B com muito dele e, no fim, uma série que passou para C, no ar. B fica no limiar, alternando entre
     * parado e não parado mais depressa do que uma varredura termina: ela chega ao fim da faixa mesmo assim, e a série
     * não sai no ritmo de B.
     */
    @Test
    void comODestinoNoLimiarAVarreduraDaFaixaChegaAoFim() throws Exception {
        SpillClusterModel model = new SpillClusterModel(2_000, 1.0, 2);
        int last = 1_997 * BATCH;
        model.loadPlan = i -> i < last ? 1 : 2;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.period = 1_000;
        model.nodeB.flapPeriod = 40;
        // Até aqui, a principal já passou tudo para a faixa de B.
        long redirect = 3_000L;
        model.onStep = () -> {
            if (model.steps == redirect) {
                model.current.get(2).owner = model.nodeC;
            }
        };
        model.stepBudget = 20_000L;
        Report report = run(model, () -> model.steps > redirect && model.current.get(2).pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "série de C entregue: " + report),
                () -> assertTrue(report.goalStep() <= redirect + 2_000L, "em uma varredura: " + report),
                () -> assertTrue(model.current.get(1).pending > 0L, "B segue no ritmo dele: " + report),
                () -> assertSweeps(1L, report));
    }

    /**
     * Faixa de B, parado, com muito de C, no ar e lento (um lote a cada 500 ms), e uma série de D, no ar, atrás. C tem
     * uma entrega a cada espera, então nenhuma é longa, mas o total por destino é limitado: a série de D não espera
     * tudo o que é de C passar, o que levaria mais de dois minutos.
     */
    @Test
    void naVarreduraUmDestinoLentoNaoSeguraOsQueEstaoAtrasDele() throws Exception {
        int blocks = 300;
        SpillClusterModel model = new SpillClusterModel(blocks, 1.0, 3);
        int last = (blocks - 1) * BATCH;
        model.loadPlan = i -> i < 2 * BATCH ? 1 : i < last ? 2 : 3;
        ModelNode nodeD = new ModelNode("storage-d");
        model.nodes.add(nodeD);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.nodeC.period = 500;
        // Até aqui, a principal já passou tudo para a faixa de B.
        long redirect = 1_000L;
        model.onStep = () -> {
            if (model.steps == redirect) {
                model.current.get(2).owner = model.nodeC;
                model.current.get(3).owner = nodeD;
            }
        };
        Report report = run(model, () -> model.steps > redirect && model.current.get(3).pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "série de D entregue: " + report),
                () -> assertTrue(report.goalStep() <= redirect + 2_500L, "espera por C limitada: " + report),
                () -> assertTrue(model.current.get(2).pending > 0L, "C segue no ritmo dele: " + report),
                () -> assertSweeps(1L, report));
    }

    /**
     * Faixa de B, no ar e lento, com a cabeça presa nele, e uma série de D no fim: a varredura não espera por espaço em
     * B, que a cabeça já disputa, e chega a D em bem menos do que o limite de uma espera.
     */
    @Test
    void aVarreduraNaoEsperaPeloDestinoQuePrendeACabeca() throws Exception {
        int blocks = 300;
        SpillClusterModel model = new SpillClusterModel(blocks, 1.0, 2);
        int last = (blocks - 1) * BATCH;
        model.loadPlan = i -> i < last ? 1 : 2;
        ModelNode nodeD = new ModelNode("storage-d");
        model.nodes.add(nodeD);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.period = 2_000;
        long redirect = 1_500L;
        model.onStep = () -> {
            if (model.steps == redirect) {
                model.current.get(2).owner = nodeD;
            }
        };
        Report report = run(model, () -> model.steps > redirect && model.current.get(2).pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "série de D entregue: " + report),
                () -> assertTrue(report.goalStep() <= redirect + 600L, "sem esperar por B: " + report),
                () -> assertTrue(model.current.get(1).pending > 0L, "B segue no ritmo dele: " + report),
                () -> assertSweeps(1L, report));
    }

    /**
     * A varredura espera por C, no ar e cheio, no meio do primeiro bloco da faixa, com amostras de B antes das dele. B
     * volta durante a espera: a cabeça entrega as dele sem esperar a varredura andar.
     */
    @Test
    void comAVarreduraEsperandoOQueFicouDoBlocoSaiPelaCabeca() throws Exception {
        SpillClusterModel model = new SpillClusterModel(100, 1.0, 2);
        model.loadPlan = i -> i < BATCH ? 1 + i % 2 : 1;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.nodeC.memory = model.nodeC.capacity;
        model.nodeC.period = 1_000_000;
        long redirect = 1_000L;
        long[] received = new long[1];
        boolean[] waiting = new boolean[1];
        model.onStep = () -> {
            if (model.steps == redirect) {
                model.current.get(2).owner = model.nodeC;
            } else if (model.steps == redirect + 400L) {
                received[0] = -model.nodeB.received;
                model.nodeB.stopped = false;
            } else if (model.steps == redirect + 500L) {
                received[0] += model.nodeB.received;
                waiting[0] = model.sweeping();
            }
        };
        Report report = run(model, () -> model.steps > redirect + 500L);
        assertAll(
                () -> assertTrue(waiting[0], "a varredura ainda espera por C: " + report),
                () -> assertTrue(received[0] > 0L, "recebidas por B durante a espera: " + received[0] + " " + report));
    }

    /** A varredura entrega o último bloco da faixa, que sai do mapa: ela termina e é contada. */
    @Test
    void aVarreduraQueEsvaziaAFaixaTermina() throws Exception {
        SpillClusterModel model = new SpillClusterModel(4, 1.0, 2);
        model.loadPlan = i -> i < BATCH ? 1 : 2;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        long redirect = 1_000L;
        model.onStep = () -> {
            if (model.steps == redirect) {
                model.current.get(2).owner = model.nodeC;
            }
            if (model.sweeping()) {
                // Daqui, a própria varredura entrega a cabeça e um bloco numa passada, e os outros dois na seguinte.
                model.nodeB.stopped = false;
                model.nodeB.memory = 0;
            }
        };
        Report report = run(model, () -> model.steps > redirect && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "faixa vazia: " + report),
                () -> assertSweeps(1L, report));
    }

    /**
     * A principal anda no ritmo de A até uma sequência de B, no ar e cheio, cuja faixa não tem espaço no teto. A falta
     * de espaço pede a varredura por si: as séries de A atrás dela não esperam a cabeça ser medida como lenta.
     */
    @Test
    void semEspacoNaFaixaAVarreduraDaPrincipalComecaLogo() throws Exception {
        int before = 50 * BATCH;
        SpillClusterModel model = new SpillClusterModel(170, 0.5, 1);
        model.loadPlan = i -> i < before || i >= before + 20 * BATCH ? 0 : 1;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.period = 1_000_000;
        long wideCeiling = model.ceiling;
        long[] blockedAt = new long[1];
        long[] resumedAt = new long[1];
        model.onStep = () -> {
            model.ceiling = model.current.get(0).pending > 0L ? 8L << 10 : wideCeiling;
            if (model.ownDelivered == before) {
                blockedAt[0] = blockedAt[0] == 0L ? model.steps : blockedAt[0];
            } else if (model.ownDelivered > before && resumedAt[0] == 0L) {
                resumedAt[0] = model.steps;
            }
        };
        Report report = run(model, () -> model.current.get(0).pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "série de A entregue: " + report),
                () -> assertTrue(blockedAt[0] > 0L, "a principal parou em B: " + report),
                () -> assertTrue(resumedAt[0] - blockedAt[0] <= 300L, "espera da série de A: "
                        + (resumedAt[0] - blockedAt[0]) + " " + report));
    }

    /** A parado e uma série dele com geração nova: as amostras da antiga, atrás da cabeça presa, são descartadas. */
    @Test
    void comONoParadoAGeracaoTrocadaSaiDaPrincipal() throws Exception {
        SpillClusterModel model = stoppedNode(200, 0.0, 2, 1);
        model.current.forEach(route -> route.owner = model.nodeA);
        model.spreadLoad = true;
        assertDetachedDropped(model);
    }

    /** O mesmo numa faixa: B parado, e a geração trocada é a de uma das séries dele. */
    @Test
    void comODestinoParadoAGeracaoTrocadaSaiDaFaixa() throws Exception {
        SpillClusterModel model = new SpillClusterModel(200, 0.5, 2);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        assertDetachedDropped(model);
    }

    private void assertDetachedDropped(SpillClusterModel model) throws Exception {
        long replaced = 1_000L;
        SpillClusterModel.Route old = model.current.get(2);
        model.stepBudget = 5_000L;
        model.onStep = () -> {
            if (model.steps == replaced) {
                model.replaceGeneration(2);
            }
        };
        Report report = run(model, () -> model.steps > replaced && old.pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "geração antiga fora do spill: " + report),
                () -> assertTrue(old.dropped.cardinality() > 0, "descartada, não entregue: " + report),
                () -> assertSweeps(1L, report));
    }

    /**
     * A no ar, com mais de 10 s de dado em disco, e uma série dele (1/21 das amostras) com geração nova: a antiga não
     * vale uma varredura e sai no ritmo de A, quando a cabeça chega nela. Nada é regravado, e nada fica para trás.
     */
    @Test
    void comONoNoArPoucaAmostraSemDonoSaiPelaCabecaSemVarredura() throws Exception {
        SpillClusterModel model = backlogOfOwnSeries();
        SpillClusterModel.Route old = model.current.get(1);
        model.onStep = () -> {
            if (model.steps == 500L) {
                model.replaceGeneration(1);
            }
        };
        Report report = run(model, () -> model.steps > 500L && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "tudo entregue ou descartado: " + report),
                () -> assertTrue(old.dropped.cardinality() > 0, "geração antiga descartada: " + report),
                () -> assertSweeps(0L, report),
                () -> assertEquals(report.dataSamples(), report.samplesWritten(), "nada regravado: " + report));
    }

    /** O mesmo com 4 de 21 séries, mais de um oitavo das amostras: uma varredura as descarta em segundos. */
    @Test
    void comONoNoArMuitaAmostraSemDonoSaiPorVarredura() throws Exception {
        SpillClusterModel model = backlogOfOwnSeries();
        List<SpillClusterModel.Route> old = List.copyOf(model.current.subList(1, 5));
        model.onStep = () -> {
            if (model.steps == 500L) {
                for (int i = 1; i <= old.size(); i++) {
                    model.replaceGeneration(i);
                }
            }
        };
        Report report = run(model, () -> model.steps > 500L && old.stream().allMatch(route -> route.pending == 0L));
        assertAll(
                () -> assertTrue(report.goalReached(), "gerações antigas descartadas: " + report),
                () -> assertTrue(report.goalStep() <= 3_000L, "sem esperar a cabeça, que levaria 20 s: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(1L, report));
    }

    /** A e B parados: nada anda, e o spill não fica se regravando. */
    @Test
    void comONoEODonoNovoParadosNaoHaVarredura() throws Exception {
        SpillClusterModel model = blockedHead(100);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        Report report = run(model, () -> model.steps >= 4_000L);
        assertAll(
                () -> assertSweeps(0L, report),
                () -> assertEquals(report.dataSamples(), report.samplesWritten(), "nada regravado: " + report));
    }

    /**
     * A e B parados e x nova admitida depois do redirecionamento, com só y na principal: x fica na faixa de B e sai
     * quando B volta, sem varredura.
     */
    @Test
    void comONoParadoAAmostraNovaDaRedirecionadaNaoEntraNaPrincipal() throws Exception {
        SpillClusterModel model = new SpillClusterModel(100, 0.0, 1);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.admit(1.0, 10, 50);
        model.onStep = () -> {
            if (model.steps == 1_000L) {
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.admissionsLeft == 0 && model.redirectedPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x entregue com A parado: " + report),
                () -> assertSweeps(0L, report));
    }

    /** A parado e x que não para de mudar de dono: cada mudança é uma novidade, e a pausa limita as varreduras. */
    @Test
    void redirecionamentosSeguidosNaoFazemVarredurasSeguidas() throws Exception {
        SpillClusterModel model = stoppedNode(200, 0.0, 200, 1);
        model.nodeB.capacity = 100 * BATCH;
        model.onStep = () -> {
            // Uma série de A passa para B a cada 20 passadas.
            if (model.steps % 20 == 0 && model.steps / 20 < 200) {
                model.current.get((int) (model.steps / 20)).owner = model.nodeB;
            }
        };
        model.current.forEach(route -> route.owner = model.nodeA);
        model.spreadLoad = true;
        Report report = run(model, () -> model.steps >= 6_000L);
        assertAll(
                () -> assertTrue(report.sweeps() >= 2L, "mais de uma varredura: " + report),
                () -> assertTrue(report.sweeps() <= 6L, "no máximo uma por pausa de 1 s: " + report),
                () -> assertEquals(0L, model.redirectedPending(), "x entregue: " + report));
    }

    /**
     * A que para e volta muitas vezes, com séries dele passando para B: cada volta pega uma varredura noutro ponto do
     * disco, com a cabeça e a varredura lendo ao mesmo tempo, e os pedaços lidos em parte não se acumulam.
     */
    @Test
    void aVoltaDoNoNoMeioDasVarredurasNaoAcumulaDesperdicio() throws Exception {
        SpillClusterModel model = new SpillClusterModel(1_500, 0.0, 200);
        model.current.forEach(route -> route.owner = model.nodeA);
        model.spreadLoad = true;
        model.ceiling = 2L << 20;
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeB.capacity = 1_000 * BATCH;
        int cycle = 1_500;
        model.onStep = () -> {
            long inCycle = model.steps % cycle;
            int number = (int) (model.steps / cycle);
            // A volta no meio da varredura, cada vez um pouco mais adiante.
            model.nodeA.stopped = number < 12 && inCycle < 1_150L + 25L * number;
            if (inCycle == 1L && number < 12) {
                for (int i = 1; i <= 10; i++) {
                    model.current.get(10 * number + i).owner = model.nodeB;
                }
            }
        };
        Report report = run(model, () -> model.steps >= 12L * cycle && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "x e y entregues: " + report),
                () -> assertTrue(report.sweeps() >= 5L, "varreduras: " + report),
                () -> assertWasteBounded(model, model.maxLanes, report));
    }

    // ------------------------------------------------------------------ caso inverso: dono novo parado ou lento

    /**
     * A drena, mas a cabeça do FIFO é de x, e B está fora do ar com a memória cheia. y não espera B, nem a que já
     * estava no spill nem a admitida depois.
     */
    @Test
    void comODonoNovoForaDoArASerieDoNoSaudavelNaoEspera() throws Exception {
        SpillClusterModel model = blockedHead(200);
        model.admit(0.0, 10, 50);
        Report report = run(model, () -> model.ownPending() == 0L && model.admissionsLeft == 0);
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B fora do ar: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(0L, report),
                () -> assertOwnStallBounded(report));
    }

    /** O mesmo, com B de volta: tudo chega, em ordem e sem perda. */
    @Test
    void comODonoNovoDeVoltaTudoChegaEmOrdem() throws Exception {
        SpillClusterModel model = blockedHead(200);
        model.admit(0.2, 10, 50);
        model.stepBudget = 20_000L;
        model.onStep = () -> {
            if (model.steps == 1_500L) {
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.pending() == 0L && model.admissionsLeft == 0);
        assertTrue(report.goalReached(), "x e y entregues depois da volta de B: " + report);
    }

    /** O mesmo, com o spill de A em 60% do teto e no teto: não há espaço para copiar o spill. */
    @ParameterizedTest
    @ValueSource(doubles = {0.6, 1.0})
    void comODonoNovoForaDoAreOSpillPertoDoTetoASerieDoNoSaudavelNaoEspera(double fill) throws Exception {
        SpillClusterModel model = blockedHead(Integer.MAX_VALUE);
        model.fillTo(CEILING, fill);
        Report report = run(model, () -> model.ownDelivered >= 5L * model.nodeA.capacity);
        assertTrue(report.goalReached(), "y andando com B fora do ar e o spill em " + fill + " do teto: " + report);
    }

    /**
     * B fora do ar o tempo todo, com A alternando entre parado (y nova vai para o disco, atrás de x) e drenando: em
     * todos os ciclos y sai, e o trabalho não cresce com o número de ciclos.
     */
    @Test
    void comODonoNovoForaDoArOTempoTodoASerieDoNoQueEncheEEsvaziaContinuaSaindo() throws Exception {
        SpillClusterModel model = blockedHead(100);
        int cycle = 200;
        int cycles = 10;
        model.admit(0.2, 20, cycle * cycles / 20);
        long[] deliveredAtCycle = new long[cycles + 1];
        model.onStep = () -> {
            model.nodeA.stopped = model.steps < (long) cycle * cycles && model.steps % cycle < cycle / 2;
            if (model.steps % cycle == 0 && model.steps / cycle <= cycles) {
                deliveredAtCycle[(int) (model.steps / cycle)] = model.ownDelivered;
            }
        };
        Report report = run(model, () -> model.steps >= (long) cycle * cycles && model.ownPending() == 0L
                && model.admissionsLeft == 0);
        int stalledCycles = 0;
        for (int i = 1; i <= cycles; i++) {
            stalledCycles += deliveredAtCycle[i] == deliveredAtCycle[i - 1] ? 1 : 0;
        }
        int withoutDelivery = stalledCycles;
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B fora do ar: " + report),
                () -> assertEquals(0, withoutDelivery, "ciclos de " + cycles + " sem entrega de y: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(0L, report),
                () -> assertOwnStallBounded(report));
    }

    /** B vivo, mas lento (um lote por segundo) e com a memória cheia: y não anda no ritmo de B. */
    @Test
    void comODonoNovoLentoASerieDoNoSaudavelNaoAndaNoRitmoDele() throws Exception {
        SpillClusterModel model = blockedHead(200);
        model.nodeB.stopped = false;
        model.nodeB.period = 1_000;
        Report report = run(model, () -> model.ownPending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "y entregue com B em um lote por segundo: " + report),
                () -> assertWorkBounded(report),
                () -> assertSweeps(0L, report),
                () -> assertOwnStallBounded(report));
    }

    // ------------------------------------------------------------------ ordem por série

    static LongStream seeds() {
        return LongStream.rangeClosed(1L, 20L);
    }

    /**
     * Propriedade: séries andando entre A, B e C (com volta a A), nós que param e voltam e trocas de geração. Cada
     * rota sai em ordem e sem duplicata, e nada some.
     */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComRedirecionamentosETrocaDeGeracao(long seed) throws Exception {
        runRandom(seed, null, 0, false);
    }

    /**
     * A mesma propriedade com o teto encolhendo e voltando: as caudas cheias ficam sem espaço em disco, e as amostras
     * de outro dono ficam na principal enquanto as outras séries saem de trás delas.
     */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComAsFaixasSemEspacoNoTeto(long seed) throws Exception {
        runRandom(seed, null, seed % 2 == 0 ? 78 : 0, true);
    }

    /** A mesma propriedade com uma falha no meio: o que não sai é exatamente o reportado como perdido. */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComRedirecionamentosTrocaDeGeracaoEFalhaDeIo(long seed) throws Exception {
        runRandom(seed, Fault.values()[(int) (seed % Fault.values().length)], 0, false);
    }

    /** A mesma propriedade com 80 destinos para 32 faixas: séries de donos diferentes dividem faixa. */
    @ParameterizedTest
    @MethodSource("seeds")
    void ordemPorSerieComMaisDestinosQueFaixas(long seed) throws Exception {
        runRandom(seed, seed % 4 == 0 ? Fault.CORRUPT : null, 78, false);
    }

    private void runRandom(long seed, Fault fault, int moreNodes, boolean tightCeiling) throws Exception {
        Random random = new Random(seed);
        SpillClusterModel model = new SpillClusterModel(moreNodes > 0 ? 400 : tightCeiling ? 300 : 60,
                moreNodes > 0 ? 0.8 : 0.5, 5 + 2 * moreNodes);
        long wideCeiling = tightCeiling ? 256L << 10 : model.ceiling;
        model.ceiling = wideCeiling;
        for (int i = 0; i < moreNodes; i++) {
            model.nodes.add(new ModelNode("storage-" + i));
        }
        for (ModelNode node : model.nodes) {
            if (node != model.nodeA) {
                node.capacity = 3 * BATCH;
            }
        }
        if (moreNodes > 0) {
            // Cada destino tem duas séries, com umas quatro vezes o que cabe nele, e três em quatro ficam parados até a
            // principal passar por todos: faltam faixas.
            for (int i = 1; i < model.nodes.size(); i++) {
                model.nodes.get(i).capacity = BATCH;
                model.nodes.get(i).stopped = i % 4 != 0;
            }
            for (int i = 1; i < model.current.size(); i++) {
                model.current.get(i).owner = model.nodes.get(1 + i % (model.nodes.size() - 1));
            }
        }
        // Em metade das sementes, uma amostra pode não caber e a seguinte da mesma série caber.
        model.refusals = seed % 2 == 1 ? new Random(~seed) : null;
        long chaosSteps = 2_500L;
        model.stepBudget = chaosSteps + 5_000L;
        long failStep = fault != null ? 200L + random.nextInt(1_500) : -1L;
        model.onStep = () -> {
            if (model.steps >= chaosSteps) {
                model.refusals = null;
                model.ceiling = wideCeiling;
                for (ModelNode node : model.nodes) {
                    node.stopped = false;
                }
                return;
            }
            // Os destinos a mais param e voltam na mesma cadência que os outros, um por um.
            for (int i = 0; i < model.nodes.size(); i += 3) {
                if (random.nextInt(40) == 0 && (moreNodes == 0 || model.steps > 300L)) {
                    ModelNode node = model.nodes.get(random.nextInt(model.nodes.size()));
                    node.stopped = !node.stopped;
                }
                if (random.nextInt(30) == 0) {
                    model.currentRoute(random).owner = model.nodes.get(random.nextInt(model.nodes.size()));
                }
            }
            if (tightCeiling && random.nextInt(100) == 0) {
                model.ceiling = model.ceiling == wideCeiling ? 8L << 10 : wideCeiling;
            }
            if (random.nextInt(250) == 0) {
                model.replaceGeneration(random.nextInt(model.current.size()));
            }
            if (model.steps == failStep) {
                model.disk.fault = fault;
            }
            if (random.nextInt(6) == 0) {
                model.admitRandom(random, 1 + random.nextInt(BATCH));
            }
        };
        Report report = run(model, () -> model.steps > chaosSteps && model.pending() == 0L);
        String context = "semente=" + seed + " falha=" + fault + " " + report;
        assertTrue(report.goalReached(), "pendentes no fim: " + context);
        assertEquals(fault != null, model.failedSpill, "falha simulada: " + context);
        if (fault == null) {
            assertEquals(0L, model.lostSamples, "perda sem falha: " + context);
        }
        assertTrue(moreNodes == 0 || fault != null || model.maxLanes == NodeSpill.MAX_LANES, "faixas divididas: "
                + model.maxLanes + " " + context);
    }

    /**
     * O disco falha na leitura da faixa de D, com uma série na faixa de B, parado, atrás de amostras dele, e com outra
     * amostra dela, mais nova, na principal. No mesmo instante, a série passa para C, e A volta a ter espaço. A da
     * faixa sai antes, mesmo que C recuse a primeira e aceite a seguinte.
     */
    @Test
    void depoisDaFalhaOQueEstavaNaFaixaSaiAntesDaPrincipal() throws Exception {
        int queued = 100;
        SpillClusterModel model = new SpillClusterModel(queued + 2, 1.0, 3);
        // Um bloco de B com a série 2 no fim, os de D e um de A com a série 2 no fim.
        int lastBlock = (queued + 1) * BATCH;
        model.loadPlan = i -> i < BATCH ? 1 + i / (BATCH - 1) : i < lastBlock ? 3 : i < lastBlock + BATCH - 1 ? 0 : 2;
        ModelNode nodeD = new ModelNode("storage-d");
        nodeD.period = 1;
        model.nodes.add(nodeD);
        model.current.get(3).owner = nodeD;
        for (ModelNode node : List.of(model.nodeB, nodeD)) {
            node.memory = node.capacity;
            node.stopped = true;
        }
        model.nodeA.capacity = BATCH - 2;
        model.nodeA.period = 1_000_000;
        model.refusals = new Random(0L) {
            private boolean refused;

            @Override
            public int nextInt(int bound) {
                boolean refuse = model.failedSpill && !refused;
                refused |= refuse;
                return refuse ? 0 : 1;
            }
        };
        long failure = 400L;
        long[] pendingAtFailure = new long[1];
        model.onStep = () -> {
            if (model.steps == failure - 20L) {
                nodeD.stopped = false;
            } else if (model.steps == failure) {
                pendingAtFailure[0] = model.current.get(2).pending;
                model.current.get(2).owner = model.nodeC;
                model.nodeA.memory = 0;
                model.disk.fault = Fault.CORRUPT;
            } else if (model.steps == failure + 100L) {
                model.nodeA.memory = 0;
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.steps > failure + 100L && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "tudo com desfecho: " + report),
                () -> assertEquals(2L, pendingAtFailure[0], "uma na faixa e uma na principal: " + report),
                () -> assertTrue(model.failedSpill, "falha simulada: " + report),
                () -> assertTrue(model.current.get(2).lost.isEmpty(), "a série 2 estava em memória: " + report));
    }

    /**
     * Falha com x numa faixa, presa em B, e y na principal: a perda é a das sequências em disco dos dois recipientes, e
     * o que estava em memória sai em ordem depois que B volta.
     */
    @ParameterizedTest
    @EnumSource(Fault.class)
    void falhaDeIoPerdeSoOQueEstavaEmDiscoNasFaixas(Fault fault) throws Exception {
        SpillClusterModel model = blockedHead(100);
        model.nodeA.period = 20;
        model.admit(0.5, 5, 100);
        model.onStep = () -> {
            if (model.steps == 200L) {
                model.disk.fault = fault;
            }
            if (model.steps == 1_000L) {
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.steps > 1_000L && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "tudo com desfecho: " + report),
                () -> assertTrue(model.failedSpill, "falha simulada: " + report),
                () -> assertEquals(1, model.disk.applied, "uma falha"),
                () -> assertTrue(model.lostSamples > 0L, "perda contada: " + report),
                () -> assertTrue(model.redirectedDelivered > 0L, "x em memória entregue: " + report));
    }

    // ------------------------------------------------------------------ muitos destinos

    /**
     * Spill no teto, com x espalhada por destinos fora do ar, mais do que as faixas: y sai toda, o uso real, o
     * desperdício, a memória e os descritores ficam no limite, e, com os destinos de volta, tudo sai em ordem.
     */
    @ParameterizedTest
    @ValueSource(ints = {48, 64})
    void comMuitosDestinosForaDoArOSpillFicaNosLimitesEEscoa(int destinations) throws Exception {
        SpillClusterModel model = manyDestinations(Integer.MAX_VALUE, destinations, 0.8);
        model.dataSource = "d".repeat(200);
        model.fillTo(CEILING, 1.0);
        long back = 6_000L;
        long[] ownLeftWhenBack = {-1L};
        model.onStep = () -> {
            if (model.steps == back) {
                ownLeftWhenBack[0] = model.ownPending();
                model.nodes.forEach(node -> node.stopped = false);
            }
        };
        Report report = run(model, () -> model.steps > back && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "tudo entregue: " + report),
                () -> assertEquals(0L, ownLeftWhenBack[0], "y entregue com os destinos fora do ar: " + report),
                () -> assertWorkBounded(report),
                () -> assertWasteBounded(model, NodeSpill.MAX_LANES, report),
                () -> assertTrue(model.maxInMemory
                        <= (NodeSpill.SEALED_CAPACITY + 3 + NodeSpill.MAX_LANES) * (long) BATCH,
                        "amostras em memória " + model.maxInMemory + ": " + report),
                () -> assertTrue(model.maxOpenFiles <= SpillChunkStore.MAX_OPEN_FILES, "arquivos abertos "
                        + model.maxOpenFiles + ": " + report));
    }

    /**
     * Faixa dividida por um destino parado e um que volta a andar: as amostras do vivo, inclusive as admitidas depois,
     * atrás da cabeça presa, saem por varredura, dentro da pausa entre duas, e o trabalho fica limitado por ela.
     *
     * <p>O mínimo de varreduras é 1, e não 2: ela segue pelo que foi gravado enquanto lia ({@code extendSweep}), então
     * a primeira pode alcançar o destino vivo, e daí em diante as amostras dele nem passam pelo spill. O que o mínimo
     * de 2 mostrava, que as admitidas durante o cenário também chegam, é conferido pela contagem do destino.</p>
     */
    @Test
    void naFaixaDivididaODestinoVivoNaoEsperaOParado() throws Exception {
        SpillClusterModel model = manyDestinations(200, NodeSpill.MAX_LANES + 1, 0.8);
        // O último destino a aparecer na principal: ele não acha faixa livre.
        ModelNode live = model.nodeB;
        List<Integer> liveRoutes = new ArrayList<>();
        model.current.forEach(route -> {
            if (route.owner == live) {
                liveRoutes.add(route.id);
            }
        });
        long resume = 1_000L;
        model.onStep = () -> {
            if (model.steps == resume) {
                live.stopped = false;
                live.liveSince = resume;
            }
            if (model.steps < 5_000L && model.steps % 50 == 0) {
                model.admitFrom(liveRoutes, BATCH);
            }
        };
        Report report = run(model, () -> model.steps > 5_000L
                && liveRoutes.stream().allMatch(id -> model.routes.get(id).pending == 0L));
        assertAll(
                () -> assertTrue(report.goalReached(), "destino vivo entregue: " + report),
                () -> assertTrue(live.maxWait <= 1_500L, "espera do destino vivo: " + live.maxWait + " " + report),
                () -> assertEquals(liveRoutes.stream().mapToLong(id -> model.routes.get(id).admitted).sum(),
                        live.received, "recebidas pelo destino vivo: " + report),
                () -> assertTrue(report.sweeps() >= 1L && report.sweeps() <= 6L, "varreduras: " + report),
                () -> assertTrue(report.redirectedLeft() > 0L, "os parados continuam no spill: " + report));
    }

    /**
     * Faixa dividida, com a varredura esperando um destino vivo e lento: quando o parado que prendia a cabeça volta, a
     * cabeça segue saindo ao lado da varredura, e ele recebe sem esperar o lento.
     */
    @Test
    void naFaixaDivididaOParadoQueVoltaNaoEsperaAVarredura() throws Exception {
        SpillClusterModel model = manyDestinations(200, NodeSpill.MAX_LANES + 1, 0.8);
        ModelNode slow = model.nodeB;
        slow.period = 1_000;
        long back = 1_500L;
        model.onStep = () -> {
            if (model.steps == 500L) {
                slow.stopped = false;
            }
            if (model.steps == back) {
                model.nodes.forEach(node -> node.stopped = false);
            }
        };
        Report report = run(model, () -> model.steps >= back + 200L);
        List<String> withoutDelivery = new ArrayList<>();
        for (ModelNode node : model.nodes) {
            if (node != model.nodeA && node != slow && node.received == 0L) {
                withoutDelivery.add(node.name);
            }
        }
        assertAll(
                () -> assertTrue(report.redirectedLeft() > 0L, "o lento ainda tem o que receber: " + report),
                () -> assertEquals(List.of(), withoutDelivery, "destinos de volta sem entrega: " + report));
    }

    /** Com as faixas todas abertas, um destino vivo divide a de outro vivo, e não a presa num parado. */
    @Test
    void naPartilhaODestinoVivoEvitaAsFaixasPresas() throws Exception {
        SpillClusterModel model = manyDestinations(200, NodeSpill.MAX_LANES + 1, 0.8);
        // Metade dos destinos no ar, mas cheia e lenta; os parados ficam com menos amostras.
        for (int i = 1; i < model.nodes.size(); i++) {
            ModelNode node = model.nodes.get(i);
            if (i == 1 || i % 2 == 0) {
                node.stopped = false;
                node.period = 200;
            }
        }
        model.current.stream().filter(route -> route.id > NodeSpill.MAX_LANES + 1 && route.owner.stopped)
                .forEach(route -> route.owner = model.nodes.get(2));
        Report report = run(model, () -> model.steps >= 3_000L);
        assertAll(
                () -> assertEquals(NodeSpill.MAX_LANES, model.maxLanes, "faixas: " + report),
                () -> assertSweeps(0L, report));
    }

    // ------------------------------------------------------------------ caudas em memória

    /**
     * Uma amostra na cauda, atrás de uma cabeça presa em B parado, passa a ser de C, no ar: sai por varredura, sem
     * esperar B nem o lote da cauda.
     */
    @Test
    void comODestinoParadoAAmostraNaCaudaQueMudaDeDonoSai() throws Exception {
        SpillClusterModel model = shortTail();
        long moved = 500L;
        model.onStep = () -> {
            if (model.steps == moved) {
                model.current.get(2).owner = model.nodeC;
            }
        };
        Report report = run(model, () -> model.steps > moved && model.current.get(2).pending == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "a da cauda entregue com B parado: " + report),
                () -> assertTrue(report.goalStep() <= moved + 200L, "na próxima consulta das rotas: " + report),
                () -> assertTrue(model.current.get(1).pending > 0L, "a cabeça continua presa em B: " + report));
    }

    /** B volta: a cabeça e a cauda, menor que um lote, saem sem esperar o lote se completar. */
    @Test
    void comODestinoDeVoltaACaudaMenorQueUmLoteSai() throws Exception {
        SpillClusterModel model = shortTail();
        long back = 500L;
        long[] pendingAtBack = {0L};
        model.onStep = () -> {
            if (model.steps == back) {
                pendingAtBack[0] = model.redirectedPending();
                model.nodeB.stopped = false;
            }
        };
        Report report = run(model, () -> model.steps > back && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "cabeça e cauda entregues: " + report),
                () -> assertEquals(6L, pendingAtBack[0], "à espera de B: " + report),
                () -> assertTrue(report.goalStep() <= back + 50L, "sem esperar o lote: " + report));
    }

    /** A no ar e B parado, com uma amostra na cabeça da faixa dele e cinco, de outra série, na cauda. */
    private static SpillClusterModel shortTail() {
        SpillClusterModel model = new SpillClusterModel(4, 1.0, 2);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.loadPlan = i -> i == 0 ? 1 : i >= 3 * BATCH && i < 3 * BATCH + 5 ? 2 : 0;
        model.stepBudget = 5_000L;
        return model;
    }

    /**
     * Caudas paradas em até 31 faixas e, atrás delas na principal, muitos blocos de uma série que passa para B, no ar
     * e sem espaço, com o spill cheio. Juntar as amostras em blocos menores que os de origem repetiria neles o
     * dicionário, e o uso do disco passaria do teto. Com os destinos de volta, tudo sai, em ordem.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 3, 10, 50, 500})
    void comCaudasParadasMudarDeFaixaNaoPassaDoTeto(int batch) throws Exception {
        int parked = NodeSpill.MAX_LANES - 1;
        // Menor cauda que, com todas as faixas iguais, passa de oito lotes na soma.
        int smallest = (8 * batch + NodeSpill.MAX_LANES) / NodeSpill.MAX_LANES;
        int tails = smallest < batch ? 8 * batch - smallest + 1 : 0;
        SpillClusterModel model = new SpillClusterModel(Integer.MAX_VALUE, 1.0, 1 + parked);
        model.batch = batch;
        int fillerFrom = (1 + parked + batch - 1) / batch * batch;
        int tailsFrom = fillerFrom + 8 * batch;
        int bulkFrom = tailsFrom + (tails + batch - 1) / batch * batch;
        // Uma amostra por destino, que vai para a cabeça da faixa dele; y; as caudas; e, por fim, só a série grande.
        model.loadPlan = i -> {
            if (i <= parked) {
                return 1 + i;
            }
            if (i >= tailsFrom && i < tailsFrom + tails) {
                return 2 + (i - tailsFrom) / smallest;
            }
            return i < bulkFrom ? 0 : 1;
        };
        model.dataSource = "d".repeat(150);
        // Um bloco da série grande: a DS e o resto do dicionário, e umas 12 B por amostra.
        model.fillTo(2L * 400L * (200L + 12L * batch), 1.0);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.period = Integer.MAX_VALUE;
        for (int i = 0; i < parked; i++) {
            ModelNode node = new ModelNode("parado-" + i);
            node.memory = node.capacity;
            node.stopped = true;
            model.nodes.add(node);
            model.current.get(2 + i).owner = node;
        }
        long back = 3_000L;
        model.onStep = () -> {
            if (model.steps == back) {
                for (ModelNode node : model.nodes) {
                    node.stopped = false;
                    node.period = 1;
                    node.lot = batch;
                    node.capacity = 10 * BATCH + 2 * batch;
                }
            }
        };
        Report report = run(model, () -> model.steps > back && model.pending() == 0L);
        assertAll(
                () -> assertTrue(report.goalReached(), "tudo entregue depois da volta: " + report),
                () -> assertTrue(report.dataSamples() > 300L * batch, "carga: " + report));
    }

    // ------------------------------------------------------------------ cenários

    private Report run(SpillClusterModel model, BooleanSupplier goal) throws Exception {
        return model.run(tempDir, goal);
    }

    private static void assertSweeps(long expected, Report report) {
        assertEquals(expected, report.sweeps(), "varreduras: " + report);
    }

    private static void assertWorkBounded(Report report) {
        assertTrue(report.samplesWritten() <= 2L * report.dataSamples(), "amostras gravadas por amostra de dado: "
                + report);
    }

    /**
     * Dois pedaços lidos em parte por faixa, o da cabeça e o da varredura, contando a principal como faixa. Quando a
     * varredura era interrompida, eram um por faixa e dois da varredura: agora as duas leituras correm juntas.
     */
    private static void assertWasteBounded(SpillClusterModel model, int lanes, Report report) {
        long largestChunk = SpillChunkStore.chunkBytes(model.ceiling) + SpillClusterModel.MAX_RECORD_BYTES;
        assertTrue(model.maxWaste <= 2L * (lanes + 1) * largestChunk, "desperdício " + model.maxWaste + ": " + report);
    }

    private static void assertOwnStallBounded(Report report) {
        assertTrue(report.maxOwnStall() <= MAX_OWN_STALL, "passadas seguidas sem entrega de y com espaço em A: "
                + report);
    }

    /** A e B no ar, com o mesmo ritmo; x é uma em cada cinco amostras. */
    static SpillClusterModel healthyNode() {
        return new SpillClusterModel(400, 0.2, 1);
    }

    /** A no ar, a 20 lotes por segundo, com 400 blocos (20 s) de 21 séries dele, por igual. */
    private static SpillClusterModel backlogOfOwnSeries() {
        SpillClusterModel model = new SpillClusterModel(400, 0.0, 20);
        model.current.forEach(route -> route.owner = model.nodeA);
        model.spreadLoad = true;
        model.nodeA.period = 50;
        return model;
    }

    /** A parado com a memória tomada; B no ar, com memória de dois lotes e um lote a cada {@code periodB} passadas. */
    static SpillClusterModel stoppedNode(int dataBlocks, double redirectedShare, int redirectedSeries, int periodB) {
        SpillClusterModel model = new SpillClusterModel(dataBlocks, redirectedShare, redirectedSeries);
        model.nodeA.memory = model.nodeA.capacity;
        model.nodeA.stopped = true;
        model.nodeB.capacity = 2 * BATCH;
        model.nodeB.period = periodB;
        return model;
    }

    /** A no ar e x espalhada por igual entre {@code destinations} nós fora do ar, com a memória cheia. */
    private static SpillClusterModel manyDestinations(int dataBlocks, int destinations, double redirectedShare) {
        SpillClusterModel model = new SpillClusterModel(dataBlocks, redirectedShare, 2 * destinations);
        for (int i = model.nodes.size() - 1; i < destinations; i++) {
            model.nodes.add(new ModelNode("storage-" + i));
        }
        for (int i = 1; i < model.nodes.size(); i++) {
            ModelNode node = model.nodes.get(i);
            node.capacity = 2 * BATCH;
            node.memory = node.capacity;
            node.stopped = true;
        }
        for (int i = 1; i < model.current.size(); i++) {
            model.current.get(i).owner = model.nodes.get(1 + i % destinations);
        }
        return model;
    }

    /** A no ar, B fora do ar com a memória cheia e x na cabeça do FIFO. */
    static SpillClusterModel blockedHead(int dataBlocks) {
        SpillClusterModel model = new SpillClusterModel(dataBlocks, 0.2, 1);
        model.nodeB.memory = model.nodeB.capacity;
        model.nodeB.stopped = true;
        model.stepBudget = 5_000L;
        return model;
    }
}
