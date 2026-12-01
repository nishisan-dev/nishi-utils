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
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ACCEPT_IGNORES_CEILING;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ADMIT_NO_PRECHECK;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.ADOPT_UNCOMMITTED;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.FENCE_BY_BALLOT;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.INIT_NO_VERIFY;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.MULTI_CHANGE;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.PREPARE_NO_INCARNATION;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.PROMISE_NO_MV;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.RESET_NO_EXPECTED;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_FLOOR;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochMutation.SYNC_NO_INCARNATION;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochWorld.mutations;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Model check exaustivo limitado do registrador de época (8.16.0, desenho T14 rev. 2.2, §10-2; critério de aceite da
 * T14). Regras de nó e líder de produção, cenários (a)–(k) de {@link WriterEpochModelScenarios}. Fora da suíte
 * padrão: {@code mvn -pl nishi-utils-ngrrd-cluster test -Pwriter-epoch-model -Djacoco.skip=true}.
 *
 * <ul>
 *   <li>com as regras da rev. 2.2, nenhum cenário viola invariante, e a contagem de estados e de transições fica na
 *       faixa registrada ({@link #EXPECTED}): uma mudança de regra que mude o espaço explorado obriga a revisar a
 *       faixa;</li>
 *   <li>cada mutante da tabela do desenho é detectado no cenário indicado;</li>
 *   <li>{@code mut_noverify} e {@code mut_prepare_noinc} sozinhos <b>não</b> são detectados em (e): é a redundância
 *       medida no Lema 6, registrada para que ninguém tire uma das duas regras;</li>
 *   <li>a corrida do (h) — {@code PREPARE{1}} atrasado entre a pré-checagem do {@code admit} e o {@code SYNC} — é um
 *       resíduo de vivacidade conhecido, registrado como detectado.</li>
 * </ul>
 */
@EnabledIfSystemProperty(named = "writerEpoch.model", matches = "true",
        disabledReason = "minutos de CPU e -Xmx8g: só no perfil writer-epoch-model")
class WriterEpochModelCheckTest {

    /** Faixas registradas de {@code estados} e {@code transições} por cenário (mín. e máx., ±10% do medido). */
    static final Map<String, long[]> EXPECTED = new LinkedHashMap<>();

    static {
        // Medido em 01/12/2026 no 34345b2 (granularidade de onda, READ no envio, retidos em trânsito; ver
        // WriterEpochWorld). O SYNC no lugar com FENCED deixou de contar como reinstalado (M-a): f e g encolheram.
        measured("a-init-concorrentes", 142_313, 271_358);
        measured("b-admit-x-forget", 5_918_213, 9_920_006);
        measured("c-bump-parcial", 20_384, 43_809);
        measured("d-reset-init-x-antigo", 13_364, 21_625);
        measured("e-g1-rotacao", 4_068_184, 8_290_595);
        measured("e-g1-admit-na-cerca", 3_618, 5_556);
        measured("f-h1-perda", 3_793_902, 8_363_367);
        measured("f-h1-absent", 35_295, 66_142);
        measured("g-prepare-reentregue", 4_478_866, 9_466_710);
        measured("h-h2-admit-cercado", 36, 41);
        measured("i-morto-e-particao", 131_247, 239_909);
        measured("j-mudanca-dupla", 1_141, 1_819);
        measured("k-reset-abandonado", 33_064, 69_422);
        measured("mc-mudanca-dupla", 559, 826);
    }

    private static void measured(String scenario, long states, long transitions) {
        EXPECTED.put(scenario, new long[] {states * 9 / 10, states * 11 / 10, transitions * 9 / 10,
                transitions * 11 / 10});
    }

    private static final List<String> REPORT = new ArrayList<>();
    /** Explorações em paralelo (uma por núcleo, menos um), submetidas antes dos testes. */
    private static final Map<String, Future<WriterEpochWorld.Result>> RUNS = new ConcurrentHashMap<>();
    private static ExecutorService executor;

    @BeforeAll
    static void startAll() {
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(Level.OFF);
        }
        int threads = Math.max(1, Runtime.getRuntime().availableProcessors() - 1);
        executor = Executors.newFixedThreadPool(threads);
        long maxStates = Long.getLong("writerEpoch.model.maxStates", 0L);
        String only = System.getProperty("writerEpoch.model.only", "");
        scenarios().forEach(args -> submit("regra " + args.get()[0], (WriterEpochWorld.Config) args.get()[1],
                maxStates, only));
        mutants().forEach(args -> {
            @SuppressWarnings("unchecked")
            Supplier<WriterEpochWorld.Config> scenario = (Supplier<WriterEpochWorld.Config>) args.get()[1];
            @SuppressWarnings("unchecked")
            Set<WriterEpochMutation> mutations = (Set<WriterEpochMutation>) args.get()[2];
            submit("mutante " + args.get()[0], scenario.get().with(c -> c.mutations = mutations), maxStates, only);
        });
        submit("fora do alcance e-c2", WriterEpochModelScenarios.e().with(
                c -> c.mutations = mutations(INIT_NO_VERIFY, PREPARE_NO_INCARNATION)), maxStates, only);
        submit("fora do alcance mc-piso", WriterEpochModelScenarios.multiChange().with(
                c -> c.mutations = mutations(SYNC_NO_FLOOR, MULTI_CHANGE)), maxStates, only);
        for (WriterEpochMutation alone : List.of(INIT_NO_VERIFY, PREPARE_NO_INCARNATION)) {
            submit("sozinho " + alone, WriterEpochModelScenarios.e().with(c -> c.mutations = mutations(alone)),
                    maxStates, only);
        }
        submit("residuo h-corrida", WriterEpochModelScenarios.hRace(), maxStates, only);
    }

    private static void submit(String key, WriterEpochWorld.Config config, long maxStates, String only) {
        if (!only.isEmpty() && !key.contains(only)) {
            return;
        }
        WriterEpochWorld.Config effective = maxStates > 0 ? config.with(c -> c.maxStates = maxStates) : config;
        RUNS.put(key, executor.submit(() -> run(effective)));
    }

    private static WriterEpochWorld.Result await(String key) {
        Future<WriterEpochWorld.Result> future = RUNS.get(key);
        Assumptions.assumeTrue(future != null, "fora do recorte writerEpoch.model.only");
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } catch (ExecutionException e) {
            throw new AssertionError(key + ": " + e.getCause(), e.getCause());
        }
    }

    @AfterAll
    static void report() {
        executor.shutdownNow();
        REPORT.forEach(line -> System.out.println("WRITER_EPOCH_MODEL " + line));
        for (Class<?> type : List.of(WriterEpochLeader.class, WriterEpochState.class)) {
            Logger.getLogger(type.getName()).setLevel(null);
        }
    }

    private static WriterEpochWorld.Result run(WriterEpochWorld.Config config) {
        long started = System.nanoTime();
        WriterEpochWorld.Result result;
        try {
            result = new WriterEpochWorld(config).explore();
        } catch (IllegalStateException e) {
            String line = "LIMITE " + config.name + " mutantes=" + config.mutations + ": " + e.getMessage() + " ms="
                    + (System.nanoTime() - started) / 1_000_000;
            synchronized (REPORT) {
                REPORT.add(line);
            }
            System.out.println("WRITER_EPOCH_MODEL " + line);
            throw e;
        }
        String line = result + " mutantes=" + config.mutations + " ms=" + (System.nanoTime() - started) / 1_000_000;
        synchronized (REPORT) {
            REPORT.add(line);
        }
        System.out.println("WRITER_EPOCH_MODEL " + line);
        return result;
    }

    static Stream<Arguments> scenarios() {
        return WriterEpochModelScenarios.all().stream().map(c -> Arguments.of(c.name, c));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("scenarios")
    void cenarioSemViolacaoComAsRegrasDaRevisaoDoisPontoDois(String name, WriterEpochWorld.Config config) {
        WriterEpochWorld.Result result = await("regra " + name);
        assertFalse(result.violated(), () -> result + "\n  " + String.join("\n  ", result.trace()));
        if (Boolean.getBoolean("writerEpoch.model.measure")) {
            return;
        }
        long[] range = EXPECTED.get(name);
        if (range == null) {
            fail("faixa não registrada para " + name + ": " + result);
        }
        assertTrue(result.states() >= range[0] && result.states() <= range[1]
                        && result.transitions() >= range[2] && result.transitions() <= range[3],
                () -> "contagem fora da faixa registrada " + java.util.Arrays.toString(range) + ": " + result);
    }

    /** Mutante, cenário e o prefixo da violação esperada. */
    static Stream<Arguments> mutants() {
        List<Arguments> out = new ArrayList<>();
        add(out, "g prepare_noinc", WriterEpochModelScenarios::g, mutations(PREPARE_NO_INCARNATION), "X1");
        add(out, "f fence_ballot", WriterEpochModelScenarios::f, mutations(FENCE_BY_BALLOT), "X1");
        add(out, "f-absent fence_ballot", WriterEpochModelScenarios::fAbsent, mutations(FENCE_BY_BALLOT), "X1");
        add(out, "k reset_noexpect", WriterEpochModelScenarios::k, mutations(RESET_NO_EXPECTED), "RESET apagou");
        add(out, "h admit_noprecheck", WriterEpochModelScenarios::h, mutations(ADMIT_NO_PRECHECK),
                "configuração travada");
        add(out, "j multichange", WriterEpochModelScenarios::j, mutations(MULTI_CHANGE), "X1");
        add(out, "b accept_ignora_teto", WriterEpochModelScenarios::b, mutations(ACCEPT_IGNORES_CEILING), "I");
        add(out, "d sync_sem_encarnacao", WriterEpochModelScenarios::dWithLoss, mutations(SYNC_NO_INCARNATION), "I");
        add(out, "b naive", WriterEpochModelScenarios::b, mutations(ADOPT_UNCOMMITTED), "I");
        add(out, "mc promise_sem_mv+multichange", WriterEpochModelScenarios::multiChange,
                mutations(PROMISE_NO_MV, MULTI_CHANGE), "I");
        return out.stream();
    }

    private static void add(List<Arguments> out, String name, Supplier<WriterEpochWorld.Config> scenario,
            Set<WriterEpochMutation> mutations, String violation) {
        out.add(Arguments.of(name, scenario, mutations, violation));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("mutants")
    void mutanteDaTabelaEDetectado(String name, Supplier<WriterEpochWorld.Config> scenario,
            Set<WriterEpochMutation> mutations, String violation) {
        WriterEpochWorld.Result result = await("mutante " + name);
        assertTrue(result.violated(), () -> "mutante " + name + " não detectado: " + result);
        assertTrue(result.violation().startsWith(violation), () -> "violação inesperada: " + result);
        System.out.println("WRITER_EPOCH_MODEL vermelho " + name + ": " + result.violation() + "\n  "
                + String.join("\n  ", result.trace()));
    }

    @Test
    void noverifyEPrepareNoincSozinhosNaoSaoDetectadosEmE() {
        for (WriterEpochMutation alone : List.of(INIT_NO_VERIFY, PREPARE_NO_INCARNATION)) {
            WriterEpochWorld.Result result = await("sozinho " + alone);
            assertFalse(result.violated(), () -> "redundância do Lema 6 mudou: " + alone + " sozinho viola: " + result);
        }
    }

    /**
     * Mutantes da tabela que o modelo limitado (granularidade de onda, um retido) esgota sem violação. A detecção deles
     * fica em outra camada e é registrada aqui, para que uma mudança no modelo que passe a detectá-los obrigue a
     * movê-los para a tabela: {@code mut_noverify + mut_prepare_noinc} na c2 do G1 pelo roteiro
     * {@code WriterEpochInitFenceTest#g1VarianteC2SoRepeteSemAVerificacaoESemAEncarnacaoAlvo} (a rotação precisa de
     * leituras fora de ordem dentro da onda); {@code sync_sem_piso + mut_multichange} pelo roteiro
     * dirigido {@code WriterEpochInitFenceTest#pisoDoSyncSoESuperfluoComUmaMudancaPorSlotEOMutanteComMultichangeRepete}).
     */
    @Test
    void mutantesForaDoAlcanceDoModeloSaoCobertosPorRoteiroOuSimulacao() {
        for (String key : List.of("fora do alcance e-c2", "fora do alcance mc-piso")) {
            WriterEpochWorld.Result result = await(key);
            assertFalse(result.violated(), () -> key + " passou a ser detectado no modelo: mova-o para a tabela: "
                    + result);
        }
    }

    @Test
    void corridaDoPrepareAtrasadoNoAdmitEResiduoDeVivacidadeConhecido() {
        WriterEpochWorld.Result result = await("residuo h-corrida");
        assertTrue(result.violated() && result.violation().startsWith("configuração travada"),
                () -> "resíduo da corrida do (h) mudou: " + result);
        System.out.println("WRITER_EPOCH_MODEL residuo h-corrida: " + result.violation() + "\n  "
                + String.join("\n  ", result.trace()));
    }
}
