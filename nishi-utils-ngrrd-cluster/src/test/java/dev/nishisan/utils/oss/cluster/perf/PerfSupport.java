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

package dev.nishisan.utils.oss.cluster.perf;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Utilidades do harness de desempenho: parâmetros por propriedade de sistema, estatística simples e emissão do
 * resultado.
 *
 * <p>O resultado sai numa única linha {@code NGRRD_PERF_RESULT {json}} no stdout e também em
 * {@code target/ngrrd-perf/results.jsonl}. O harness roda como processo próprio (via {@code exec:exec}, ver
 * {@code scripts/perf/README.md}), e não como teste JUnit, justamente porque o surefire redireciona a saída dos
 * testes para arquivo ({@code redirectTestOutputToFile}) e ela não chegaria ao log do Maven.</p>
 *
 * <p>Só usa API que existe na 8.15.0 e na 8.16: o harness precisa compilar nas duas árvores.</p>
 */
final class PerfSupport {

    static final String PREFIX = "ngrrd.perf.";
    static final String MARKER = "NGRRD_PERF_RESULT";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private PerfSupport() {
    }

    static String str(String name, String defaultValue) {
        return System.getProperty(PREFIX + name, defaultValue);
    }

    static int integer(String name, int defaultValue) {
        return Integer.parseInt(str(name, Integer.toString(defaultValue)).trim());
    }

    /** Percentil por posto mais próximo; {@code values} não precisa estar ordenado. Vazio devolve 0. */
    static long percentile(long[] values, double percentile) {
        if (values.length == 0) {
            return 0L;
        }
        long[] sorted = values.clone();
        Arrays.sort(sorted);
        int index = (int) Math.ceil(percentile / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
    }

    static long max(long[] values) {
        long max = 0L;
        for (long value : values) {
            max = Math.max(max, value);
        }
        return max;
    }

    static double micros(long nanos) {
        return Math.round(nanos / 1_000.0) / 1_000.0;
    }

    /** Linha-resultado com os campos comuns (cenário, rótulo da versão, parâmetros) já preenchidos. */
    static Map<String, Object> result(String scenario, Map<String, Object> params) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("scenario", scenario);
        result.put("label", str("label", "unlabeled"));
        result.put("fencing", str("fencing", "off"));
        result.putAll(params);
        return result;
    }

    static void emit(Map<String, Object> result) {
        try {
            String json = MAPPER.writeValueAsString(result);
            System.out.println(MARKER + " " + json);
            System.out.flush();
            Path file = Path.of("target", "ngrrd-perf", "results.jsonl");
            Files.createDirectories(file.getParent());
            Files.writeString(file, json + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new IllegalStateException("falha ao emitir o resultado do harness de desempenho", e);
        }
    }
}
