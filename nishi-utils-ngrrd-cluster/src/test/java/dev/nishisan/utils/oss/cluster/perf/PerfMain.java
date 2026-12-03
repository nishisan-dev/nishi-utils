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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Ponto de entrada do harness de comparação de desempenho entre versões do cluster ngrrd (T12 da 8.16.0).
 * Não é teste JUnit: roda como processo próprio para que a saída chegue ao log do Maven. Uso e parâmetros em
 * {@code scripts/perf/README.md}; propriedades {@code -Dngrrd.perf.*}:
 *
 * <ul>
 *   <li>{@code scenario}: {@code write}, {@code open-burst}, {@code restart}, {@code leader}, {@code all} (esses
 *       quatro) ou {@code restart-scale} (o restart em escala, só quando pedido: precisa de heap maior);</li>
 *   <li>{@code label}: rótulo da versão medida (vai em toda linha de resultado);</li>
 *   <li>{@code fencing}: {@code off} (padrão) ou {@code on} (só na 8.16: cerca por escritor da T7, ver {@link PerfVersionAdapter});</li>
 *   <li>{@code dir}: diretório de trabalho (padrão: temporário, apagado no fim).</li>
 * </ul>
 */
public final class PerfMain {

    private PerfMain() {
    }

    public static void main(String[] args) throws Exception {
        String scenario = PerfSupport.str("scenario", "all");
        boolean fenced = "on".equals(PerfSupport.str("fencing", "off"));
        List<String> wanted = "all".equals(scenario)
                ? List.of("write", "open-burst", "restart", "leader")
                : List.of(scenario.split(","));

        if (fenced && !PerfVersionAdapter.fencingSupported()) {
            for (String name : wanted) {
                Map<String, Object> skipped = PerfSupport.result(resultName(name), new LinkedHashMap<>());
                skipped.put("status", "SKIPPED_FENCING_UNSUPPORTED");
                PerfSupport.emit(skipped);
            }
            return;
        }

        String dirProperty = System.getProperty(PerfSupport.PREFIX + "dir");
        Path base = dirProperty == null ? Files.createTempDirectory("ngrrd-perf-") : Path.of(dirProperty);
        Files.createDirectories(base);
        int exit = 0;
        try {
            PerfScenarios scenarios = new PerfScenarios(base, fenced);
            for (String name : wanted) {
                try {
                    switch (name) {
                        case "write" -> scenarios.sustainedWrite();
                        case "open-burst" -> scenarios.openBurst();
                        case "restart" -> scenarios.restartRecovery();
                        case "restart-scale" -> scenarios.restartScale();
                        case "leader" -> scenarios.leaderSwitchAndHandback();
                        default -> throw new IllegalArgumentException("cenário desconhecido: " + name);
                    }
                } catch (Exception e) {
                    exit = 1;
                    Map<String, Object> failure = PerfSupport.result(resultName(name), new LinkedHashMap<>());
                    failure.put("status", "ERROR");
                    failure.put("error", e.toString());
                    PerfSupport.emit(failure);
                    e.printStackTrace(System.out);
                }
            }
        } finally {
            if (dirProperty == null) {
                deleteRecursively(base);
            }
        }
        System.out.flush();
        // Threads de transporte do NGrid podem manter a JVM viva depois do close.
        System.exit(exit);
    }

    /** Nome do cenário na linha de resultado (o mesmo que {@code summarize.py} agrupa). */
    private static String resultName(String name) {
        return switch (name) {
            case "write" -> "sustained-write";
            case "restart" -> "restart-recovery";
            case "leader" -> "leader-switch";
            default -> name;
        };
    }

    private static void deleteRecursively(Path path) throws IOException {
        try (Stream<Path> walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }
}
