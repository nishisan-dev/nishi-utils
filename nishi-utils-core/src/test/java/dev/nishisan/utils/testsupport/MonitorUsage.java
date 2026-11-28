/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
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
package dev.nishisan.utils.testsupport;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.spi.ToolProvider;
import java.util.stream.Stream;

/**
 * Checagem estrutural de uso de monitores: aponta métodos {@code synchronized} (por reflexão) e
 * blocos {@code synchronized} (pela instrução {@code monitorenter} no bytecode, lido com o
 * {@code javap} do próprio JDK) numa classe e nas suas classes aninhadas e anônimas.
 * <p>
 * Limite declarado: só olha os arquivos {@code .class} da classe dada ({@code Outer.class} e
 * {@code Outer$*.class}); um monitor tomado dentro de uma classe chamada por ela não aparece aqui.
 */
public final class MonitorUsage {

    private MonitorUsage() {
    }

    /**
     * Lista os usos de monitor encontrados.
     *
     * @param type classe de topo a inspecionar
     * @return descrições legíveis de cada uso (vazia quando não há nenhum)
     * @throws IOException se os arquivos {@code .class} não puderem ser lidos
     */
    public static List<String> find(Class<?> type) throws IOException {
        List<String> usages = new ArrayList<>();
        for (Class<?> candidate : withNested(type)) {
            for (Method method : candidate.getDeclaredMethods()) {
                if (Modifier.isSynchronized(method.getModifiers())) {
                    usages.add("método synchronized " + candidate.getName() + "#" + method.getName());
                }
            }
        }
        ToolProvider javap = ToolProvider.findFirst("javap")
                .orElseThrow(() -> new IllegalStateException("javap indisponível: o teste exige um JDK"));
        for (Path classFile : classFiles(type)) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            ByteArrayOutputStream err = new ByteArrayOutputStream();
            int rc;
            try (PrintWriter outWriter = new PrintWriter(out, true, StandardCharsets.UTF_8);
                 PrintWriter errWriter = new PrintWriter(err, true, StandardCharsets.UTF_8)) {
                rc = javap.run(outWriter, errWriter, "-c", "-p", classFile.toString());
            }
            if (rc != 0) {
                throw new IOException("javap falhou em " + classFile + ": " + err.toString(StandardCharsets.UTF_8));
            }
            String disassembly = out.toString(StandardCharsets.UTF_8);
            String method = "?";
            for (String line : disassembly.split("\n")) {
                String trimmed = line.trim();
                // Cabeçalho de membro: indentação de dois espaços e ';' no fim; instruções vêm mais indentadas.
                if (line.startsWith("  ") && !line.startsWith("   ") && trimmed.endsWith(";")) {
                    method = trimmed;
                } else if (trimmed.matches("\\d+: monitorenter")) {
                    usages.add("bloco synchronized em " + classFile.getFileName() + " :: " + method);
                }
            }
        }
        return usages;
    }

    private static List<Class<?>> withNested(Class<?> type) {
        List<Class<?>> all = new ArrayList<>();
        all.add(type);
        for (Class<?> nested : type.getDeclaredClasses()) {
            all.addAll(withNested(nested));
        }
        return all;
    }

    private static List<Path> classFiles(Class<?> type) throws IOException {
        Path outer;
        try {
            var resource = type.getResource(type.getSimpleName() + ".class");
            if (resource == null || !"file".equals(resource.getProtocol())) {
                throw new IOException("arquivo .class de " + type.getName() + " fora do sistema de arquivos: "
                        + resource);
            }
            outer = Path.of(resource.toURI());
        } catch (URISyntaxException e) {
            throw new IOException(e);
        }
        String prefix = type.getSimpleName() + "$";
        List<Path> files = new ArrayList<>();
        files.add(outer);
        try (Stream<Path> siblings = Files.list(outer.getParent())) {
            siblings.filter(p -> {
                String name = p.getFileName().toString();
                return name.startsWith(prefix) && name.endsWith(".class");
            }).sorted().forEach(files::add);
        }
        return files;
    }
}
