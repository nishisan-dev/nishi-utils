package dev.nishisan.utils.oss.cluster.rebalance;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Checagem estrutural da I5 (8.16.0, desenho da marca "cedida", §7.1 item 3): START, PREPARE, CHUNK, PATCH e COMMIT
 * saem de um único ponto do código cada, e nenhum laço ({@code for}, {@code while}, {@code do}) envolve esses envios,
 * salvo o laço de chunks por sequência e o laço sobre as faixas de patch (um envio por faixa). O único
 * {@code callWithRetries} do coordenador é o do {@code MIGRATE_FINISH}, coberto pelo {@code outTag} (E1). A contraparte
 * comportamental está em {@code CustodyMigrationTest#destinoQueRecusaRecebeCadaComandoUmaVezSo}.
 */
class MigrationNoRetryStructureTest {
    private static final Path MAIN = Path.of("src/main/java/dev/nishisan/utils/oss/cluster");
    /** Envio por qualquer um dos campos: {@code rpc} (sem cancelamento) ou {@code cancellableRpc}. */
    private static final Pattern SEND = Pattern.compile(
            "[rR]pc\\.call\\([^;]*?Commands\\.MIGRATE_(START|PREPARE|CHUNK|PATCH|COMMIT)\\b", Pattern.DOTALL);
    private static final Pattern LOOP = Pattern.compile("\\b(for|while)\\s*\\(|\\bdo\\s*\\{");
    /** Laços legítimos: um envio por chunk e um envio por faixa de patch. */
    private static final List<Pattern> ALLOWED = List.of(
            Pattern.compile("^for\\s*\\(\\s*int seq = 0; seq < total; seq\\+\\+\\s*\\)"),
            Pattern.compile("^for\\s*\\(\\s*PatchRange range : changedRanges\\(before, after\\)\\s*\\)"));

    private static String source(String relative) throws Exception {
        return stripCommentsAndLiterals(Files.readString(MAIN.resolve(relative)));
    }

    /** Troca comentários e literais de texto e caractere por espaços, preservando posições. */
    static String stripCommentsAndLiterals(String text) {
        StringBuilder out = new StringBuilder(text);
        int i = 0;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (c == '/' && i + 1 < text.length() && text.charAt(i + 1) == '/') {
                while (i < text.length() && text.charAt(i) != '\n') out.setCharAt(i++, ' ');
            } else if (c == '/' && i + 1 < text.length() && text.charAt(i + 1) == '*') {
                int end = text.indexOf("*/", i + 2);
                end = end < 0 ? text.length() : end + 2;
                for (; i < end; i++) if (text.charAt(i) != '\n') out.setCharAt(i, ' ');
            } else if (c == '"' || c == '\'') {
                char quote = c;
                i++;
                while (i < text.length() && text.charAt(i) != quote) {
                    if (text.charAt(i) == '\\') out.setCharAt(i++, ' ');
                    if (i < text.length()) out.setCharAt(i++, ' ');
                }
                i++;
            } else {
                i++;
            }
        }
        return out.toString();
    }

    /** Corpo do laço que começa em {@code start} (o texto do cabeçalho até o fim do corpo). */
    static String loopAt(String text, int start, boolean isDo) {
        int i = start;
        if (!isDo) {
            int open = text.indexOf('(', i);
            int depth = 0;
            for (i = open; i < text.length(); i++) {
                if (text.charAt(i) == '(') depth++;
                else if (text.charAt(i) == ')' && --depth == 0) break;
            }
            i++;
            while (i < text.length() && Character.isWhitespace(text.charAt(i))) i++;
        } else {
            i = text.indexOf('{', i);
        }
        if (i < text.length() && text.charAt(i) == '{') {
            int depth = 0;
            for (; i < text.length(); i++) {
                if (text.charAt(i) == '{') depth++;
                else if (text.charAt(i) == '}' && --depth == 0) break;
            }
            return text.substring(start, Math.min(text.length(), i + 1));
        }
        int depth = 0;
        for (; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '(') depth++;
            else if (c == ')') depth--;
            else if (c == ';' && depth == 0) break;
        }
        return text.substring(start, Math.min(text.length(), i + 1));
    }

    /** Laços que contêm envio de START/PREPARE/CHUNK/PATCH/COMMIT e não são os permitidos. */
    static List<String> forbiddenLoops(String text) {
        List<String> found = new ArrayList<>();
        Matcher loop = LOOP.matcher(text);
        while (loop.find()) {
            String body = loopAt(text, loop.start(), loop.group().startsWith("do"));
            if (!SEND.matcher(body).find()) continue;
            if (ALLOWED.stream().anyMatch(allowed -> allowed.matcher(body).find())) {
                // Permitido, desde que nenhum laço interno envolva o envio (conferido nas próximas iterações).
                continue;
            }
            found.add(body.length() > 160 ? body.substring(0, 160) + "..." : body);
        }
        return found;
    }

    private static int count(String text, Pattern pattern) {
        Matcher matcher = pattern.matcher(text);
        int count = 0;
        while (matcher.find()) count++;
        return count;
    }

    @Test
    void nenhumLacoEnvolveOEnvioDeStartPrepareChunkPatchOuCommit() throws Exception {
        for (String file : List.of("rebalance/MigrationExecutor.java", "rebalance/MigrationCoordinator.java")) {
            assertEquals(List.of(), forbiddenLoops(source(file)), file);
        }
    }

    @Test
    void cadaComandoQueInstalaXSaiDeUmPontoSoEOFinishEOUnicoComRetentativa() throws Exception {
        String executor = source("rebalance/MigrationExecutor.java");
        for (String command : List.of("MIGRATE_PREPARE", "MIGRATE_CHUNK", "MIGRATE_PATCH", "MIGRATE_COMMIT")) {
            assertEquals(1, count(executor, Pattern.compile("[rR]pc\\.call\\([^;]*?Commands\\." + command + "\\b",
                    Pattern.DOTALL)), command + ": um único ponto de envio no executor");
        }
        assertFalse(executor.contains("callWithRetries"), "o executor não tem retentativa");
        String coordinator = source("rebalance/MigrationCoordinator.java");
        assertEquals(1, count(coordinator, Pattern.compile("[rR]pc\\.call\\([^;]*?Commands\\.MIGRATE_START\\b",
                Pattern.DOTALL)), "MIGRATE_START: um único ponto de envio");
        Matcher retries = Pattern.compile("callWithRetries\\(([^;{]*?)\\);", Pattern.DOTALL).matcher(coordinator);
        List<String> retried = new ArrayList<>();
        while (retries.find()) retried.add(retries.group(1));
        assertEquals(1, retried.size(), "um único uso de callWithRetries: " + retried);
        assertTrue(retried.get(0).contains("Commands.MIGRATE_FINISH"), retried.get(0));
    }

    @Test
    void oDetectorPegaLacosComESemChavesEDoWhile() {
        String code = "class X { void a() { for (int attempt = 0; attempt < 3; attempt++) "
                + "r = rpc.call(t, Commands.MIGRATE_COMMIT, b, R.class); }"
                + " void b() { while (r == null) { r = rpc.call(t, Commands.MIGRATE_PREPARE, b, R.class); } }"
                + " void c() { do { r = rpc.call(t, Commands.MIGRATE_PATCH, b, R.class); } while (r == null); }"
                + " void f() { while (r == null) { r = cancellableRpc.call(t, Commands.MIGRATE_CHUNK, b, R.class); } }"
                + " void d() { for (int seq = 0; seq < total; seq++) { rpc.call(t, Commands.MIGRATE_CHUNK, b, R.class); } }"
                + " void e() { String s = \"for (;;) rpc.call(t, Commands.MIGRATE_START\"; } }";
        assertEquals(4, forbiddenLoops(stripCommentsAndLiterals(code)).size(), forbiddenLoops(code).toString());
    }

    @Test
    void transporteDoClusterFazUmEnvioPorChamada() throws Exception {
        String rpc = source("rpc/TransportClusterRpc.java");
        assertFalse(rpc.matches("(?s).*for \\(int attempt.*sendAndAwait.*"), "sem laço de retentativa na RPC");
        assertFalse(LOOP.matcher(source("rpc/CancellableRpc.java")).find(), "a RPC cancelável só repassa a chamada");
    }
}
