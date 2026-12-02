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
 * saem de um único ponto do código cada, por {@code rpc.call} sem laço de retentativa; o único {@code callWithRetries}
 * do coordenador é o do {@code MIGRATE_FINISH}, coberto pelo {@code outTag} (E1). A contraparte comportamental está em
 * {@code CustodyMigrationTest#comandosDaMigracaoNaoTemRetentativaNoNo} e em
 * {@code MigrationCoordinatorTest#startComOrigemMarcadaAbortaBloqueiaAChaveEPedeAReconciliacaoSemRetentar}.
 */
class MigrationNoRetryStructureTest {
    private static final Path MAIN = Path.of("src/main/java/dev/nishisan/utils/oss/cluster");

    private static String source(String relative) throws Exception {
        return Files.readString(MAIN.resolve(relative));
    }

    private static int count(String text, String regex) {
        Matcher matcher = Pattern.compile(regex, Pattern.DOTALL).matcher(text);
        int count = 0;
        while (matcher.find()) count++;
        return count;
    }

    @Test
    void cadaComandoQueInstalaXSaiDeUmPontoSoPorRpcCallSemRetentativa() throws Exception {
        String executor = source("rebalance/MigrationExecutor.java");
        for (String command : List.of("MIGRATE_PREPARE", "MIGRATE_CHUNK", "MIGRATE_PATCH", "MIGRATE_COMMIT")) {
            assertEquals(1, count(executor, "rpc\\.call\\([^;]*?Commands\\." + command + "\\b"),
                    command + ": um único ponto de envio no executor");
        }
        assertFalse(executor.contains("callWithRetries"), "o executor não tem retentativa");
        String coordinator = source("rebalance/MigrationCoordinator.java");
        assertEquals(1, count(coordinator, "rpc\\.call\\([^;]*?Commands\\.MIGRATE_START\\b"),
                "MIGRATE_START: um único ponto de envio");
        Matcher retries = Pattern.compile("callWithRetries\\(([^;]*?)\\);", Pattern.DOTALL).matcher(coordinator);
        List<String> retried = new ArrayList<>();
        while (retries.find()) {
            String args = retries.group(1);
            if (args.startsWith("NodeId target")) continue; // a declaração
            retried.add(args);
        }
        assertEquals(1, retried.size(), "um único uso de callWithRetries: " + retried);
        assertTrue(retried.get(0).contains("Commands.MIGRATE_FINISH"), retried.get(0));
        // Nenhum laço envolve os envios de START/PREPARE/CHUNK/PATCH/COMMIT fora do laço de chunks por sequência.
        assertEquals(1, count(executor, "for \\(int seq = 0; seq < total; seq\\+\\+\\)"), "laço de chunks por sequência");
        for (String forbidden : List.of("while (true)", "for (;;)")) {
            int at = executor.indexOf(forbidden);
            while (at >= 0) {
                String window = executor.substring(at, Math.min(executor.length(), at + 1500));
                for (String command : List.of("MIGRATE_PREPARE", "MIGRATE_CHUNK", "MIGRATE_PATCH", "MIGRATE_COMMIT"))
                    assertFalse(window.contains("Commands." + command), forbidden + " perto de " + command);
                at = executor.indexOf(forbidden, at + 1);
            }
        }
    }

    @Test
    void transporteDoClusterFazUmEnvioPorChamada() throws Exception {
        String rpc = source("rpc/TransportClusterRpc.java");
        assertFalse(rpc.matches("(?s).*for \\(int attempt.*sendAndAwait.*"), "sem laço de retentativa na RPC");
    }
}
