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

import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.A;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.AWAIT;
import static dev.nishisan.utils.oss.cluster.client.EphemeralRouteFixture.K;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Limpeza do {@code dataDir} herdado da 8.16 (8.17, §5.3): só o que é do NGrid sai, e o resto fica byte a byte igual. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class ClientDataDirLayoutTest {

    @TempDir
    Path base;

    private static void file(Path path, String content) throws IOException {
        Files.createDirectories(path.getParent());
        Files.writeString(path, content);
    }

    /** O que um cliente 8.16 deixa no diretório. */
    private static void legacyState(Path dataDir) throws IOException {
        for (String map : List.of("ngrrd.catalog", "ngrrd.geometries", "ngrrd.nodes", "_ngrid-queue-offsets")) {
            file(dataDir.resolve("maps").resolve(map).resolve("wal.log"), "wal de " + map);
        }
        file(dataDir.resolve("queues/default/queue.meta"), "meta");
        file(dataDir.resolve("replication/sequence-state.dat"), "posições");
        file(dataDir.resolve("replication/relay/map_ngrrd.catalog/0.seg"), "segmento");
        file(dataDir.resolve("leader-epoch.dat"), "7");
    }

    /** Caminho relativo → conteúdo em hexadecimal, destino do link, ou {@code dir}. Não segue links. */
    private static Map<String, String> tree(Path root) throws IOException {
        Map<String, String> entries = new TreeMap<>();
        // toRealPath: a raiz pode ser um link, que Files.walk não atravessa.
        Path real = root.toRealPath();
        try (Stream<Path> paths = Files.walk(real)) {
            for (Path path : paths.toList()) {
                String name = real.relativize(path).toString();
                if (Files.isSymbolicLink(path)) {
                    entries.put(name, "link:" + Files.readSymbolicLink(path));
                } else {
                    entries.put(name, Files.isDirectory(path) ? "dir"
                            : HexFormat.of().formatHex(Files.readAllBytes(path)));
                }
            }
        }
        return entries;
    }

    /** Enche o spill de um dispatcher real, com o nó sem responder, e copia os arquivos dele para {@code target}. */
    private void realSpill(Path target) throws IOException {
        Path live = base.resolve("live-spill");
        EphemeralRouteFixture fixture = new EphemeralRouteFixture();
        fixture.start(WriteFailureReporting.MARKS, 2, Duration.ofMillis(2), 4L, live);
        try {
            fixture.nodes.holdBatchesTo(A);
            FakeWriterContext context = new FakeWriterContext();
            for (long ts = 1L; ts <= 50L; ts++) {
                fixture.write(context, K, ts);
            }
            Path nodeSpill = live.resolve(WriteDispatcher.spillDirName(A));
            Await.untilTrue("arquivos do spill com conteúdo", AWAIT, () -> bytesUnder(nodeSpill) > 0L);
            copy(live, target);
        } finally {
            fixture.close();
        }
        assertTrue(bytesUnder(target) > 0L, "a cópia do spill tem conteúdo");
    }

    private static long bytesUnder(Path root) {
        if (!Files.exists(root)) {
            return 0L;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).mapToLong(path -> path.toFile().length()).sum();
        } catch (IOException | UncheckedIOException e) {
            return 0L; // um segmento saiu durante a leitura: o chamador lê de novo
        }
    }

    private static void copy(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : paths.toList()) {
                Path copied = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(copied);
                } else {
                    Files.write(copied, Files.readAllBytes(path));
                }
            }
        }
    }

    /** Linhas de log da limpeza durante {@code action}. */
    private static List<String> logged(Runnable action) {
        List<String> lines = new ArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                lines.add(record.getLevel() + " " + record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger logger = Logger.getLogger(ClientDataDirLayout.class.getName());
        logger.addHandler(capture);
        try {
            action.run();
        } finally {
            logger.removeHandler(capture);
        }
        return lines;
    }

    @Test
    void apagaOEstadoDaOitoDezesseisERegistraUmaLinha() throws IOException {
        Path dataDir = base.resolve("client");
        legacyState(dataDir);
        long bytes = bytesUnder(dataDir);

        List<String> lines = logged(() -> ClientDataDirLayout.prepare(dataDir));

        assertEquals(List.of("", ClientDataDirLayout.MARKER), List.copyOf(tree(dataDir).keySet()));
        assertEquals(1, lines.size(), lines::toString);
        String line = lines.get(0);
        assertTrue(line.startsWith("INFO NGRRD_CLIENT_CATALOG_REPLICA_REMOVED bytes=" + bytes + " "), line);
        assertTrue(line.contains(dataDir.toString()), line);
        assertTrue(line.contains("maps/ngrrd.catalog") && line.contains("replication"), line);
    }

    @Test
    void diretorioNovoSoRecebeOMarcador() throws IOException {
        List<String> lines = logged(() -> ClientDataDirLayout.prepare(base));

        assertEquals(List.of("", ClientDataDirLayout.MARKER), List.copyOf(tree(base).keySet()));
        assertEquals(List.of(), lines);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void spillEArquivosDaAplicacaoFicamIguais(boolean throughLink) throws IOException {
        Path real = Files.createDirectories(base.resolve("client"));
        realSpill(real.resolve("spill"));
        file(real.resolve("app.db"), "dados da aplicação");
        file(real.resolve("maps/app-map/wal.log"), "mapa da aplicação");
        file(real.resolve("queues/app-queue/data"), "fila da aplicação");
        file(real.resolve("dashboard.yaml"), "o cliente não liga o painel do NGrid: este arquivo não é dele");
        Map<String, String> expected = tree(real);
        legacyState(real);
        Path dataDir = throughLink ? Files.createSymbolicLink(base.resolve("link"), real) : real;

        ClientDataDirLayout.prepare(dataDir);

        Map<String, String> actual = tree(real);
        actual.remove(ClientDataDirLayout.MARKER);
        assertEquals(expected, actual);
    }

    @Test
    void deUmNomeConhecidoQueSejaLinkSoOLinkSai() throws IOException {
        Path dataDir = Files.createDirectories(base.resolve("client"));
        file(dataDir.resolve("spill/node/segment"), "amostras");
        Path outside = base.resolve("outside");
        file(outside.resolve("ngrrd.catalog/wal.log"), "de outro dono");
        Files.createSymbolicLink(dataDir.resolve("replication"), dataDir.resolve("spill"));
        Files.createSymbolicLink(dataDir.resolve("maps"), outside);
        file(dataDir.resolve("queues/default/queue.meta"), "meta");
        Files.createSymbolicLink(dataDir.resolve("queues/default/inner"), outside);
        Map<String, String> spillBefore = tree(dataDir.resolve("spill"));
        Map<String, String> outsideBefore = tree(outside);

        ClientDataDirLayout.prepare(dataDir);

        assertEquals(spillBefore, tree(dataDir.resolve("spill")));
        assertEquals(outsideBefore, tree(outside));
        assertFalse(Files.isSymbolicLink(dataDir.resolve("replication")));
        assertFalse(Files.isSymbolicLink(dataDir.resolve("maps")));
        assertFalse(Files.exists(dataDir.resolve("queues")));
    }

    @Test
    void comOMarcadorSoLimpaDeNovoSeOCatalogoVoltou() throws IOException {
        ClientDataDirLayout.prepare(base);
        file(base.resolve("replication/sequence-state.dat"), "posições da 8.17");
        file(base.resolve("maps/ngrrd.nodes/wal.log"), "nós da 8.17");
        Map<String, String> current = tree(base);

        ClientDataDirLayout.prepare(base);
        assertEquals(current, tree(base), "o estado da própria 8.17 não é apagado a cada subida");

        // Voltou para a 8.16, que recriou a réplica, e subiu de novo na 8.17.
        legacyState(base);
        ClientDataDirLayout.prepare(base);
        assertEquals(List.of("", ClientDataDirLayout.MARKER), List.copyOf(tree(base).keySet()));
    }

    @Test
    void falhaNoMeioTiraOMarcadorEAProximaSubidaTermina() throws IOException {
        ClientDataDirLayout.prepare(base);
        legacyState(base);
        Path stuck = base.resolve("queues/default/queue.meta");

        UncheckedIOException failure = assertThrows(UncheckedIOException.class,
                () -> ClientDataDirLayout.prepare(base, path -> {
                    if (path.equals(stuck)) {
                        throw new IOException("apagamento recusado (simulado)");
                    }
                    Files.delete(path);
                }));

        assertTrue(failure.getMessage().contains(base.toString()), failure.getMessage());
        assertEquals("apagamento recusado (simulado)", failure.getCause().getMessage());
        // O catálogo já saiu: com o marcador ainda no lugar, a próxima subida acharia que não há nada a fazer.
        assertFalse(Files.exists(base.resolve("maps/ngrrd.catalog")));
        assertFalse(Files.exists(base.resolve(ClientDataDirLayout.MARKER)));

        ClientDataDirLayout.prepare(base);
        assertEquals(List.of("", ClientDataDirLayout.MARKER), List.copyOf(tree(base).keySet()));
    }

    @Test
    void transbordoSobreODiretorioRecemLimpoEntregaTudoNaMesmaExecucao() throws IOException {
        legacyState(base);
        ClientDataDirLayout.prepare(base);
        EphemeralRouteFixture fixture = new EphemeralRouteFixture();
        fixture.start(WriteFailureReporting.MARKS, 2, Duration.ofMillis(2), 4L, base.resolve("spill"));
        try {
            CountDownLatch held = fixture.nodes.holdBatchesTo(A);
            FakeWriterContext context = new FakeWriterContext();
            for (long ts = 1L; ts <= 50L; ts++) {
                fixture.write(context, K, ts);
            }
            assertTrue(fixture.dispatcher.spilledPending(K) > 0L, "parte das amostras transbordou");

            held.countDown();
            fixture.flush(K);

            assertEquals(LongStream.rangeClosed(1L, 50L).boxed().toList(),
                    fixture.nodes.accepted.stream().map(FencingNodes.Accepted::ts).toList(), "todas, na ordem");
            assertEquals(0L, fixture.markFailures());
        } finally {
            fixture.close();
        }
    }
}
