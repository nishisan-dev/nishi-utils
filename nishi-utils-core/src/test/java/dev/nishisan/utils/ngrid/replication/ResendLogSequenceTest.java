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

package dev.nishisan.utils.ngrid.replication;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O que o {@link ReplicationManager} precisa do {@link ResendLog} para numerar depois de uma queda do processo
 * (8.16.0): a maior sequência gravada, o aviso de número já repetido e o corte que diz se apagou tudo.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class ResendLogSequenceTest {

    private static final long TIMESTAMP = 1_700_000_000_000L;
    private static final String TOPIC = "queue:orders";

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("A maior sequência vale entre segmentos, sobrevive à retenção e à reabertura")
    void maiorSequenciaValeEntreSegmentosEDepoisDeReabrir() {
        try (ResendLog log = open(2, 3)) {
            assertEquals(-1L, log.newestSequence(), "log vazio");
            for (long seq = 1; seq <= 9; seq++) {
                append(log, seq, "a" + seq);
                assertEquals(seq, log.newestSequence());
            }
        }
        try (ResendLog reopened = open(2, 3)) {
            assertEquals(9L, reopened.newestSequence());
            reopened.truncate();
            assertEquals(-1L, reopened.newestSequence(), "depois do corte não sobra número");
        }
    }

    @Test
    @DisplayName("Fora de ordem, a maior sequência não é a última gravada")
    void maiorSequenciaNaoEAUltimaGravada() {
        try (ResendLog log = open(2, 0)) {
            for (long seq : new long[] {1, 5, 3, 4}) {
                append(log, seq, "a" + seq);
            }
            assertEquals(5L, log.newestSequence());
        }
    }

    @Test
    @DisplayName("Duas operações com o mesmo número geram um aviso por abertura, no mesmo segmento ou em outro")
    void numeroRepetidoGeraUmAvisoPorAbertura() {
        for (int segmentMaxEntries : new int[] {2, 100}) {
            Path dir = tempDir.resolve("segments-of-" + segmentMaxEntries);
            try (ResendLog log = open(dir, segmentMaxEntries, 0)) {
                for (long seq = 1; seq <= 5; seq++) {
                    append(log, seq, "old-" + seq);
                }
                // O contador voltou em 3: as escritas novas recebem 4, 5 e 6.
                for (long seq = 4; seq <= 6; seq++) {
                    append(log, seq, "new-" + seq);
                }
            }
            for (int opening = 1; opening <= 2; opening++) {
                try (LogCapture capture = LogCapture.attach(); ResendLog log = open(dir, segmentMaxEntries, 0)) {
                    assertEquals(8L, log.size(), "o aviso não muda o conteúdo");
                    assertEquals(1, capture.records.size(), "abertura " + opening + ": " + capture.records);
                    assertEquals(Level.SEVERE, capture.records.get(0).getLevel());
                    String message = capture.records.get(0).getMessage();
                    assertTrue(message.startsWith("NGRID_OPLOG_SEQUENCE_REUSED topic=" + TOPIC + " seq=4 file="
                            + dir), message);
                }
            }
        }
    }

    @Test
    @DisplayName("A mesma operação gravada de novo e um log em ordem não geram aviso")
    void mesmaOperacaoGravadaDeNovoNaoGeraAviso() {
        try (ResendLog log = open(2, 0)) {
            // Uma entrada do relay reaplicada depois de uma queda é espelhada outra vez, com o mesmo id.
            for (long seq : new long[] {1, 2, 3, 2, 3, 4}) {
                append(log, seq, "a" + seq);
            }
        }
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(2, 0)) {
            assertEquals(4L, log.newestSequence());
            assertEquals(List.of(), capture.records);
        }
    }

    @Test
    @DisplayName("Corte que não apaga tudo avisa quem chamou, preserva o começo e recusa gravações até terminar")
    void corteIncompletoApagaDoMaisNovoParaOMaisAntigo() throws Exception {
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(2, 0)) {
            for (long seq = 1; seq <= 6; seq++) {
                append(log, seq, "a" + seq);
            }
            List<Path> old = segmentFiles();
            assertEquals(3, old.size());
            // Um diretório com conteúdo no lugar do segmento mais novo: a exclusão dele falha para qualquer usuário.
            Path stuck = Files.createDirectories(tempDir.resolve("seg-0000000099.dat"));
            Path inside = Files.createFile(stuck.resolve("inside"));

            assertFalse(log.truncate(), "sobrou arquivo da linhagem substituída");
            assertTrue(segmentFiles().containsAll(old), "o mais novo falhou: nenhum mais antigo pode ter saído antes");
            assertEquals(-1L, log.newestSequence());
            assertEquals(List.of(), log.read(1L, 6L), "nada do que foi cortado pode ser servido");
            assertFalse(log.append(10L, TIMESTAMP, frame(10L, "b10")), "gravação por cima do que sobrou");
            assertEquals(1, capture.records.stream()
                    .filter(record -> record.getMessage().startsWith("NGRID_OPLOG_WRITES_REFUSED")).count());

            Files.delete(inside);
            append(log, 10L, "b10");
            assertEquals(10L, log.oldestSequence());
            assertEquals(1, segmentFiles().size(), "só o segmento novo");
        }
        try (ResendLog reopened = open(2, 0)) {
            assertEquals(10L, reopened.oldestSequence());
            assertEquals(10L, reopened.newestSequence());
            assertTrue(reopened.truncate());
            assertEquals(List.of(), segmentFiles());
        }
    }

    private List<Path> segmentFiles() throws IOException {
        try (Stream<Path> files = Files.list(tempDir)) {
            return files.sorted().toList();
        }
    }

    private ResendLog open(int segmentMaxEntries, int maxSegments) {
        return open(tempDir, segmentMaxEntries, maxSegments);
    }

    private static ResendLog open(Path dir, int segmentMaxEntries, int maxSegments) {
        return new ResendLog(TOPIC, dir, segmentMaxEntries, Duration.ZERO, 0L, Duration.ZERO, 1_000_000L, maxSegments,
                false);
    }

    private static void append(ResendLog log, long sequence, String value) {
        assertTrue(log.append(sequence, TIMESTAMP, frame(sequence, value)));
    }

    /** O id da operação sai do valor: valores iguais são a mesma operação. */
    private static byte[] frame(long sequence, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return RelayEntryCodec.encode(new RelayEntry(1L, sequence, TOPIC, UUID.nameUUIDFromBytes(bytes), bytes));
    }

    /** Captura o que o {@link ResendLog} escreve no log. */
    private static final class LogCapture extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ResendLog.class.getName());
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        static LogCapture attach() {
            LogCapture capture = new LogCapture();
            capture.logger.addHandler(capture);
            return capture;
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }
}
