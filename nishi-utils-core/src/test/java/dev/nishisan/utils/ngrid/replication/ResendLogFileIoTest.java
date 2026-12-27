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
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * E/S de arquivo do {@link ResendLog}: uma thread interrompida não fecha o segmento, e o ponteiro
 * único do arquivo nunca deixa uma leitura deslocar a gravação seguinte (nem o contrário).
 */
@Timeout(value = 120, unit = TimeUnit.SECONDS)
class ResendLogFileIoTest {

    private static final long TIMESTAMP = 1_700_000_000_000L;
    private static final int LARGE_PAYLOAD_BYTES = 32 * 1024 * 1024;

    @TempDir
    Path tempDir;

    /** Tipo da thread que chama o log. */
    enum ThreadKind {
        PLATFORM, VIRTUAL;

        Thread start(Runnable task) {
            return this == PLATFORM ? Thread.ofPlatform().start(task) : Thread.ofVirtual().start(task);
        }
    }

    /** Operações do log que tocam o arquivo de um segmento. */
    enum FileOperation {
        APPEND, GET, READ, TRUNCATE, CLOSE;

        void run(ResendLog log) {
            switch (this) {
                case APPEND -> log.append(4L, TIMESTAMP, frame(4L, 10));
                case GET -> log.get(2L);
                case READ -> log.read(1L, 3L);
                case TRUNCATE -> log.truncate();
                case CLOSE -> log.close();
            }
        }
    }

    /** O que a chamada devolveu e se a flag de interrupção sobreviveu a ela. */
    private record InterruptedCall<T>(T value, boolean flagKept) {
    }

    @ParameterizedTest
    @EnumSource(ThreadKind.class)
    @DisplayName("Gravação de thread interrompida é aceita e o segmento segue gravável")
    void gravacaoDeThreadInterrompidaNaoInutilizaOSegmento(ThreadKind kind) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        for (boolean fsync : new boolean[] {false, true}) {
            expected.clear();
            Path dir = tempDir.resolve("fsync-" + fsync);
            try (ResendLog log = open(dir, 1_000, fsync)) {
                // A primeira gravação interrompida também cria o segmento.
                for (long seq = 1; seq <= 6; seq++) {
                    byte[] frame = frame(seq, 40);
                    long sequence = seq;
                    if (seq % 2 == 1) {
                        InterruptedCall<Boolean> call = callInterrupted(kind,
                                () -> log.append(sequence, TIMESTAMP, frame));
                        assertTrue(call.value(), "gravação interrompida recusada, seq " + seq);
                        assertTrue(call.flagKept(), "a gravação consumiu a flag de interrupção");
                    } else {
                        assertTrue(log.append(seq, TIMESTAMP, frame), "gravação seguinte recusada, seq " + seq);
                    }
                    expected.put(seq, frame);
                }
                assertEquals(1, log.segmentCount());
                assertContent(log, expected);
            }
            assertReopenedContent(dir, 1_000, expected);
        }
    }

    /**
     * Interrompe a thread enquanto ela está dentro da gravação, sem gancho no código de produção: o
     * registro é grande e outra thread acompanha o tamanho do arquivo. A interrupção sai quando o
     * registro já começou a aparecer (sem fsync) ou já está inteiro no arquivo, a caminho do fsync.
     * Uma gravação que termina antes da interrupção também satisfaz o teste; o invariante é o mesmo:
     * o registro volta depois de reabrir se, e somente se, a gravação foi aceita.
     */
    @ParameterizedTest(name = "fsync={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Interrupção durante a gravação não deixa no arquivo registro recusado")
    void interrupcaoDuranteAGravacaoNaoDeixaRegistroRecusadoNoArquivo(boolean fsync) throws Exception {
        byte[] large = frame(2L, LARGE_PAYLOAD_BYTES);
        boolean accepted;
        boolean nextAccepted;
        try (ResendLog log = open(tempDir, 1_000, fsync)) {
            assertTrue(log.append(1L, TIMESTAMP, frame(1L, 40)));
            Path segment = onlySegment(tempDir);
            long before = Files.size(segment);
            long interruptAt = fsync ? before + recordBytes(large) : before + 1;

            CountDownLatch returned = new CountDownLatch(1);
            FutureTask<InterruptedCall<Boolean>> writing = new FutureTask<>(() -> {
                boolean result = log.append(2L, TIMESTAMP, large);
                returned.countDown();
                awaitInterruptFlag();
                return new InterruptedCall<>(result, Thread.currentThread().isInterrupted());
            });
            Thread writer = Thread.ofPlatform().name("oplog-writer").start(writing);
            while (Files.size(segment) < interruptAt && returned.getCount() > 0) {
                Thread.onSpinWait();
            }
            writer.interrupt();

            InterruptedCall<Boolean> call = writing.get(60, TimeUnit.SECONDS);
            accepted = call.value();
            assertTrue(call.flagKept());
            assertEquals(accepted ? 2L : 1L, log.size());
            nextAccepted = log.append(3L, TIMESTAMP, frame(3L, 40));
        }
        try (ResendLog reopened = open(tempDir, 1_000, fsync)) {
            assertEquals(accepted, reopened.get(2L) != null,
                    "presença do registro depois de reabrir diverge da resposta da gravação");
            assertEquals(nextAccepted, reopened.get(3L) != null);
            assertNotNull(reopened.get(1L));
        }
        assertTrue(accepted, "a interrupção não pode recusar a gravação");
        assertTrue(nextAccepted, "a gravação seguinte precisa ser aceita");
    }

    @ParameterizedTest
    @EnumSource(ThreadKind.class)
    @DisplayName("Leitura de thread interrompida devolve os dados e não inutiliza o segmento")
    void leituraDeThreadInterrompidaNaoInutilizaOSegmento(ThreadKind kind) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 3, false)) {
            for (long seq = 1; seq <= 5; seq++) {
                appendExpecting(log, expected, seq, 40);
            }

            InterruptedCall<RelayEntry> single = callInterrupted(kind, () -> log.get(4L));
            InterruptedCall<List<RelayEntry>> range = callInterrupted(kind, () -> log.read(1L, 5L));

            assertContent(log, expected);
            assertNotNull(single.value(), "a leitura interrompida não devolveu o registro");
            assertArrayEquals(expected.get(4L), RelayEntryCodec.encode(single.value()));
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), range.value().stream().map(RelayEntry::sequence).toList());
            assertTrue(single.flagKept() && range.flagKept(), "a leitura consumiu a flag de interrupção");
            appendExpecting(log, expected, 6L, 40);
            assertContent(log, expected);
        }
        assertReopenedContent(tempDir, 3, expected);
    }

    @ParameterizedTest
    @EnumSource(ThreadKind.class)
    @DisplayName("Thread interrompida reabre o log, corta a cauda incompleta e trunca")
    void threadInterrompidaReabreETrunca(ThreadKind kind) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            appendExpecting(log, expected, 2L, 40);
        }
        Path segment = onlySegment(tempDir);
        // Prefixo de 1 MiB e só 200 bytes atrás dele: gravação que não terminou.
        ByteBuffer torn = ByteBuffer.allocate(Integer.BYTES + 200).putInt(1 << 20);
        Files.write(segment, torn.array(), StandardOpenOption.APPEND);

        InterruptedCall<ResendLog> reopening = callInterrupted(kind, () -> open(tempDir, 1_000, false));
        try (ResendLog log = reopening.value()) {
            assertTrue(reopening.flagKept(), "a abertura consumiu a flag de interrupção");
            assertContent(log, expected);
            // Mais curto que os anteriores: nada da cauda cortada pode sobrar atrás dele.
            appendExpecting(log, expected, 3L, 0);
            assertFileHoldsExactly(segment, expected);

            InterruptedCall<Boolean> truncating = callInterrupted(kind, () -> {
                log.truncate();
                return true;
            });
            assertTrue(truncating.flagKept(), "o truncate consumiu a flag de interrupção");
            assertEquals(List.of(), segments(tempDir));
            expected.clear();
            appendExpecting(log, expected, 9L, 40);
            assertContent(log, expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    @Test
    @DisplayName("Leituras alternadas com gravações não deslocam o que é gravado")
    void leiturasAlternadasNaoDeslocamAsGravacoes() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        Random random = new Random(42);
        // Contagem de rolagem 7: leituras alcançam segmentos fechados para gravação e o ativo.
        try (ResendLog log = open(tempDir, 7, false)) {
            for (long seq = 1; seq <= 200; seq++) {
                appendExpecting(log, expected, seq, random.nextInt(300));
                long probe = 1 + random.nextInt((int) seq);
                assertArrayEquals(expected.get(probe), RelayEntryCodec.encode(log.get(probe)), "seq " + probe);
                if (seq % 5 == 0) {
                    assertEquals(seq - Math.max(1, seq - 9) + 1, log.read(Math.max(1, seq - 9), seq).size());
                }
            }
            assertContent(log, expected);
            assertDirectoryHoldsExactly(tempDir, expected);
        }
        // Reaberto, o ponteiro começa onde a varredura parou; a gravação continua no segmento ativo.
        try (ResendLog log = open(tempDir, 7, false)) {
            assertNotNull(log.get(1L));
            for (long seq = 201; seq <= 210; seq++) {
                assertNotNull(log.get(seq - 1));
                appendExpecting(log, expected, seq, 50);
            }
            assertDirectoryHoldsExactly(tempDir, expected);
        }
        assertReopenedContent(tempDir, 7, expected);
    }

    /**
     * Uma gravação que falha no meio deixa o ponteiro em qualquer lugar. A seguinte precisa voltar ao
     * início do registro perdido, tanto depois de outra gravação (ponteiro reaproveitado) quanto depois
     * de uma leitura.
     */
    @ParameterizedTest(name = "leitura antes da falha={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Gravação que falha no meio não desloca a seguinte")
    void gravacaoQueFalhaNoMeioNaoDeslocaASeguinte(boolean readBeforeFailure) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            Object segment = activeSegment(log);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(segment, file);
            appendExpecting(log, expected, 2L, 40);
            if (readBeforeFailure) {
                assertNotNull(log.get(1L));
            }
            long bytesBefore = log.totalBytes();

            file.failNextWrite = true;
            assertFalse(log.append(3L, TIMESTAMP, frame(3L, 400)));

            assertEquals(bytesBefore, log.totalBytes(), "a gravação que falhou não pode contar bytes");
            assertEquals(2L, log.size());
            long pointerAfterFailure = segmentField("filePointer").getLong(segment);
            // Sem leitura no meio: é a gravação seguinte que precisa reposicionar o ponteiro.
            appendExpecting(log, expected, 3L, 400);
            appendExpecting(log, expected, 4L, 40);
            assertFileHoldsExactly(onlySegment(tempDir), expected);
            assertContent(log, expected);
            assertEquals(-1L, pointerAfterFailure, "a gravação que falhou deixa o ponteiro desconhecido");
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /**
     * O registro recusado some do arquivo na hora: um restart logo depois não o encontra, e um registro
     * mais curto gravado no lugar dele não deixa resto atrás de si.
     */
    @Test
    @DisplayName("Gravação que falha no meio não deixa sobra, nem atrás de um registro mais curto")
    void gravacaoQueFalhaNoMeioNaoDeixaSobra() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);

            file.failNextWrite = true;
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 400)));
            long sizeAfterFailure = Files.size(onlySegment(tempDir));
            long bytesAfterFailure = log.totalBytes();

            appendExpecting(log, expected, 2L, 0);
            assertFileHoldsExactly(onlySegment(tempDir), expected);
            assertEquals(bytesAfterFailure, sizeAfterFailure, "a gravação que falhou deixou sobra no arquivo");
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /**
     * Falham a gravação e o corte. Aceitar outra gravação enterraria a sobra num segmento que ninguém
     * mais corta, no mesmo segmento ou no seguinte, se ele já tiver idade para rolar.
     */
    @ParameterizedTest(name = "segmento com idade para rolar={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Enquanto a sobra não puder ser cortada, a gravação é recusada")
    void gravacaoERecusadaEnquantoASobraNaoForCortada(boolean dueToRoll) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = new ResendLog(tempDir, 1_000, Duration.ofHours(1), 0L, Duration.ZERO,
                1_000_000L, 0, false)) {
            appendExpecting(log, expected, 1L, 40);
            Object segment = activeSegment(log);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(segment, file);

            file.failNextWrite = true;
            file.failTruncate = true;
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 400)));
            if (dueToRoll) {
                segmentField("firstAppendMillis").setLong(segment, 0L);
            }
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 0)), "gravação aceita com a sobra no arquivo");
            assertEquals(1, log.segmentCount());
            assertContent(log, expected);

            file.failTruncate = false;
            appendExpecting(log, expected, 2L, 0);
            appendExpecting(log, expected, 3L, 40);
            assertEquals(dueToRoll ? 2 : 1, log.segmentCount());
            assertDirectoryHoldsExactly(tempDir, expected);
            assertContent(log, expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /**
     * O operador vê uma linha quando o tópico passa a recusar escritas, no máximo uma por intervalo
     * enquanto durar, e uma quando a primeira escrita volta a ser aceita.
     */
    @Test
    @DisplayName("A recusa de escritas por corte pendente e a volta ao normal aparecem no log, sem repetir")
    void recusaPorCortePendenteEVoltaAparecemNoLog() throws Exception {
        String topic = "map:orders/eu";
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach();
                ResendLogStore store = new ResendLogStore(tempDir, 1_000, Duration.ZERO, 0L, Duration.ZERO,
                        1_000_000L, 0, false)) {
            ResendLog log = store.logFor(topic);
            appendExpecting(log, expected, 1L, 40);
            Path segmentFile = onlySegment(tempDir.resolve(ResendLogStore.dirName(topic)));
            long position = log.totalBytes();
            FailingFile file = new FailingFile(segmentFile);
            replaceFile(activeSegment(log), file);
            String where = " topic=" + topic + " file=" + segmentFile + " position=" + position + " ";

            file.failNextWrite = true;
            file.failTruncate = true;
            for (int attempt = 1; attempt <= 6; attempt++) {
                assertFalse(store.append(topic, 2L, TIMESTAMP, frame(2L, 40)));
            }
            List<LogRecord> refused = capture.records;
            assertEquals(1, refused.size(), "a recusa deveria sair uma vez só: " + capture.messages());
            assertEquals(Level.SEVERE, refused.get(0).getLevel());
            String first = refused.get(0).getMessage();
            assertTrue(first.startsWith("NGRID_OPLOG_WRITES_REFUSED" + where + "refused=1 tail=pending cause="), first);
            assertTrue(first.contains("falha simulada na gravação"), first);
            assertEquals("falha simulada no corte", refused.get(0).getThrown().getSuppressed()[0].getMessage());

            // Passado o intervalo, a próxima recusa volta a sair, com o total acumulado.
            expireLogInterval(log);
            assertFalse(store.append(topic, 2L, TIMESTAMP, frame(2L, 40)));
            assertFalse(store.append(topic, 2L, TIMESTAMP, frame(2L, 40)));
            assertEquals(2, capture.records.size(), capture.messages().toString());
            String second = capture.records.get(1).getMessage();
            assertTrue(second.startsWith("NGRID_OPLOG_WRITES_REFUSED" + where + "refused=7 tail=pending cause="),
                    second);

            file.failTruncate = false;
            appendExpecting(log, expected, 2L, 40);
            appendExpecting(log, expected, 3L, 40);
            assertEquals(3, capture.records.size(), capture.messages().toString());
            assertEquals(Level.INFO, capture.records.get(2).getLevel());
            String resumed = capture.records.get(2).getMessage();
            assertTrue(resumed.startsWith("NGRID_OPLOG_WRITES_RESUMED topic=" + topic + " file=" + segmentFile),
                    resumed);
            assertTrue(resumed.endsWith("refused=8"), resumed);
            assertContent(log, expected);
        }
    }

    /** Disco cheio: encolher o arquivo costuma funcionar, então cada escrita falha sozinha e nada fica no arquivo. */
    @Test
    @DisplayName("A recusa com corte que funciona sai pelo mesmo marcador, sem repetir")
    void recusaComCorteQueFuncionaApareceNoLog() throws Exception {
        String topic = "map:orders/eu";
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach();
                ResendLogStore store = new ResendLogStore(tempDir, 1_000, Duration.ZERO, 0L, Duration.ZERO,
                        1_000_000L, 0, false)) {
            ResendLog log = store.logFor(topic);
            appendExpecting(log, expected, 1L, 40);
            Path segmentFile = onlySegment(tempDir.resolve(ResendLogStore.dirName(topic)));
            FailingFile file = new FailingFile(segmentFile);
            replaceFile(activeSegment(log), file);

            for (int attempt = 1; attempt <= 6; attempt++) {
                file.failNextWrite = true;
                assertFalse(store.append(topic, 2L, TIMESTAMP, frame(2L, 40)));
            }
            assertEquals(1, capture.records.size(), capture.messages().toString());
            assertEquals(Level.SEVERE, capture.records.get(0).getLevel());
            String refused = capture.records.get(0).getMessage();
            assertTrue(refused.startsWith("NGRID_OPLOG_WRITES_REFUSED topic=" + topic + " file=" + segmentFile
                    + " position=" + log.totalBytes() + " refused=1 tail=cut cause="), refused);

            appendExpecting(log, expected, 2L, 40);
            assertEquals(2, capture.records.size(), capture.messages().toString());
            String resumed = capture.records.get(1).getMessage();
            assertTrue(resumed.startsWith("NGRID_OPLOG_WRITES_RESUMED topic=" + topic), resumed);
            assertTrue(resumed.endsWith("refused=6"), resumed);
            assertFileHoldsExactly(segmentFile, expected);
        }
    }

    /**
     * Disco oscilando: recusas e aceites se alternam. Dentro do intervalo só o primeiro ciclo sai, com uma linha de
     * recusa e uma de volta; as recusas caladas entram na contagem da próxima linha.
     */
    @ParameterizedTest(name = "o corte também falha={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Ciclos seguidos de recusa e volta respeitam o limite de frequência do log")
    void ciclosDeRecusaRespeitamOLimiteDoLog(boolean cutFails) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);

            for (long cycle = 2L; cycle <= 4L; cycle++) {
                refuse(log, file, cycle, cutFails);
                refuse(log, file, cycle, cutFails);
                file.failNextWrite = false;
                file.failTruncate = false;
                appendExpecting(log, expected, cycle, 40);
                assertEquals(2, capture.records.size(), "ciclo " + cycle + ": " + capture.messages());
            }
            assertTrue(capture.messages().get(0).contains(" refused=1 "), capture.messages().get(0));
            assertTrue(capture.messages().get(1).endsWith(" refused=2"), capture.messages().get(1));

            expireLogInterval(log);
            refuse(log, file, 5L, cutFails);
            file.failNextWrite = false;
            file.failTruncate = false;
            appendExpecting(log, expected, 5L, 40);
            assertEquals(4, capture.records.size(), capture.messages().toString());
            assertTrue(capture.messages().get(2).startsWith("NGRID_OPLOG_WRITES_REFUSED"), capture.messages().get(2));
            assertTrue(capture.messages().get(2).contains(" refused=5 "), capture.messages().get(2));
            assertTrue(capture.messages().get(3).startsWith("NGRID_OPLOG_WRITES_RESUMED"), capture.messages().get(3));
            assertTrue(capture.messages().get(3).endsWith(" refused=5"), capture.messages().get(3));
            assertContent(log, expected);
        }
    }

    @Test
    @DisplayName("Handler de log que lança não muda o resultado da gravação")
    void handlerDeLogQueLancaNaoMudaOResultadoDaGravacao() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);
            capture.failing = true;

            refuse(log, file, 2L, false);
            appendExpecting(log, expected, 2L, 40);

            assertEquals(2, capture.records.size(), capture.messages().toString());
            assertContent(log, expected);
            assertFileHoldsExactly(onlySegment(tempDir), expected);
        }
    }

    /**
     * Um {@link Error} não passa pelo tratamento da falha de E/S: quem corta a sobra é a gravação seguinte. Só protege
     * contra regressão, e só a sobra no arquivo; não cobre a sequência que o {@link ReplicationManager} deu à escrita.
     */
    @Test
    @DisplayName("Error no meio da gravação não deixa sobra atrás da seguinte")
    void errorNoMeioDaGravacaoNaoDeixaSobra() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);

            Error error = new InternalError("falha simulada na gravação");
            file.errorOnNextWrite = error;
            assertSame(error, assertThrows(InternalError.class, () -> log.append(2L, TIMESTAMP, frame(2L, 400))));

            appendExpecting(log, expected, 2L, 0);
            assertFileHoldsExactly(onlySegment(tempDir), expected);
            assertContent(log, expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /** O truncate apaga o arquivo com a sobra, então a recusa acaba junto. Só protege contra regressão. */
    @Test
    @DisplayName("Truncar o log com o corte pendente encerra a recusa")
    void truncateComCortePendenteEncerraARecusa() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(tempDir, 1_000, false)) {
            assertTrue(log.append(1L, TIMESTAMP, frame(1L, 40)));
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);
            refuse(log, file, 2L, true);

            log.truncate();
            appendExpecting(log, expected, 9L, 40);

            assertEquals(2, capture.records.size(), capture.messages().toString());
            assertTrue(capture.messages().get(1).startsWith("NGRID_OPLOG_WRITES_RESUMED"), capture.messages().get(1));
            assertFileHoldsExactly(onlySegment(tempDir), expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /** O corte pendente funciona e a gravação seguinte falha de novo: a linha não pode culpar o corte. */
    @Test
    @DisplayName("O marcador diz o estado do corte na hora em que sai")
    void marcadorDizOEstadoAtualDoCorte() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (LogCapture capture = LogCapture.attach(); ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);
            file.failNextWrite = true;
            file.failTruncate = true;
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 40)));

            file.failTruncate = false;
            file.failNextWrite = true;
            expireLogInterval(log);
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 40)));

            assertEquals(2, capture.records.size(), capture.messages().toString());
            assertTrue(capture.messages().get(0).contains(" refused=1 tail=pending cause="), capture.messages().get(0));
            assertTrue(capture.messages().get(1).contains(" refused=2 tail=cut cause="), capture.messages().get(1));
            assertFileHoldsExactly(onlySegment(tempDir), expected);
        }
    }

    @ParameterizedTest(name = "registro inteiro no arquivo={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("O fechamento corta a sobra que ficou pendente")
    void fechamentoCortaASobraPendente(boolean wholeRecord) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            FailingFile file = new FailingFile(onlySegment(tempDir));
            replaceFile(activeSegment(log), file);
            file.failNextWrite = true;
            file.wholeBeforeFailure = wholeRecord;
            file.failTruncate = true;
            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 400)));

            file.failTruncate = false;
        }
        assertFileHoldsExactly(onlySegment(tempDir), expected);
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /**
     * O corte também falha no fechamento: nada é lançado e todos os segmentos são fechados. Ao reabrir, um
     * registro pela metade é descartado como cauda rasgada. Um registro inteiro não tem marca que o
     * diferencie de um aceito e volta: é o limite conhecido do formato.
     */
    @ParameterizedTest(name = "registro inteiro no arquivo={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Corte que falha no fechamento não impede de fechar todos os segmentos")
    void corteQueFalhaNoFechamentoNaoImpedeDeFechar(boolean wholeRecord) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        byte[] refused = frame(4L, 400);
        ResendLog log = open(tempDir, 2, false);
        appendExpecting(log, expected, 1L, 40);
        RandomAccessFile first = (RandomAccessFile) segmentField("raf").get(activeSegment(log));
        appendExpecting(log, expected, 2L, 40);
        appendExpecting(log, expected, 3L, 40);
        FailingFile second = new FailingFile(segments(tempDir).get(1));
        replaceFile(activeSegment(log), second);
        second.failNextWrite = true;
        second.wholeBeforeFailure = wholeRecord;
        second.failTruncate = true;
        assertFalse(log.append(4L, TIMESTAMP, refused));

        log.close();

        assertFalse(first.getFD().valid(), "o segmento anterior ficou aberto");
        assertFalse(second.getFD().valid(), "o segmento com a sobra ficou aberto");
        if (wholeRecord) {
            expected.put(4L, refused);
        }
        assertReopenedContent(tempDir, 2, expected);
        assertDirectoryHoldsExactly(tempDir, expected);
    }

    /**
     * O registro chega inteiro ao arquivo e o fsync falha: a gravação é recusada, o arquivo volta ao que
     * era e o corte, que também precisa de fsync, fica pendente enquanto o arquivo não sincronizar.
     */
    @Test
    @EnabledOnOs(OS.LINUX)
    @DisplayName("Registro cujo fsync falha é recusado e não volta depois de reabrir")
    void registroCujoFsyncFalhaERecusadoENaoVolta() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, true)) {
            appendExpecting(log, expected, 1L, 40);
            Path file = onlySegment(tempDir);
            Object segment = activeSegment(log);
            long bytesBefore = log.totalBytes();
            replaceFile(segment, new UnsyncableFile(file));

            assertFalse(log.append(2L, TIMESTAMP, frame(2L, 400)), "gravação aceita sem fsync");
            assertEquals(bytesBefore, log.totalBytes(), "a gravação recusada não pode contar bytes");
            assertFileHoldsExactly(file, expected);
            assertContent(log, expected);
            assertTrue(segmentField("refusedTail").getBoolean(segment), "o corte valeu sem fsync");

            replaceFile(segment, new RandomAccessFile(file.toFile(), "rw"));
            appendExpecting(log, expected, 2L, 0);
            assertFileHoldsExactly(file, expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    /** Quem chama tenta abrir de novo a cada gravação e a cada busca: cada tentativa vazaria os arquivos. */
    @Test
    @EnabledOnOs(OS.LINUX)
    @DisplayName("Abertura que falha não deixa arquivos abertos")
    void aberturaQueFalhaNaoDeixaArquivosAbertos() throws Exception {
        try (ResendLog log = open(tempDir, 1, false)) {
            assertTrue(log.append(1L, TIMESTAMP, frame(1L, 40)));
            assertTrue(log.append(2L, TIMESTAMP, frame(2L, 40)));
        }
        Path second = segments(tempDir).get(1);
        byte[] bytes = Files.readAllBytes(second);
        bytes[Integer.BYTES + Long.BYTES] = 0x7F; // versão do registro: a leitura do segundo segmento lança
        Files.write(second, bytes);

        assertThrows(IllegalArgumentException.class, () -> open(tempDir, 1, false));

        assertEquals(List.of(), openFilesUnder(tempDir));
    }

    @Test
    @DisplayName("Segmento novo não herda o conteúdo de um arquivo que já existia")
    void segmentoNovoNaoHerdaConteudoDeArquivoExistente() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            // Aparece depois da abertura, com o nome do primeiro segmento que o log vai criar.
            Files.write(tempDir.resolve("seg-0000000000.dat"), new byte[4_096]);
            appendExpecting(log, expected, 1L, 40);
            assertFileHoldsExactly(onlySegment(tempDir), expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    @ParameterizedTest(name = "cauda rasgada={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("A primeira gravação depois de reabrir se posiciona, com ou sem cauda rasgada")
    void primeiraGravacaoDepoisDeReabrirSePosiciona(boolean tornTail) throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = open(tempDir, 1_000, false)) {
            appendExpecting(log, expected, 1L, 40);
            appendExpecting(log, expected, 2L, 40);
        }
        Path file = onlySegment(tempDir);
        if (tornTail) {
            Files.write(file, ByteBuffer.allocate(Integer.BYTES + 200).putInt(1 << 20).array(),
                    StandardOpenOption.APPEND);
        }
        try (ResendLog log = open(tempDir, 1_000, false)) {
            Object segment = activeSegment(log);
            assertEquals(-1L, segmentField("filePointer").getLong(segment),
                    "a varredura e o corte da cauda deixam o ponteiro desconhecido");
            appendExpecting(log, expected, 3L, 0);
            assertEquals(log.totalBytes(), segmentField("filePointer").getLong(segment),
                    "a gravação inteira deixa o ponteiro na próxima posição de gravação");
            appendExpecting(log, expected, 4L, 40);
            assertFileHoldsExactly(file, expected);
        }
        assertReopenedContent(tempDir, 1_000, expected);
    }

    @Test
    @DisplayName("Leituras e gravações concorrentes preservam cada byte")
    void leiturasEGravacoesConcorrentesPreservamCadaByte() throws Exception {
        int writers = 3;
        int readers = 3;
        long total = 6_000;
        AtomicLong nextSequence = new AtomicLong();
        Set<Long> appended = ConcurrentHashMap.newKeySet();
        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
        try (ResendLog log = open(tempDir, 500, false)) {
            List<Future<Long>> tasks = new ArrayList<>();
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch writing = new CountDownLatch(writers);
            for (int w = 0; w < writers; w++) {
                tasks.add(pool.submit(() -> {
                    start.await();
                    try {
                        for (long seq = nextSequence.incrementAndGet(); seq <= total;
                                seq = nextSequence.incrementAndGet()) {
                            assertTrue(log.append(seq, TIMESTAMP, frame(seq, sizeOf(seq))));
                            appended.add(seq);
                        }
                    } finally {
                        writing.countDown();
                    }
                    return 0L;
                }));
            }
            for (int r = 0; r < readers; r++) {
                Random random = new Random(r);
                tasks.add(pool.submit(() -> {
                    start.await();
                    long checked = 0;
                    while (writing.getCount() > 0) {
                        long seq = 1 + random.nextInt((int) Math.max(1, Math.min(total, nextSequence.get())));
                        boolean mustExist = appended.contains(seq);
                        RelayEntry entry = log.get(seq);
                        assertFalse(mustExist && entry == null, "registro aceito não encontrado: " + seq);
                        if (entry != null) {
                            assertArrayEquals(frame(seq, sizeOf(seq)), RelayEntryCodec.encode(entry));
                            checked++;
                        }
                        for (RelayEntry ranged : log.read(seq, seq + 8)) {
                            assertArrayEquals(frame(ranged.sequence(), sizeOf(ranged.sequence())),
                                    RelayEntryCodec.encode(ranged));
                            checked++;
                        }
                    }
                    return checked;
                }));
            }
            start.countDown();
            long checked = 0;
            for (Future<Long> task : tasks) {
                checked += task.get(60, TimeUnit.SECONDS);
            }
            assertTrue(checked > 0, "nenhuma leitura concorrente encontrou registro");
        } finally {
            pool.shutdownNow();
        }
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        for (long seq = 1; seq <= total; seq++) {
            expected.put(seq, frame(seq, sizeOf(seq)));
        }
        assertDirectoryHoldsExactly(tempDir, expected);
        assertReopenedContent(tempDir, 500, expected);
    }

    /**
     * O ponteiro do arquivo é um só, então toda operação que o toca precisa esperar pelo lock do log.
     */
    @ParameterizedTest
    @EnumSource(FileOperation.class)
    @DisplayName("Toda operação que toca o arquivo espera pelo lock do log")
    void operacaoDeArquivoEsperaPeloLock(FileOperation operation) throws Exception {
        try (ResendLog log = open(tempDir, 1_000, false)) {
            for (long seq = 1; seq <= 3; seq++) {
                assertTrue(log.append(seq, TIMESTAMP, frame(seq, 10)));
            }
            Thread[] caller = new Thread[1];
            Thread.State[] observed = new Thread.State[1];
            log.runLockedForTest(() -> {
                caller[0] = Thread.ofPlatform().name("oplog-" + operation).start(() -> operation.run(log));
                do {
                    Thread.onSpinWait();
                    observed[0] = caller[0].getState();
                } while (observed[0] != Thread.State.WAITING && observed[0] != Thread.State.TERMINATED);
            });
            caller[0].join(30_000);
            assertFalse(caller[0].isAlive());
            assertEquals(Thread.State.WAITING, observed[0], operation + " tocou o arquivo sem o lock");
        }
    }

    /** O formato em disco é contrato: arquivos de versões anteriores abrem aqui e vice-versa. */
    @Test
    @DisplayName("O arquivo gravado segue byte a byte o formato documentado")
    void formatoEmDiscoNaoMuda() throws Exception {
        UUID operationId = new UUID(0x0102030405060708L, 0x090A0B0C0D0E0F10L);
        byte[] frame = RelayEntryCodec.encode(new RelayEntry(3L, 5L, "map:a", operationId, new byte[] {42, 43}));
        byte[] golden = {
                0, 0, 0, 56,                                    // recordLen = timestamp(8) + frame(48)
                0, 0, 1, (byte) 0x8B, (byte) 0xCF, (byte) 0xE5, 0x68, 0, // timestamp
                1,                                              // versão do frame
                0, 0, 0, 0, 0, 0, 0, 3,                         // época
                0, 0, 0, 0, 0, 0, 0, 5,                         // sequência
                1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
                0, 0, 0, 5, 'm', 'a', 'p', ':', 'a',
                0, 0, 0, 2, 42, 43,
        };
        Path written = tempDir.resolve("written");
        try (ResendLog log = open(written, 1_000, false)) {
            assertTrue(log.append(5L, TIMESTAMP, frame));
        }
        assertEquals("seg-0000000000.dat", onlySegment(written).getFileName().toString());
        assertArrayEquals(golden, Files.readAllBytes(onlySegment(written)));

        Path existing = Files.createDirectories(tempDir.resolve("existing"));
        Files.write(existing.resolve("seg-0000000007.dat"), golden);
        try (ResendLog log = open(existing, 1_000, false)) {
            assertArrayEquals(frame, RelayEntryCodec.encode(log.get(5L)));
            assertEquals(golden.length, log.totalBytes());
        }
        assertArrayEquals(golden, Files.readAllBytes(existing.resolve("seg-0000000007.dat")));
    }

    @Test
    @DisplayName("Rolagem e retenção com leituras no meio mantêm só os segmentos novos, íntegros")
    void rolagemERetencaoComLeiturasMantemOsSegmentosIntegros() throws Exception {
        TreeMap<Long, byte[]> expected = new TreeMap<>();
        try (ResendLog log = new ResendLog(tempDir, 5, Duration.ZERO, 0L, Duration.ZERO, 1_000_000L, 3, false)) {
            for (long seq = 1; seq <= 52; seq++) {
                appendExpecting(log, expected, seq, (int) (seq % 90));
                assertNotNull(log.get(log.oldestSequence()));
            }
            assertEquals(3, log.segmentCount());
            assertEquals(41L, log.oldestSequence());
            assertNull(log.get(40L));
            expected.headMap(41L).clear();
            assertContent(log, expected);
        }
        assertEquals(3, segments(tempDir).size());
        assertDirectoryHoldsExactly(tempDir, expected);
        assertReopenedContent(tempDir, 5, expected);
    }

    /** Captura o que o {@link ResendLog} escreve no log. */
    private static final class LogCapture extends Handler implements AutoCloseable {

        private final Logger logger = Logger.getLogger(ResendLog.class.getName());
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();
        private boolean failing;

        static LogCapture attach() {
            LogCapture capture = new LogCapture();
            capture.logger.addHandler(capture);
            return capture;
        }

        List<String> messages() {
            return records.stream().map(LogRecord::getMessage).toList();
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
            if (failing) {
                throw new IllegalStateException("falha simulada no handler de log");
            }
        }

        @Override
        public void flush() {
        }

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    /** Arquivo de segmento que, quando pedido, falha na próxima gravação, no meio ou no fim, ou no corte. */
    private static final class FailingFile extends RandomAccessFile {

        private boolean failNextWrite;
        private boolean wholeBeforeFailure;
        private boolean failTruncate;
        private Error errorOnNextWrite;

        FailingFile(Path file) throws IOException {
            super(file.toFile(), "rw");
        }

        @Override
        public void write(byte[] bytes) throws IOException {
            if (errorOnNextWrite != null) {
                Error error = errorOnNextWrite;
                errorOnNextWrite = null;
                super.write(bytes, 0, bytes.length / 2);
                throw error;
            }
            if (failNextWrite) {
                failNextWrite = false;
                super.write(bytes, 0, wholeBeforeFailure ? bytes.length : bytes.length / 2);
                throw new IOException("falha simulada na gravação");
            }
            super.write(bytes);
        }

        @Override
        public void setLength(long newLength) throws IOException {
            if (failTruncate) {
                throw new IOException("falha simulada no corte");
            }
            super.setLength(newLength);
        }
    }

    /**
     * Arquivo de segmento que grava e corta de verdade, mas cujo fsync sempre falha: o descritor que o log
     * sincroniza é o de {@code /dev/null}, que o Linux recusa sincronizar.
     */
    private static final class UnsyncableFile extends RandomAccessFile {

        private final RandomAccessFile target;

        UnsyncableFile(Path file) throws IOException {
            super("/dev/null", "rw");
            this.target = new RandomAccessFile(file.toFile(), "rw");
        }

        @Override
        public void write(byte[] bytes) throws IOException {
            target.write(bytes);
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            return target.read(bytes, offset, length);
        }

        @Override
        public void seek(long position) throws IOException {
            target.seek(position);
        }

        @Override
        public long getFilePointer() throws IOException {
            return target.getFilePointer();
        }

        @Override
        public void setLength(long newLength) throws IOException {
            target.setLength(newLength);
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                target.close();
            }
        }
    }

    /** Troca o arquivo do segmento por {@code file}, com o ponteiro onde estava. */
    private static void replaceFile(Object segment, RandomAccessFile file) throws Exception {
        RandomAccessFile original = (RandomAccessFile) segmentField("raf").get(segment);
        file.seek(original.getFilePointer());
        segmentField("raf").set(segment, file);
        original.close();
    }

    private static Object activeSegment(ResendLog log) throws ReflectiveOperationException {
        Field active = ResendLog.class.getDeclaredField("active");
        active.setAccessible(true);
        return active.get(log);
    }

    /** Arquivos de {@code dir} que este processo mantém abertos. */
    private static List<Path> openFilesUnder(Path dir) throws IOException {
        Path root = dir.toRealPath();
        List<Path> open = new ArrayList<>();
        try (Stream<Path> descriptors = Files.list(Path.of("/proc/self/fd"))) {
            for (Path descriptor : descriptors.toList()) {
                try {
                    Path target = Files.readSymbolicLink(descriptor);
                    if (target.startsWith(root)) {
                        open.add(target);
                    }
                } catch (IOException e) {
                    // fechado entre a listagem e a leitura
                }
            }
        }
        return open;
    }

    private static void refuse(ResendLog log, FailingFile file, long sequence, boolean cutFails) {
        file.failNextWrite = true;
        file.failTruncate = cutFails;
        assertFalse(log.append(sequence, TIMESTAMP, frame(sequence, 40)));
    }

    /** Faz a última linha de recusa parecer mais velha que o intervalo, sem esperar por ele. */
    private static void expireLogInterval(ResendLog log) throws ReflectiveOperationException {
        Field lastLog = ResendLog.class.getDeclaredField("lastRefusedLogNanos");
        lastLog.setAccessible(true);
        lastLog.setLong(log, System.nanoTime() - TimeUnit.SECONDS.toNanos(61));
    }

    private static Field segmentField(String name) throws ReflectiveOperationException {
        Field field = Class.forName(ResendLog.class.getName() + "$Segment").getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static ResendLog open(Path dir, int segmentMaxEntries, boolean fsync) {
        return new ResendLog(dir, segmentMaxEntries, Duration.ZERO, 0L, Duration.ZERO, 1_000_000L, 0, fsync);
    }

    private static int sizeOf(long sequence) {
        return (int) (sequence * 31 % 700);
    }

    /** Frame determinístico: o mesmo par (sequência, tamanho) produz sempre os mesmos bytes. */
    private static byte[] frame(long sequence, int payloadBytes) {
        byte[] payload = new byte[payloadBytes];
        new Random(sequence).nextBytes(payload);
        return RelayEntryCodec.encode(new RelayEntry(1L, sequence, "map:orders",
                new UUID(sequence, ~sequence), payload));
    }

    private static long recordBytes(byte[] frame) {
        return Integer.BYTES + Long.BYTES + (long) frame.length;
    }

    private static void appendExpecting(ResendLog log, TreeMap<Long, byte[]> expected, long sequence, int payload) {
        byte[] frame = frame(sequence, payload);
        assertTrue(log.append(sequence, TIMESTAMP, frame), "gravação recusada, seq " + sequence);
        expected.put(sequence, frame);
    }

    private static void assertContent(ResendLog log, TreeMap<Long, byte[]> expected) {
        assertEquals(expected.size(), log.size());
        List<RelayEntry> all = log.read(expected.firstKey(), expected.lastKey());
        assertEquals(List.copyOf(expected.keySet()), all.stream().map(RelayEntry::sequence).toList());
        for (RelayEntry entry : all) {
            assertArrayEquals(expected.get(entry.sequence()), RelayEntryCodec.encode(entry),
                    "seq " + entry.sequence());
        }
    }

    private static void assertReopenedContent(Path dir, int segmentMaxEntries, TreeMap<Long, byte[]> expected) {
        try (ResendLog reopened = open(dir, segmentMaxEntries, false)) {
            assertContent(reopened, expected);
        }
    }

    private static void assertDirectoryHoldsExactly(Path dir, TreeMap<Long, byte[]> expected) throws IOException {
        assertFilesHoldExactly(segments(dir), expected);
    }

    private static void assertFileHoldsExactly(Path segment, TreeMap<Long, byte[]> expected) throws IOException {
        assertFilesHoldExactly(List.of(segment), expected);
    }

    /** Percorre os bytes dos arquivos: só registros inteiros, cada um uma vez, sem nada entre eles. */
    private static void assertFilesHoldExactly(List<Path> files, TreeMap<Long, byte[]> expected) throws IOException {
        Set<Long> seen = new HashSet<>();
        for (Path file : files) {
            ByteBuffer bytes = ByteBuffer.wrap(Files.readAllBytes(file));
            while (bytes.hasRemaining()) {
                int recordLen = bytes.getInt();
                assertTrue(recordLen >= Long.BYTES && recordLen <= bytes.remaining(),
                        "tamanho de registro inválido em " + file + ": " + recordLen);
                assertEquals(TIMESTAMP, bytes.getLong());
                byte[] frame = new byte[recordLen - Long.BYTES];
                bytes.get(frame);
                long sequence = RelayEntryCodec.decode(frame).sequence();
                assertTrue(seen.add(sequence), "registro repetido: " + sequence);
                assertTrue(Arrays.equals(expected.get(sequence), frame), "bytes divergentes: " + sequence);
            }
        }
        assertEquals(expected.keySet(), seen);
    }

    private static List<Path> segments(Path dir) {
        try (Stream<Path> files = Files.list(dir)) {
            return files.sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path onlySegment(Path dir) {
        List<Path> files = segments(dir);
        assertEquals(1, files.size());
        return files.get(0);
    }

    /** Espera a interrupção chegar sem consumir a flag. */
    private static void awaitInterruptFlag() {
        while (!Thread.currentThread().isInterrupted()) {
            Thread.onSpinWait();
        }
    }

    /** Executa {@code body} numa thread própria com a flag de interrupção já ligada. */
    private static <T> InterruptedCall<T> callInterrupted(ThreadKind kind, Callable<T> body) throws Exception {
        FutureTask<InterruptedCall<T>> task = new FutureTask<>(() -> {
            Thread.currentThread().interrupt();
            T value = body.call();
            return new InterruptedCall<>(value, Thread.currentThread().isInterrupted());
        });
        kind.start(task);
        return task.get(30, TimeUnit.SECONDS);
    }
}
