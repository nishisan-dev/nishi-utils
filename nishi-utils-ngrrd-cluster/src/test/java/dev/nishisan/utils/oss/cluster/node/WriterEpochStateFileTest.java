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

import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.lineage;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.members;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.prepare;
import static dev.nishisan.utils.oss.cluster.node.WriterEpochNodes.promise;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Formato v2 do {@code writer-epoch.state} e abertura (8.16.0, desenho T14 §2): codec, migração do v1, CRC, campos
 * futuros, versão desconhecida, sobra {@code .corrupt-*}, fsync do arquivo e do diretório antes do primeiro pedido e
 * {@code FAILED} pegajoso.
 */
class WriterEpochStateFileTest {

    private final AtomicLong incarnations = new AtomicLong(500);

    /** Disco de produção que registra as operações duráveis. */
    private static final class RecordingDisk implements WriterEpochState.Disk {
        final List<String> ops = new ArrayList<>();
        volatile boolean fail;

        @Override
        public void writeFile(Path file, byte[] bytes) throws IOException {
            if (fail) {
                throw new IOException("disco");
            }
            ops.add("write:" + file.getFileName());
            WriterEpochState.FILE_DISK.writeFile(file, bytes);
        }

        @Override
        public void forceFile(Path file) throws IOException {
            if (fail) {
                throw new IOException("disco");
            }
            ops.add("force:" + file.getFileName());
            WriterEpochState.FILE_DISK.forceFile(file);
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            if (fail) {
                throw new IOException("disco");
            }
            ops.add("forceDir");
            WriterEpochState.FILE_DISK.forceDirectory(directory);
        }
    }

    private WriterEpochState open(Path dir, RecordingDisk disk) throws IOException {
        return WriterEpochState.open(dir, "A", disk, incarnations::incrementAndGet);
    }

    private static WriterEpochRegister sample() {
        WriterEpochLineage lin = new WriterEpochLineage(1_700_000_000_000_123L, 0xCAFEBABE_DEADBEEFL);
        WriterEpochLineage fence = new WriterEpochLineage(77L, -5L);
        return new WriterEpochRegister(42L, lin, fence, 1_700_000_000_000_999L, 3, 1_700_000_000_000_500L, true, true,
                members("A", 42L, "nó-ç", -9L), members("A", 41L, "B", 7L));
    }

    @Test
    void codecPreservaTodosOsCamposInclusiveOParDaLinhagem() {
        WriterEpochRegister register = sample();
        WriterEpochState.Decoded decoded = WriterEpochState.decode(WriterEpochState.encode(register));
        assertEquals(WriterEpochState.Decoded.Kind.V2, decoded.kind());
        assertEquals(register, decoded.register());
        assertEquals(0xCAFEBABE_DEADBEEFL, decoded.register().lineage().nonce());
        assertEquals(-5L, decoded.register().fenceLineage().nonce());
    }

    @Test
    void semArquivoCriaBlankComFsyncDoArquivoEDoDiretorioAntesDeAtender(@TempDir Path dir) throws IOException {
        RecordingDisk disk = new RecordingDisk();
        WriterEpochState state = open(dir, disk);
        assertEquals(List.of("write:" + WriterEpochState.FILE_NAME, "forceDir"), disk.ops);
        WriterEpochRegister register = state.register();
        assertEquals(0, register.ceiling());
        assertEquals(0, register.mv());
        assertNotEquals(0, register.incarnation());
        assertFalse(register.corruptOrigin());
        assertEquals(register, WriterEpochState.decode(Files.readAllBytes(dir.resolve(WriterEpochState.FILE_NAME)))
                .register());
    }

    @Test
    void arquivoV2ExistenteRecebeFsyncDoArquivoEDoDiretorioSemRegravar(@TempDir Path dir) throws IOException {
        Files.write(dir.resolve(WriterEpochState.FILE_NAME), WriterEpochState.encode(sample()));
        RecordingDisk disk = new RecordingDisk();
        WriterEpochState state = open(dir, disk);
        assertEquals(List.of("force:" + WriterEpochState.FILE_NAME, "forceDir"), disk.ops);
        assertEquals(sample(), state.register());
    }

    @Test
    void arquivoV1MigraParaV2ComOTetoEMvZero(@TempDir Path dir) throws IOException {
        ByteBuffer v1 = ByteBuffer.allocate(WriterEpochState.LEGACY_BYTES);
        v1.putInt(1).putLong(1_700_000_000_000_777L);
        CRC32 crc = new CRC32();
        crc.update(v1.array(), 0, 12);
        v1.putInt((int) crc.getValue());
        Files.write(dir.resolve(WriterEpochState.FILE_NAME), v1.array());
        RecordingDisk disk = new RecordingDisk();
        WriterEpochState state = open(dir, disk);
        assertEquals(1_700_000_000_000_777L, state.ceiling());
        assertEquals(0, state.register().mv());
        assertFalse(state.register().corruptOrigin());
        assertEquals(List.of("write:" + WriterEpochState.FILE_NAME, "forceDir"), disk.ops);
        WriterEpochState.Decoded reread = WriterEpochState.decode(
                Files.readAllBytes(dir.resolve(WriterEpochState.FILE_NAME)));
        assertEquals(WriterEpochState.Decoded.Kind.V2, reread.kind(), "regravado em v2");
        assertEquals(state.register(), reread.register());
    }

    @Test
    void crcInvalidoRenomeiaECriaBlankComCorruptOrigin(@TempDir Path dir) throws IOException {
        byte[] bytes = WriterEpochState.encode(sample());
        bytes[20] ^= 0x1;
        Files.write(dir.resolve(WriterEpochState.FILE_NAME), bytes);
        assertEquals("crc", WriterEpochState.decode(bytes).reason());
        WriterEpochState state = open(dir, new RecordingDisk());
        assertTrue(state.register().corruptOrigin());
        assertEquals(0, state.ceiling());
        assertEquals(1, corruptFiles(dir), "o ilegível é preservado ao lado");
    }

    @Test
    void versaoDesconhecidaRenomeiaECriaBlankComCorruptOrigin(@TempDir Path dir) throws IOException {
        byte[] bytes = WriterEpochState.encode(sample());
        ByteBuffer.wrap(bytes).putInt(3);
        Files.write(dir.resolve(WriterEpochState.FILE_NAME), bytes);
        assertEquals("formatoDesconhecido", WriterEpochState.decode(bytes).reason());
        WriterEpochState state = open(dir, new RecordingDisk());
        assertTrue(state.register().corruptOrigin());
        assertEquals(1, corruptFiles(dir));
    }

    @Test
    void bytesExtrasNoPayloadSaoLidosIgnoradosEDescartadosAoRegravar(@TempDir Path dir) throws IOException {
        WriterEpochRegister formed = new WriterEpochRegister(42L, lineage(10), WriterEpochLineage.NONE, 10L, 1, 10L,
                true, false, members("A", 42L), members("A", 42L));
        byte[] future = WriterEpochState.encode(formed, new byte[] {1, 2, 3, 4, 5});
        Files.write(dir.resolve(WriterEpochState.FILE_NAME), future);
        WriterEpochState state = open(dir, new RecordingDisk());
        assertEquals(formed, state.register());
        assertEquals(Outcome.ACCEPTED, promise(state, lineage(10), 1, 11, 12).outcome());
        byte[] rewritten = Files.readAllBytes(dir.resolve(WriterEpochState.FILE_NAME));
        assertArrayEquals(WriterEpochState.encode(formed.withCeiling(12)), rewritten, "campos futuros descartados");
    }

    @Test
    void sobraCorrompidaSemArquivoDeEstadoMarcaCorruptOrigin(@TempDir Path dir) throws IOException {
        Files.write(dir.resolve(WriterEpochState.CORRUPT_PREFIX + "123"), new byte[] {9});
        WriterEpochState state = open(dir, new RecordingDisk());
        assertTrue(state.register().corruptOrigin());
    }

    @Test
    void falhaDeGravacaoNaAberturaDeixaONoEmFailed(@TempDir Path dir) throws IOException {
        RecordingDisk disk = new RecordingDisk();
        disk.fail = true;
        WriterEpochState state = open(dir, disk);
        assertTrue(state.failed());
        assertEquals(Outcome.FAILED, state.read(WriterEpochReadRequest.ANY).outcome());
    }

    @Test
    void falhaDeGravacaoNumPedidoDeixaFailedAteReiniciarEReabreComODuravel(@TempDir Path dir) throws IOException {
        RecordingDisk disk = new RecordingDisk();
        WriterEpochState state = open(dir, disk);
        long inc = state.register().incarnation();
        assertEquals(Outcome.PROMISED, prepare(state, lineage(5), 1, 5, inc).outcome());
        disk.fail = true;
        assertEquals(Outcome.FAILED, prepare(state, lineage(9), 1, 9, inc).outcome());
        assertEquals(Outcome.FAILED, state.read(WriterEpochReadRequest.ANY).outcome());
        disk.fail = false;
        assertEquals(Outcome.FAILED, state.read(WriterEpochReadRequest.ANY).outcome(), "pegajoso");
        WriterEpochState reopened = open(dir, new RecordingDisk());
        assertEquals(5, reopened.ceiling(), "reabre com o último estado durável");
        assertEquals(inc, reopened.register().incarnation());
    }

    private static long corruptFiles(Path dir) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().startsWith(WriterEpochState.CORRUPT_PREFIX)).count();
        }
    }
}
