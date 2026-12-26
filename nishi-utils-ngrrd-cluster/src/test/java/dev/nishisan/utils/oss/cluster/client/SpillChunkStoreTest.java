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

import dev.nishisan.utils.oss.cluster.client.SpillBlockCodec.Sample;
import dev.nishisan.utils.oss.cluster.client.SpillChunkStore.Chunk;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pedaços em disco do spill: formato do registro, falhas de leitura e de gravação, descritores e uso físico. */
@Timeout(30)
class SpillChunkStoreTest {

    private static final int[] BLOCK_SIZES = {1, 36, 225, 1_100, 7_000, 70_000};

    @TempDir
    Path tempDir;

    private Path dir;
    private FaultyDisk disk;
    private SpillChunkStore store;

    @BeforeEach
    void open() throws IOException {
        dir = tempDir.resolve("spill-a");
        disk = new FaultyDisk();
        store = new SpillChunkStore(dir, disk);
        store.reset();
    }

    @AfterEach
    void close() {
        store.close();
    }

    /** O cabeçalho contado na regra do teto é o que o registro ocupa além do bloco. */
    @Test
    void registroOcupaOBlocoMaisOCabecalhoContadoNoTeto() throws Exception {
        Chunk chunk = store.create(Long.MAX_VALUE);
        for (int size : BLOCK_SIZES) {
            long before = onDisk();
            store.append(chunk, block(size, size));
            assertEquals(SpillChunkStore.RECORD_BYTES + size, onDisk() - before, "registro de um bloco de " + size + " B");
            assertEquals(onDisk(), store.physicalBytes());
        }
        for (int size : BLOCK_SIZES) {
            assertArrayEquals(block(size, size), store.read(chunk));
        }
        assertEquals(0, chunk.unreadBlocks());
        store.delete(chunk);
        assertEquals(0L, onDisk());
        assertEquals(0L, store.physicalBytes());
    }

    @Test
    void registroTruncadoFalhaALeituraSemDevolverOBloco() throws Exception {
        Chunk chunk = twoBlocks();
        try (RandomAccessFile file = new RandomAccessFile(onlyFile().toFile(), "rw")) {
            file.setLength(file.length() - 1L);
        }
        assertArrayEquals(block(100, 1), store.read(chunk));
        assertThrows(IOException.class, () -> store.read(chunk));
    }

    @Test
    void byteTrocadoNoBlocoFalhaPeloCrc() throws Exception {
        Chunk chunk = twoBlocks();
        flip(SpillChunkStore.RECORD_BYTES + 50L);
        IOException failure = assertThrows(IOException.class, () -> store.read(chunk));
        assertTrue(failure.getMessage().contains("CRC"), failure.getMessage());
    }

    /** O CRC cobre o tamanho: um tamanho trocado que ainda cabe no arquivo não vira um bloco errado. */
    @Test
    void tamanhoTrocadoQueCabeNoArquivoFalhaPeloCrc() throws Exception {
        Chunk chunk = twoBlocks();
        flip(Integer.BYTES - 1L);
        IOException failure = assertThrows(IOException.class, () -> store.read(chunk));
        assertTrue(failure.getMessage().contains("CRC"), failure.getMessage());
    }

    @Test
    void tamanhoImpossivelFalhaSemAlocarOBloco() throws Exception {
        Chunk chunk = twoBlocks();
        flip(0L);
        IOException failure = assertThrows(IOException.class, () -> store.read(chunk));
        assertTrue(failure.getMessage().contains("tamanho inválido"), failure.getMessage());
    }

    /** Disco cheio no meio do registro: a posição não anda, e o que tinha saído é cortado. */
    @Test
    void gravacaoQueFalhaNoMeioDeixaOPedacoNoUltimoRegistroInteiro() throws Exception {
        Chunk chunk = store.create(Long.MAX_VALUE);
        store.append(chunk, block(100, 1));
        long before = onDisk();
        disk.failWrites = true;
        IOException failure = assertThrows(IOException.class, () -> store.append(chunk, block(5_000, 2)));
        assertEquals("No space left on device", failure.getMessage());
        assertEquals(before, onDisk(), "o registro parcial foi cortado");
        assertEquals(before, store.physicalBytes());
        disk.failWrites = false;
        store.append(chunk, block(300, 3));
        assertArrayEquals(block(100, 1), store.read(chunk));
        assertArrayEquals(block(300, 3), store.read(chunk));
        assertEquals(0, chunk.unreadBlocks());
    }

    @Test
    void arquivosAbertosFicamNoLimiteEReabremNaPosicaoCerta() throws Exception {
        List<Chunk> chunks = new ArrayList<>();
        for (int i = 0; i < 3 * SpillChunkStore.MAX_OPEN_FILES; i++) {
            chunks.add(store.create(Long.MAX_VALUE));
        }
        for (int round = 0; round < 3; round++) {
            for (int i = 0; i < chunks.size(); i++) {
                store.append(chunks.get(i), block(50 + i, round));
            }
        }
        for (int round = 0; round < 3; round++) {
            for (int i = 0; i < chunks.size(); i++) {
                assertArrayEquals(block(50 + i, round), store.read(chunks.get(i)));
            }
        }
        assertEquals(SpillChunkStore.MAX_OPEN_FILES, store.maxOpenFiles());
        assertEquals(SpillChunkStore.MAX_OPEN_FILES, disk.maxOpen);
        for (Chunk chunk : chunks) {
            store.delete(chunk);
        }
        assertEquals(0, disk.opened);
        assertEquals(0L, onDisk());
    }

    @Test
    void aberturaApagaOsPedacosDeUmaExecucaoAnterior() throws Exception {
        twoBlocks();
        Files.createDirectories(dir.resolve("seg-0"));
        Files.write(dir.resolve("seg-0").resolve("data.log"), new byte[10]);
        store.close();
        SpillChunkStore next = new SpillChunkStore(dir, disk);
        next.reset();
        assertEquals(0L, onDisk());
        assertEquals(0L, next.physicalBytes());
        assertTrue(Files.isDirectory(dir));
    }

    @Test
    void tamanhoDoPedacoSegueOTetoAteDezesseisMebibytes() {
        assertEquals(1L << 20, SpillChunkStore.chunkBytes(1L << 30));
        assertEquals(16L << 20, SpillChunkStore.chunkBytes(16L << 30));
        assertEquals(16L << 20, SpillChunkStore.chunkBytes(1L << 40));
        assertEquals(1L, SpillChunkStore.chunkBytes(100L));
    }

    /**
     * Fila de pedaços: a cabeça lê os regravados enquanto a varredura segue adiante, e no fim o que sobrou deles fica
     * na frente dos não lidos, na ordem.
     */
    @Test
    void regravadosVoltamParaAFrenteDosNaoLidos() throws Exception {
        SpillLane lane = new SpillLane(store, () -> 200L);
        for (int i = 0; i < 20; i++) {
            lane.append(block(60, i));
        }
        lane.startSweep();
        assertFalse(lane.hasHeadBlock(), "nada regravado ainda");
        for (int i = 0; i < 9; i++) {
            byte[] block = lane.pollSweep();
            if (i % 3 != 0) {
                lane.appendRewritten(block);
            }
        }
        lane.append(block(60, 20));
        assertEquals(18, lane.blocks());
        assertArrayEquals(block(60, 1), lane.pollHead(), "a cabeça anda durante a varredura");
        for (int i = 9; i < 20; i++) {
            assertTrue(lane.hasBlocksToSweep(), "bloco " + i);
            lane.appendRewritten(lane.pollSweep());
        }
        assertFalse(lane.hasBlocksToSweep(), "o que entrou depois do começo não é da varredura");
        lane.finishSweep();
        assertEquals(17, lane.blocks());
        for (int i : new int[] {2, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}) {
            assertArrayEquals(block(60, i), lane.pollHead(), "bloco " + i);
        }
        assertEquals(0, lane.blocks());
        assertEquals(0L, onDisk(), "cada pedaço lido foi apagado");
        assertThrows(IOException.class, lane::pollHead);
    }

    /** O que entra durante a varredura só a estende se couber em metade do trecho anterior: ela sempre termina. */
    @Test
    void varreduraSoSeEstendePorMetadeDoTrechoAnterior() throws Exception {
        SpillLane lane = new SpillLane(store, () -> 200L);
        for (int i = 0; i < 8; i++) {
            lane.append(block(60, i));
        }
        lane.startSweep();
        int read = 0;
        int[] arriving = {4, 2, 2, 2};
        for (int more : arriving) {
            while (lane.hasBlocksToSweep()) {
                lane.pollSweep();
                read++;
            }
            for (int i = 0; i < more; i++) {
                lane.append(block(60, i));
            }
            if (!lane.extendSweep()) {
                break;
            }
        }
        assertEquals(8 + 4 + 2, read);
        lane.finishSweep();
        assertEquals(2, lane.blocks(), "o que passou da metade fica para depois");
    }

    /**
     * O que entra durante a varredura não divide pedaço com o que ela lê: no fim do trecho, o lido já saiu do disco.
     * Sem isso, cada varredura deixaria mais um pedaço lido em parte, e o teto só reserva dois por faixa.
     */
    @Test
    void gravacaoDuranteAVarreduraAbreOutroPedaco() throws Exception {
        SpillLane lane = new SpillLane(store, () -> 10_000L);
        for (int i = 0; i < 3; i++) {
            lane.append(block(60, i));
        }
        lane.startSweep();
        lane.pollSweep();
        lane.append(block(60, 3));
        while (lane.hasBlocksToSweep()) {
            lane.pollSweep();
        }
        assertEquals(60L + SpillChunkStore.RECORD_BYTES, store.physicalBytes(), "só o que entrou depois do começo");
        assertEquals(store.physicalBytes(), onDisk());
        lane.finishSweep();
        assertArrayEquals(block(60, 3), lane.pollHead());
    }

    /** Falha com uma varredura no meio de um bloco: o que já ficou dele continua à frente do resto e da cauda. */
    @Test
    void comODiscoPerdidoNoMeioDaVarreduraAOrdemDaFaixaSeMantem() {
        SpillLane lane = new SpillLane(store, () -> 200L);
        List<Sample> samples = new ArrayList<>();
        for (long i = 0; i < 5; i++) {
            samples.add(new Sample(new SeriesWrite("k", "a", 1_000L + i, i, "g"), 0L, 1L, i));
        }
        samples.subList(0, 4).forEach(lane::added);
        lane.setHead(new ArrayList<>(samples.subList(0, 4)));
        lane.addToTail(samples.get(4));
        lane.startSweep();
        lane.keepSweepHead();
        lane.keepSweepHead();
        lane.loseDisk();
        assertEquals(samples, lane.memory());
        assertEquals(5L, lane.samples());
    }

    /** O diretório é percorrido de tempos em tempos, e não a cada pedaço criado. */
    @Test
    void diretorioNaoEPercorridoACadaPedacoCriado() throws Exception {
        disk.directoryScans = 0;
        int chunks = 3 * (int) SpillChunkStore.CHUNKS_PER_CHECK;
        for (int i = 0; i < chunks; i++) {
            Chunk chunk = store.create(1L);
            store.append(chunk, block(60, i));
            if (i % 2 == 0) {
                store.delete(chunk);
            }
        }
        assertEquals(3, disk.directoryScans);
        assertEquals(onDisk(), store.physicalBytes());
    }

    /** Pedaço que não deu para apagar: segue contado, sem ser esquecido, e sai da conta quando a exclusão passa. */
    @Test
    void pedacoQueNaoFoiApagadoSegueContadoESaiNaTentativaSeguinte() throws Exception {
        Chunk stuck = twoBlocks();
        long bytes = store.physicalBytes();
        Path file = onlyFile();
        // Um diretório com conteúdo no lugar do arquivo: a exclusão falha seja qual for o usuário do teste.
        Files.delete(file);
        Files.createDirectory(file);
        Path child = Files.createFile(file.resolve("child"));
        store.delete(stuck);
        assertEquals(bytes, store.physicalBytes(), "segue contado");
        store.create(1L);
        assertEquals(bytes, store.physicalBytes(), "a nova tentativa também falhou");
        Files.delete(child);
        store.create(1L);
        assertEquals(0L, store.physicalBytes(), "apagado na tentativa seguinte");
        assertFalse(Files.exists(file));
    }

    private Chunk twoBlocks() throws IOException {
        Chunk chunk = store.create(Long.MAX_VALUE);
        store.append(chunk, block(100, 1));
        store.append(chunk, block(100, 2));
        return chunk;
    }

    private static byte[] block(int size, int value) {
        byte[] block = new byte[size];
        Arrays.fill(block, (byte) value);
        return block;
    }

    private void flip(long position) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(onlyFile().toFile(), "rw")) {
            file.seek(position);
            int value = file.read();
            file.seek(position);
            file.write(value ^ 0x10);
        }
    }

    private Path onlyFile() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.reduce((first, second) -> {
                throw new IllegalStateException("mais de um pedaço");
            }).orElseThrow();
        }
    }

    private long onDisk() throws IOException {
        return SpillSizing.REAL_DISK.directoryBytes(dir);
    }

    /** Disco real que conta os descritores e, com {@code failWrites}, falha no meio da gravação. */
    private static final class FaultyDisk implements SpillSizing.Disk {
        volatile boolean failWrites;
        int opened;
        int maxOpen;
        int directoryScans;

        @Override
        public long directoryBytes(Path dir) throws IOException {
            directoryScans++;
            return SpillSizing.REAL_DISK.directoryBytes(dir);
        }

        @Override
        public long usableBytes(Path dir) {
            return Long.MAX_VALUE;
        }

        @Override
        public RandomAccessFile openFile(Path file) throws IOException {
            maxOpen = Math.max(maxOpen, ++opened);
            return new RandomAccessFile(file.toFile(), "rw") {
                @Override
                public void write(byte[] bytes) throws IOException {
                    if (failWrites) {
                        super.write(bytes, 0, bytes.length / 2);
                        throw new IOException("No space left on device");
                    }
                    super.write(bytes);
                }

                @Override
                public void close() throws IOException {
                    opened--;
                    super.close();
                }
            };
        }
    }
}
