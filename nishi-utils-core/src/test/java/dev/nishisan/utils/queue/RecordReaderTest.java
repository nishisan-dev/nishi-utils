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
package dev.nishisan.utils.queue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Bytes que passam por cabeçalho até certo ponto não viram exceção não verificada nem alocação sem limite. */
class RecordReaderTest {

    private static final int HEADER_LENGTH = 40;

    @TempDir
    Path tempDir;

    @Test
    void campoQuePassaDoCabecalhoERegistroCorrompido() {
        ByteBuffer record = prefix().putLong(0).putLong(0).putInt(60_000);
        assertThrows(RecordReader.CorruptRecordException.class, () -> read(record));
    }

    /** O tamanho lido só é usado para alocar depois de caber na região válida. */
    @Test
    void payloadMaiorQueARegiaoValidaNaoEAlocado() throws Exception {
        assertNull(read(header(Integer.MAX_VALUE)));
    }

    @Test
    void payloadNegativoERegistroCorrompido() {
        assertThrows(RecordReader.CorruptRecordException.class, () -> read(header(-1)));
    }

    private static ByteBuffer prefix() {
        return ByteBuffer.allocate(NQueueRecordMetaData.fixedPrefixSize() + HEADER_LENGTH + 100)
                .putInt(NQueueRecordMetaData.MAGIC).put(NQueueRecordMetaData.VERSION_3).putInt(HEADER_LENGTH);
    }

    /** Sem chave nem cabeçalhos; o nome da classe tem um byte. */
    private static ByteBuffer header(int payloadLength) {
        return prefix().putLong(0).putLong(0).putInt(0).putShort((short) 0).putInt(payloadLength)
                .putShort((short) 1).put((byte) 'x');
    }

    private NQueueReadResult read(ByteBuffer record) throws IOException {
        try (QueueFile file = QueueFile.open(tempDir.resolve("data.log"), QueueFile.READ_WRITE)) {
            file.write(0, record.array(), 0, record.capacity());
            return new RecordReader(new QueueIoProbe()).readRecord(file, 0, record.capacity());
        }
    }
}
