package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/** Leitura e escrita crua dos arquivos com registros {@code [tamanho][CRC32][payload]} do journal e dos cercamentos. */
final class JournalFiles {

    static final String WAL = "series-lifecycle.wal";
    static final String FENCES = CustodyFenceStore.FILE_NAME;
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private JournalFiles() {
    }

    /** Payloads dos registros completos do arquivo, em ordem. */
    static List<String> payloads(Path file) throws IOException {
        List<String> records = new ArrayList<>();
        if (!Files.exists(file)) return records;
        try (var input = new DataInputStream(Files.newInputStream(file))) {
            while (input.available() > 0) {
                int length = input.readInt();
                input.readInt();
                records.add(new String(input.readNBytes(length), StandardCharsets.UTF_8));
            }
        }
        return records;
    }

    /** Registros do arquivo como JSON. */
    static List<JsonNode> records(Path file) throws IOException {
        List<JsonNode> nodes = new ArrayList<>();
        for (String payload : payloads(file)) nodes.add(MAPPER.readTree(payload));
        return nodes;
    }

    /** Acrescenta um registro com CRC válido (simula a escrita de outra versão). */
    static void append(Path file, String payload) throws IOException {
        byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
        CRC32 crc = new CRC32();
        crc.update(bytes);
        ByteBuffer buffer = ByteBuffer.allocate(8 + bytes.length).putInt(bytes.length).putInt((int) crc.getValue())
                .put(bytes);
        try (OutputStream out = Files.newOutputStream(file, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            out.write(buffer.array());
        }
    }

    /** Corrompe um byte do payload do registro {@code index} (0 = primeiro) sem mudar o tamanho. */
    static void corruptRecord(Path file, int index) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        int offset = 0;
        for (int i = 0; i < index; i++) offset += 8 + ByteBuffer.wrap(bytes, offset, 4).getInt();
        bytes[offset + 8] ^= 0x5A;
        Files.write(file, bytes);
    }

    /** Acrescenta uma cauda rasgada (cabeçalho de registro sem o payload inteiro). */
    static void appendTornTail(Path file) throws IOException {
        try (OutputStream out = Files.newOutputStream(file, StandardOpenOption.APPEND)) {
            out.write(ByteBuffer.allocate(10).putInt(64).putInt(0).putShort((short) 1).array());
        }
    }
}
