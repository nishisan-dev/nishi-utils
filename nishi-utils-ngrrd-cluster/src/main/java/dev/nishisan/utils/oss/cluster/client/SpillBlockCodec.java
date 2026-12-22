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

import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Codec de um bloco do spill do cliente, com dicionário por bloco (D25, spec 8.16.0, §5.3.2):
 *
 * <pre>
 * u16 versão | varint nSeries | nSeries × (utf8 seriesKey | utf8 generationId | varint writerEpoch
 *                                          | varint routeId | varint seqBase)
 *            | varint nDs     | nDs × utf8 dsName
 *            | i64 tsBase     | varint n
 *            | n × (varint seriesIdx | varint dsIdx | varint zigzag(ts − tsBase) | f64 valor
 *                   | varint (seq − seqBase))
 * </pre>
 *
 * <p>A entrada do dicionário é por {@code (série, geração, epoch)}: duas amostras da mesma série com epochs
 * diferentes no mesmo bloco viram duas entradas (D31). A entrada também leva a identidade da rota em memória
 * ({@code routeId}, que distingue duas rotas da mesma série e geração no mesmo spill) e a base das sequências de
 * admissão das amostras dela no bloco; cada amostra guarda o delta da sua sequência sobre essa base, para que uma
 * perda seja atribuída só às sequências perdidas. Cada {@code utf8} é um varint com {@code bytes + 1}
 * seguido dos bytes UTF-8, com {@code 0} para {@code null} (a geração de uma escrita legada pode ser nula).
 * {@code tsBase} é o timestamp da primeira amostra do bloco. Inteiros de tamanho fixo são big-endian.</p>
 *
 * <p>O spill é efêmero (apagado na subida e no {@code close}), então o formato não precisa de
 * compatibilidade entre versões: um bloco com versão diferente de {@link #VERSION} é recusado.</p>
 */
final class SpillBlockCodec {

    /** Versão do formato do bloco. */
    static final int VERSION = 1;

    private SpillBlockCodec() {
    }

    /**
     * Amostra do spill: a escrita, o epoch do escritor gravado na admissão (D31; enquanto o fencing do cliente não
     * existir, sempre {@code 0}), a rota em memória que a admitiu e a sequência de admissão nela (1, 2, 3...).
     */
    record Sample(SeriesWrite write, long writerEpoch, long routeId, long sequence) {
        Sample {
            Objects.requireNonNull(write, "write");
            if (writerEpoch < 0 || routeId < 0 || sequence < 0) {
                throw new IllegalArgumentException("writerEpoch, routeId e sequence devem ser >= 0");
            }
        }
    }

    /** Chave do dicionário de séries: {@code (série, geração, epoch)} da rota {@code routeId}. */
    private record SeriesEntry(String seriesKey, String generationId, long writerEpoch, long routeId) { }

    private static SeriesEntry entryOf(Sample sample) {
        SeriesWrite write = sample.write();
        return new SeriesEntry(write.seriesKey(), write.generationId(), sample.writerEpoch(), sample.routeId());
    }

    /** Bloco decodificado, com o {@code tsBase} gravado nele. */
    record Block(List<Sample> samples, long tsBase) { }

    /** Codifica {@code samples} (não vazio) num bloco, com o timestamp da primeira amostra como base. */
    static byte[] encode(List<Sample> samples) {
        if (samples.isEmpty()) {
            throw new IllegalArgumentException("bloco de spill vazio");
        }
        return encode(samples, samples.get(0).write().tsEpochMs());
    }

    /** Codifica {@code samples} (não vazio) com uma base de timestamp dada e o dicionário na ordem das amostras. */
    static byte[] encode(List<Sample> samples, long tsBase) {
        return encode(samples, tsBase, samples);
    }

    /**
     * Codifica {@code samples} (não vazio, subconjunto de {@code dictionaryOrder}, na mesma ordem) com a base de
     * timestamp e a ordem do dicionário de {@code dictionaryOrder}. A varredura do spill regrava assim o subconjunto mantido de
     * um bloco: com a base e a ordem do dicionário do bloco de origem, cada amostra ocupa no máximo o que ocupava nele
     * (mesmo delta de timestamp; índices de série e de DS menores ou iguais, porque o dicionário do subconjunto é uma
     * subsequência do de origem; delta de sequência menor ou igual), e o bloco só pode crescer pela base de sequência
     * de cada entrada (até 1 byte por entrada mantida). Como cada entrada tem ao menos uma amostra de 12 bytes ou
     * mais (dois índices, delta de timestamp e de sequência de 1 byte cada, e o valor de 8), o regravado fica em no
     * máximo {@code 13/12} do bloco de origem.
     */
    static byte[] encode(List<Sample> samples, long tsBase, List<Sample> dictionaryOrder) {
        if (samples.isEmpty()) {
            throw new IllegalArgumentException("bloco de spill vazio");
        }
        Map<SeriesEntry, Integer> seriesIndex = new HashMap<>();
        List<SeriesEntry> seriesOrder = new ArrayList<>();
        Map<String, Integer> dsIndex = new HashMap<>();
        List<String> dsOrder = new ArrayList<>();
        int[] seriesIdx = new int[samples.size()];
        int[] dsIdx = new int[samples.size()];
        List<Long> seqBase = new ArrayList<>();
        if (dictionaryOrder != samples) {
            // Entradas e DS presentes no subconjunto, na ordem em que aparecem no bloco de origem.
            Set<SeriesEntry> presentSeries = new HashSet<>();
            Set<String> presentDs = new HashSet<>();
            for (Sample sample : samples) {
                presentSeries.add(entryOf(sample));
                presentDs.add(sample.write().dsName());
            }
            for (Sample sample : dictionaryOrder) {
                SeriesEntry entry = entryOf(sample);
                if (presentSeries.contains(entry) && !seriesIndex.containsKey(entry)) {
                    seriesIndex.put(entry, seriesOrder.size());
                    seriesOrder.add(entry);
                    seqBase.add(Long.MAX_VALUE);
                }
                String ds = sample.write().dsName();
                if (presentDs.contains(ds) && !dsIndex.containsKey(ds)) {
                    dsIndex.put(ds, dsOrder.size());
                    dsOrder.add(ds);
                }
            }
        }
        for (int i = 0; i < samples.size(); i++) {
            Sample sample = samples.get(i);
            SeriesWrite write = sample.write();
            SeriesEntry entry = new SeriesEntry(write.seriesKey(), write.generationId(), sample.writerEpoch(),
                    sample.routeId());
            Integer si = seriesIndex.get(entry);
            if (si == null) {
                si = seriesOrder.size();
                seriesIndex.put(entry, si);
                seriesOrder.add(entry);
                seqBase.add(sample.sequence());
            } else if (sample.sequence() < seqBase.get(si)) {
                seqBase.set(si, sample.sequence());
            }
            seriesIdx[i] = si;
            Integer di = dsIndex.get(write.dsName());
            if (di == null) {
                di = dsOrder.size();
                dsIndex.put(write.dsName(), di);
                dsOrder.add(write.dsName());
            }
            dsIdx[i] = di;
        }
        Out out = new Out(64 + samples.size() * 16);
        out.u16(VERSION);
        out.varint(seriesOrder.size());
        for (int i = 0; i < seriesOrder.size(); i++) {
            SeriesEntry entry = seriesOrder.get(i);
            out.utf8(entry.seriesKey());
            out.utf8(entry.generationId());
            out.varint(entry.writerEpoch());
            out.varint(entry.routeId());
            out.varint(seqBase.get(i));
        }
        out.varint(dsOrder.size());
        for (String ds : dsOrder) {
            out.utf8(ds);
        }
        out.i64(tsBase);
        out.varint(samples.size());
        for (int i = 0; i < samples.size(); i++) {
            SeriesWrite write = samples.get(i).write();
            out.varint(seriesIdx[i]);
            out.varint(dsIdx[i]);
            long delta = write.tsEpochMs() - tsBase;
            out.varint((delta << 1) ^ (delta >> 63));
            out.i64(Double.doubleToRawLongBits(write.value()));
            out.varint(samples.get(i).sequence() - seqBase.get(seriesIdx[i]));
        }
        return out.toByteArray();
    }

    /**
     * Decodifica um bloco gravado por {@link #encode}, na ordem original.
     *
     * @throws IllegalArgumentException se o bloco estiver truncado, corrompido ou em outra versão
     */
    static List<Sample> decode(byte[] block) {
        return decodeBlock(block).samples();
    }

    /** Como {@link #decode}, devolvendo também o {@code tsBase} do bloco. */
    static Block decodeBlock(byte[] block) {
        In in = new In(block);
        int version = in.u16();
        if (version != VERSION) {
            throw new IllegalArgumentException("versão de bloco de spill desconhecida: " + version);
        }
        int nSeries = in.count();
        SeriesEntry[] series = new SeriesEntry[nSeries];
        long[] seqBase = new long[nSeries];
        for (int i = 0; i < nSeries; i++) {
            series[i] = new SeriesEntry(in.utf8(), in.utf8(), in.varint(), in.varint());
            seqBase[i] = in.varint();
        }
        int nDs = in.count();
        String[] ds = new String[nDs];
        for (int i = 0; i < nDs; i++) {
            ds[i] = in.utf8();
        }
        long tsBase = in.i64();
        int n = in.count();
        List<Sample> samples = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            int si = in.index(nSeries);
            SeriesEntry entry = series[si];
            String dsName = ds[in.index(nDs)];
            long zigzag = in.varint();
            long ts = tsBase + ((zigzag >>> 1) ^ -(zigzag & 1));
            double value = Double.longBitsToDouble(in.i64());
            long sequence = seqBase[si] + in.varint();
            samples.add(new Sample(new SeriesWrite(entry.seriesKey(), dsName, ts, value, entry.generationId()),
                    entry.writerEpoch(), entry.routeId(), sequence));
        }
        if (in.remaining() != 0) {
            throw new IllegalArgumentException("bloco de spill com " + in.remaining() + " byte(s) sobrando");
        }
        return new Block(samples, tsBase);
    }

    /** Buffer de saída crescente. */
    private static final class Out {
        private byte[] buf;
        private int size;

        Out(int initial) {
            buf = new byte[Math.max(16, initial)];
        }

        private void ensure(int extra) {
            if (size + extra > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(buf.length * 2, size + extra));
            }
        }

        void u16(int value) {
            ensure(2);
            buf[size++] = (byte) (value >>> 8);
            buf[size++] = (byte) value;
        }

        void i64(long value) {
            ensure(8);
            for (int shift = 56; shift >= 0; shift -= 8) {
                buf[size++] = (byte) (value >>> shift);
            }
        }

        void varint(long value) {
            ensure(10);
            long v = value;
            while ((v & ~0x7FL) != 0) {
                buf[size++] = (byte) ((v & 0x7F) | 0x80);
                v >>>= 7;
            }
            buf[size++] = (byte) v;
        }

        void utf8(String value) {
            if (value == null) {
                varint(0);
                return;
            }
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            varint(bytes.length + 1L);
            ensure(bytes.length);
            System.arraycopy(bytes, 0, buf, size, bytes.length);
            size += bytes.length;
        }

        byte[] toByteArray() {
            return Arrays.copyOf(buf, size);
        }
    }

    /** Leitura com checagem de limites; qualquer truncamento vira {@link IllegalArgumentException}. */
    private static final class In {
        private final byte[] buf;
        private int pos;

        In(byte[] buf) {
            this.buf = Objects.requireNonNull(buf, "block");
        }

        int remaining() {
            return buf.length - pos;
        }

        private void need(int n) {
            if (buf.length - pos < n) {
                throw new IllegalArgumentException("bloco de spill truncado");
            }
        }

        int u16() {
            need(2);
            return ((buf[pos++] & 0xFF) << 8) | (buf[pos++] & 0xFF);
        }

        long i64() {
            need(8);
            long value = 0;
            for (int i = 0; i < 8; i++) {
                value = (value << 8) | (buf[pos++] & 0xFFL);
            }
            return value;
        }

        long varint() {
            long value = 0;
            for (int shift = 0; shift < 64; shift += 7) {
                need(1);
                byte b = buf[pos++];
                value |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return value;
                }
            }
            throw new IllegalArgumentException("varint inválido no bloco de spill");
        }

        int count() {
            long value = varint();
            if (value < 0 || value > remaining()) {
                throw new IllegalArgumentException("contagem inválida no bloco de spill: " + value);
            }
            return (int) value;
        }

        int index(int bound) {
            long value = varint();
            if (value < 0 || value >= bound) {
                throw new IllegalArgumentException("índice fora do dicionário do bloco de spill: " + value);
            }
            return (int) value;
        }

        String utf8() {
            long marker = varint();
            if (marker == 0) {
                return null;
            }
            long length = marker - 1;
            if (length < 0 || length > remaining()) {
                throw new IllegalArgumentException("texto truncado no bloco de spill");
            }
            String value = new String(buf, pos, (int) length, StandardCharsets.UTF_8);
            pos += (int) length;
            return value;
        }
    }
}
