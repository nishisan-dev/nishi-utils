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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.stream.Stream;

/**
 * Dimensionamento do teto em disco do spill do cliente (D24, D29, spec 8.16.0, §5.3.4). Só funções puras e a
 * sonda de disco ({@link Disk}); o estado por nó (valores congelados, rate limit do WARN) mora no dispatcher.
 *
 * <ul>
 *   <li><b>Teto efetivo por nó</b> ({@code auto}):
 *       {@code clamp(taxaOfertada × prazo × bytesPorAmostra × 1,25, mín = 1 GiB, máx = 25% do disco)}. Com o
 *       máximo abaixo do mínimo (disco pequeno), vale o máximo. Um valor fixo é respeitado como está.</li>
 *   <li><b>Teto total</b> ({@code auto}): 50% do disco. Um valor fixo é respeitado como está.</li>
 *   <li><b>Disco</b> é o espaço utilizável do filesystem de {@code dataDir} <em>somado</em> ao que os spills já
 *       ocupam, para o teto não encolher à medida que o próprio spill cresce.</li>
 *   <li><b>Admissão</b> ({@link #admits}): o teto vale sobre o uso físico mais o volume vivo (a reserva da
 *       compactação do NQueue, cujo pico chega a ~3× o volume vivo); a gravação de um bloco de {@code b} bytes
 *       só acontece se {@code físico + vivo + 2b ≤ teto}, de modo que nem a compactação seguinte passa do teto. O
 *       vivo conta também o registro do NQueue de cada bloco vivo ({@code NodeSpill.NQUEUE_RECORD_BYTES}), que a
 *       cópia da compactação leva junto.</li>
 * </ul>
 */
final class SpillSizing {

    /** Valor de configuração que pede o teto derivado ({@code auto}). */
    static final long AUTO = 0L;
    /** Piso do teto {@code auto} por nó. */
    static final long MIN_AUTO_NODE_BYTES = 1L << 30;
    /** Fração do disco que limita o teto {@code auto} de um nó. */
    static final double NODE_DISK_FRACTION = 0.25;
    /** Fração do disco do teto {@code auto} total. */
    static final double TOTAL_DISK_FRACTION = 0.50;
    /** Folga sobre a conta {@code taxa × prazo × bytes/amostra}. */
    static final double SAFETY_FACTOR = 1.25;
    /**
     * Bytes por amostra assumidos antes da primeira medição: o pior caso do codec com dicionário (uma amostra por
     * série no bloco, chave de 64 caracteres), para o teto inicial não ser otimista.
     */
    static final double DEFAULT_BYTES_PER_SAMPLE = 120.0;
    /** Peso de cada medição nova na média móvel de bytes por amostra. */
    static final double BYTES_PER_SAMPLE_ALPHA = 0.2;
    /** Intervalo de recálculo do teto e de medição de bytes por amostra sem spill. */
    static final long REFRESH_INTERVAL_MS = 60_000L;
    /** Intervalo mínimo entre dois WARN de cobertura do mesmo nó. */
    static final long UNDERSIZED_WARN_INTERVAL_MS = 10L * 60_000L;

    private SpillSizing() {
    }

    /** Teto efetivo de um nó e o motivo do corte, se houve. */
    record NodeCeiling(long bytes, boolean diskLimited) { }

    /**
     * Teto efetivo de um nó.
     *
     * @param configured     {@link #AUTO} ou um tamanho fixo em bytes
     * @param offeredRate    taxa ofertada do nó, em amostras/s
     * @param coverageTarget prazo que o spill deve cobrir ({@code maintenanceTimeout})
     * @param bytesPerSample bytes por amostra medidos
     * @param diskBytes      disco disponível para spill (ver a nota da classe)
     */
    static NodeCeiling nodeCeiling(long configured, double offeredRate, Duration coverageTarget,
            double bytesPerSample, long diskBytes) {
        if (configured != AUTO) {
            return new NodeCeiling(configured, false);
        }
        double wanted = Math.max(0.0, offeredRate) * coverageTarget.toMillis() / 1000.0
                * Math.max(0.0, bytesPerSample) * SAFETY_FACTOR;
        long max = (long) (Math.max(0L, diskBytes) * NODE_DISK_FRACTION);
        long derived = wanted >= Long.MAX_VALUE / 2.0 ? Long.MAX_VALUE / 2 : (long) Math.ceil(wanted);
        long floored = Math.max(MIN_AUTO_NODE_BYTES, derived);
        if (floored > max) {
            return new NodeCeiling(max, true);
        }
        return new NodeCeiling(floored, false);
    }

    /** Teto da soma dos spills: {@code configured} se fixo, senão 50% de {@code diskBytes}. */
    static long totalCeiling(long configured, long diskBytes) {
        return configured != AUTO ? configured : (long) (Math.max(0L, diskBytes) * TOTAL_DISK_FRACTION);
    }

    /**
     * Cobertura projetada em segundos: {@code (efetivo − spillBytes) / (taxa × bytesPorAmostra)}; infinita com
     * taxa nula e zero com o spill já no teto.
     */
    static double projectedCoverageSeconds(long effectiveBytes, long spillBytes, double offeredRate,
            double bytesPerSample) {
        double perSecond = offeredRate * bytesPerSample;
        if (perSecond <= 0.0) {
            return Double.POSITIVE_INFINITY;
        }
        return Math.max(0L, effectiveBytes - spillBytes) / perSecond;
    }

    /**
     * Motivo do WARN de cobertura ({@code NGRRD_CLIENT_SPILL_UNDERSIZED}), ou {@code null} sem WARN. Com valor fixo,
     * avisa ({@code teto}) que o tamanho configurado não cobre o prazo; com {@code auto}, só quando o disco cortou o
     * teto ({@code disco}): sem o corte, o próprio {@code auto} já cobre o prazo com folga, e uma cobertura menor é
     * só o spill em uso.
     */
    static String undersizedReason(long configured, boolean diskLimited, double coverageSeconds,
            double targetSeconds) {
        if (coverageSeconds >= targetSeconds) {
            return null;
        }
        if (configured != AUTO) {
            return "teto";
        }
        return diskLimited ? "disco" : null;
    }

    /** {@code true} se um bloco de {@code incomingBytes} cabe sob {@code ceiling} pela regra de D29. */
    static boolean admits(long physicalBytes, long liveBytes, long incomingBytes, long ceiling) {
        return physicalBytes + liveBytes + 2 * incomingBytes <= ceiling;
    }

    /** {@code true} se o uso já encerra a admissão no spill ({@code físico + vivo ≥ teto}). */
    static boolean exhausted(long physicalBytes, long liveBytes, long ceiling) {
        return physicalBytes + liveBytes >= ceiling;
    }

    /** Média móvel de bytes por amostra com uma medição nova. */
    static double updateBytesPerSample(double current, long bytes, long samples, boolean seeded) {
        if (samples <= 0) {
            return current;
        }
        double measured = (double) bytes / samples;
        return seeded ? current + BYTES_PER_SAMPLE_ALPHA * (measured - current) : measured;
    }

    /** Sufixo da cópia temporária da compactação do NQueue ({@code data.log.compacting}). */
    static final String COMPACTING_SUFFIX = ".compacting";

    /**
     * Uso de um diretório medido numa só varredura.
     *
     * @param bytes           tamanho físico dos arquivos, inclusive cópias de compactação
     * @param compactingBytes parte de {@code bytes} em cópias de compactação em curso ({@code *.compacting}), vistas
     *                        nessa mesma varredura
     */
    record Usage(long bytes, long compactingBytes) { }

    /** Sonda de disco do spill; substituível nos testes por um filesystem simulado. */
    interface Disk {
        /**
         * Uso físico dos arquivos sob {@code dir} numa só varredura, com a parte em cópias de compactação separada;
         * zerado se o diretório não existir.
         */
        Usage directoryUsage(Path dir) throws IOException;

        /** Espaço utilizável do filesystem de {@code dir}. */
        long usableBytes(Path dir) throws IOException;
    }

    /** Sonda real: soma o tamanho dos arquivos e consulta o {@link java.nio.file.FileStore}. */
    static final Disk REAL_DISK = new Disk() {
        @Override
        public Usage directoryUsage(Path dir) throws IOException {
            if (!Files.exists(dir)) {
                return new Usage(0L, 0L);
            }
            long[] sums = new long[2];
            try (Stream<Path> files = Files.walk(dir)) {
                files.forEach(path -> {
                    long size = sizeQuietly(path);
                    sums[0] += size;
                    if (path.getFileName().toString().endsWith(COMPACTING_SUFFIX)) {
                        sums[1] += size;
                    }
                });
            } catch (UncheckedIOException e) {
                throw e.getCause();
            }
            return new Usage(sums[0], sums[1]);
        }

        @Override
        public long usableBytes(Path dir) throws IOException {
            Path existing = dir;
            while (existing != null && !Files.exists(existing)) {
                existing = existing.getParent();
            }
            if (existing == null) {
                throw new NoSuchFileException(dir.toString());
            }
            return Files.getFileStore(existing).getUsableSpace();
        }
    };

    /** Tamanho de um arquivo; {@code 0} para diretórios e para arquivos que sumiram durante a varredura. */
    private static long sizeQuietly(Path path) {
        try {
            return Files.isRegularFile(path) ? Files.size(path) : 0L;
        } catch (NoSuchFileException e) {
            // A compactação do NQueue troca data.log.compacting por data.log durante a varredura.
            return 0L;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
