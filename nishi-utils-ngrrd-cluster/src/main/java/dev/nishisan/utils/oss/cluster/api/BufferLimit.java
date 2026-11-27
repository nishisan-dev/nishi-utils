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

package dev.nishisan.utils.oss.cluster.api;

import java.util.Objects;

/**
 * Limite do buffer de escrita de cada nó de destino do cliente: em amostras, em bytes (estimados) ou em
 * tempo. O padrão do cliente é {@code Samples(100000)}, que preserva o comportamento anterior à 8.16.0.
 *
 * <p>Configurado por {@link NgrrdClusterConfig.Builder#maxBufferedPerNode(BufferLimit)} ou pela chave YAML
 * {@code client.maxBufferedPerNode} (inteiro = amostras, {@code 256MiB} = bytes, {@code 60s} = tempo).</p>
 */
public sealed interface BufferLimit {

    /** Bytes assumidos por amostra para converter um limite em bytes em amostras (estimativa, não medição). */
    long ESTIMATED_BYTES_PER_SAMPLE = 64L;

    /** Piso, em amostras, da capacidade calculada por um limite {@link Duration}. */
    long MIN_TIME_CAPACITY_SAMPLES = 1_000L;

    /**
     * Capacidade fixa em amostras.
     *
     * @param max número máximo de amostras no buffer de cada nó; deve ser {@code > 0}
     */
    record Samples(long max) implements BufferLimit {
        public Samples {
            if (max <= 0) {
                throw new IllegalArgumentException("maxBufferedPerNode (amostras) deve ser > 0: " + max);
            }
        }
    }

    /**
     * Capacidade em bytes, convertida em amostras por {@link #ESTIMATED_BYTES_PER_SAMPLE}. É uma
     * <strong>estimativa</strong>: o tamanho real de uma amostra em memória varia com o tamanho das chaves.
     *
     * @param max número máximo de bytes estimados no buffer de cada nó; deve ser {@code > 0}
     */
    record Bytes(long max) implements BufferLimit {
        public Bytes {
            if (max <= 0) {
                throw new IllegalArgumentException("maxBufferedPerNode (bytes) deve ser > 0: " + max);
            }
        }
    }

    /**
     * Capacidade por tempo: {@code ceil(taxaOfertada × window)}, com piso de
     * {@link #MIN_TIME_CAPACITY_SAMPLES} amostras. A taxa ofertada é a média móvel (10 s) das tentativas de
     * admissão do nó, e a capacidade fica congelada enquanto o nó está em backoff de transporte ou em
     * manutenção. Não há teto: para paradas longas, prefira a política {@code SPILL}.
     *
     * @param window janela de tempo a cobrir; deve ser {@code > 0}
     */
    record Duration(java.time.Duration window) implements BufferLimit {
        public Duration {
            Objects.requireNonNull(window, "window é obrigatório");
            if (window.isNegative() || window.isZero()) {
                throw new IllegalArgumentException("maxBufferedPerNode (tempo) deve ser > 0: " + window);
            }
        }
    }
}
