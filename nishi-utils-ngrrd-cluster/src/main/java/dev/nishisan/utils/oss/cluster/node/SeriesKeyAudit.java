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

import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.logging.Logger;

/**
 * Detecção (8.16.0, Q2) de chaves de série com barra na borda: começando ou terminando com {@code /}, ou com um
 * segmento vazio ({@code //}). A chave física é {@code {prefix}/{seriesKey}.ngrr}, e essas formas produzem caminhos que
 * o armazenamento pode normalizar de modo diferente. Nesta versão só conta e avisa: o endereçamento não muda, e a
 * recusa fica para a 9.0.
 *
 * <p>Contador {@code seriesKey.slashEdge}; WARN {@code NGRRD_SERIES_KEY_SLASH} no máximo uma vez por minuto, com a
 * última chave vista e o total.</p>
 */
public final class SeriesKeyAudit {

    private static final Logger LOGGER = Logger.getLogger(SeriesKeyAudit.class.getName());
    private static final long LOG_INTERVAL_MS = 60_000L;

    private final Clock clock;
    private final LongAdder slashEdge = new LongAdder();
    private final AtomicLong lastLogMs = new AtomicLong(Long.MIN_VALUE);

    public SeriesKeyAudit(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Motivo da borda com barra ({@code leading}, {@code trailing}, {@code emptySegment}), ou {@code null}. */
    public static String slashEdge(String seriesKey) {
        if (seriesKey == null || seriesKey.isEmpty()) return null;
        if (seriesKey.charAt(0) == '/') return "leading";
        if (seriesKey.charAt(seriesKey.length() - 1) == '/') return "trailing";
        if (seriesKey.contains("//")) return "emptySegment";
        return null;
    }

    /** Confere a chave recebida por {@code command} ({@code OPEN} ou {@code PLACE}); só conta e avisa. */
    public void check(String seriesKey, String command) {
        String reason = slashEdge(seriesKey);
        if (reason == null) return;
        slashEdge.increment();
        long now = clock.millis();
        long last = lastLogMs.get();
        if ((last == Long.MIN_VALUE || now - last >= LOG_INTERVAL_MS) && lastLogMs.compareAndSet(last, now)) {
            LOGGER.warning("NGRRD_SERIES_KEY_SLASH série=" + seriesKey + " comando=" + command + " motivo=" + reason
                    + " total=" + slashEdge.sum() + " ação='a chave continua aceita nesta versão; a 9.0 vai recusá-la'");
        }
    }

    /** Contagem acumulada de {@code seriesKey.slashEdge}. */
    public long count() {
        return slashEdge.sum();
    }

    /** Métrica do nó. */
    public Map<String, Long> metrics() {
        return Map.of("seriesKey.slashEdge", slashEdge.sum());
    }
}
