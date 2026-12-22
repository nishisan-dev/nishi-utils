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

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.logging.Logger;

/**
 * Avisa quando o relatório de status de um nó não é aceito por mais de {@value #STALLED_INTERVALS} intervalos
 * (8.16.0): {@code NGRRD_STATUS_REPORT_STALLED} em {@code WARNING}, com o motivo da última falha, no máximo uma vez a
 * cada 60 s, e {@code NGRRD_STATUS_REPORT_RESUMED} em {@code INFO}, uma vez, quando ele volta a ser aceito. Falhas
 * curtas (eleição, troca de líder, catch-up) não geram aviso.
 *
 * <p>Não é thread-safe: só a thread de publicação do {@link NodeStatusReporter} o usa.</p>
 */
final class StatusReportStallLog {

    private static final Logger LOGGER = Logger.getLogger(StatusReportStallLog.class.getName());
    static final int STALLED_INTERVALS = 3;
    static final Duration LOG_INTERVAL = Duration.ofSeconds(60);

    private final String nodeId;
    private final long stalledAfterNanos;
    private final LongSupplier nanoTime;
    /** Instante do último relatório aceito ou, antes do primeiro, o da criação. */
    private long lastAcceptedNanos;
    private long lastWarningNanos;
    private boolean stalled;
    private boolean everAccepted;

    StatusReportStallLog(String nodeId, Duration interval, LongSupplier nanoTime) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.stalledAfterNanos = interval.multipliedBy(STALLED_INTERVALS).toNanos();
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.lastAcceptedNanos = nanoTime.getAsLong();
    }

    /** Se algum relatório deste processo já foi aceito. */
    boolean everAccepted() {
        return everAccepted;
    }

    void failed(Throwable reason) {
        long now = nanoTime.getAsLong();
        long elapsed = now - lastAcceptedNanos;
        if (elapsed <= stalledAfterNanos || (stalled && now - lastWarningNanos < LOG_INTERVAL.toNanos())) {
            return;
        }
        stalled = true;
        lastWarningNanos = now;
        LOGGER.warning("NGRRD_STATUS_REPORT_STALLED nodeId=" + nodeId + " paradoMs="
                + TimeUnit.NANOSECONDS.toMillis(elapsed) + " registrado=" + everAccepted + " motivo=" + reason);
    }

    void accepted() {
        long now = nanoTime.getAsLong();
        if (stalled) {
            LOGGER.info("NGRRD_STATUS_REPORT_RESUMED nodeId=" + nodeId + " paradoMs="
                    + TimeUnit.NANOSECONDS.toMillis(now - lastAcceptedNanos));
        }
        stalled = false;
        everAccepted = true;
        lastAcceptedNanos = now;
    }
}
