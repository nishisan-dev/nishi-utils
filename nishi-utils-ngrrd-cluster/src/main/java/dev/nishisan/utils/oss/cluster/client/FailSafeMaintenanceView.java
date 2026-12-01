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

import dev.nishisan.utils.oss.cluster.catalog.MaintenanceInfo;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Isola uma {@link NodeMaintenanceView}: uma exceção (ou um {@code null}) dela vira "sem manutenção", com log
 * {@code FINE} no máximo uma vez por {@link #LOG_INTERVAL_NANOS}. A manutenção só afeta log e prazo; uma view com
 * defeito não pode derrubar o {@code tickLoop} do dispatcher, escapar do envio nem falhar uma operação do handle.
 */
final class FailSafeMaintenanceView implements NodeMaintenanceView {

    private static final Logger LOGGER = Logger.getLogger(FailSafeMaintenanceView.class.getName());
    /** Intervalo mínimo entre dois logs de falha da view. */
    static final long LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(60);

    private final NodeMaintenanceView delegate;
    /** {@link System#nanoTime()} do último log; {@code 0} = nenhum ainda. */
    private final AtomicLong lastLogNanos = new AtomicLong();

    private FailSafeMaintenanceView(NodeMaintenanceView delegate) {
        this.delegate = delegate;
    }

    /** {@code view} isolada; {@code null} vira {@link NodeMaintenanceView#NONE}. Não reembrulha. */
    static NodeMaintenanceView of(NodeMaintenanceView view) {
        if (view == null || view == NONE || view instanceof FailSafeMaintenanceView) {
            return view == null ? NONE : view;
        }
        return new FailSafeMaintenanceView(view);
    }

    @Override
    public Optional<MaintenanceInfo> maintenance(String nodeId) {
        try {
            return Objects.requireNonNullElse(delegate.maintenance(nodeId), Optional.empty());
        } catch (RuntimeException e) {
            logRateLimited(nodeId, e);
            return Optional.empty();
        }
    }

    private void logRateLimited(String nodeId, RuntimeException failure) {
        long now = System.nanoTime();
        long last = lastLogNanos.get();
        if ((last == 0L || now - last >= LOG_INTERVAL_NANOS) && lastLogNanos.compareAndSet(last, now == 0L ? 1L : now)) {
            LOGGER.log(Level.FINE, failure, () -> "Falha ao consultar a manutenção de " + nodeId
                    + "; tratando como fora de manutenção");
        }
    }
}
