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
package dev.nishisan.utils.ngrid.replication;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Mata a thread de uma pista de aplicação pelo único caminho aberto a quem está de fora: um handler de log que lança um
 * {@link Error} quando a pista registra o erro inesperado de uma operação. Só o primeiro registro é afetado.
 */
final class ApplyLaneThreadKiller extends Handler implements AutoCloseable {

    private final Logger logger = Logger.getLogger(TopicApplyLane.class.getName());
    private final List<String> messages = new CopyOnWriteArrayList<>();
    private final AtomicBoolean armed = new AtomicBoolean(true);

    static ApplyLaneThreadKiller attach() {
        ApplyLaneThreadKiller killer = new ApplyLaneThreadKiller();
        killer.logger.addHandler(killer);
        return killer;
    }

    /** Erro de disco que interrompe quem tenta classificá-lo na primeira vez: a tentativa fica sem resultado. */
    static IOException unclassifiable() {
        AtomicBoolean broken = new AtomicBoolean(true);
        return new IOException("disco fora") {
            @Override
            public synchronized Throwable getCause() {
                if (Thread.currentThread().getName().startsWith("ngrid-apply-") && broken.getAndSet(false)) {
                    throw new IllegalStateException("causa ilegível");
                }
                return super.getCause();
            }
        };
    }

    /** Espera a pista do tópico ficar sem thread. */
    void awaitThreadDeath(String topic) throws InterruptedException {
        TopicHoldTestSupport.awaitCondition(() -> logged("NGRID_APPLY_LANE_THREAD_DIED topic=" + topic), 10_000,
                "a thread da pista deve morrer");
    }

    boolean logged(String text) {
        return messages.stream().anyMatch(message -> message.contains(text));
    }

    @Override
    public void publish(LogRecord record) {
        String message = String.valueOf(record.getMessage());
        messages.add(message);
        if (message.startsWith("Unexpected error in the apply lane") && armed.getAndSet(false)) {
            throw new AssertionError("handler de log quebrado pelo teste");
        }
    }

    @Override
    public void flush() {
    }

    @Override
    public void close() {
        logger.removeHandler(this);
    }
}
