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

package dev.nishisan.utils.oss.cluster.rpc;

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;

import java.time.Duration;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * {@link ClusterRpc} cujas esperas por outro nó podem ser canceladas no fechamento do componente que as faz, sem que a
 * interrupção alcance uma gravação durável.
 *
 * <p>Interromper uma thread que está (ou vai entrar) num append ou {@code force} fecha o {@code FileChannel} dela para
 * todo o nó. Por isso {@link #cancel()} só interrompe a thread que está dentro de uma chamada <strong>remota</strong>
 * deste objeto, onde ela apenas espera a resposta da rede, e a flag de interrupção é limpa antes de a chamada devolver o
 * controle. Entrada, saída e cancelamento passam pelo mesmo lock: uma interrupção nunca chega depois da saída. A chamada
 * ao próprio nó roda o handler na thread de quem chama, que pode gravar em disco: a que está em curso nunca é
 * interrompida, e a que ainda não começou é recusada como as remotas.</p>
 *
 * <p>Uma interrupção de fora que chegue junto com o cancelamento se perde com a flag que ele limpa: depois de uma falha,
 * quem chama confere o próprio fechamento, não a flag.</p>
 */
public final class CancellableRpc implements ClusterRpc {
    private final ClusterRpc delegate;
    private final ReentrantLock lock = new ReentrantLock();
    /** Threads dentro de uma chamada remota e ainda não interrompidas; só sob o lock. */
    private final Set<Thread> waiting = new HashSet<>();
    private boolean cancelled;

    public CancellableRpc(ClusterRpc delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    /** Acorda as chamadas remotas em curso, que falham, e recusa as seguintes, inclusive ao próprio nó. Idempotente. */
    public void cancel() {
        lock.lock();
        try {
            cancelled = true;
            waiting.forEach(Thread::interrupt);
            waiting.clear();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public <R> R call(NodeId target, String command, Object body, Class<R> responseType) {
        return cancellable(target, command, () -> delegate.call(target, command, body, responseType));
    }

    @Override
    public <R> R call(NodeId target, String command, Object body, Class<R> responseType, Duration timeout) {
        return cancellable(target, command, () -> delegate.call(target, command, body, responseType, timeout));
    }

    private <R> R cancellable(NodeId target, String command, Supplier<R> call) {
        boolean local = target.equals(delegate.localId());
        Thread current = Thread.currentThread();
        lock.lock();
        try {
            if (cancelled) {
                throw new NgrrdClusterException(ErrorCode.CLOSED, command + " para " + target
                        + " cancelado: componente em fechamento");
            }
            if (!local) {
                waiting.add(current);
            }
        } finally {
            lock.unlock();
        }
        if (local) {
            return call.get();
        }
        try {
            return call.get();
        } finally {
            lock.lock();
            try {
                if (!waiting.remove(current)) {
                    Thread.interrupted(); // interrompida por cancel(): a flag não sai daqui
                }
            } finally {
                lock.unlock();
            }
        }
    }

    @Override
    public NodeId localId() {
        return delegate.localId();
    }

    @Override
    public Optional<NodeId> leaderId() {
        return delegate.leaderId();
    }

    @Override
    public boolean isConnected(NodeId target) {
        return delegate.isConnected(target);
    }
}
