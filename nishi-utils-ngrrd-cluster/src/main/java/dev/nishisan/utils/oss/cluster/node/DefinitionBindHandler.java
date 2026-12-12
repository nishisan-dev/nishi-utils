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

import dev.nishisan.utils.ngrid.cluster.transport.Transport;
import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.blob.BlobVolume;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindRequest;
import dev.nishisan.utils.oss.cluster.protocol.DefinitionBindResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.rpc.RequestHandlerSupport;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Atende {@link Commands#ADMIN_DEFINITIONS_BIND} (8.17, §7.3 a §7.5) em qualquer storage node: inicia, consulta e
 * cancela o {@link DefinitionBindJob} deste nó. Um trabalho por nó de cada vez; o último trabalho fica em memória para
 * {@code STATUS} até o próximo {@code START} ou o restart.
 *
 * <p>Com a persistência de definições desligada ({@code ngrrd.definitions.persist=false}), o nó não anuncia
 * {@code definitions.bind} e o {@code START} responde {@code ERROR}; {@code STATUS} e {@code CANCEL} respondem
 * {@code NOT_FOUND}, porque nenhum trabalho pôde ser criado.</p>
 */
public final class DefinitionBindHandler extends RequestHandlerSupport implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(DefinitionBindHandler.class.getName());
    /** Espera pelo fim da thread do trabalho no {@link #close()}. */
    private static final long CLOSE_JOIN_MILLIS = 10_000L;

    private final String nodeId;
    private final SeriesHandleRegistry registry;
    private final Supplier<DefinitionStore> store;
    private final BindingCommitter committer;
    private final BlobVolume volume;
    private final String seriesObjectPrefix;
    private final DefinitionBindJob.LeaderLookup leaderLookup;
    private final ReentrantLock jobLock = new ReentrantLock();
    private final LongAdder bound = new LongAdder();
    private final LongAdder skipped = new LongAdder();
    private final DefinitionBindJob.Counters counters = new DefinitionBindJob.Counters() {
        @Override public void bound() { bound.increment(); }

        @Override public void skipped() { skipped.increment(); }
    };
    // Trabalho corrente ou o último; só sob jobLock.
    private DefinitionBindJob job;
    private Thread jobThread;
    private volatile boolean closed;
    /** Gancho <strong>só para teste</strong>, repassado a cada trabalho novo ({@link DefinitionBindJob}). */
    volatile Runnable beforeConsistencyRecheck;
    /** Gancho <strong>só para teste</strong>, repassado a cada trabalho novo ({@link DefinitionBindJob}). */
    volatile Consumer<String> onConsistencyKey;
    /** Espera do {@link #close()}; só os testes a mudam. */
    volatile long closeJoinMillis = CLOSE_JOIN_MILLIS;

    /**
     * @param store repositório de definições; o fornecedor devolve {@code null} com a persistência desligada
     */
    public DefinitionBindHandler(Transport transport, String nodeId, SeriesHandleRegistry registry,
            Supplier<DefinitionStore> store, BindingCommitter committer, BlobVolume volume, String seriesObjectPrefix,
            DefinitionBindJob.LeaderLookup leaderLookup) {
        super(transport, Set.of(Commands.ADMIN_DEFINITIONS_BIND));
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.store = Objects.requireNonNull(store, "store");
        this.committer = Objects.requireNonNull(committer, "committer");
        this.volume = Objects.requireNonNull(volume, "volume");
        this.seriesObjectPrefix = Objects.requireNonNull(seriesObjectPrefix, "seriesObjectPrefix");
        this.leaderLookup = Objects.requireNonNull(leaderLookup, "leaderLookup");
    }

    @Override
    protected Object handle(String command, Object body, NodeId source) {
        DefinitionBindRequest request = (DefinitionBindRequest) body;
        return switch (request.action()) {
            case START -> start(request);
            case STATUS -> status(request.jobId());
            case CANCEL -> cancel(request.jobId(), request.requestedBy());
        };
    }

    private DefinitionBindResponse start(DefinitionBindRequest request) {
        DefinitionStore definitions = store.get();
        if (definitions == null || !registry.definitionsEnabled()) {
            return DefinitionBindResponse.refused(SeriesStatus.ERROR,
                    "persistência de definições desligada (ngrrd.definitions.persist=false)", null);
        }
        jobLock.lock();
        try {
            if (closed) return DefinitionBindResponse.refused(SeriesStatus.ERROR, "nó encerrando", null);
            if (job != null && job.running()) {
                return DefinitionBindResponse.refused(SeriesStatus.ERROR,
                        "já existe um trabalho de vinculação em curso neste nó", job.jobId());
            }
            List<DefinitionBindJob.Candidate> candidates;
            try {
                candidates = DefinitionBindJob.validate(request, definitions);
            } catch (DefinitionBindJob.InvalidRequestException e) {
                return DefinitionBindResponse.refused(SeriesStatus.ERROR, e.getMessage(), null);
            }
            DefinitionBindJob created = new DefinitionBindJob(UUID.randomUUID().toString(), nodeId, registry,
                    committer, volume, seriesObjectPrefix, leaderLookup, candidates, request, counters);
            created.beforeConsistencyRecheck = beforeConsistencyRecheck;
            created.onConsistencyKey = onConsistencyKey;
            job = created;
            jobThread = Thread.ofPlatform().daemon().name("ngrrd-definition-bind-" + nodeId).start(created::run);
            return created.snapshot();
        } finally {
            jobLock.unlock();
        }
    }

    private DefinitionBindResponse status(String jobId) {
        DefinitionBindJob current = matching(jobId);
        return current == null ? notFound(jobId) : current.snapshot();
    }

    private DefinitionBindResponse cancel(String jobId, String requestedBy) {
        DefinitionBindJob current = matching(jobId);
        if (current == null) return notFound(jobId);
        if (current.running()) {
            current.cancel();
            LOGGER.warning("NGRRD_DEFINITION_BIND_JOB nodeId=" + nodeId + " jobId=" + current.jobId()
                    + " fase=cancel requestedBy=" + requestedBy);
        }
        return current.snapshot();
    }

    /** Trabalho corrente ou o último, se o {@code jobId} for o dele (ou nulo). */
    private DefinitionBindJob matching(String jobId) {
        jobLock.lock();
        try {
            if (job == null || (jobId != null && !jobId.equals(job.jobId()))) return null;
            return job;
        } finally {
            jobLock.unlock();
        }
    }

    private static DefinitionBindResponse notFound(String jobId) {
        return DefinitionBindResponse.refused(SeriesStatus.NOT_FOUND,
                "trabalho de vinculação desconhecido neste nó" + (jobId == null ? "" : ": " + jobId), jobId);
    }

    /**
     * Métricas do nó: {@code definitions.bindJob.running} (1 com um trabalho em curso), {@code .bound} (vínculos
     * gravados) e {@code .skipped} (séries processadas sem vínculo gravado, inclusive as da simulação), acumuladas
     * desde a subida.
     */
    public Map<String, Long> metrics() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        DefinitionBindJob current;
        jobLock.lock();
        try {
            current = job;
        } finally {
            jobLock.unlock();
        }
        metrics.put("definitions.bindJob.running", current != null && current.running() ? 1L : 0L);
        metrics.put("definitions.bindJob.bound", bound.sum());
        metrics.put("definitions.bindJob.skipped", skipped.sum());
        return metrics;
    }

    /**
     * Cancela o trabalho em curso e espera a thread dele por até 10 s; passado o prazo, registra WARNING e segue. A
     * thread é daemon e termina {@code CANCELLED} quando sair de onde está presa. Um {@code START} depois do fechamento
     * responde {@code ERROR}.
     *
     * <p><strong>Não interrompe a thread.</strong> Ela pode estar gravando no journal: numa corrida com o
     * {@link BindingCommitter#close()}, {@link BindingCommitter#submit} faz o último commit na thread de quem chamou.
     * O journal usa um {@link java.nio.channels.FileChannel}, que uma interrupção fecha
     * ({@link java.nio.channels.ClosedByInterruptException}); o journal ficaria em falha fechada e recusaria as
     * gravações de todas as séries até o restart. Conferir a flag antes do {@code submit} não resolve, porque a
     * interrupção pode chegar depois.</p>
     *
     * <p>Resíduo aceito: se o cancelamento cair depois da reconferência de
     * {@link SeriesHandleRegistry#bindColdDefinition} e a thread ficar parada além da espera, o YAML dela ainda pode
     * ser gravado no repositório de definições com o nó já fechado: um arquivo endereçado pelo próprio hash, gravado
     * por troca atômica, sem vínculo e coletável.</p>
     */
    @Override
    public void close() {
        Thread thread;
        jobLock.lock();
        try {
            closed = true;
            if (job != null) job.cancel();
            thread = jobThread;
        } finally {
            jobLock.unlock();
        }
        if (thread == null) return;
        try {
            long waitMillis = closeJoinMillis;
            thread.join(waitMillis);
            if (thread.isAlive()) {
                LOGGER.log(Level.WARNING, "Trabalho de vinculação do nó " + nodeId + " não terminou em " + waitMillis
                        + " ms depois do cancelamento; o fechamento segue e a thread, daemon, não é interrompida");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Espera o fim do trabalho corrente; só para testes. */
    boolean awaitJob(long timeoutMillis) throws InterruptedException {
        Thread thread;
        jobLock.lock();
        try {
            thread = jobThread;
        } finally {
            jobLock.unlock();
        }
        if (thread == null) return true;
        thread.join(timeoutMillis);
        return !thread.isAlive();
    }
}
