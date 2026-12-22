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

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochAcceptRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochConfig;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochLineage;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPrepareRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochPromiseRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochRegister;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochReply.Outcome;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochResetRequest;
import dev.nishisan.utils.oss.cluster.protocol.WriterEpochSyncRequest;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Algoritmos do líder do registrador de época do escritor (8.16.0, desenho T14 rev. 2.2, §4): perseguição da
 * configuração vigente ({@link #ensureConfig}), Paxos de decreto único por slot ({@link #decide}), alocação de
 * intervalos ({@link #allocate}) e os comandos de membros ({@link #init}, {@link #admit}, {@link #reset},
 * {@link #forget}).
 *
 * <p><b>Não é thread-safe e é determinístico:</b> toda comunicação com os nós passa por {@link Waves} e todo dado
 * externo (catálogo, malha, relógio, aleatório, espera) por {@link Environment}. O {@link WriterEpochAllocator}
 * chama esta classe sob o próprio lock justo; o model check e a simulação a chamam com ondas simuladas.</p>
 *
 * <p><b>Regras do líder:</b> {@code maxSeen} sobe com todo teto lido ou recusado; {@code ballot() =
 * max(maxSeen + 1, now × 1000 + jitter)}; os quóruns contam só respostas {@code usable}/{@code acceptor}; um
 * registro não comprometido só vira configuração por {@code decide} (recuperação Paxos) e o {@code SYNC} no lugar
 * só leva configuração comprometida; o {@code decide} recusa proposta com mais de uma mudança de membro (id
 * adicionado, removido ou reencarnado). O líder só automatiza o que não muda membros: alocar, perseguir a
 * configuração vigente, recuperar um slot {@code >= 2} pendente e reinstalar {@code SYNC} em atrasados.</p>
 *
 * <p><b>UNSUPPORTED × TIMEOUT:</b> uma onda sem maioria vira {@link ErrorCode#UNSUPPORTED_BY_NODE} quando a falta é
 * estável (membro de versão anterior, de outra linhagem, reencarnado, cercado, com falha de gravação, ou sem
 * resposta em {@value #K_MISSES} ondas seguidas), com a ação de saída na mensagem; senão,
 * {@link ErrorCode#TIMEOUT}, que o cliente retenta. O contador de faltas de um nó só zera com resposta útil dele
 * dentro do prazo da onda.</p>
 */
final class WriterEpochLeader {

    private static final Logger LOGGER = Logger.getLogger(WriterEpochLeader.class.getName());

    /** Rodadas por operação antes de desistir com {@link ErrorCode#TIMEOUT}. */
    static final int MAX_ROUNDS = 4;
    /** Slots perseguidos por chamada (e profundidade da recuperação). */
    static final int MAX_CHASE = 6;
    /** Faltas seguidas de um nó que tornam a ausência dele estável. */
    static final int K_MISSES = 3;
    /** Piso de tempo: {@code nowEpochMillis × 1000}. */
    static final long TIME_FLOOR_MULTIPLIER = 1_000L;

    /** Um pedido de uma onda. */
    record Call(String command, Object body) {
    }

    /** Ondas de pedidos aos nós; a de produção é por {@code ClusterRpc}, com prazo por onda. */
    interface Waves {
        /**
         * Manda cada pedido em paralelo e devolve as respostas recebidas dentro do prazo da onda, parando quando
         * {@code enough} aceitar as respostas já recebidas ou quando todas chegarem. Alvo sem resposta (ou com falha
         * de transporte) fica fora do mapa.
         */
        Map<String, WriterEpochReply> send(Map<String, Call> calls, Predicate<Map<String, WriterEpochReply>> enough);

        /**
         * Como {@link #send(Map, Predicate)}, terminando até {@code deadlineNanos} ({@link System#nanoTime()}) quando
         * maior que zero: o prazo total de um comando de admin. A implementação padrão ignora o prazo.
         */
        default Map<String, WriterEpochReply> send(Map<String, Call> calls,
                Predicate<Map<String, WriterEpochReply>> enough, long deadlineNanos) {
            return send(calls, enough);
        }
    }

    /** Dados externos do líder. */
    interface Environment {
        /** Este nó. */
        String self();

        /** Storage nodes registrados em {@code ngrrd.nodes} (réplica local do líder). */
        Set<String> catalogNodes();

        /** Storage nodes ativos na malha. */
        Set<String> meshStorageNodes();

        /** Se o nó está alcançável agora. */
        boolean reachable(String node);

        /** Se o nó anuncia {@code writer.epoch.acquire} (participa do registrador); o próprio líder sempre. */
        boolean supportsRegister(String node);

        /** Se o espelho marca o nó como votante ({@code writerEpochVoterSince}). */
        boolean mirrorVoter(String node);

        /** Se algum nó do catálogo já reportou teto de época maior que zero. */
        boolean mirrorHistory();

        /** Espelho, com melhor esforço: marca {@code voters} e limpa a marca dos demais nós do catálogo. */
        void mirror(Map<String, Long> voters);

        /** Espelho, com melhor esforço: limpa a marca de {@code nodes}. */
        void clearMirror(Collection<String> nodes);

        /**
         * Fecha a gravação assíncrona do espelho, sem esperar nem interromper a que estiver em curso: nenhuma outra
         * começa depois. A implementação padrão não faz nada.
         */
        default void closeMirror() {
        }

        /** Se a réplica local de {@code ngrrd.nodes} já alcançou os peers. */
        boolean caughtUp();

        /** Relógio do piso de tempo. */
        long nowMillis();

        /** <i>Jitter</i> do piso de tempo, em {@code [0, 1000)}. */
        long jitter();

        /** Nonce aleatório de 64 bits, não nulo. */
        long nonce();

        /** <i>Backoff</i> aleatório depois de rodada recusada ({@code 0..requestTimeout/4}). */
        void backoff();

        /**
         * Como {@link #backoff()}, sem passar de {@code deadlineNanos} ({@link System#nanoTime()}) quando maior que
         * zero: o prazo total de um comando de admin. A implementação padrão só pula o backoff com o prazo esgotado.
         */
        default void backoff(long deadlineNanos) {
            if (deadlineNanos > 0L && System.nanoTime() - deadlineNanos >= 0L) {
                return;
            }
            backoff();
        }
    }

    /** Ganchos de teste e de verificação; nenhum faz nada por padrão. */
    interface Hooks {
        /** Depois de uma maioria aceitar {@code [start, end]} e antes de devolver a alocação. */
        default void afterPromiseQuorum(long start, long end, Set<String> acceptedBy) {
        }

        /** Depois da etapa 2 de um {@code init} (configuração do slot 1 escolhida). */
        default void afterInitChosen(WriterEpochConfig config, Map<String, Long> snapshot) {
        }
    }

    static final Hooks NO_HOOKS = new Hooks() {
    };

    /** Registrador sem configuração formada: só o {@code writer-epoch-init} resolve. */
    static final class NotInitializedException extends NgrrdClusterException {
        NotInitializedException(String message) {
            super(ErrorCode.UNSUPPORTED_BY_NODE, message);
        }
    }

    /**
     * Nenhum registrador formado entre os que responderam, mas algum nó lido ficou sem responder: não dá para afirmar
     * que o registrador não foi inicializado (o silencioso pode ser votante). Transitória ({@code TIMEOUT}); o
     * {@code forget} não remove nada diante dela.
     */
    static final class UnknownConfigException extends NgrrdClusterException {
        UnknownConfigException(String message) {
            super(ErrorCode.TIMEOUT, message);
        }
    }

    /** Resultado de {@link #init}. */
    record InitResult(WriterEpochConfig config, Set<String> absent, boolean floorOnly) {
    }

    /** Resultado de {@link #admit}: {@code action} é {@code admitido}, {@code jaMembro} ou {@code sync}. */
    record AdmitResult(String node, WriterEpochConfig config, String action) {
    }

    /** Resultado de {@link #reset}. */
    record ResetResult(List<String> reset) {
    }

    /** Candidato a configuração vigente durante a perseguição. */
    private record Candidate(WriterEpochConfig config, boolean committed) {
        long mv() {
            return config.mv();
        }

        static Candidate of(WriterEpochRegister register) {
            return new Candidate(register.config(), register.committed());
        }
    }

    private static final Comparator<Candidate> CANDIDATE_ORDER = Comparator.comparingLong(Candidate::mv)
            .thenComparing(Candidate::committed).thenComparingLong(c -> c.config().ballot());

    private final Waves waves;
    private final Environment env;
    private final Set<WriterEpochMutation> mutations;
    private Hooks hooks = NO_HOOKS;
    /**
     * Prazo das ondas da operação corrente, salvo o {@code SYNC}, e dos backoffs ({@link System#nanoTime()}); 0 = sem
     * prazo além do de cada onda.
     */
    private long deadlineNanos;
    /**
     * Prazo do {@code SYNC}: o fim do prazo total, com a fatia reservada a ele; depois de um quórum de
     * {@code ACCEPT}, o {@code SYNC} sempre sai, mesmo com {@link #deadlineNanos} vencido.
     */
    private long syncDeadlineNanos;

    private long maxSeen;
    /** Configuração comprometida em cache; {@code null} = refazer o {@link #ensureConfig}. */
    private WriterEpochConfig conf;
    /** {@code cur} da perseguição entre chamadas (rev. 2, F7-3); invalidado na troca de liderança. */
    private Candidate chase;
    private WriterEpochConfig lastMirrored;
    private final Map<String, Integer> misses = new TreeMap<>();
    private final Set<String> pendingAdmit = new TreeSet<>();
    private final Set<String> reincarnationLogged = new TreeSet<>();
    private Set<String> foreign = Set.of();

    private long decides;
    private long cacheInvalidations;
    private long rejectedRounds;
    private long rounds;

    WriterEpochLeader(Waves waves, Environment env, Set<WriterEpochMutation> mutations) {
        this.waves = Objects.requireNonNull(waves, "waves");
        this.env = Objects.requireNonNull(env, "env");
        this.mutations = mutations == null || mutations.isEmpty() ? Set.of() : Set.copyOf(mutations);
    }

    void hooks(Hooks hooks) {
        this.hooks = hooks != null ? hooks : NO_HOOKS;
    }

    /** Prazo total das ondas da operação corrente ({@link System#nanoTime()}); 0 desliga. */
    void deadline(long nanos) {
        deadline(nanos, nanos);
    }

    /**
     * Prazos da operação corrente ({@link System#nanoTime()}; 0 desliga): {@code beforeSync} para as ondas antes do
     * {@code SYNC} e para os backoffs, {@code total} para o {@code SYNC}.
     */
    void deadline(long beforeSync, long total) {
        this.deadlineNanos = beforeSync;
        this.syncDeadlineNanos = total;
    }

    private void backoff() {
        env.backoff(deadlineNanos);
    }

    private boolean mutated(WriterEpochMutation mutation) {
        return mutations.contains(mutation);
    }

    /** Troca de liderança: esquece a configuração em cache, a perseguição, as faltas e os sinais já emitidos. */
    void leadershipChanged() {
        conf = null;
        chase = null;
        lastMirrored = null;
        misses.clear();
        pendingAdmit.clear();
        reincarnationLogged.clear();
        foreign = Set.of();
    }

    /**
     * Estado interno do líder entre operações (sem os contadores de métrica): o model check e a simulação retomam um
     * líder a partir dele.
     */
    record Snapshot(long maxSeen, WriterEpochConfig conf, WriterEpochConfig chaseConfig, boolean chaseCommitted,
            WriterEpochConfig lastMirrored, Map<String, Integer> misses, Set<String> pendingAdmit,
            Set<String> reincarnationLogged, Set<String> foreign) {

        /** Líder recém-criado. */
        static final Snapshot INITIAL = new Snapshot(0L, null, null, false, null, Map.of(), Set.of(), Set.of(),
                Set.of());

        Snapshot {
            misses = Map.copyOf(misses);
            pendingAdmit = Set.copyOf(pendingAdmit);
            reincarnationLogged = Set.copyOf(reincarnationLogged);
            foreign = Set.copyOf(foreign);
        }
    }

    Snapshot snapshot() {
        return new Snapshot(maxSeen, conf, chase != null ? chase.config() : null, chase != null && chase.committed(),
                lastMirrored, new TreeMap<>(misses), new TreeSet<>(pendingAdmit), new TreeSet<>(reincarnationLogged),
                foreign);
    }

    void restore(Snapshot snapshot) {
        maxSeen = snapshot.maxSeen();
        conf = snapshot.conf();
        chase = snapshot.chaseConfig() != null ? new Candidate(snapshot.chaseConfig(), snapshot.chaseCommitted()) : null;
        lastMirrored = snapshot.lastMirrored();
        misses.clear();
        misses.putAll(snapshot.misses());
        pendingAdmit.clear();
        pendingAdmit.addAll(snapshot.pendingAdmit());
        reincarnationLogged.clear();
        reincarnationLogged.addAll(snapshot.reincarnationLogged());
        foreign = snapshot.foreign();
    }

    /** Configuração comprometida em cache, ou {@code null}. */
    WriterEpochConfig cachedConfig() {
        return conf;
    }

    long maxSeen() {
        return maxSeen;
    }

    /** Membros de {@code C_s} vistos com encarnação diferente da listada (pendentes de {@code admit}). */
    List<String> pendingAdmit() {
        return List.copyOf(pendingAdmit);
    }

    /** Nós de linhagem diferente da vigente, vistos na última perseguição. */
    Set<String> foreign() {
        return foreign;
    }

    long decides() {
        return decides;
    }

    long cacheInvalidations() {
        return cacheInvalidations;
    }

    long rejectedRounds() {
        return rejectedRounds;
    }

    long rounds() {
        return rounds;
    }

    // ------------------------------------------------------------------------------------------------ apoio

    private static int majority(int n) {
        return n / 2 + 1;
    }

    private long timeFloor() {
        return Math.multiplyExact(env.nowMillis(), TIME_FLOOR_MULTIPLIER);
    }

    /** {@code max(maxSeen + 1, now × 1000 + jitter)}. */
    private long ballot() {
        return Math.max(Math.addExact(maxSeen, 1L), Math.addExact(timeFloor(), env.jitter()));
    }

    private void seen(Map<String, WriterEpochReply> replies) {
        for (WriterEpochReply reply : replies.values()) {
            if (reply.outcome() != Outcome.FAILED) {
                maxSeen = Math.max(maxSeen, reply.ceiling());
            }
        }
    }

    private void invalidate() {
        if (conf != null) {
            cacheInvalidations++;
        }
        conf = null;
    }

    /** Manda {@code command} aos alvos alcançáveis e de versão compatível; conta as faltas de cada alvo. */
    private Map<String, WriterEpochReply> wave(String command, Collection<String> targets,
            Function<String, Object> body, Predicate<Map<String, WriterEpochReply>> enough) {
        Map<String, Call> calls = new TreeMap<>();
        for (String target : new TreeSet<>(targets)) {
            if (env.supportsRegister(target) && env.reachable(target)) {
                calls.put(target, new Call(command, body.apply(target)));
            } else {
                misses.merge(target, 1, Integer::sum);
            }
        }
        return send(calls, enough);
    }

    private Map<String, WriterEpochReply> send(Map<String, Call> calls,
            Predicate<Map<String, WriterEpochReply>> enough) {
        boolean sync = calls.values().stream().anyMatch(call -> Commands.WRITER_EPOCH_SYNC.equals(call.command()));
        Map<String, WriterEpochReply> replies = calls.isEmpty() ? Map.of()
                : waves.send(calls, enough, sync ? syncDeadlineNanos : deadlineNanos);
        Map<String, WriterEpochReply> sorted = new TreeMap<>();
        for (Map.Entry<String, WriterEpochReply> entry : replies.entrySet()) {
            if (calls.containsKey(entry.getKey()) && entry.getValue() != null) {
                sorted.put(entry.getKey(), entry.getValue());
            }
        }
        // Uma onda que parou porque já bastava não esperou os demais alvos: a falta deles não conta para o K. Só
        // conta quem foi esperado até o prazo (onda sem o bastante) e não respondeu, ou respondeu FAILED.
        boolean stoppedEarly = enough.test(sorted);
        for (String target : calls.keySet()) {
            WriterEpochReply reply = sorted.get(target);
            if (reply != null && reply.outcome() != Outcome.FAILED) {
                misses.remove(target);
            } else if (reply != null || !stoppedEarly) {
                misses.merge(target, 1, Integer::sum);
            }
        }
        seen(sorted);
        return sorted;
    }

    private static Predicate<Map<String, WriterEpochReply>> atLeast(int count, Predicate<WriterEpochReply> counts) {
        return replies -> replies.values().stream().filter(counts).count() >= count;
    }

    private static final Predicate<Map<String, WriterEpochReply>> ALL = replies -> false;

    private static long count(Map<String, WriterEpochReply> replies, Outcome outcome) {
        return replies.values().stream().filter(reply -> reply.outcome() == outcome).count();
    }

    private static List<String> nodesWith(Map<String, WriterEpochReply> replies, Outcome outcome) {
        return replies.entrySet().stream().filter(e -> e.getValue().outcome() == outcome).map(Map.Entry::getKey)
                .toList();
    }

    /** Mudanças de membro entre {@code prior} e {@code proposal}: ids adicionados, removidos e reencarnados. */
    static int changes(Map<String, Long> prior, Map<String, Long> proposal) {
        Set<String> all = new TreeSet<>(prior.keySet());
        all.addAll(proposal.keySet());
        int changes = 0;
        for (String node : all) {
            if (!Objects.equals(prior.get(node), proposal.get(node))) {
                changes++;
            }
        }
        return changes;
    }

    /**
     * Espelho da configuração em {@code ngrrd.nodes}, com melhor esforço. Reafirmado a cada decisão e a cada
     * alocação, não só na troca de configuração: um status gravado fora do lock do nó (o reporter no caminho da 8.15,
     * enquanto a réplica dele ainda não vê o {@code node.statusReport} do líder) pode apagar a marca, e ela precisa
     * voltar sozinha. O ambiente só grava onde a marca diverge, então reafirmar é barato.
     */
    private void mirror(WriterEpochConfig config) {
        lastMirrored = config;
        env.mirror(config.voters());
    }

    /** Registra membros reencarnados vistos em {@code replies} e tira de pendentes os que já conferem. */
    private void noteMembers(Map<String, WriterEpochReply> replies, WriterEpochConfig config) {
        pendingAdmit.retainAll(config.voters().keySet());
        for (Map.Entry<String, WriterEpochReply> entry : replies.entrySet()) {
            String node = entry.getKey();
            WriterEpochRegister register = entry.getValue().register();
            Long listed = config.voters().get(node);
            if (register == null || listed == null) {
                continue;
            }
            if (register.incarnation() == listed) {
                pendingAdmit.remove(node);
            } else if (pendingAdmit.add(node) && reincarnationLogged.add(node)) {
                LOGGER.info("NGRRD_WRITER_EPOCH_MEMBER_REINCARNATED node=" + node + " mv=" + config.mv()
                        + " acao=\"writer-epoch-admit " + node + "\"");
            }
        }
    }

    /**
     * Classifica uma onda sem maioria entre {@code targets} (maioria {@code need}): {@code UNSUPPORTED_BY_NODE} se
     * as faltas estáveis já impedem a maioria, com a ação de cada uma; senão {@code TIMEOUT}. Um membro sem resposta
     * em {@value #K_MISSES} ondas só recebe a sugestão de {@code forget-node} enquanto a maioria ainda é possível sem
     * ele: o forget decide com a maioria de {@code C_s} e, sem ela, a saída é subir o nó ({@link #silentExit}).
     */
    private NgrrdClusterException classify(String what, Collection<String> targets, int need,
            Map<String, WriterEpochReply> replies, Map<String, Long> listed, WriterEpochLineage lin) {
        // Motivo de cada falta estável, por nó (na ordem dos nós).
        Map<String, String> stable = new TreeMap<>();
        // Faltas estáveis por silêncio (K ondas sem resposta): a ação delas depende de a maioria ainda ser possível.
        List<String> silent = new ArrayList<>();
        List<String> transientMisses = new ArrayList<>();
        // Membros listados que só voltam com reset: cercados por outro init ou reencarnados (com o motivo).
        List<String> stuck = new ArrayList<>();
        List<String> stuckReasons = new ArrayList<>();
        for (String node : new TreeSet<>(targets)) {
            WriterEpochReply reply = replies.get(node);
            int missed = misses.getOrDefault(node, 0);
            if (!env.supportsRegister(node)) {
                stable.put(node, node + ": versão anterior (atualize o nó para a 8.16)");
            } else if (reply == null) {
                if (missed >= K_MISSES) {
                    silent.add(node);
                    stable.put(node, node + ": sem resposta em " + missed + " ondas seguidas");
                } else {
                    transientMisses.add(node);
                }
            } else {
                WriterEpochRegister register = reply.register();
                Long expected = listed != null ? listed.get(node) : null;
                switch (reply.outcome()) {
                    case FAILED -> stable.put(node, node + ": falha de gravação do writer-epoch.state (reinicie o nó)");
                    case FOREIGN -> stable.put(node, node + ": registrador de outra linhagem (rode writer-epoch-reset"
                            + " --expect " + node + " e writer-epoch-admit " + node + ")");
                    case FENCED -> {
                        stable.put(node, node + ": cercado por outro init (rode writer-epoch-reset --expect " + node
                                + " e writer-epoch-admit " + node + ")");
                        if (expected != null) {
                            stuck.add(node);
                            stuckReasons.add(node + ": cercado por outro init");
                        }
                    }
                    case NOT_MEMBER, STALE -> {
                        if (register != null && expected != null && register.incarnation() != expected) {
                            stable.put(node, node + ": encarnação nova (" + reincarnationExit(node, listed) + ")");
                            stuck.add(node);
                            stuckReasons.add(node + ": encarnação nova");
                        } else if (register != null && expected != null && fencedByOther(register, lin)) {
                            stable.put(node, node + ": cercado por outro init (rode writer-epoch-reset --expect " + node
                                    + " e writer-epoch-admit " + node + ")");
                            stuck.add(node);
                            stuckReasons.add(node + ": cercado por outro init");
                        } else {
                            transientMisses.add(node + "(" + reply.outcome() + ")");
                        }
                    }
                    // Resposta útil: conta para a maioria e não é falta.
                    case ACCEPTED, PROMISED, OK -> {
                    }
                    default -> transientMisses.add(node + "(" + reply.outcome() + ")");
                }
            }
        }
        boolean impossible = targets.size() - stable.size() < need;
        for (String node : silent) {
            // forget-node X decide com a maioria de C_s: só é saída enquanto essa maioria existe sem X.
            stable.merge(node, impossible ? " (suba o nó)" : " (suba o nó ou rode forget-node " + node + ")",
                    String::concat);
        }
        if (impossible && listed != null && !stuck.isEmpty()
                && listed.size() - stuck.size() < majority(listed.size())) {
            // Os outros membros não formam maioria sem os que só voltam com reset: admit e forget precisam deles.
            return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, what + " sem maioria possível: "
                    + structuralExit(listed, stuck) + " (" + String.join("; ", stuckReasons) + ")");
        }
        if (impossible) {
            return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, what + " sem maioria possível (maioria "
                    + need + " de " + targets.size() + "): " + String.join("; ", stable.values())
                    + (transientMisses.isEmpty() ? "" : "; sem resposta útil agora: " + transientMisses)
                    + (silent.isEmpty() ? "" : "; " + silentExit(listed != null ? listed.keySet() : targets, silent)));
        }
        return new NgrrdClusterException(ErrorCode.TIMEOUT, what + " sem maioria nesta onda (maioria " + need + " de "
                + targets.size() + "); sem resposta útil: " + transientMisses
                + (stable.isEmpty() ? "" : "; fora: " + String.join("; ", stable.values())) + "; tente de novo");
    }

    /**
     * Saída quando a maioria de {@code members} é impossível e {@code silent} (membros sem resposta em
     * {@value #K_MISSES} ondas) estão entre as faltas: {@code forget-node} e {@code writer-epoch-admit} decidem com a
     * maioria de {@code C_s} e não andam sem eles, então a saída é subi-los. Se estão parados para sempre (O1), o
     * procedimento de perda de maioria do desenho (§4.5 F6, §4.4 G5 e §4.6): {@code reset} dos vivos e {@code init}
     * com os parados em {@code --absent}; quem fica em {@code --absent} só volta por {@code reset} dele e
     * {@code admit}.
     */
    static String silentExit(Collection<String> members, Collection<String> silent) {
        String down = String.join(",", new TreeSet<>(silent));
        Set<String> alive = new TreeSet<>(members);
        alive.removeAll(silent);
        String expect = alive.isEmpty() ? "<nós vivos>" : String.join(",", alive);
        return "saída: suba " + down + " (forget-node e writer-epoch-admit decidem com a maioria da configuração e"
                + " não andam sem " + (silent.size() == 1 ? "ele" : "eles") + "); só se " + down + " não "
                + (silent.size() == 1 ? "voltar" : "voltarem") + " nunca mais: rode writer-epoch-reset --expect "
                + expect + " e writer-epoch-init --expect " + expect + " --absent " + down + " (quem fica em --absent"
                + " só volta com writer-epoch-reset --expect <nó> e writer-epoch-admit <nó>)";
    }

    /**
     * Saída para um membro reencarnado: {@code writer-epoch-admit} dele, salvo quando os outros membros não formam
     * maioria sem ele (único votante, ou configuração de dois) — a reencarnação e o forget precisam de uma maioria de
     * {@code C_s} sem ele, e a saída é {@code reset} de todos mais {@code init}.
     */
    private static String reincarnationExit(String node, Map<String, Long> listed) {
        if (listed != null && listed.containsKey(node) && listed.size() - 1 < majority(listed.size())) {
            return structuralExit(listed, List.of(node));
        }
        return "rode writer-epoch-admit " + node;
    }

    /**
     * Saída quando a configuração {@code listed} só tem maioria com {@code stuck}, membros que só voltam com reset
     * (cercados por outro init ou reencarnados): {@code writer-epoch-admit} e {@code forget-node} decidem com uma
     * maioria de {@code C_s} sem eles, então a única saída é {@code reset} de todos mais {@code init}.
     */
    static String structuralExit(Map<String, Long> listed, Collection<String> stuck) {
        String all = String.join(",", new TreeSet<>(listed.keySet()));
        String who = listed.size() == 1 ? "único votante " + stuck + " precisa de reset"
                : "a configuração " + new TreeSet<>(listed.keySet()) + " só tem maioria com " + new TreeSet<>(stuck)
                        + ", que só volta(m) com reset";
        return who + ", e não há saída por admit nem por forget: rode writer-epoch-reset --expect " + all
                + " e writer-epoch-init --expect " + all;
    }

    /** Nó em {@code mv = 0} cercado por um init de outra linhagem que não {@code lin}. */
    private static boolean fencedByOther(WriterEpochRegister g, WriterEpochLineage lin) {
        return g.mv() == 0 && !g.fenceLineage().none() && (lin == null || !g.fenceLineage().equals(lin));
    }

    // ------------------------------------------------------------------------------------------------ §4.1

    /**
     * Configuração comprometida vigente (§4.1, {@code ensureConfig}): lê os nós do catálogo, da malha e os
     * votantes conhecidos, escolhe a linhagem de maior ballot com configuração comprometida (ou {@code mv >= 2}),
     * recupera um slot pendente por {@link #decide} e persegue {@code NEWER} até {@value #MAX_CHASE} slots.
     *
     * @throws NotInitializedException sem nenhuma linhagem formada
     * @throws NgrrdClusterException   {@code UNSUPPORTED_BY_NODE} com duas linhagens de mesmo ballot;
     *                                 {@code TIMEOUT} na perseguição ou com {@code ngrrd.nodes} sincronizando
     */
    WriterEpochConfig ensureConfig() {
        if (!env.caughtUp()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                    "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
        }
        if (conf != null) {
            return conf;
        }
        Set<String> seeds = new TreeSet<>(env.catalogNodes());
        seeds.addAll(env.meshStorageNodes());
        seeds.add(env.self());
        if (chase != null) {
            seeds.addAll(chase.config().voters().keySet());
        }
        Map<String, WriterEpochReply> read = new TreeMap<>(wave(Commands.WRITER_EPOCH_READ, seeds,
                node -> WriterEpochReadRequest.ANY, ALL));
        Set<String> extra = new TreeSet<>();
        for (WriterEpochReply reply : read.values()) {
            if (reply.register() != null) {
                extra.addAll(reply.register().voters().keySet());
            }
        }
        extra.removeAll(seeds);
        if (!extra.isEmpty()) {
            read.putAll(wave(Commands.WRITER_EPOCH_READ, extra, node -> WriterEpochReadRequest.ANY, ALL));
        }
        Map<String, WriterEpochRegister> registers = new TreeMap<>();
        read.forEach((node, reply) -> {
            if (reply.register() != null && reply.outcome() != Outcome.FAILED) {
                registers.put(node, reply.register());
            }
        });
        List<WriterEpochRegister> formed = registers.values().stream()
                .filter(g -> g.mv() >= 2 || (g.mv() == 1 && g.committed())).toList();
        Set<String> silent = new TreeSet<>(seeds);
        silent.addAll(extra);
        silent.removeIf(node -> registers.containsKey(node) || !env.supportsRegister(node));
        if (formed.isEmpty() && !silent.isEmpty()) {
            // Silêncio não é ausência: um nó sem resposta pode ser votante de uma configuração formada.
            throw new UnknownConfigException("nenhum registrador de época formado entre os que responderam, mas sem"
                    + " resposta de " + silent + ": não dá para saber se o registrador foi inicializado; suba-os e"
                    + " tente de novo (se o registrador nunca foi inicializado e " + silent + " estão parados para"
                    + " sempre, rode writer-epoch-init --expect <nós vivos> --absent " + String.join(",", silent)
                    + ")");
        }
        if (formed.isEmpty()) {
            List<String> pending = registers.entrySet().stream().filter(e -> e.getValue().mv() >= 1)
                    .map(Map.Entry::getKey).toList();
            throw new NotInitializedException(pending.isEmpty()
                    ? "registrador de época não inicializado; rode writer-epoch-init --expect <storage nodes>"
                    : "registrador de época não inicializado (init anterior incompleto em " + pending
                            + "); rode writer-epoch-reset --expect " + String.join(",", pending)
                            + " e depois writer-epoch-init");
        }
        long top = formed.stream().mapToLong(g -> g.lineage().ballot()).max().orElseThrow();
        Set<WriterEpochLineage> tied = formed.stream().map(WriterEpochRegister::lineage)
                .filter(l -> l.ballot() == top).collect(Collectors.toCollection(
                        () -> new TreeSet<>(Comparator.comparingLong(WriterEpochLineage::nonce))));
        if (tied.size() > 1) {
            Map<WriterEpochLineage, List<String>> byLineage = new LinkedHashMap<>();
            registers.forEach((node, g) -> {
                if (tied.contains(g.lineage())) {
                    byLineage.computeIfAbsent(g.lineage(), l -> new ArrayList<>()).add(node);
                }
            });
            LOGGER.severe("NGRRD_WRITER_EPOCH_LINEAGE_TIE ballot=" + top + " linhagens=" + byLineage
                    + " — O1 violada (formações disjuntas com relógio parado)");
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "duas linhagens com o mesmo ballot: "
                    + byLineage + "; O1 violada; rode writer-epoch-reset --expect <todos os storage nodes> e"
                    + " writer-epoch-init");
        }
        WriterEpochLineage lin = tied.iterator().next();
        Set<String> foreignNow = registers.entrySet().stream()
                .filter(e -> e.getValue().mv() >= 1 && !e.getValue().lineage().equals(lin))
                .map(Map.Entry::getKey).collect(Collectors.toCollection(TreeSet::new));
        if (!foreignNow.isEmpty() && !foreignNow.equals(foreign)) {
            LOGGER.warning("NGRRD_WRITER_EPOCH_FOREIGN linhagem=" + lin + " outros=" + foreignNow
                    + " acao=\"writer-epoch-reset --expect " + String.join(",", foreignNow) + "\"");
        }
        foreign = Set.copyOf(foreignNow);
        Candidate best = formed.stream().filter(g -> g.lineage().equals(lin)).map(Candidate::of)
                .max(CANDIDATE_ORDER).orElseThrow();
        if (chase != null && chase.config().lineage().equals(lin) && CANDIDATE_ORDER.compare(chase, best) > 0) {
            best = chase;
        }
        for (int step = 0; step < MAX_CHASE; step++) {
            if (!best.committed()) {
                WriterEpochConfig pending = best.config();
                best = new Candidate(decide(lin, pending.mv(), pending.priorVoters(), pending.voters(), 0), true);
            }
            chase = best;
            WriterEpochConfig current = best.config();
            Map<String, WriterEpochReply> replies = wave(Commands.WRITER_EPOCH_READ, current.voters().keySet(),
                    node -> new WriterEpochReadRequest(lin, current.mv()),
                    atLeast(current.majority(), reply -> reply.outcome() == Outcome.OK && reply.register() != null
                            && reply.register().committed() && reply.register().mv() == current.mv()));
            Candidate newer = replies.values().stream()
                    .filter(reply -> reply.outcome() == Outcome.NEWER && reply.register() != null
                            && reply.register().lineage().equals(lin))
                    .map(reply -> Candidate.of(reply.register())).max(CANDIDATE_ORDER).orElse(null);
            if (newer != null) {
                best = newer;
                continue;
            }
            conf = current;
            mirror(current);
            noteMembers(replies, current);
            return current;
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "configuração do registrador de época ainda em"
                + " perseguição depois de " + MAX_CHASE + " slots; tente de novo");
    }

    /**
     * Paxos de decreto único no slot {@code s} da linhagem {@code lin} (§4.1, {@code decide}): aceitadores
     * {@code prior} ({@code C_{s−1}} comprometida), maioria de {@code prior}. Re-propõe o valor aceito de maior
     * ballot, se houver; senão {@code proposal}. Depois da escolha, instala com {@code SYNC} e exige a maioria do
     * valor escolhido.
     *
     * @return a configuração comprometida resultante, que pode ser outra (valor recuperado ou slot posterior já
     *         escolhido): quem chama reavalia
     */
    WriterEpochConfig decide(WriterEpochLineage lin, long slot, Map<String, Long> prior, Map<String, Long> proposal,
            int depth) {
        return decide(lin, slot, prior, proposal, depth, null);
    }

    /**
     * Como {@link #decide(WriterEpochLineage, long, Map, Map, int)}, observando o nó {@code admitted} do
     * {@code writer-epoch-admit} (só observação; nenhuma regra de nó nem de ballot muda):
     * <ul>
     *   <li>entre o quórum de {@code PREPARE} e o {@code ACCEPT}, relê {@code admitted} e recusa antes do
     *       {@code ACCEPT} (nada aceito, {@code C_s} intacta) se ele foi cercado por outro {@code init} ou trocou de
     *       encarnação depois da pré-checagem;</li>
     *   <li>depois do {@code SYNC}, se {@code admitted} respondeu {@code FENCED} (cercado entre a releitura e o
     *       {@code SYNC}), recusa com a saída exata: com {@code C_s} de um membro, a configuração escolhida
     *       {@code {A, admitted}} só tem maioria com ele, e a saída é {@code reset} dos dois mais {@code init}; com
     *       mais membros, a configuração vale sem ele, e a saída é {@code reset} dele mais {@code admit}.</li>
     * </ul>
     */
    WriterEpochConfig decide(WriterEpochLineage lin, long slot, Map<String, Long> prior, Map<String, Long> proposal,
            int depth, String admitted) {
        if (depth > MAX_CHASE) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "recuperação de slots do registrador de época além de "
                    + MAX_CHASE + " níveis; tente de novo");
        }
        if (!mutated(WriterEpochMutation.MULTI_CHANGE) && changes(prior, proposal) > 1) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "uma mudança de membro por slot: a proposta"
                    + " para o slot " + slot + " difere de C_" + (slot - 1) + " em " + changes(prior, proposal)
                    + " membros (atual " + prior.keySet() + ", proposta " + proposal.keySet() + "); faça uma mudança"
                    + " por vez: writer-epoch-admit <nó> ou forget-node <nó>, um nó por comando");
        }
        int q = majority(prior.size());
        for (int round = 1; round <= MAX_ROUNDS; round++) {
            long b = ballot();
            Map<String, WriterEpochReply> promised = wave(Commands.WRITER_EPOCH_PREPARE, prior.keySet(),
                    node -> new WriterEpochPrepareRequest(lin, slot, b, 0L),
                    atLeast(q, reply -> reply.outcome() == Outcome.PROMISED));
            WriterEpochConfig ahead = newerOutcome(lin, slot, promised, depth);
            if (ahead != null) {
                return ahead;
            }
            if (count(promised, Outcome.PROMISED) < q) {
                if (count(promised, Outcome.REJECTED) > 0) {
                    rejectedRounds++;
                    backoff();
                    continue;
                }
                throw classify("PREPARE do slot " + slot, prior.keySet(), q, promised, prior, lin);
            }
            Map<String, Long> value = promised.values().stream()
                    .filter(reply -> reply.outcome() == Outcome.PROMISED && reply.register().mv() == slot
                            && reply.register().lineage().equals(lin) && !reply.register().committed())
                    .map(WriterEpochReply::register).max(Comparator.comparingLong(WriterEpochRegister::ballot))
                    .map(WriterEpochRegister::voters).orElse(proposal);
            if (admitted != null && value.equals(proposal) && !mutated(WriterEpochMutation.ADMIT_NO_PRECHECK)) {
                observeAdmitted(lin, slot, admitted, proposal.get(admitted));
            }
            WriterEpochConfig cfg = new WriterEpochConfig(lin, slot, b, value, prior);
            Map<String, WriterEpochReply> accepted = wave(Commands.WRITER_EPOCH_ACCEPT, prior.keySet(),
                    node -> new WriterEpochAcceptRequest(slot, b, cfg),
                    atLeast(q, reply -> reply.outcome() == Outcome.ACCEPTED));
            ahead = newerOutcome(lin, slot, accepted, depth);
            if (ahead != null) {
                return ahead;
            }
            if (count(accepted, Outcome.ACCEPTED) < q) {
                if (count(accepted, Outcome.REJECTED) > 0) {
                    rejectedRounds++;
                    backoff();
                    continue;
                }
                throw classify("ACCEPT do slot " + slot, prior.keySet(), q, accepted, prior, lin);
            }
            Map<String, WriterEpochReply> synced = wave(Commands.WRITER_EPOCH_SYNC, cfg.voters().keySet(),
                    node -> new WriterEpochSyncRequest(cfg, b), ALL);
            maxSeen = Math.max(maxSeen, b);
            decides++;
            long ok = count(synced, Outcome.OK);
            WriterEpochReply admittedSync = admitted != null ? synced.get(admitted) : null;
            boolean admittedFenced = admittedSync != null && admittedSync.outcome() == Outcome.FENCED;
            if (admittedFenced && cfg.voters().size() - 1 < cfg.majority()) {
                // Resíduo da M-4: C_s de um membro; {A, admitted} só tem maioria com o nó cercado.
                invalidate();
                String all = String.join(",", cfg.voters().keySet());
                LOGGER.warning("NGRRD_WRITER_EPOCH_ADMIT_FENCED node=" + admitted + " linhagem=" + lin + " mv=" + slot
                        + " votantes=" + cfg.voters().keySet() + " cerca=" + admittedSync.register().fenceLineage()
                        + " acao=\"writer-epoch-reset --expect " + all + "; writer-epoch-init --expect " + all + "\"");
                throw refused("configuração " + cfg.voters().keySet() + " escolhida no slot " + slot + ", mas "
                        + admitted + " foi cercado por outro init antes do SYNC (cerca "
                        + admittedSync.register().fenceLineage() + "): "
                        + structuralExit(cfg.voters(), List.of(admitted)));
            }
            if (ok < cfg.majority()) {
                invalidate();
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "configuração do slot " + slot + " escolhida, mas"
                        + " o SYNC chegou a " + ok + " de " + cfg.voters().size() + " (maioria " + cfg.majority()
                        + "); a próxima operação completa a instalação");
            }
            conf = cfg;
            chase = new Candidate(cfg, true);
            mirror(cfg);
            noteMembers(synced, cfg);
            LOGGER.info("NGRRD_WRITER_EPOCH_CONFIG linhagem=" + lin + " mv=" + slot + " ballot=" + b + " votantes="
                    + cfg.voters().keySet());
            if (admittedFenced) {
                LOGGER.warning("NGRRD_WRITER_EPOCH_ADMIT_FENCED node=" + admitted + " linhagem=" + lin + " mv=" + slot
                        + " votantes=" + cfg.voters().keySet() + " acao=\"writer-epoch-reset --expect " + admitted
                        + "; writer-epoch-admit " + admitted + "\"");
                throw refused("configuração " + cfg.voters().keySet() + " escolhida no slot " + slot + " e instalada"
                        + " na maioria, mas " + admitted + " foi cercado por outro init antes do SYNC; rode"
                        + " writer-epoch-reset --expect " + admitted + " e writer-epoch-admit " + admitted);
            }
            return cfg;
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "decisão do slot " + slot + " recusada em " + MAX_ROUNDS
                + " rodadas seguidas (disputa com outro líder); maxSeen=" + maxSeen + "; tente de novo");
    }

    /**
     * Releitura de {@code node} no {@code decide} do admit, entre o quórum de {@code PREPARE} e o {@code ACCEPT}: só
     * observa (um {@code READ}, que não muda o nó) e recusa antes do {@code ACCEPT} se {@code node} foi cercado por
     * outro {@code init} ou trocou de encarnação depois da pré-checagem. Sem resposta, segue (a observação não decide).
     */
    private void observeAdmitted(WriterEpochLineage lin, long slot, String node, Long incarnation) {
        WriterEpochReply reply = wave(Commands.WRITER_EPOCH_READ, List.of(node),
                n -> new WriterEpochReadRequest(lin, slot - 1), ALL).get(node);
        WriterEpochRegister g = reply != null ? reply.register() : null;
        if (g == null) {
            return;
        }
        if (g.mv() == 0 && !g.fenceLineage().none() && !g.fenceLineage().equals(lin)) {
            throw refused(node + " foi cercado por outro init (" + g.fenceLineage() + ") durante o admit, antes do"
                    + " ACCEPT; nada foi aceito e a configuração não mudou: rode writer-epoch-reset --expect " + node
                    + " e repita writer-epoch-admit " + node);
        }
        if (incarnation != null && g.incarnation() != incarnation) {
            throw refused(node + " trocou de encarnação durante o admit, antes do ACCEPT; nada foi aceito:"
                    + " repita writer-epoch-admit " + node);
        }
    }

    /** {@code NEWER} numa onda do {@code decide}: valor já escolhido (adota) ou slot posterior pendente (recupera). */
    private WriterEpochConfig newerOutcome(WriterEpochLineage lin, long slot, Map<String, WriterEpochReply> replies,
            int depth) {
        WriterEpochRegister committed = null;
        WriterEpochRegister pending = null;
        for (WriterEpochReply reply : replies.values()) {
            WriterEpochRegister g = reply.register();
            if (reply.outcome() != Outcome.NEWER || g == null || !g.lineage().equals(lin)) {
                continue;
            }
            if (g.committed() && g.mv() >= slot) {
                if (committed == null || g.mv() > committed.mv()) {
                    committed = g;
                }
            } else if (!g.committed() && g.mv() > slot) {
                if (pending == null || g.mv() > pending.mv()) {
                    pending = g;
                }
            }
        }
        if (committed != null) {
            WriterEpochConfig adopted = committed.config();
            conf = adopted;
            chase = new Candidate(adopted, true);
            return adopted;
        }
        if (pending != null) {
            return decide(lin, pending.mv(), pending.priorVoters(), pending.voters(), depth + 1);
        }
        return null;
    }

    /**
     * Reserva {@code k} épocas consecutivas por maioria de {@code C_s} (§4.1, {@code allocate}) e devolve a
     * primeira. {@code NEWER} comprometido é adotado; {@code NEWER} pendente passa por {@link #decide}; membro
     * atrasado com a mesma encarnação recebe {@code SYNC} no lugar. O cache é refeito uma vez na chamada diante de
     * {@code FOREIGN} de linhagem de ballot maior ou de onda sem nenhuma resposta utilizável.
     */
    long allocate(int k) {
        if (k < 1) {
            throw new IllegalArgumentException("k deve ser >= 1: " + k);
        }
        WriterEpochConfig current = ensureConfig();
        boolean refreshed = false;
        for (int round = 1; round <= MAX_ROUNDS; round++) {
            rounds++;
            long end = Math.max(Math.addExact(maxSeen, k), Math.addExact(timeFloor(), env.jitter()));
            long start = end - k + 1;
            WriterEpochConfig cfg = current;
            Map<String, WriterEpochReply> replies = wave(Commands.WRITER_EPOCH_PROMISE, cfg.voters().keySet(),
                    node -> new WriterEpochPromiseRequest(cfg.lineage(), cfg.mv(), start, end),
                    atLeast(cfg.majority(), reply -> reply.outcome() == Outcome.ACCEPTED));
            WriterEpochRegister newerCommitted = null;
            WriterEpochRegister newerPending = null;
            for (WriterEpochReply reply : replies.values()) {
                WriterEpochRegister g = reply.register();
                if (reply.outcome() != Outcome.NEWER || g == null || !g.lineage().equals(cfg.lineage())) {
                    continue;
                }
                if (g.committed()) {
                    if (newerCommitted == null || g.mv() > newerCommitted.mv()) {
                        newerCommitted = g;
                    }
                } else if (newerPending == null || g.mv() > newerPending.mv()) {
                    newerPending = g;
                }
            }
            if (newerCommitted != null) {
                current = newerCommitted.config();
                conf = current;
                chase = new Candidate(current, true);
                mirror(current);
                continue;
            }
            if (newerPending != null) {
                if (mutated(WriterEpochMutation.ADOPT_UNCOMMITTED)) {
                    current = newerPending.config();
                    conf = current;
                } else {
                    current = decide(cfg.lineage(), newerPending.mv(), newerPending.priorVoters(),
                            newerPending.voters(), 0);
                }
                continue;
            }
            maxSeen = Math.max(maxSeen, end);
            noteMembers(replies, cfg);
            List<String> accepted = nodesWith(replies, Outcome.ACCEPTED);
            if (accepted.size() >= cfg.majority()) {
                mirror(cfg);
                hooks.afterPromiseQuorum(start, end, Set.copyOf(accepted));
                return start;
            }
            boolean rejected = count(replies, Outcome.REJECTED) > 0;
            boolean synced = false;
            for (Map.Entry<String, WriterEpochReply> entry : replies.entrySet()) {
                WriterEpochReply reply = entry.getValue();
                WriterEpochRegister g = reply.register();
                String node = entry.getKey();
                if (reply.outcome() != Outcome.STALE || g == null) {
                    continue;
                }
                boolean sameIncarnation = Objects.equals(cfg.voters().get(node), g.incarnation());
                boolean lineageOk = g.lineage().none() || g.lineage().equals(cfg.lineage());
                boolean behind = g.mv() < cfg.mv() || (g.mv() == cfg.mv() && !g.committed());
                if (sameIncarnation && lineageOk && behind) {
                    long floor = Math.max(cfg.ballot(), maxSeen);
                    WriterEpochReply syncReply = wave(Commands.WRITER_EPOCH_SYNC, List.of(node),
                            n -> new WriterEpochSyncRequest(cfg, floor), ALL).get(node);
                    // Só um SYNC aceito muda o quadro da próxima rodada; FENCED (cercado por outro init) ou sem
                    // resposta não contam, e a onda cai na classificação com a saída certa.
                    if (syncReply != null && syncReply.outcome() == Outcome.OK) {
                        synced = true;
                    } else if (syncReply != null) {
                        replies.put(node, syncReply);
                    }
                }
            }
            boolean foreignHigher = replies.values().stream().anyMatch(reply -> reply.outcome() == Outcome.FOREIGN
                    && reply.register() != null && reply.register().lineage().ballot() > cfg.lineage().ballot());
            boolean noneUsable = count(replies, Outcome.ACCEPTED) == 0 && !rejected;
            if ((foreignHigher || noneUsable) && !refreshed && !synced) {
                // G3: linhagem morta (depois de um reset) ou ultrapassada: refaz o ensureConfig uma vez.
                refreshed = true;
                invalidate();
                current = ensureConfig();
                continue;
            }
            if (!rejected && !synced) {
                throw classify("PROMISE de época no slot " + cfg.mv(), cfg.voters().keySet(), cfg.majority(),
                        replies, cfg.voters(), cfg.lineage());
            }
            if (rejected) {
                rejectedRounds++;
                backoff();
            }
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "PROMISE de época recusado em " + MAX_ROUNDS
                + " rodadas seguidas (disputa com outro líder); maxSeen=" + maxSeen + "; tente de novo");
    }

    // ------------------------------------------------------------------------------------------------ §4.4

    /**
     * {@code writer-epoch-init --expect E [--absent X,Y]} (§4.4): forma o slot 1 de uma linhagem nova em três etapas,
     * falhando fechado em qualquer falta. 0) {@code READ} de todo {@code S = (catálogo ∪ malha ∪ E) ∖ absent} para
     * recusar cedo; 1) cerca: {@code PREPARE{1, b}} unânime a todo {@code S}, com a encarnação lida; 2) {@code
     * ACCEPT{1}} a {@code E} e, em paralelo, {@code READ} de verificação de {@code S ∖ E} (mesma encarnação,
     * {@code mv = 0} e a cerca própria); 3) {@code SYNC} a {@code E}.
     */
    InitResult init(Set<String> expect, Set<String> absent) {
        Objects.requireNonNull(expect, "expect");
        Set<String> absentSet = new TreeSet<>(absent == null ? Set.of() : absent);
        if (!env.caughtUp()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT,
                    "líder ainda sincronizando ngrrd.nodes; tente novamente em instantes");
        }
        Set<String> e = new TreeSet<>(expect);
        if (e.isEmpty()) {
            throw new IllegalArgumentException("writer-epoch-init exige --expect com pelo menos um nó");
        }
        Set<String> both = new TreeSet<>(e);
        both.retainAll(absentSet);
        if (!both.isEmpty()) {
            throw new IllegalArgumentException("nó em --expect e em --absent ao mesmo tempo: " + both);
        }
        List<String> reachableAbsent = absentSet.stream().filter(env::reachable).toList();
        if (!reachableAbsent.isEmpty()) {
            throw refused("--absent com nó alcançável: " + reachableAbsent + "; --absent é só para nó parado para"
                    + " sempre: tire-o da lista ou pare o nó");
        }
        Set<String> s = new TreeSet<>(env.catalogNodes());
        s.addAll(env.meshStorageNodes());
        s.addAll(e);
        s.add(env.self());
        s.removeAll(absentSet);
        List<String> older = s.stream().filter(node -> env.reachable(node) && !env.supportsRegister(node)).toList();
        if (!older.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "nó de versão anterior: " + older
                    + "; atualize-o para a 8.16 ou, se está parado para sempre, liste-o em --absent");
        }
        List<String> unreachable = s.stream().filter(node -> !env.reachable(node)).toList();
        if (!unreachable.isEmpty()) {
            throw refused("nó inalcançável: " + unreachable + "; suba-o ou liste em --absent");
        }
        // 0) leitura para recusar cedo
        Map<String, WriterEpochReply> r0 = wave(Commands.WRITER_EPOCH_READ, s, node -> WriterEpochReadRequest.ANY,
                ALL);
        List<String> silent = s.stream().filter(node -> !r0.containsKey(node)).toList();
        if (!silent.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "writer-epoch-init sem resposta de " + silent
                    + " na leitura; nada foi enviado além dela: repita o init");
        }
        List<String> failed = nodesWith(r0, Outcome.FAILED);
        if (!failed.isEmpty()) {
            throw refused("falha de gravação do writer-epoch.state em " + failed + ": reinicie o nó e repita o init");
        }
        List<String> formed = r0.entrySet().stream().filter(x -> x.getValue().register().mv() >= 1)
                .map(Map.Entry::getKey).toList();
        if (!formed.isEmpty()) {
            throw refused("já inicializado ou init anterior incompleto em " + formed + ": rode writer-epoch-reset"
                    + " --expect " + String.join(",", formed));
        }
        List<String> corrupt = e.stream().filter(node -> r0.get(node).register().corruptOrigin()).toList();
        if (!corrupt.isEmpty()) {
            throw refused("teto corrompido em " + corrupt + ": rode writer-epoch-reset --expect "
                    + String.join(",", corrupt));
        }
        List<String> marked = env.catalogNodes().stream().filter(env::mirrorVoter).sorted().toList();
        if (!marked.isEmpty()) {
            throw refused("espelho indica registrador formado em " + marked + "; rode writer-epoch-reset --expect "
                    + String.join(",", marked));
        }
        long maxRead = r0.values().stream().mapToLong(WriterEpochReply::ceiling).max().orElse(0L);
        Map<String, Long> read = new TreeMap<>();
        r0.forEach((node, reply) -> read.put(node, reply.register().incarnation()));
        long b = ballot();
        WriterEpochLineage lin = new WriterEpochLineage(b, env.nonce());
        // 1) cerca
        Map<String, WriterEpochReply> r1 = wave(Commands.WRITER_EPOCH_PREPARE, s,
                node -> new WriterEpochPrepareRequest(lin, 1, b, read.get(node)), ALL);
        List<String> fenceMisses = new ArrayList<>();
        for (String node : s) {
            WriterEpochReply reply = r1.get(node);
            if (reply == null) {
                fenceMisses.add(node + ": sem resposta");
            } else if (reply.outcome() != Outcome.PROMISED || reply.register().mv() != 0) {
                fenceMisses.add(node + ": " + reply.outcome());
            }
        }
        if (!fenceMisses.isEmpty()) {
            LOGGER.warning("NGRRD_WRITER_EPOCH_INIT_FAILED etapa=cerca linhagem=" + lin + " faltas=" + fenceMisses);
            throw refused("init não formou na cerca: " + fenceMisses + "; repita writer-epoch-init (não precisa de"
                    + " reset)");
        }
        Map<String, Long> snap = new TreeMap<>();
        r1.forEach((node, reply) -> snap.put(node, reply.register().incarnation()));
        Map<String, Long> voters = new TreeMap<>();
        e.forEach(node -> voters.put(node, snap.get(node)));
        WriterEpochConfig cfg = new WriterEpochConfig(lin, 1, b, voters, voters);
        // 2) escolha e verificação, em paralelo
        Map<String, Call> calls = new TreeMap<>();
        for (String node : s) {
            calls.put(node, e.contains(node) ? new Call(Commands.WRITER_EPOCH_ACCEPT,
                    new WriterEpochAcceptRequest(1, b, cfg)) : new Call(Commands.WRITER_EPOCH_READ,
                    WriterEpochReadRequest.ANY));
        }
        Map<String, WriterEpochReply> r2 = send(calls, ALL);
        List<String> acceptMisses = new ArrayList<>();
        List<String> inSlotOne = new ArrayList<>();
        for (String node : e) {
            WriterEpochReply reply = r2.get(node);
            if (reply == null) {
                acceptMisses.add(node + ": sem resposta");
                inSlotOne.add(node);
            } else if (reply.outcome() != Outcome.ACCEPTED) {
                acceptMisses.add(node + ": " + reply.outcome());
            } else {
                inSlotOne.add(node);
            }
        }
        List<String> verifyMisses = new ArrayList<>();
        if (!mutated(WriterEpochMutation.INIT_NO_VERIFY)) {
            for (String node : s) {
                if (e.contains(node)) {
                    continue;
                }
                WriterEpochReply reply = r2.get(node);
                WriterEpochRegister g = reply != null ? reply.register() : null;
                if (g == null) {
                    verifyMisses.add(node + ": sem resposta");
                } else if (g.mv() != 0 || g.incarnation() != snap.get(node) || (!g.fenceLineage().equals(lin)
                        && !mutated(WriterEpochMutation.INIT_NO_OWN_FENCE_CHECK))) {
                    verifyMisses.add(node + ": " + (g.mv() != 0 ? "mv=" + g.mv()
                            : g.incarnation() != snap.get(node) ? "encarnação trocada" : "cerca de outro init"));
                }
            }
        }
        if (!acceptMisses.isEmpty() || !verifyMisses.isEmpty()) {
            LOGGER.warning("NGRRD_WRITER_EPOCH_INIT_FAILED etapa=accept linhagem=" + lin + " accept=" + acceptMisses
                    + " verificacao=" + verifyMisses);
            throw refused("init não formou depois do ACCEPT (" + String.join("; ", acceptMisses)
                    + (acceptMisses.isEmpty() || verifyMisses.isEmpty() ? "" : "; ") + String.join("; ", verifyMisses)
                    + "): rode writer-epoch-reset --expect " + String.join(",", inSlotOne.isEmpty() ? e : inSlotOne)
                    + " e repita o init");
        }
        hooks.afterInitChosen(cfg, Map.copyOf(snap));
        // 3) instalação
        Map<String, WriterEpochReply> r3 = wave(Commands.WRITER_EPOCH_SYNC, e, node -> new WriterEpochSyncRequest(cfg,
                b), ALL);
        maxSeen = Math.max(maxSeen, b);
        long ok = count(r3, Outcome.OK);
        boolean floorOnly = maxRead == 0 && env.mirrorHistory();
        if (floorOnly) {
            LOGGER.severe("NGRRD_WRITER_EPOCH_INIT_FLOOR_ONLY linhagem=" + lin + " — nenhum teto anterior preservado:"
                    + " só o piso de tempo protege contra épocas emitidas antes");
        }
        if (ok < cfg.majority()) {
            invalidate();
            List<String> missing = e.stream().filter(node -> r3.get(node) == null
                    || r3.get(node).outcome() != Outcome.OK).toList();
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "init escolheu a configuração, mas o SYNC chegou a " + ok
                    + " de " + e.size() + " (faltam " + missing + "); se algum nó a recebeu, a próxima alocação completa"
                    + " a instalação; se nenhum, rode writer-epoch-reset --expect " + String.join(",", e)
                    + " e repita o init");
        }
        conf = cfg;
        chase = new Candidate(cfg, true);
        foreign = Set.of();
        mirror(cfg);
        LOGGER.info("NGRRD_WRITER_EPOCH_INIT linhagem=" + lin + " mv=1 votantes=" + voters.keySet() + " absent="
                + absentSet + " S=" + s);
        return new InitResult(cfg, Set.copyOf(absentSet), floorOnly);
    }

    private static NgrrdClusterException refused(String message) {
        return new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, message);
    }

    // ------------------------------------------------------------------------------------------------ §4.5

    /**
     * {@code writer-epoch-reset --expect E} (§4.5): lê cada nó de {@code E} e manda {@code RESET} com o estado lido
     * ({@code incarnation, lineage, mv, committed, ceiling}); exige {@code OK} de todos. Limpa o espelho dos nós
     * apagados e de todo nó do catálogo inalcançável agora, e invalida o cache.
     */
    ResetResult reset(Set<String> expect, String resetId) {
        Set<String> e = new TreeSet<>(Objects.requireNonNull(expect, "expect"));
        if (e.isEmpty()) {
            throw new IllegalArgumentException("writer-epoch-reset exige --expect com pelo menos um nó");
        }
        List<String> older = e.stream().filter(node -> env.reachable(node) && !env.supportsRegister(node)).toList();
        if (!older.isEmpty()) {
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "nó de versão anterior: " + older
                    + "; atualize-o para a 8.16 ou tire-o do --expect");
        }
        List<String> unreachable = e.stream().filter(node -> !env.reachable(node)).toList();
        if (!unreachable.isEmpty()) {
            throw refused("nó inalcançável: " + unreachable + "; tire-o do --expect (o reset limpa a marca dele no"
                    + " espelho) ou suba-o");
        }
        Map<String, WriterEpochReply> read = wave(Commands.WRITER_EPOCH_READ, e, node -> WriterEpochReadRequest.ANY,
                ALL);
        Map<String, Call> calls = new TreeMap<>();
        for (Map.Entry<String, WriterEpochReply> entry : read.entrySet()) {
            if (entry.getValue().register() != null) {
                calls.put(entry.getKey(), new Call(Commands.WRITER_EPOCH_RESET,
                        WriterEpochResetRequest.expecting(resetId, entry.getValue().register())));
            }
        }
        Map<String, WriterEpochReply> replies = send(calls, ALL);
        List<String> ok = nodesWith(replies, Outcome.OK);
        List<String> missing = new ArrayList<>();
        for (String node : e) {
            WriterEpochReply reply = replies.get(node);
            if (!read.containsKey(node) || (read.get(node).register() == null)) {
                missing.add(node + ": sem leitura");
            } else if (reply == null) {
                missing.add(node + ": sem resposta ao RESET");
            } else if (reply.outcome() != Outcome.OK) {
                missing.add(node + ": " + (reply.outcome() == Outcome.STALE ? "estado mudou entre a leitura e o RESET"
                        : reply.outcome().toString()));
            }
        }
        Set<String> clear = new TreeSet<>(ok);
        env.catalogNodes().stream().filter(node -> !env.reachable(node)).forEach(clear::add);
        env.clearMirror(clear);
        lastMirrored = null;
        conf = null;
        chase = null;
        LOGGER.info("NGRRD_WRITER_EPOCH_RESET_DONE id=" + resetId + " expect=" + e + " ok=" + ok + " faltas="
                + missing);
        if (!missing.isEmpty()) {
            boolean silent = missing.stream().anyMatch(m -> m.contains("sem "));
            throw new NgrrdClusterException(silent ? ErrorCode.TIMEOUT : ErrorCode.UNSUPPORTED_BY_NODE,
                    "reset incompleto: OK em " + ok + " (já blank); faltam " + missing + "; repita writer-epoch-reset"
                            + " --expect " + missing.stream().map(m -> m.substring(0, m.indexOf(':')))
                            .collect(Collectors.joining(",")));
        }
        return new ResetResult(List.copyOf(ok));
    }

    // ------------------------------------------------------------------------------------------------ §4.3

    /**
     * {@code writer-epoch-admit <N> [--force]} (§4.3): adiciona {@code N} a {@code C_s} (nó novo, com arquivo perdido
     * ou recriado, ou resetado) por {@code decide(s+1, C_s, C_s ∪ {N:inc})}, que substitui a encarnação se {@code N}
     * já é membro. Pré-condições: registrador inicializado; {@code N} alcançável, de versão compatível e sem
     * {@code FOREIGN}; {@code N} em {@code mv = 0} cercado por outro {@code init} é recusado antes do
     * {@code decide}; numa reencarnação, todos os outros membros {@code usable} numa leitura fresca; todos de
     * {@code C_s ∪ {N}} alcançáveis, salvo {@code force}, que não dispensa a maioria do {@code decide}.
     */
    AdmitResult admit(String node, boolean force) {
        Objects.requireNonNull(node, "node");
        for (int attempt = 1; attempt <= 2; attempt++) {
            WriterEpochConfig current = ensureConfig();
            WriterEpochLineage lin = current.lineage();
            if (!env.supportsRegister(node)) {
                throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, "nó de versão anterior: " + node
                        + "; atualize-o para a 8.16 antes do admit");
            }
            if (!env.reachable(node)) {
                throw refused(node + " inalcançável; suba-o antes do admit");
            }
            Map<String, WriterEpochReply> r = wave(Commands.WRITER_EPOCH_READ, List.of(node),
                    n -> new WriterEpochReadRequest(lin, current.mv()), ALL);
            WriterEpochReply reply = r.get(node);
            if (reply == null) {
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta de " + node + " no admit; repita");
            }
            if (reply.outcome() == Outcome.FAILED) {
                throw refused("falha de gravação do writer-epoch.state em " + node + ": reinicie o nó e repita");
            }
            WriterEpochRegister g = reply.register();
            if (reply.outcome() == Outcome.FOREIGN) {
                throw refused(node + " tem registrador de outra linhagem (" + g.lineage() + ", vigente " + lin
                        + "): rode writer-epoch-reset --expect " + node + " e repita o admit");
            }
            if (reply.outcome() == Outcome.NEWER) {
                invalidate();
                continue;
            }
            Long listed = current.voters().get(node);
            boolean withoutNodeNoMajority = listed != null
                    && current.voters().size() - 1 < majority(current.voters().size());
            if (!mutated(WriterEpochMutation.ADMIT_NO_PRECHECK) && g.mv() == 0 && !g.fenceLineage().none()
                    && !g.fenceLineage().equals(lin)) {
                if (withoutNodeNoMajority) {
                    throw refused("nó cercado por outro init (" + g.fenceLineage() + "): "
                            + structuralExit(current.voters(), List.of(node)));
                }
                throw refused("nó cercado por outro init (" + g.fenceLineage() + "); rode writer-epoch-reset --expect "
                        + node + " e repita o admit");
            }
            if (listed != null && listed == g.incarnation()) {
                boolean behind = g.mv() < current.mv() || (g.mv() == current.mv() && !g.committed());
                if (behind && (g.lineage().none() || g.lineage().equals(lin))) {
                    long floor = Math.max(current.ballot(), maxSeen);
                    WriterEpochReply synced = wave(Commands.WRITER_EPOCH_SYNC, List.of(node),
                            n -> new WriterEpochSyncRequest(current, floor), ALL).get(node);
                    if (synced == null) {
                        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta de " + node + " ao SYNC do"
                                + " admit; repita writer-epoch-admit " + node);
                    }
                    if (synced.outcome() != Outcome.OK) {
                        throw refused("SYNC do admit de " + node + " recusado (" + synced.outcome()
                                + (synced.register() != null ? ", " + synced.register() : "") + "); "
                                + (synced.outcome() == Outcome.FENCED ? "rode writer-epoch-reset --expect " + node
                                        + " e repita o admit" : synced.outcome() == Outcome.FAILED
                                        ? "reinicie o nó e repita o admit" : "repita writer-epoch-admit " + node));
                    }
                    mirror(current);
                    return new AdmitResult(node, current, "sync");
                }
                // O admit de quem já é membro também reafirma o espelho (marca apagada por um status fora do lock).
                mirror(current);
                return new AdmitResult(node, current, "jaMembro");
            }
            if (listed != null && withoutNodeNoMajority) {
                throw refused("reencarnação de " + node + ": " + reincarnationExit(node, current.voters()));
            }
            if (listed != null && !mutated(WriterEpochMutation.ADMIT_NO_PRECHECK)) {
                // Reencarnação: os outros membros todos utilizáveis (premissa do Corolário 6.2).
                List<String> others = current.voters().keySet().stream().filter(x -> !x.equals(node)).toList();
                Map<String, WriterEpochReply> fresh = wave(Commands.WRITER_EPOCH_READ, others,
                        n -> new WriterEpochReadRequest(lin, current.mv()), ALL);
                List<String> notUsable = new ArrayList<>();
                for (String other : others) {
                    WriterEpochReply o = fresh.get(other);
                    WriterEpochRegister og = o != null ? o.register() : null;
                    if (og == null) {
                        notUsable.add(other + ": sem resposta");
                    } else if (o.outcome() != Outcome.OK || !og.lineage().equals(lin) || og.mv() != current.mv()
                            || !og.committed() || og.incarnation() != current.voters().get(other)) {
                        notUsable.add(other + ": " + (og.incarnation() != current.voters().get(other)
                                ? "encarnação nova" : o.outcome() + " mv=" + og.mv()
                                        + (og.committed() ? "" : " pendente")));
                    }
                }
                if (!notUsable.isEmpty()) {
                    throw refused("reencarnação de " + node + " exige todos os outros membros utilizáveis; não"
                            + " utilizáveis: " + notUsable + "; suba ou repare esses membros antes (writer-epoch-admit"
                            + " de cada um, um por vez)");
                }
            }
            if (!force) {
                Set<String> members = new TreeSet<>(current.voters().keySet());
                members.add(node);
                List<String> away = members.stream().filter(x -> !env.reachable(x)).toList();
                if (!away.isEmpty()) {
                    throw refused("membro inalcançável: " + away + "; suba-o, ou use --force (que não dispensa a"
                            + " maioria do decide)");
                }
            }
            Map<String, Long> proposal = new TreeMap<>(current.voters());
            proposal.put(node, g.incarnation());
            WriterEpochConfig decided = decide(lin, current.mv() + 1, current.voters(), proposal, 0, node);
            if (decided.voters().equals(proposal)) {
                pendingAdmit.remove(node);
                LOGGER.info("NGRRD_WRITER_EPOCH_ADMITTED node=" + node + " linhagem=" + lin + " mv=" + decided.mv()
                        + (listed != null ? " reencarnacao=true" : ""));
                return new AdmitResult(node, decided, "admitido");
            }
            // Outro valor foi escolhido no slot (recuperação): reavalia a partir dele.
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "o admit de " + node + " encontrou outra mudança de"
                + " configuração em andamento; repita");
    }

    // ------------------------------------------------------------------------------------------------ §4.6

    /**
     * Parte do registrador no {@code forget-node} de {@code target} (§4.6): com registrador inicializado e
     * {@code target ∈ C_s}, {@code decide(s+1, C_s, C_s ∖ {target})}; fora de {@code C_s}, ou sem registrador, nada.
     *
     * @throws NgrrdClusterException se o {@code decide} falhou ou {@code target} é o único votante; nesse caso nada
     *                               deve ser removido do catálogo
     */
    void forget(String target) {
        forget(target, false);
    }

    /**
     * Como {@link #forget(String)}, com {@code forget-node --assume-uninitialized}: quando a leitura não pode
     * afirmar que o registrador não foi inicializado (nó em silêncio), o operador afirma que o cluster nunca rodou
     * {@code writer-epoch-init} e o forget segue só com o catálogo, com WARN
     * {@code NGRRD_WRITER_EPOCH_FORGET_ASSUMED_UNINITIALIZED}. A afirmação não basta se o espelho marca o alvo como
     * votante. Com o registrador inicializado (configuração lida), a flag não muda nada: o forget segue pelo
     * {@code decide}.
     *
     * @return {@code true} se seguiu pela afirmação do operador (para a métrica)
     */
    boolean forget(String target, boolean assumeUninitialized) {
        Objects.requireNonNull(target, "target");
        for (int attempt = 1; attempt <= 2; attempt++) {
            WriterEpochConfig current;
            try {
                current = ensureConfig();
            } catch (NotInitializedException e) {
                return false;
            } catch (UnknownConfigException e) {
                if (!assumeUninitialized) {
                    throw new UnknownConfigException(e.getMessage() + "; ou, se este cluster nunca rodou"
                            + " writer-epoch-init, forget-node " + target + " --assume-uninitialized (só é seguro"
                            + " nesse caso: com registrador inicializado, tirar um votante sem decidir deixa a"
                            + " configuração dependente dele)");
                }
                if (env.mirrorVoter(target)) {
                    throw refused("o espelho marca " + target + " como votante do registrador de época: o cluster já"
                            + " rodou writer-epoch-init, e --assume-uninitialized não basta; suba os nós em silêncio"
                            + " e repita o forget, ou rode writer-epoch-reset --expect <nós vivos> e"
                            + " writer-epoch-init --expect <nós vivos> --absent " + target);
                }
                LOGGER.warning("NGRRD_WRITER_EPOCH_FORGET_ASSUMED_UNINITIALIZED node=" + target + " motivo=\""
                        + e.getMessage() + "\" — forget só no catálogo pela afirmação do operador de que o cluster"
                        + " nunca rodou writer-epoch-init");
                return true;
            }
            if (!current.voters().containsKey(target)) {
                return false;
            }
            if (current.voters().size() == 1) {
                throw refused(target + " é o único votante do registrador de época; suba o nó ou rode"
                        + " writer-epoch-reset --expect <nós> e writer-epoch-init");
            }
            Map<String, Long> proposal = new TreeMap<>(current.voters());
            proposal.remove(target);
            WriterEpochConfig decided = decide(current.lineage(), current.mv() + 1, current.voters(), proposal, 0);
            if (!decided.voters().containsKey(target)) {
                pendingAdmit.remove(target);
                return false;
            }
        }
        throw new NgrrdClusterException(ErrorCode.TIMEOUT, "o forget de " + target + " encontrou outra mudança de"
                + " configuração em andamento; repita");
    }
}
