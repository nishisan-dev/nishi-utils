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

import dev.nishisan.utils.ngrid.common.NodeId;
import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.catalog.GeometryDescriptor;
import dev.nishisan.utils.oss.cluster.catalog.PlacementState;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.catalog.StorageCapabilities;
import dev.nishisan.utils.oss.cluster.protocol.Commands;
import dev.nishisan.utils.oss.cluster.protocol.OpenRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadPresetResponse;
import dev.nishisan.utils.oss.cluster.protocol.ReadRequest;
import dev.nishisan.utils.oss.cluster.protocol.ReadResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesCommandRequest;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesWrite;
import dev.nishisan.utils.oss.cluster.rpc.ClusterRpc;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * {@link NgrrdHandle} remoto: cada operação é roteada ao storage node dono da
 * série ({@link #owner}), com retentativa transparente em {@code WRONG_OWNER},
 * {@code NOT_OPEN} e {@code MIGRATING}. Escritas passam pelo {@link WriteBuffer}
 * do cliente; as demais operações são RPC direto ao dono.
 *
 * <p><strong>Somente leitura.</strong> Aberto com {@code createIfMissing=false}, o handle só lê:
 * {@link #write}, {@link #flush} e {@link #checkpoint} lançam {@link IllegalStateException} na hora, e o
 * handle nunca toca o {@link WriteBuffer}. O dono é sempre resolvido por
 * {@link PlacementLookup#resolveExisting} (nunca posiciona) e toda (re)abertura vai com
 * {@code createIfMissing=false}; se a série não existir mais, a leitura lança
 * {@link SeriesNotFoundException} e o handle se fecha localmente, saindo do mapa do cliente. O
 * {@link #close()} desse handle é local (ver {@link #close(Duration)}). O modo (somente leitura ou
 * gravável) é fixo: um {@code open} com criação da mesma chave abre um handle gravável NOVO, que
 * substitui este no mapa do cliente; este fica destacado — continua lendo para quem o tem, e seu
 * {@code close()} continua local e não afeta o gravável (a remoção condicional do mapa vira no-op).
 * {@code WRONG_OWNER} sem dono informado é confirmado direto com o líder
 * ({@link PlacementLookup#resolveExistingAtLeader}), e a ausência lá vira {@code NOT_PLACED}.</p>
 *
 * <p>{@code WRONG_OWNER} com dono informado é seguido enquanto a cadeia de saltos da operação for
 * plausível; uma dica contraditória (aponta o próprio nó, um nó que já redirecionou a operação, diverge do
 * dono confirmado pelo líder ou chega depois de 4 saltos) é
 * desempatada no líder, dentro do mesmo prazo da operação (#177).</p>
 *
 * <p>Antes de todo {@code OPEN} de handle somente leitura, o dono precisa anunciar
 * {@code open.createIfMissing} ({@link NodeCapabilities}); e um {@code OK} precisa trazer a confirmação
 * {@code SeriesStatusResponse.createIfMissingHonored}. Sem uma ou outra, a operação falha com
 * {@code ErrorCode.UNSUPPORTED_BY_NODE} — um storage de versão anterior criaria a série. Handles
 * graváveis não conferem nada disso.</p>
 *
 * <p><strong>Ciclo de vida da série.</strong> Num handle gravável, série removida ou em quarentena é sempre
 * sinalizada em {@link #write}, {@link #flush} e {@link #checkpoint} como {@link NgrrdClusterException} de nível
 * superior com {@link ErrorCode#SERIES_DELETED} ou {@link ErrorCode#QUARANTINED} (a causa pode vir encadeada);
 * a partir daí o handle fica terminal e sai do mapa do cliente — um {@code open} novo refaz o fluxo.
 * {@code QUARANTINED} exige recuperação operacional. Com
 * {@link dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig.WriteFailureReporting#MARKS}, a falha de uma
 * escrita (amostra perdida) não lança em {@link #flush}/{@link #checkpoint}: ela é reportada pela marca
 * ({@code NgrrdClusterClient#mark()}).</p>
 *
 * <p><strong>Manutenção (8.16).</strong> Com o dono em manutenção ({@link NodeMaintenanceView}), o prazo de
 * {@link #flush}, {@link #checkpoint} e da abertura vira
 * {@code início + max(retryTimeout, maintenanceTimeout)}, conferido a cada volta e pegajoso até o fim da operação;
 * nesse caso só esse prazo limita a retentativa de transporte, e o estouro é {@code TIMEOUT} com a mensagem de
 * manutenção. Isso vale também para a reabertura pedida pelo dispatcher ({@link #reopen()}). Leituras e o
 * fechamento ({@link #close(Duration)}) nunca são estendidos.</p>
 *
 * <p><strong>Cerca por escritor (8.16).</strong> Com epoch ({@link #writerEpoch()} {@code > 0}), todo {@code OPEN}
 * leva o epoch, e o {@code OK} precisa do eco {@code writerEpochAccepted}. Na abertura pelo chamador e na subida de
 * epoch ({@link #raiseWriterEpoch}), o dono precisa anunciar {@code write.fencing} e confirmar a cerca, senão
 * {@code UNSUPPORTED_BY_NODE}; antes do {@code OPEN} com epoch maior, as amostras já admitidas sob o anterior são
 * drenadas dentro do prazo do {@code open} (D31). Na reabertura automática, o dono novo também precisa anunciar a
 * capacidade, e a falta de eco marca a série como não cercada (ou a torna terminal com
 * {@code client.requireFencing}, D40). {@code FENCED} na abertura do chamador ou na subida só lança; na reabertura,
 * torna a rota e o handle gravável terminais com {@code FENCED}.</p>
 */
public final class RemoteSeriesHandle implements NgrrdHandle {

    private static final Logger LOGGER = Logger.getLogger(RemoteSeriesHandle.class.getName());

    private final String seriesKey;
    private final String yaml;
    private final String definitionHashHex;
    private final GeometryDescriptor geometry;
    /** {@code metadata.name} da definição, enviado no {@code PLACE} (issue #167, item 3); {@code null} = não informado. */
    private final String definitionName;
    private final Map<String, String> tags;
    private final Ngrrd.OpenOptions options;
    private final PlacementLookup resolver;
    private final ClusterRpc rpc;
    private final WriteBuffer dispatcher;
    private final RetryPolicy retryPolicy;
    /** Teto de CADA tentativa individual de RPC (ver {@link #callWithTransportRetry}) — nunca o orçamento total. */
    private final Duration requestTimeout;
    /** Orçamento TOTAL do {@link #close()} público (achado do Refuter, B1: antes usava {@code retryPolicy.timeout()}). */
    private final Duration closeTimeout;
    private volatile String generation;
    private final Clock clock;
    /**
     * Recebe {@code (seriesKey, this)} — a instância, não só a chave — para que quem remove do mapa do
     * cliente use remoção condicional ({@code Map#remove(key, value)}), nunca um {@code remove(key)}
     * incondicional: sem isso, o {@link #close(Duration)}/{@link #markTerminal} de um handle
     * ANTIGO (ex.: um close lento em andamento) poderia remover um handle NOVO já registrado para a
     * mesma chave.
     */
    private final BiConsumer<String, RemoteSeriesHandle> onClose;
    /** Confere {@code open.createIfMissing} no dono antes de todo {@code OPEN} de handle somente leitura. */
    private final NodeCapabilities capabilities;
    /**
     * {@code true} depois do {@code close()} do cliente: qualquer operação falha na hora com
     * {@link ErrorCode#CLOSED} — inclusive num handle que não estava no mapa do cliente (somente leitura
     * destacado, ou o gravável por trás de uma vista), em vez de retentar sobre um transporte fechado.
     */
    private final BooleanSupplier clientClosed;
    /** Manutenção dos donos: estende o prazo de {@code flush}/{@code checkpoint}/{@code open}. */
    private final ClientMaintenance maintenance;

    private volatile String owner;

    /**
     * Menor intervalo entre duas consultas ao líder da mesma chamada a um nó que não responde, e entre duas consultas
     * prévias do handle.
     */
    private static final long OWNER_ASK_GAP_MS = 2_000L;
    /** Falha contínua mínima, com duas falhas seguidas, para uma chamada consultar o líder sobre o dono. */
    private static final long OWNER_FAILING_FOR_MS = 1_000L;
    /**
     * Fração do prazo restante (uma em tantas) da consulta ao líder: o máximo que ela gasta antes da primeira tentativa,
     * e o que as tentativas deixam para ela enquanto não sai.
     */
    private static final long PRIOR_ASK_SHARE = 4L;
    /** Menor reserva útil: abaixo dela a consulta não teria chance de resposta, e a tentativa fica com o prazo todo. */
    private static final long MIN_ASK_RESERVE_MS = 100L;
    /** Última consulta prévia deste handle ({@link #claimPriorAsk}). */
    private final AtomicLong lastPriorAskMs = new AtomicLong(Long.MIN_VALUE);
    /** Donos inalcançáveis vistos pelo envio de escritas, e o aviso de volta dos donos descobertos aqui. */
    private volatile OwnerReachability reachability = OwnerReachability.NONE;

    /** Liga o handle ao dispatcher do cliente; antes da primeira abertura. */
    void reachability(OwnerReachability reachability) {
        this.reachability = Objects.requireNonNull(reachability, "reachability");
    }

    /**
     * Desfecho de uma chamada a um nó: a resposta dele, ou o placement em que o líder informou outro dono
     * ({@code moved}), caso em que a chamada não tem resposta e deve ser refeita no dono novo.
     */
    private record Reply<R>(R response, SeriesPlacement moved) { }

    /** Como a abertura foi pedida: decide a conferência de capacidade e o tratamento da falta de eco. */
    private enum OpenMode {
        /** Primeira abertura, pelo {@code open} do chamador: estrita (D9). */
        INITIAL,
        /** Subida de epoch de um handle aberto, pelo {@code open} do chamador: estrita (D9). */
        RAISE,
        /** Reabertura automática ({@code NOT_OPEN}): a falta de eco segue {@code client.requireFencing} (D40). */
        REOPEN
    }
    /**
     * Estado do handle, num único valor imutável: toda transição é um {@code compareAndSet} de um
     * {@link State} inteiro para outro, de modo que nenhuma thread observa uma combinação intermediária
     * (ex.: fechado sem a causa terminal). Quem leva o handle a fechado ({@link #close(Duration)} ou
     * {@link #markTerminal}) é o único a executar o encerramento.
     */
    private final AtomicReference<State> state;

    /**
     * Foto do estado do handle.
     *
     * @param writable {@code true} se o handle aceita escrita (aberto com criação): decide se a
     *                 (re)abertura posiciona com criação ({@code ngrrd.place}) ou exige a série existente
     * @param closed   {@code true} depois do fechamento — nunca mais reaproveitável
     * @param terminalCause causa quando o fechamento veio de uma falha definitiva de um handle somente
     *                 leitura — {@link SeriesNotFoundException} (série ausente) ou
     *                 {@link NgrrdClusterException} com {@link ErrorCode#UNSUPPORTED_BY_NODE} (storage que
     *                 não confirmou {@code createIfMissing=false}); {@code null} num handle aberto ou fechado
     *                 pelo chamador. Toda operação posterior relança essa causa.
     * @param writerEpoch epoch do escritor com que o handle abre a série ({@code 0} = sem epoch): definido antes da
     *                 primeira abertura e só sobe, num {@code OPEN} aceito com epoch maior. Fica no mesmo valor
     *                 atômico do fechamento para que um terminal da cerca decidido sob um epoch anterior nunca feche o
     *                 handle que já subiu ({@link #markFenced})
     */
    private record State(boolean writable, boolean closed, RuntimeException terminalCause, long writerEpoch) {

        static State opened(boolean writable) {
            return new State(writable, false, null, 0L);
        }

        State closedByCaller() {
            return new State(writable, true, null, writerEpoch);
        }

        State closedByTerminalFailure(RuntimeException cause) {
            return new State(writable, true, cause, writerEpoch);
        }

        State withWriterEpoch(long epoch) {
            return new State(writable, closed, terminalCause, Math.max(writerEpoch, epoch));
        }
    }

    public RemoteSeriesHandle(String seriesKey, String yaml, String definitionHashHex, Map<String, String> tags,
            Ngrrd.OpenOptions options, PlacementLookup resolver, ClusterRpc rpc, WriteBuffer dispatcher,
            RetryPolicy retryPolicy, Duration requestTimeout, Duration closeTimeout, Clock clock,
            BiConsumer<String, RemoteSeriesHandle> onClose, NodeCapabilities capabilities,
            BooleanSupplier clientClosed) {
        this(seriesKey, yaml, definitionHashHex, tags, options, resolver, rpc, dispatcher, retryPolicy,
                requestTimeout, closeTimeout, clock, onClose, capabilities, clientClosed, null);
    }

    public RemoteSeriesHandle(String seriesKey, String yaml, String definitionHashHex, Map<String, String> tags,
            Ngrrd.OpenOptions options, PlacementLookup resolver, ClusterRpc rpc, WriteBuffer dispatcher,
            RetryPolicy retryPolicy, Duration requestTimeout, Duration closeTimeout, Clock clock,
            BiConsumer<String, RemoteSeriesHandle> onClose, NodeCapabilities capabilities,
            BooleanSupplier clientClosed, GeometryDescriptor geometry) {
        this(seriesKey, yaml, definitionHashHex, tags, options, resolver, rpc, dispatcher, retryPolicy,
                requestTimeout, closeTimeout, clock, onClose, capabilities, clientClosed, geometry, null);
    }

    public RemoteSeriesHandle(String seriesKey, String yaml, String definitionHashHex, Map<String, String> tags,
            Ngrrd.OpenOptions options, PlacementLookup resolver, ClusterRpc rpc, WriteBuffer dispatcher,
            RetryPolicy retryPolicy, Duration requestTimeout, Duration closeTimeout, Clock clock,
            BiConsumer<String, RemoteSeriesHandle> onClose, NodeCapabilities capabilities,
            BooleanSupplier clientClosed, GeometryDescriptor geometry, String definitionName) {
        this(seriesKey, yaml, definitionHashHex, tags, options, resolver, rpc, dispatcher, retryPolicy,
                requestTimeout, closeTimeout, clock, onClose, capabilities, clientClosed, geometry, definitionName,
                ClientMaintenance.NONE);
    }

    RemoteSeriesHandle(String seriesKey, String yaml, String definitionHashHex, Map<String, String> tags,
            Ngrrd.OpenOptions options, PlacementLookup resolver, ClusterRpc rpc, WriteBuffer dispatcher,
            RetryPolicy retryPolicy, Duration requestTimeout, Duration closeTimeout, Clock clock,
            BiConsumer<String, RemoteSeriesHandle> onClose, NodeCapabilities capabilities,
            BooleanSupplier clientClosed, GeometryDescriptor geometry, String definitionName,
            ClientMaintenance maintenance) {
        this.seriesKey = Objects.requireNonNull(seriesKey, "seriesKey");
        this.yaml = Objects.requireNonNull(yaml, "yaml");
        this.geometry = geometry;
        this.definitionName = definitionName;
        this.definitionHashHex = Objects.requireNonNull(definitionHashHex, "definitionHashHex");
        this.tags = Map.copyOf(Objects.requireNonNullElse(tags, Map.of()));
        this.options = options != null ? options : Ngrrd.OpenOptions.defaults();
        this.resolver = Objects.requireNonNull(resolver, "resolver");
        this.rpc = Objects.requireNonNull(rpc, "rpc");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout");
        this.closeTimeout = Objects.requireNonNull(closeTimeout, "closeTimeout");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.onClose = Objects.requireNonNull(onClose, "onClose");
        this.capabilities = Objects.requireNonNull(capabilities, "capabilities");
        this.clientClosed = Objects.requireNonNull(clientClosed, "clientClosed");
        this.maintenance = Objects.requireNonNull(maintenance, "maintenance");
        this.state = new AtomicReference<>(State.opened(this.options.createIfMissing()));
    }

    @Override
    public String seriesKey() {
        return seriesKey;
    }

    /**
     * Resolve o dono e abre a série nele. Chamado uma vez por
     * {@code DefaultNgrrdClusterClient.open}, para um handle novo; {@link #reopen()} reexecuta
     * a abertura quando um dono sinaliza {@code NOT_OPEN}.
     *
     * <p>item 12 (achado do Refuter): package-private de propósito — só {@code DefaultNgrrdClusterClient}
     * e o próprio {@code client} chamam isto; não faz parte do contrato público de {@link NgrrdHandle}.</p>
     *
     * <p>Se a abertura falhar, o handle é descartado localmente ({@link #discard()}): nunca chegou ao mapa
     * do cliente e não pode ser reaproveitado.</p>
     */
    void open() {
        try {
            open(new OperationRetry(Commands.OPEN, true), writerEpoch(), OpenMode.INITIAL);
        } catch (RuntimeException e) {
            discard();
            throw e;
        }
    }

    /** Reabertura automática com o epoch atual do handle ({@code NOT_OPEN} numa operação ou no dispatcher). */
    private void open(OperationRetry retry) {
        open(retry, writerEpoch(), OpenMode.REOPEN);
    }

    private void open(OperationRetry retry, long epoch, OpenMode mode) {
        boolean drained = false;
        // Placement em que o líder informou outro dono enquanto o anterior não respondia ao OPEN.
        SeriesPlacement moved = null;
        for (;;) {
            boolean writable = state.get().writable();
            long ask = reachability.nextAsk();
            Duration budget = retry.remaining();
            SeriesPlacement placement = moved != null ? moved : resolvePlacement(writable, budget);
            moved = null;
            if (generation != null && !generation.equals(placement.generationId()))
                throw terminal(SeriesStatus.SERIES_DELETED, "series generation changed: " + seriesKey);
            String candidateOwner = placement.ownerNodeId();
            if (!writable) {
                // Dono de versão anterior ignoraria createIfMissing=false e criaria a série.
                capabilities.require(candidateOwner, StorageCapabilities.OPEN_CREATE_IF_MISSING, retry.remaining());
            }
            if (epoch > 0 && (mode != OpenMode.REOPEN || (owner != null && !candidateOwner.equals(owner)))) {
                requireFencing(candidateOwner, epoch, mode, retry);
            }
            if (epoch > 0 && writable && mode != OpenMode.REOPEN && !drained) {
                // D31: as amostras admitidas sob o epoch anterior saem antes do OPEN com o epoch novo.
                drained = true;
                dispatcher.drainBeforeEpochRaise(seriesKey, placement.generationId(), epoch, retry.deadline.barrier());
                if (mode == OpenMode.RAISE && state.get().closed()) {
                    // Cercado durante a drenagem: o handle ficou terminal; o cache abre um novo.
                    return;
                }
            }
            OpenRequest request = new OpenRequest(seriesKey, yaml, tags, options.durability(),
                    options.onGeometryChange(), placement, writable ? null : Boolean.FALSE, epoch > 0 ? epoch : null);
            retry.remaining(candidateOwner);
            Reply<SeriesStatusResponse> reply = callWithTransportRetry(NodeId.of(candidateOwner), Commands.OPEN, request,
                    SeriesStatusResponse.class, retry.deadline, true);
            if (reply.moved() != null) {
                moved = reply.moved();
                retry.confirmedBy(moved.ownerNodeId());
                continue;
            }
            SeriesStatusResponse response = reply.response();
            if (response.status() == SeriesStatus.OK) {
                if (!writable && !Boolean.TRUE.equals(response.createIfMissingHonored())) {
                    // Terminal: o dono é um storage que não honra createIfMissing=false; o handle sai do mapa
                    // do cliente em vez de continuar funcional contra ele.
                    NgrrdClusterException unsupported = new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                            candidateOwner + " abriu " + seriesKey + " sem confirmar createIfMissing=false (storage"
                                    + " de versão anterior?); a série pode ter sido criada por ele");
                    markTerminal(unsupported);
                    throw unsupported;
                }
                boolean fenced = epoch <= 0 || Boolean.TRUE.equals(response.writerEpochAccepted());
                if (!fenced && mode != OpenMode.REOPEN) {
                    // D9: a abertura pedida pelo chamador nunca segue sem a cerca confirmada.
                    throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE, candidateOwner + " abriu "
                            + seriesKey + " sem confirmar a cerca por escritor (writerEpoch=" + epoch
                            + "; storage de versão anterior?)");
                }
                generation = placement.generationId();
                owner = candidateOwner;
                // O epoch do handle sobe antes da rota: um terminal da cerca decidido sob o epoch anterior e entregue
                // depois daqui não fecha mais o handle (markFenced compara com este valor).
                state.updateAndGet(current -> current.closed() ? current : current.withWriterEpoch(epoch));
                // Só o handle gravável é holder da rota de escrita: o close do somente leitura nunca a liberaria.
                // Com o eco, um epoch maior passa a valer na rota e limpa a cerca terminal (§3.3.4 item 4).
                dispatcher.beginGeneration(seriesKey, generation, owner, writable ? this : null, fenced ? epoch : 0L);
                if (writable && state.get().closed()) {
                    // Fechado durante uma reabertura: o fechamento pode já ter liberado a rota; não deixa
                    // holder órfão (endGeneration é idempotente).
                    dispatcher.endGeneration(seriesKey, generation, this);
                }
                if (!fenced && dispatcher.noteUnfenced(seriesKey, generation, candidateOwner, epoch, "OPEN")) {
                    // D40 com requireFencing: a rota já ficou terminal no dispatcher; o handle também.
                    NgrrdClusterException unfenced = new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                            candidateOwner + " reabriu " + seriesKey + " sem confirmar a cerca por escritor"
                                    + " (writerEpoch=" + epoch + "); client.requireFencing exige a cerca");
                    markFenced(unfenced, epoch);
                    throw unfenced;
                }
                if (writable) {
                    // A rota da mesma geração continua no dono em que estava (beginGeneration não o troca): sem o
                    // aviso, as escritas pendentes seguiriam para um nó que talvez não responda mais. Só depois da
                    // cerca decidida acima, e nunca por uma leitura, que abre sem conferir a cerca do dono novo.
                    reachability.opened(seriesKey, generation, candidateOwner, ask);
                }
                return;
            }
            if (response.status() == SeriesStatus.FENCED) {
                throw fenced(response, epoch, mode);
            }
            switch (response.status()) {
                case WRONG_OWNER, MIGRATING, NOT_LEADER -> {
                    if (retry.deadline.singleAttempt()) {
                        // Tentativa única: sem laço; o dispatcher tenta de novo depois do backoff.
                        throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR, "tentativa única de reabertura de "
                                + seriesKey + " em " + candidateOwner + " respondeu " + response.status()
                                + StorageCause.suffix(response.message()));
                    }
                    retry.pause(Commands.OPEN, candidateOwner, response.status(), response.ownerNodeId(),
                            response.message());
                    if (response.status() == SeriesStatus.WRONG_OWNER) {
                        noteWrongOwner(candidateOwner, response.ownerNodeId(), retry);
                    }
                }
                // NOT_FOUND: o dono confirmou com o líder que a série é dele e o arquivo não existe.
                case SERIES_DELETED, QUARANTINED -> throw terminal(response.status(), response.message());
                case NOT_FOUND -> throw new SeriesNotFoundException(seriesKey,
                        SeriesNotFoundException.Reason.MISSING_ON_OWNER);
                default -> throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                        response.message() != null ? response.message() : ("OPEN respondeu " + response.status()));
            }
        }
    }

    /**
     * Exige {@code write.fencing} de {@code candidateOwner} antes de um {@code OPEN} com epoch (D9). Na reabertura
     * automática (dono novo), só a recusa confirmada pelo status no líder torna a rota e o handle terminais com
     * {@code UNSUPPORTED_BY_NODE}; status indisponível é desconhecido, e o eco da resposta decide (§3.3.4 item 7).
     */
    private void requireFencing(String candidateOwner, long epoch, OpenMode mode, OperationRetry retry) {
        if (mode == OpenMode.REOPEN) {
            if (capabilities.probe(candidateOwner, StorageCapabilities.WRITE_FENCING, retry.remaining())
                    == NodeCapabilities.Support.REFUSED) {
                NgrrdClusterException refusal = new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                        candidateOwner + " não honra a cerca por escritor de " + seriesKey + " (writerEpoch=" + epoch
                                + "): " + candidateOwner + " não anuncia " + StorageCapabilities.WRITE_FENCING);
                failFencing(refusal, epoch);
                throw refusal;
            }
            return;
        }
        try {
            capabilities.require(candidateOwner, StorageCapabilities.WRITE_FENCING, retry.remaining());
        } catch (NgrrdClusterException e) {
            if (e.code() != ErrorCode.UNSUPPORTED_BY_NODE) {
                throw e;
            }
            throw new NgrrdClusterException(ErrorCode.UNSUPPORTED_BY_NODE,
                    candidateOwner + " não honra a cerca por escritor de " + seriesKey + " (writerEpoch=" + epoch
                            + "): " + e.getMessage(), e);
        }
    }

    /**
     * {@code FENCED} na resposta de um {@code OPEN}: lança com o epoch atual do dono. Na reabertura automática, o epoch
     * do handle está cercado: a rota de escrita e o handle ficam terminais com {@code FENCED}.
     */
    private NgrrdClusterException fenced(SeriesStatusResponse response, long epoch, OpenMode mode) {
        String message = "OPEN de " + seriesKey + " cercado: writerEpoch=" + epoch + " menor que o atual do dono ("
                + response.writerEpoch() + ")" + (response.message() != null ? ": " + response.message() : "");
        NgrrdClusterException failure = new NgrrdClusterException(ErrorCode.FENCED, message);
        if (mode == OpenMode.REOPEN) {
            failFencing(failure, epoch);
        }
        return failure;
    }

    /**
     * Leva a rota de escrita (handle gravável) e o handle ao estado terminal pela cerca, decidida sob {@code epoch}. Uma
     * reabertura velha (o handle ou a rota já subiram para um epoch maior) não cerca nada: a rota ignora o epoch menor
     * e o handle não fecha ({@link #markFenced}).
     */
    private void failFencing(NgrrdClusterException failure, long epoch) {
        if (state.get().writable() && generation != null) {
            dispatcher.fenceRoute(seriesKey, generation, failure.code(), failure.getMessage(), epoch);
        }
        markFenced(failure, epoch);
    }

    /**
     * Sobe o epoch do escritor deste handle para {@code epoch} (matriz do cache, §3.3.4 item 2): drena as amostras do
     * epoch anterior e reabre a série no dono com o epoch novo, que passa a valer nas admissões seguintes. Estrita como
     * a abertura: {@code UNSUPPORTED_BY_NODE} sem a capacidade ou sem eco, {@code FENCED} se o dono já viu um epoch
     * maior (o handle segue com o epoch anterior). Um epoch menor ou igual, ou um handle já fechado, não faz nada: o
     * cache decide de novo. Chamado sob o lock de abertura da chave no cache de handles.
     */
    void raiseWriterEpoch(long epoch) {
        if (epoch <= writerEpoch() || state.get().closed()) {
            return;
        }
        open(new OperationRetry(Commands.OPEN, true), epoch, OpenMode.RAISE);
    }

    /** Epoch do escritor deste handle ({@code 0} = sem epoch). */
    long writerEpoch() {
        return state.get().writerEpoch();
    }

    /** Define o epoch do escritor antes da primeira abertura ({@link #open()}). */
    void initialWriterEpoch(long epoch) {
        if (epoch < 0) {
            throw new IllegalArgumentException("writerEpoch deve ser >= 0: " + epoch);
        }
        if (epoch > 0 && !state.get().writable()) {
            throw new IllegalArgumentException("WriterOptions exige handle gravável (createIfMissing=true): "
                    + seriesKey);
        }
        state.updateAndGet(current -> current.withWriterEpoch(epoch));
    }

    /**
     * Placement usado para posicionar o {@code OPEN}: num handle gravável (aberto com criação), cria a
     * série se preciso ({@code ngrrd.place}); num handle somente leitura, nunca cria —
     * exige que a série já exista ({@link PlacementLookup#resolveExisting}), lançando
     * {@link SeriesNotFoundException} se o líder confirmar que não há placement.
     */
    private SeriesPlacement resolvePlacement(boolean writable, Duration maxWait) {
        if (writable && generation == null)
            return resolver.resolveFresh(seriesKey, definitionHashHex, geometry, maxWait, definitionName);
        try {
            // Reopening a bound handle can only locate its existing generation; it never creates.
            return resolver.resolveExisting(seriesKey, maxWait);
        } catch (SeriesNotFoundException absent) {
            if (writable && generation != null) throw terminal(SeriesStatus.SERIES_DELETED, "series removed: " + seriesKey);
            throw absent;
        }
    }

    /**
     * Reexecuta a abertura remota, absorvendo qualquer falha — usado como callback pelo
     * {@code WriteDispatcher} quando um dono responde {@code NOT_OPEN} a um lote. Nunca lança: o
     * chamador só precisa saber se deu certo.
     *
     * <p>Um handle somente leitura não participa de escritas: devolve {@code false} sem RPC, como se não
     * houvesse handle para a chave. Isso só acontece se escritas de um handle gravável anterior da mesma
     * chave ainda estiverem pendentes quando este ocupou o mapa do cliente.</p>
     */
    boolean reopen() {
        if (!state.get().writable()) {
            return false;
        }
        // Estende com o dono em manutenção, mas só uma reabertura por dono em manutenção espera no pool do
        // dispatcher (e no total reopenParallelism - 1). Sem vaga, a reabertura é a tentativa única liberada pelo
        // portão do dono (sonda, até requestTimeout) ou é adiada sem RPC, com as escritas retidas.
        OperationRetry retry = new OperationRetry(Commands.OPEN,
                maintenance.extendableReopen(clock, retryPolicy.timeout(), requestTimeout));
        try {
            open(retry);
            retry.deadline.finishAttempt(true, retryPolicy);
            maintenance.endDeferredEpisode(seriesKey);
            return true;
        } catch (OperationDeadline.ReopenDeferredException deferred) {
            // Modo degradado: registra o episódio; o estouro do maintenanceTimeout sai aqui ou na varredura do tick.
            maintenance.noteDeferred(seriesKey, this, deferred.nodeId(), deferred.maintenance(), clock.millis());
            LOGGER.log(Level.FINE, "Falha ao reabrir a série " + seriesKey, deferred);
            return false;
        } catch (RuntimeException e) {
            if (retry.deadline.singleAttempt()) {
                // A tentativa única falhou: o backoff do dono avança e a série entra (ou segue) no episódio.
                retry.deadline.finishAttempt(false, retryPolicy);
                maintenance.noteDeferred(seriesKey, this, retry.deadline.attemptNode(),
                        retry.deadline.attemptMaintenance(), clock.millis());
                LOGGER.log(Level.FINE, "Falha ao reabrir a série " + seriesKey, e);
                return false;
            }
            // Com o dono em manutenção a falha é esperada (o dispatcher mantém as escritas e tenta de novo): FINE,
            // como a falha de transporte do envio. O estouro do maintenanceTimeout (D12) volta a ser WARNING, para o
            // operador ver a manutenção que passou do prazo. Fora de manutenção, WARNING com a causa.
            boolean maintenanceExhausted = retry.deadline.extended() && retry.deadline.remainingMs(null) <= 0;
            boolean expected = retry.deadline.extended() || maintenance.view().maintenance(owner).isPresent();
            Level level = expected && !maintenanceExhausted ? Level.FINE : Level.WARNING;
            LOGGER.log(level, "Falha ao reabrir a série " + seriesKey, e);
            return false;
        } finally {
            retry.deadline.releaseReopenSlot();
            retry.deadline.finishAttempt(false, retryPolicy);
        }
    }

    /**
     * Executa {@code action}; se ela descobrir {@link SeriesNotFoundException}, fecha o handle somente
     * leitura ({@link #markTerminal}) antes de relançar. Usado pelos dois caminhos em que uma leitura
     * pode descobrir isso ao reabrir/reposicionar a série sem criar: {@link #handleRetryableStatus} em
     * {@code NOT_OPEN} e {@link #noteWrongOwner} em {@code WRONG_OWNER} sem dono informado.
     */
    private <T> T markingSeriesNotFound(Supplier<T> action) {
        try {
            return action.get();
        } catch (SeriesNotFoundException e) {
            markTerminal(e);
            throw e;
        }
    }

    /**
     * Fecha localmente o handle somente leitura depois de uma falha definitiva — série confirmada ausente
     * ({@link SeriesNotFoundException}) ou dono que não confirmou {@code createIfMissing=false}
     * ({@link ErrorCode#UNSUPPORTED_BY_NODE}): as operações passam a relançar a causa e o handle sai do
     * mapa do cliente ({@link #onClose}, remoção condicional à instância), de modo que um {@code open}
     * posterior refaz o fluxo do zero. Sem {@code CLOSE} remoto. Não faz nada num handle já fechado (a
     * operação em curso recebe a exceção, mas o estado fechado pelo chamador é preservado).
     * Handles graváveis também tornam terminais SERIES_DELETED, QUARANTINED e a rota da geração removida do
     * dispatcher ({@link #terminalForWritable}).
     */
    private void markTerminal(RuntimeException cause) {
        for (;;) {
            State current = state.get();
            if (current.closed() || (current.writable() && !terminalForWritable(cause))) {
                return;
            }
            if (state.compareAndSet(current, current.closedByTerminalFailure(cause))) {
                maintenance.discardDeferredEpisode(seriesKey, this);
                releaseRoute(current);
                onClose.accept(seriesKey, this);
                return;
            }
        }
    }

    /**
     * Causas que fecham um handle gravável: série removida ou em quarentena, cercada ({@code FENCED}) ou com o dono
     * sem a cerca por escritor ({@code UNSUPPORTED_BY_NODE} da rota terminal), ou a rota da sua geração saiu do
     * dispatcher ({@link RouteClosedException}) com o cliente ainda aberto — sem isso o handle ficaria no mapa do
     * cliente falhando com {@code CLOSED} para sempre; fechado, o próximo {@code open} cria a rota nova.
     */
    private boolean terminalForWritable(RuntimeException cause) {
        if (cause instanceof RouteClosedException) {
            return !clientClosed.getAsBoolean();
        }
        // FENCED e UNSUPPORTED_BY_NODE só chegam a um handle gravável pela cerca por escritor (rota terminal).
        return cause instanceof NgrrdClusterException n
                && (n.code() == ErrorCode.SERIES_DELETED || n.code() == ErrorCode.QUARANTINED
                        || n.code() == ErrorCode.FENCED || n.code() == ErrorCode.UNSUPPORTED_BY_NODE);
    }

    void failGeneration(String expected, NgrrdClusterException failure) {
        failGeneration(expected, failure, 0L);
    }

    /**
     * Terminal entregue pelo dispatcher para a geração {@code expected}. Com {@code fencedEpoch > 0} (cerca: o
     * {@code FENCED} de um lote ou a recusa do dono), só fecha se o handle ainda estiver nesse epoch ou abaixo
     * ({@link #markFenced}): uma notificação atrasada nunca fecha o handle que já subiu nem o que o substituiu.
     */
    void failGeneration(String expected, NgrrdClusterException failure, long fencedEpoch) {
        if (!java.util.Objects.equals(generation, expected)) {
            return;
        }
        if (fencedEpoch > 0) {
            markFenced(failure, fencedEpoch);
        } else {
            markTerminal(failure);
        }
    }

    /**
     * Terminal da cerca ({@code FENCED} ou {@code UNSUPPORTED_BY_NODE}) decidido sob {@code fencedEpoch}: fecha o handle
     * só se o epoch dele ainda for {@code <= fencedEpoch}, conferido e trocado num único {@code compareAndSet} do
     * {@link State} (o mesmo valor que a subida de epoch atualiza). Outras causas seguem {@link #markTerminal}.
     */
    private void markFenced(RuntimeException cause, long fencedEpoch) {
        if (!isFenceFailure(cause)) {
            markTerminal(cause);
            return;
        }
        for (;;) {
            State current = state.get();
            if (current.closed() || current.writerEpoch() > fencedEpoch) {
                return;
            }
            if (state.compareAndSet(current, current.closedByTerminalFailure(cause))) {
                maintenance.discardDeferredEpisode(seriesKey, this);
                releaseRoute(current);
                onClose.accept(seriesKey, this);
                return;
            }
        }
    }

    /**
     * Epoch em que a rota foi cercada, quando a falha diz ({@link RouteFencedException}); senão {@code fallback} (o epoch
     * do handle lido antes da operação). Fecha a janela em que o handle já subiu o epoch e a rota ainda não foi limpa:
     * a falha da rota cercada no epoch anterior não fecha o handle novo.
     */
    private static long fencedEpochOf(NgrrdClusterException failure, long fallback) {
        return failure instanceof RouteFencedException fenced ? fenced.fencedEpoch() : fallback;
    }

    private static boolean isFenceFailure(RuntimeException cause) {
        return cause instanceof NgrrdClusterException n
                && (n.code() == ErrorCode.FENCED || n.code() == ErrorCode.UNSUPPORTED_BY_NODE);
    }
    String generationId() { return generation; }

    /** Se o handle ainda pode ser reaproveitado por um {@code open} futuro da mesma chave. */
    boolean isOpen() {
        return !state.get().closed();
    }

    /** Se o handle aceita escrita — aberto com criação; fixo desde a construção. */
    boolean isWritable() {
        return state.get().writable();
    }

    /**
     * Fecha localmente um handle que nunca foi publicado no mapa do cliente — o perdedor de uma abertura
     * concorrente da mesma chave. Sem flush, sem {@code CLOSE} remoto e sem {@link #onClose}: nenhuma
     * escrita passou por ele, e um {@code CLOSE} fecharia no storage a série que o handle vencedor usa.
     */
    void discard() {
        State closedFrom = closeLocally();
        if (closedFrom != null) {
            releaseRoute(closedFrom);
        }
    }

    /**
     * Deixa de ser holder da rota de escrita (só handles graváveis o são), no fim de todo caminho que leva o handle
     * a fechado. Sem holder e ociosa, a rota sai do mapa do dispatcher.
     */
    private void releaseRoute(State closedFrom) {
        if (closedFrom.writable()) {
            dispatcher.endGeneration(seriesKey, generation, this);
        }
    }

    /** Recusa de escrita em handle (ou vista) somente leitura; mensagem única para os dois. */
    static IllegalStateException readOnlyViolation(String seriesKey) {
        return new IllegalStateException("série " + seriesKey + " aberta somente leitura (createIfMissing=false);"
                + " abra com criação para escrever");
    }

    @Override
    public void write(String dsName, Sample sample) {
        ensureWritable();
        long seenEpoch = writerEpoch();
        try {
            dispatcher.checkGeneration(seriesKey, generation);
            dispatcher.enqueue(owner, new SeriesWrite(seriesKey, dsName, sample.tsEpochMs(), sample.value(), generation));
        } catch (NgrrdClusterException e) { markFenced(e, fencedEpochOf(e, seenEpoch)); throw e; }
    }

    /**
     * M3 (nota do Refuter do M1c): callback do {@code WriteDispatcher} quando um {@code WRONG_OWNER}
     * já traz o dono novo — sem isto, {@link #owner} só mudava via {@link #open()}/{@link #noteWrongOwner},
     * então {@link #write} continuava enfileirando no dono antigo até a próxima falha explícita numa
     * operação síncrona (checkpoint/flush/read), invertendo a ordem dos lotes reroteados pelo
     * dispatcher (o backlog "pula na frente" do lote que acabou de ser reenfileirado). Idempotente e
     * seguro contra corrida com {@link #noteWrongOwner}: ambos só fazem uma atribuição simples a um
     * campo {@code volatile}, a pior coisa que pode acontecer é uma delas "vencer" por um instante —
     * a próxima chamada de qualquer uma delas sempre converge para o dono mais recente conhecido.
     */
    void ownerChanged(String newOwnerNodeId) {
        this.owner = Objects.requireNonNull(newOwnerNodeId, "newOwnerNodeId");
    }

    @Override
    public void flush() {
        ensureWritable();
        OperationRetry retry = new OperationRetry(Commands.FLUSH, true);
        long seenEpoch = writerEpoch();
        try { dispatcher.flushGenerationSync(seriesKey, generation, owner, retry.deadline.barrier()); }
        catch (NgrrdClusterException e) { markFenced(e, fencedEpochOf(e, seenEpoch)); throw e; }
        executeSeriesCommand(Commands.FLUSH, retry);
    }

    @Override
    public void checkpoint() {
        ensureWritable();
        OperationRetry retry = new OperationRetry(Commands.CHECKPOINT, true);
        long seenEpoch = writerEpoch();
        try { dispatcher.flushGenerationSync(seriesKey, generation, owner, retry.deadline.barrier()); }
        catch (NgrrdClusterException e) { markFenced(e, fencedEpochOf(e, seenEpoch)); throw e; }
        executeSeriesCommand(Commands.CHECKPOINT, retry);
    }

    @Override
    public SeriesResult read(String dsName, ViewQuery query) {
        return read(dsName, query, null);
    }

    @Override
    public SeriesResult read(String dsName, ViewQuery query, long endExclusiveEpochMs) {
        return read(dsName, query, (Long) endExclusiveEpochMs);
    }

    private SeriesResult read(String dsName, ViewQuery query, Long endExclusiveEpochMs) {
        ensureOpen();
        ReadRequest request = ReadRequest.of(seriesKey, dsName, query, endExclusiveEpochMs).withGeneration(generation);
        OperationRetry retry = new OperationRetry(Commands.READ, false);
        for (;;) {
            retry.remaining();
            String target = owner;
            Reply<ReadResponse> reply = callWithTransportRetry(NodeId.of(target), Commands.READ, request,
                    ReadResponse.class, retry.deadline, true);
            if (reply.moved() != null) {
                owner = reply.moved().ownerNodeId();
                retry.confirmedBy(reply.moved().ownerNodeId());
                continue;
            }
            ReadResponse response = reply.response();
            if (response.status() == SeriesStatus.OK) {
                return response.result();
            }
            handleRetryableStatus(Commands.READ, target, response.status(), response.ownerNodeId(),
                    response.message(), retry);
        }
    }

    @Override
    public Map<String, SeriesResult> read(String presetName) {
        return readPreset(presetName, null);
    }

    @Override
    public Map<String, SeriesResult> read(String presetName, long endExclusiveEpochMs) {
        return readPreset(presetName, endExclusiveEpochMs);
    }

    private Map<String, SeriesResult> readPreset(String presetName, Long endExclusiveEpochMs) {
        ensureOpen();
        ReadPresetRequest request = new ReadPresetRequest(seriesKey, presetName, endExclusiveEpochMs, generation);
        OperationRetry retry = new OperationRetry(Commands.READ_PRESET, false);
        for (;;) {
            retry.remaining();
            String target = owner;
            Reply<ReadPresetResponse> reply = callWithTransportRetry(NodeId.of(target), Commands.READ_PRESET, request,
                    ReadPresetResponse.class, retry.deadline, true);
            if (reply.moved() != null) {
                owner = reply.moved().ownerNodeId();
                retry.confirmedBy(reply.moved().ownerNodeId());
                continue;
            }
            ReadPresetResponse response = reply.response();
            if (response.status() == SeriesStatus.OK) {
                return response.results();
            }
            handleRetryableStatus(Commands.READ_PRESET, target, response.status(), response.ownerNodeId(),
                    response.message(), retry);
        }
    }

    /**
     * Fecha o handle ({@link #close(Duration)} com o {@code closeTimeout} do cliente). Aberto somente
     * leitura, o fechamento é local e síncrono — sem {@code CLOSE} remoto; a série no storage fecha
     * pela ociosidade do próprio storage.
     */
    @Override
    public void close() {
        // B1 (achado do Refuter): usa closeTimeout da config, não retryTimeout — um close() avulso
        // (fora de DefaultNgrrdClusterClient.close(), que sempre chama close(Duration) com o orçamento
        // restante do fechamento compartilhado) segue o mesmo orçamento que o cliente anuncia para
        // "quanto tempo um close pode levar", não o prazo de retentativa de operações normais.
        close(closeTimeout);
    }

    /**
     * Fecha o handle. Num handle somente leitura, o fechamento é LOCAL e síncrono: só sai do mapa do
     * cliente ({@link #onClose}, remoção condicional) e passa a recusar operações — sem flush, sem
     * {@code CLOSE} remoto, sem checkpoint, sem tocar o {@link WriteBuffer}. A série continua aberta no
     * storage até ser fechada pela ociosidade do próprio storage.
     *
     * <p>Num handle gravável (aberto com criação), fecha a série com um ÚNICO orçamento total
     * para flush + CLOSE remoto — usado por {@code DefaultNgrrdClusterClient.close()} para respeitar um
     * orçamento compartilhado entre vários handles (O1).</p>
     *
     * <p>B1 (achado do Refuter): antes, o {@code flushBudget} só limitava o flush — o {@code CLOSE}
     * remoto em seguida usava {@code retryPolicy.timeout()} (minutos, por padrão) como teto próprio,
     * então fechar várias séries cujo dono está morto podia levar muito mais que {@code flushBudget}
     * no total. Agora {@code flushBudget} é o prazo de TUDO: se sobrar orçamento depois do flush, o
     * {@code CLOSE} remoto o usa; se não sobrar (ou se {@link ClusterRpc#isConnected} já disser que o
     * dono está inalcançável), o {@code CLOSE} remoto é pulado (WARN) — {@link #onClose} sempre roda,
     * então a referência local do cliente é liberada de qualquer forma.</p>
     *
     * <p>item 12 (achado do Refuter): package-private — só {@code DefaultNgrrdClusterClient.close()}
     * chama esta sobrecarga; o contrato público de {@link NgrrdHandle} continua sendo só {@link #close()}.</p>
     */
    void close(Duration budget) {
        State closedFrom = closeLocally();
        if (closedFrom == null) {
            return;
        }
        if (!closedFrom.writable()) {
            onClose.accept(seriesKey, this);
            return;
        }
        long deadlineMs = clock.millis() + budget.toMillis();
        try {
            try {
                dispatcher.flushSeriesSync(seriesKey, owner, budget);
            } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "Falha ao drenar buffer de escrita ao fechar a série " + seriesKey, e);
            }
            closeRemote(deadlineMs);
        } finally {
            // Depois do flush/CLOSE: a rota sai do dispatcher quando a última escrita em voo tiver desfecho.
            releaseRoute(closedFrom);
        }
        onClose.accept(seriesKey, this);
    }

    /**
     * {@code CLOSE} remoto até {@code deadlineMs}: pulado (WARNING) se o orçamento já acabou ou se o dono está
     * inalcançável; uma falha só vai para o log (WARNING). Nunca lança.
     */
    private void closeRemote(long deadlineMs) {
        long remainingMs = deadlineMs - clock.millis();
        NodeId ownerNodeId = NodeId.of(owner);
        if (remainingMs <= 0 || !rpc.isConnected(ownerNodeId) || reachability.unreachable(owner)) {
            LOGGER.log(Level.WARNING, "Pulando o CLOSE remoto da série " + seriesKey + " em " + owner
                    + " (orçamento esgotado ou dono inalcançável) — a referência local é liberada mesmo assim");
            return;
        }
        try {
            callWithTransportRetry(ownerNodeId, Commands.CLOSE, new SeriesCommandRequest(seriesKey, generation),
                    SeriesStatusResponse.class, OperationDeadline.fixed(clock, deadlineMs), false);
        } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Falha ao fechar remotamente a série " + seriesKey, e);
        }
    }

    /**
     * Release, etapa 1: leva o handle a fechado localmente, sem flush, sem {@code CLOSE} remoto, sem {@link #onClose}
     * (quem chama já o tirou do mapa do cliente) e sem soltar a rota de escrita — o release solta a rota no fim, depois
     * do dreno. Devolve {@code true} se esta chamada fechou um handle gravável, que passa a ser o holder entregue ao
     * release; {@code false} se o handle é somente leitura ou outro encerramento já tinha vencido (e solta a rota ele
     * mesmo).
     */
    boolean closeForRelease() {
        State closedFrom = closeLocally();
        return closedFrom != null && closedFrom.writable();
    }

    /**
     * Release com {@code checkpoint}: o {@code CHECKPOINT} remoto da geração do handle (já fechado e drenado), com as
     * mesmas retentativas de {@link #checkpoint()} limitadas a {@code budget}. Lança a falha final.
     */
    void checkpointForRelease(Duration budget) {
        executeSeriesCommand(Commands.CHECKPOINT,
                new OperationRetry(Commands.CHECKPOINT, clock.millis() + Math.max(0L, budget.toMillis())));
    }

    /** Release com {@code closeOnNode}: o {@code CLOSE} remoto de {@link #close(Duration)}, limitado a {@code budget}. */
    void closeOnNodeForRelease(Duration budget) {
        closeRemote(clock.millis() + Math.max(0L, budget.toMillis()));
    }

    /** Dono atual conhecido pelo handle. */
    String owner() {
        return owner;
    }

    /**
     * Leva o handle a fechado e devolve o estado de onde saiu, ou {@code null} se outro encerramento
     * (inclusive a descoberta de série ausente) já tinha vencido — só um encerramento executa o
     * fechamento.
     */
    private State closeLocally() {
        for (;;) {
            State current = state.get();
            if (current.closed()) {
                return null;
            }
            if (state.compareAndSet(current, current.closedByCaller())) {
                maintenance.discardDeferredEpisode(seriesKey, this);
                return current;
            }
        }
    }

    private void executeSeriesCommand(String command, OperationRetry retry) {
        for (;;) {
            retry.remaining();
            String target = owner;
            Reply<SeriesStatusResponse> reply = callWithTransportRetry(NodeId.of(target), command,
                    new SeriesCommandRequest(seriesKey, generation), SeriesStatusResponse.class, retry.deadline, true);
            if (reply.moved() != null) {
                owner = reply.moved().ownerNodeId();
                retry.confirmedBy(reply.moved().ownerNodeId());
                continue;
            }
            SeriesStatusResponse response = reply.response();
            if (response.status() == SeriesStatus.OK) {
                return;
            }
            handleRetryableStatus(command, target, response.status(), response.ownerNodeId(), response.message(), retry);
        }
    }

    /** Redirects and reopens can alternate during migration; all share the original deadline. */
    private void handleRetryableStatus(String command, String target, SeriesStatus status, String ownerNodeId,
            String message, OperationRetry retry) {
        switch (status) {
            case SERIES_DELETED, QUARANTINED -> throw terminal(status, message);
            case WRONG_OWNER, NOT_OPEN, MIGRATING -> {
                retry.pause(command, target, status, ownerNodeId, message);
                if (status == SeriesStatus.WRONG_OWNER) {
                    noteWrongOwner(target, ownerNodeId, retry);
                } else if (status == SeriesStatus.MIGRATING && target.equals(retry.confirmedOwner)) {
                    // Deixa de ser o dono na virada: a dica que ele der depois não contradiz o líder.
                    retry.confirmedOwner = null;
                } else if (status == SeriesStatus.NOT_OPEN) {
                    // Unlike the dispatcher's boolean callback, preserve failures and the caller's budget.
                    markingSeriesNotFound(() -> {
                        open(retry);
                        return null;
                    });
                }
            }
            default -> throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                    message != null ? message : (command + " respondeu " + status));
        }
    }

    /** Per-invocation state, also used by nested OPENs. Never shared between concurrent callers. */
    private final class OperationRetry {
        private final String operation;
        /** Prazo da operação, compartilhado com a espera das escritas e os OPENs aninhados. */
        private final OperationDeadline deadline;
        private int attempts;
        private SeriesStatus lastStatus;
        /** Mensagem do storage junto de {@link #lastStatus}, ou {@code null}. */
        private String lastCause;
        /** Nós que responderam {@code WRONG_OWNER} com dono informado nesta operação, na ordem. */
        private final Set<String> redirectedBy = new LinkedHashSet<>();
        /**
         * Dono {@code ACTIVE} informado pelo líder nesta operação; uma dica divergente dele é contraditória, e ele vale
         * se a consulta de desempate falhar.
         */
        private String confirmedOwner;
        /** {@code WRONG_OWNER} com dono informado recebidos nesta operação. */
        private int redirects;

        /**
         * Prazo {@code retryTimeout} a partir de agora; com {@code extendable} ({@code open}, {@code flush},
         * {@code checkpoint}), estendido até {@code maintenanceTimeout} se a operação observar o dono em manutenção.
         */
        private OperationRetry(String operation, boolean extendable) {
            this(operation, extendable ? maintenance.extendable(clock, retryPolicy.timeout())
                    : OperationDeadline.fixed(clock, clock.millis() + retryPolicy.timeout().toMillis()));
        }

        /** Com prazo explícito ({@code deadlineMs} no {@link #clock} do handle), por exemplo o de um release. */
        private OperationRetry(String operation, long deadlineMs) {
            this(operation, OperationDeadline.fixed(clock, deadlineMs));
        }

        /** Com um prazo já montado, por exemplo o de reabertura ({@link ClientMaintenance#extendableReopen}). */
        private OperationRetry(String operation, OperationDeadline deadline) {
            this.operation = operation;
            this.deadline = deadline;
        }

        /** O líder respondeu: {@code leaderOwner} é o dono, ou {@code null} se ele não informou um dono ativo. */
        private void confirmedBy(String leaderOwner) {
            confirmedOwner = leaderOwner;
            redirectedBy.clear();
        }

        /** Tempo restante, conferindo a manutenção do dono atual do handle. */
        private Duration remaining() {
            return remaining(owner);
        }

        /** Tempo restante, conferindo a manutenção de {@code node} ({@code null} não confere). */
        private Duration remaining(String node) {
            long remainingMs = deadline.remainingMs(node);
            if (remainingMs <= 0) {
                if (deadline.extended()) {
                    throw maintenanceExpired();
                }
                ErrorCode code = lastStatus == SeriesStatus.MIGRATING ? ErrorCode.MIGRATING
                        : lastStatus == SeriesStatus.WRONG_OWNER ? ErrorCode.WRONG_OWNER
                        : lastStatus == SeriesStatus.NOT_LEADER ? ErrorCode.NO_LEADER : ErrorCode.TIMEOUT;
                throw new NgrrdClusterException(code, "prazo de retentativa esgotado em " + operation
                        + " de " + seriesKey + " (último status: " + lastStatus + StorageCause.suffix(lastCause) + ")");
            }
            return Duration.ofMillis(remainingMs);
        }

        /** Estouro do prazo estendido por manutenção, com a causa da última recusa, se houver. */
        private NgrrdClusterException maintenanceExpired() {
            NgrrdClusterException timeout = deadline.maintenanceTimeout(null);
            return lastCause == null ? timeout : new NgrrdClusterException(timeout.code(), timeout.getMessage()
                    + " (último status: " + lastStatus + StorageCause.suffix(lastCause) + ")");
        }

        private void pause(String command, String target, SeriesStatus status, String ownerHint, String cause) {
            lastStatus = status;
            lastCause = cause;
            attempts++;
            LOGGER.log(Level.FINE, () -> "Retry " + operation + " series=" + seriesKey + " command=" + command
                    + " target=" + target + " status=" + status + " ownerHint=" + ownerHint
                    + " attempt=" + attempts + " remainingMs=" + Math.max(0L, deadline.remainingMs(null)));
            Duration remaining = remaining();
            Duration backoff = retryPolicy.backoffFor(attempts);
            sleepQuietly(backoff.compareTo(remaining) > 0 ? remaining : backoff);
            remaining();
        }
    }

    /**
     * Retries transport failures without letting an RPC or backoff exceed the caller's deadline. Com o prazo estendido
     * por manutenção, só ele limita a retentativa (sem o corte por {@code retryPolicy.exhausted}), e o estouro é o
     * {@code TIMEOUT} de manutenção.
     *
     * <p>Com {@code followOwner}, um nó que não responde faz a chamada perguntar o dono ao líder: antes da primeira
     * tentativa, se o envio de escritas já o deu como inalcançável, com até um quarto do prazo restante, se
     * {@link #claimPriorAsk} der a vez; senão, no estouro de prazo de uma tentativa ou depois de duas falhas com
     * {@value #OWNER_FAILING_FOR_MS} ms de falha contínua, e de novo a cada {@value #OWNER_ASK_GAP_MS} ms. Enquanto não
     * pergunta, cada tentativa gasta no máximo três quartos do prazo restante, e o resto fica para a pergunta que a
     * segue, se der pelo menos {@value #MIN_ASK_RESERVE_MS} ms: a operação acha o dono novo mesmo com
     * {@code retryTimeout} menor que {@code requestTimeout}. O prazo restante, nessas frações, é o menor entre o da
     * operação e o que sobra do {@code retryTimeout} desta chamada; estendido por manutenção, só o primeiro. Outro dono
     * encerra a chamada com {@link Reply#moved()}; sem resposta do líder, ou com o mesmo dono, a retentativa segue até o
     * prazo. A tentativa única de reabertura nunca pergunta.</p>
     */
    private <R> Reply<R> callWithTransportRetry(NodeId target, String command, Object body, Class<R> responseType,
            OperationDeadline deadline, boolean followOwner) {
        long startedAt = clock.millis();
        int attempt = 0;
        long firstFailureAt = 0L;
        boolean ownerAsked = false;
        long ownerAskedAt = 0L;
        for (;;) {
            long remainingMs = deadline.remainingMs(target.value());
            if (remainingMs <= 0) {
                if (deadline.extended()) {
                    throw deadline.maintenanceTimeout(null);
                }
                throw new NgrrdClusterException(ErrorCode.TIMEOUT, "prazo esgotado em " + command + " de " + seriesKey);
            }
            boolean mayAsk = followOwner && !ownerAsked && !deadline.singleAttempt();
            // O prazo que a chamada tem de fato: sem extensão, o corte por retryPolicy.exhausted vem antes do prazo da
            // operação quando este é maior (checkpoint de um release).
            long askBudgetMs = deadline.extended() ? remainingMs
                    : Math.min(remainingMs, retryPolicy.timeout().toMillis() - (clock.millis() - startedAt));
            if (mayAsk && attempt == 0 && reachability.unreachable(target.value())
                    && claimPriorAsk(target.value())) {
                ownerAsked = true;
                ownerAskedAt = clock.millis();
                SeriesPlacement moved;
                try {
                    // Só uma parte do prazo: com o líder lento, ainda sobra tempo de tentar o próprio nó.
                    moved = askMovedOwner(target.value(), askBudgetMs / PRIOR_ASK_SHARE);
                } finally {
                    reachability.releaseAsk(target.value());
                }
                if (moved != null) {
                    return new Reply<>(null, moved);
                }
                // A consulta gastou parte do prazo: confere de novo antes da tentativa.
                continue;
            }
            // Sem ter perguntado, a tentativa deixa ao líder a mesma parte do prazo. Vale para qualquer nó: um que ninguém
            // deu como inalcançável também pode não responder, e gastar o prazo todo nele impediria a pergunta.
            long askReserveMs = mayAsk ? askBudgetMs / PRIOR_ASK_SHARE : 0L;
            long attemptCeilingMs = askReserveMs >= MIN_ASK_RESERVE_MS ? askBudgetMs - askReserveMs : remainingMs;
            Duration attemptTimeout = Duration.ofMillis(
                    Math.max(1L, Math.min(requestTimeout.toMillis(), attemptCeilingMs)));
            try {
                return new Reply<>(rpc.call(target, command, body, responseType, attemptTimeout), null);
            } catch (NgrrdClusterException e) {
                attempt++;
                if (!TransportRetry.isTransportFailure(e) || deadline.singleAttempt()) {
                    throw e;
                }
                long deadlineMs = deadline.deadlineMs(target.value());
                long now = clock.millis();
                if (now >= deadlineMs) {
                    throw deadline.extended() ? deadline.maintenanceTimeout(e) : e;
                }
                if (!deadline.extended() && retryPolicy.exhausted(startedAt, now)) {
                    throw e;
                }
                if (attempt == 1) {
                    firstFailureAt = now;
                }
                boolean failingLong = e.code() == ErrorCode.TIMEOUT
                        || (attempt >= 2 && now - firstFailureAt >= OWNER_FAILING_FOR_MS);
                if (followOwner && failingLong && (!ownerAsked || now - ownerAskedAt >= OWNER_ASK_GAP_MS)) {
                    ownerAsked = true;
                    ownerAskedAt = now;
                    SeriesPlacement moved = askMovedOwner(target.value(), deadlineMs - now);
                    if (moved != null) {
                        return new Reply<>(null, moved);
                    }
                    now = clock.millis();
                    if (now >= deadlineMs) {
                        throw deadline.extended() ? deadline.maintenanceTimeout(e) : e;
                    }
                }
                long backoffCeilingMs = deadlineMs - now;
                Duration backoff = retryPolicy.backoffFor(attempt);
                Duration clampedBackoff = backoff.toMillis() > backoffCeilingMs
                        ? Duration.ofMillis(backoffCeilingMs) : backoff;
                TransportRetry.awaitConnectionOrBackoff(rpc, target, clampedBackoff);
            }
        }
    }

    /**
     * A vez da consulta prévia sobre {@code node}, que está inalcançável: uma por handle a cada
     * {@value #OWNER_ASK_GAP_MS} ms, e o teto de consultas simultâneas por nó ({@link OwnerReachability#claimAsk}). Com
     * {@code true}, quem chamou devolve a vez com {@link OwnerReachability#releaseAsk}.
     */
    private boolean claimPriorAsk(String node) {
        long now = clock.millis();
        long last = lastPriorAskMs.get();
        if ((last != Long.MIN_VALUE && now - last < OWNER_ASK_GAP_MS) || !reachability.claimAsk(node)) {
            return false;
        }
        if (!lastPriorAskMs.compareAndSet(last, now)) {
            // Outra operação do mesmo handle acabou de perguntar.
            reachability.releaseAsk(node);
            return false;
        }
        return true;
    }

    /**
     * {@code target} não responde: pergunta ao líder quem é o dono, por no máximo {@code remainingMs}, o
     * {@code requestTimeout} e {@link WriteDispatcher#OWNER_LOOKUP_MAX_WAIT}. Devolve o placement se for
     * {@code ACTIVE} em outro nó, já com o dispatcher avisado; {@code null} em qualquer outro caso (mesmo dono, migrando,
     * ausente, líder indisponível ou sem a consulta), em que a operação segue em {@code target}. Não troca
     * {@link #owner}: quem chama troca, e na reabertura só o {@code OPEN} aceito o faz (a conferência de
     * {@code write.fencing} compara o dono novo com o atual).
     */
    private SeriesPlacement askMovedOwner(String target, long remainingMs) {
        long maxWaitMs = Math.min(remainingMs,
                Math.min(requestTimeout.toMillis(), WriteDispatcher.OWNER_LOOKUP_MAX_WAIT.toMillis()));
        long ask = reachability.nextAsk();
        SeriesPlacement placement;
        try {
            placement = resolver.resolveExistingAtLeader(seriesKey, Duration.ofMillis(Math.max(1L, maxWaitMs)));
        } catch (SeriesNotFoundException absent) {
            // Um líder recém-eleito e atrasado pode não a conhecer; quem decide é o dono.
            if (generation != null) {
                reachability.leaderWithoutOwner(seriesKey, generation, ask);
            }
            return null;
        } catch (RuntimeException e) {
            LOGGER.log(Level.FINE, e, () -> "Falha ao consultar no líder o dono de " + seriesKey + " com " + target
                    + " sem responder");
            return null;
        }
        if (placement == null) {
            return null;
        }
        String confirmed = placement.ownerNodeId();
        if (placement.state() != PlacementState.ACTIVE) {
            if (generation != null) {
                reachability.leaderWithoutOwner(seriesKey, generation, ask);
            }
            return null;
        }
        if (generation != null) {
            reachability.leaderConfirmed(seriesKey, generation, confirmed, ask);
        }
        if (confirmed.equals(target)) {
            return null;
        }
        LOGGER.log(Level.FINE, () -> target + " não responde; o líder informou " + confirmed + " como dono de "
                + seriesKey);
        return placement;
    }

    /**
     * Redireciona depois de um {@code WRONG_OWNER} de {@code target}. Com o dono informado e uma cadeia de
     * saltos plausível, segue com ele. Com uma dica contraditória (#177 — o destino com a réplica do catálogo
     * atrasada aponta a origem, que aponta o destino), confirma o dono no líder
     * ({@link #confirmOwnerAtLeader}). Sem dono, um handle gravável já vinculado procura sua geração
     * existente ({@link PlacementLookup#resolveExisting}); um handle somente leitura confirma direto com o líder
     * ({@link PlacementLookup#resolveExistingAtLeader}) — a réplica local pode estar atrasada e devolveria o
     * mesmo dono até o prazo se esgotar. Ausente no líder, a leitura termina em
     * {@link SeriesNotFoundException} com {@code NOT_PLACED} e o handle se fecha.
     */
    private void noteWrongOwner(String target, String newOwnerNodeId, OperationRetry retry) {
        if (newOwnerNodeId != null) {
            boolean contradictory = newOwnerNodeId.equals(target)
                    || retry.redirectedBy.contains(newOwnerNodeId)
                    || (retry.confirmedOwner != null && !newOwnerNodeId.equals(retry.confirmedOwner))
                    || retry.redirects >= WriteDispatcher.MAX_REDIRECT_HOPS;
            retry.redirects++;
            retry.redirectedBy.add(target);
            if (contradictory) {
                confirmOwnerAtLeader(target, newOwnerNodeId, retry);
                return;
            }
            resolver.noteOwner(seriesKey, newOwnerNodeId);
            owner = newOwnerNodeId;
            return;
        }
        resolver.invalidate(seriesKey);
        if (state.get().writable()) {
            owner = resolvePlacement(true, retry.remaining()).ownerNodeId();
        } else {
            owner = markingSeriesNotFound(() -> resolver.resolveExistingAtLeader(seriesKey, retry.remaining()))
                    .ownerNodeId();
        }
    }

    /**
     * Desempata no líder uma dica de dono contraditória, com prazo {@code min(restante, requestTimeout)}:
     * encontrado, o dono do líder passa a ser o alvo e o dono confirmado da operação; ausente, um handle
     * gravável já vinculado termina com {@code SERIES_DELETED} e um somente leitura se fecha com
     * {@code NOT_PLACED}. Se a consulta falha, vale o dono que o líder já confirmou nesta operação, porque a dica de um
     * nó com a réplica atrasada não vence a palavra dele; sem nenhum, segue a dica recebida. A pausa exponencial e o
     * prazo da operação seguem valendo.
     */
    private void confirmOwnerAtLeader(String target, String hint, OperationRetry retry) {
        Duration remaining = retry.remaining();
        Duration maxWait = remaining.compareTo(requestTimeout) < 0 ? remaining : requestTimeout;
        boolean writable = state.get().writable();
        long ask = reachability.nextAsk();
        SeriesPlacement confirmed;
        try {
            confirmed = writable ? resolver.resolveExistingAtLeader(seriesKey, maxWait)
                    : markingSeriesNotFound(() -> resolver.resolveExistingAtLeader(seriesKey, maxWait));
        } catch (SeriesNotFoundException absent) {
            if (!writable) {
                throw absent;
            }
            if (generation != null) throw terminal(SeriesStatus.SERIES_DELETED, "series removed: " + seriesKey);
            resolver.invalidate(seriesKey);
            owner = resolvePlacement(true, retry.remaining()).ownerNodeId();
            return;
        } catch (NgrrdClusterException e) {
            // Sem dono confirmado nem autoridade, segue a dica: ficar em `target` prenderia a operação num nó que talvez
            // não seja o dono (ex.: o dono real com réplica atrasada apontou para cá). A pausa exponencial e o prazo da
            // operação continuam valendo, e a próxima contradição consulta o líder de novo.
            String fallback = retry.confirmedOwner != null ? retry.confirmedOwner : hint;
            LOGGER.log(Level.FINE, e, () -> "Falha ao confirmar no líder o dono de " + seriesKey + " (dicas "
                    + retry.redirectedBy + " → " + hint + "); seguindo em " + fallback);
            resolver.noteOwner(seriesKey, fallback);
            owner = fallback;
            return;
        }
        LOGGER.log(Level.FINE, () -> "Dicas de dono contraditórias para " + seriesKey + " (" + retry.redirectedBy
                + " → " + hint + "); o líder confirmou " + confirmed.ownerNodeId());
        owner = confirmed.ownerNodeId();
        // Só um dono ACTIVE fica confirmado: a origem de uma migração deixa de ser o dono na virada, e com o líder fora a
        // operação não pode ficar presa nela contra a dica que ela mesma dá.
        retry.confirmedBy(confirmed.state() == PlacementState.ACTIVE ? confirmed.ownerNodeId() : null);
        if (generation == null) {
            return;
        }
        if (confirmed.state() == PlacementState.ACTIVE) {
            reachability.leaderConfirmed(seriesKey, generation, confirmed.ownerNodeId(), ask);
        } else {
            reachability.leaderWithoutOwner(seriesKey, generation, ask);
        }
    }

    private NgrrdClusterException terminal(SeriesStatus status, String message) {
        if (status == SeriesStatus.SERIES_DELETED) resolver.noteDeleted(seriesKey, generation);
        NgrrdClusterException failure = new NgrrdClusterException(status == SeriesStatus.QUARANTINED
                ? ErrorCode.QUARANTINED : ErrorCode.SERIES_DELETED, message == null ? status.name() : message);
        markTerminal(failure);
        resolver.invalidate(seriesKey);
        return failure;
    }

    private void ensureOpen() {
        ensureOpen(state.get());
    }

    /** Recusa operações num handle (ou cliente) fechado, a partir de uma única leitura do estado. */
    private void ensureOpen(State current) {
        if (clientClosed.getAsBoolean()) {
            throw new NgrrdClusterException(ErrorCode.CLOSED, "cliente do cluster ngrrd já foi fechado: " + seriesKey);
        }
        RuntimeException terminal = current.terminalCause();
        if (terminal instanceof SeriesNotFoundException notFound) {
            throw new SeriesNotFoundException(seriesKey, notFound.reason());
        }
        if (terminal instanceof NgrrdClusterException failure) {
            throw new NgrrdClusterException(failure.code(), failure.getMessage(), failure.unavailableNodeIds(), failure);
        }
        if (current.closed()) {
            throw new NgrrdClusterException(ErrorCode.CLOSED, "handle fechado: " + seriesKey);
        }
    }

    /** Recusa, antes de qualquer outra checagem, operações de escrita em handle somente leitura. */
    private void ensureWritable() {
        State current = state.get();
        if (!current.writable()) {
            throw readOnlyViolation(seriesKey);
        }
        ensureOpen(current);
    }

    private static void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(Math.max(1L, duration.toMillis()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new NgrrdClusterException(ErrorCode.CLOSED, "interrompido aguardando retentativa", e);
        }
    }
}
