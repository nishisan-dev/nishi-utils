package dev.nishisan.utils.oss.cluster.node;

import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;

/**
 * Causa de uma tentativa de exclusão de série que falhou. Alimenta as métricas
 * {@code seriesDelete.attemptFailed.<CAUSA>} do nó.
 */
enum DeleteFailureCause {
    /** O nó não é o líder sincronizado ({@code NO_LEADER} em {@code ensureLeader}). */
    NO_LEADER,
    /** RPC de fase da exclusão estourou o prazo. */
    TIMEOUT,
    /** Participante recusou o prepare, não tem status/capacidade {@code series.delete} ou falhou na fase. */
    PARTICIPANT,
    /** A reserva de exclusão mudou durante a operação ({@link StaleReservationException}). */
    STALE,
    /**
     * Participante com bytes da série de outra geração, ou sem entrada no journal, numa exclusão já confirmada
     * ({@link GenerationConflictException}): o líder para e alarma {@code NGRRD_DELETE_STUCK}.
     */
    GENERATION_CONFLICT,
    /** Qualquer outra exceção. */
    OTHER;

    /** Reserva de exclusão obsoleta: outra geração ou outra operação ocupa o placement. */
    static final class StaleReservationException extends IllegalStateException {
        StaleReservationException() { super("stale deletion reservation"); }
    }

    /**
     * Conflito de geração num participante sondado depois de uma fase confirmada que falhou: ele tem bytes da
     * série que não são, comprovadamente, da geração em exclusão. A mensagem é a do alarme
     * {@code NGRRD_DELETE_STUCK}.
     */
    static final class GenerationConflictException extends IllegalStateException {
        GenerationConflictException(String message) { super(message); }
    }

    /** Status de um nó do catálogo ausente ao montar a lista de participantes. */
    static final class MissingNodeStatusException extends IllegalStateException {
        MissingNodeStatusException(String nodeId) { super("missing status: " + nodeId); }
    }

    /** Classifica a falha de uma tentativa de exclusão. */
    static DeleteFailureCause of(Throwable failure) {
        if (failure instanceof StaleReservationException) return STALE;
        if (failure instanceof GenerationConflictException) return GENERATION_CONFLICT;
        if (failure instanceof MissingNodeStatusException) return PARTICIPANT;
        if (failure instanceof NgrrdClusterException cluster) {
            ErrorCode code = cluster.code();
            if (code == ErrorCode.NO_LEADER) return NO_LEADER;
            if (code == ErrorCode.TIMEOUT) return TIMEOUT;
            if (code == ErrorCode.REMOTE_ERROR || code == ErrorCode.UNSUPPORTED_BY_NODE) return PARTICIPANT;
        }
        return OTHER;
    }
}
