package dev.nishisan.utils.oss;

import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesResult;
import dev.nishisan.utils.oss.api.ViewQuery;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Contrato público de operação de um pipeline ngrrd já configurado. Devolvido
 * por {@link Ngrrd#fromYaml(java.nio.file.Path,
 * dev.nishisan.utils.oss.storage.StorageFactory.StorageBindings, java.util.Map)}.
 *
 * <p>O escopo é o da série identificada pelas {@code tags} fornecidas — o
 * handle resolve {@code seriesKey} via {@code IdentitySpec.seriesKeyTemplate}.</p>
 *
 * <h2>Concorrência</h2>
 *
 * <p>O handle é seguro para <strong>1 writer lógico + N readers</strong> no
 * mesmo processo, sem serialização externa:</p>
 *
 * <ul>
 *   <li>{@link #read(String, ViewQuery)} (e variantes) pode ser chamado por N
 *       threads concorrentes entre si e com {@link #write(String, Sample)} /
 *       {@link #checkpoint()}. Cada leitura observa um estado consistente da
 *       série (ponteiros do ring e células sempre coerentes entre si); leituras
 *       não bloqueiam umas às outras.</li>
 *   <li>{@link #write(String, Sample)} é thread-safe (enfileira para a worker
 *       thread única do writer), mas a série permanece single-writer lógico:
 *       se múltiplas threads escreverem, a ordem relativa entre elas é
 *       indefinida — o que importa para counters/derives é a ordem temporal
 *       das amostras.</li>
 *   <li>{@link #checkpoint()} / {@link #flush()} são síncronos: drenam a fila
 *       do writer antes de retornar.</li>
 *   <li>{@link #checkpointAsync()} enfileira o mesmo checkpoint e devolve na hora;
 *       a future conclui depois das escritas enfileiradas antes dela.
 *       {@link #checkpointAsyncTimed()} faz o mesmo e devolve os tempos medidos.</li>
 * </ul>
 *
 * <p><strong>Visibilidade por backend:</strong> no disco local, CDPs de passos
 * já fechados tornam-se legíveis assim que o passo fecha; o CDP em progresso
 * (parcial) torna-se legível após {@link #checkpoint()}. No S3, toda leitura
 * reflete o último {@link #checkpoint()} publicado (PUT atômico) — nada fica
 * visível entre checkpoints.</p>
 *
 * <p><strong>Fora do contrato:</strong> ler ou escrever a mesma série por um
 * segundo handle ou processo concorrente ao writer. O objeto {@code .ngrr}
 * sofre escrita in-place no disco (um segundo processo leitor pode observar
 * estado rasgado) e read-modify-write no S3 (dois writers causam perda
 * silenciosa, last-write-wins). O invariante "um writer por série" permanece;
 * todo acesso concorrente deve passar pelo mesmo handle.</p>
 *
 * <p>{@link #close()} faz shutdown ordenado: materializa o CDP em progresso,
 * torna o objeto da série durável e encerra a thread do writer. O handle não
 * deve ser usado após {@code close()}. Em série
 * {@link dev.nishisan.utils.oss.api.Durability#OS_CACHE} é no fechamento que
 * ocorre o {@code fsync}: o {@link #checkpoint()} dela só grava no cache do
 * sistema.</p>
 */
public interface NgrrdHandle extends AutoCloseable {

    /** chave da série utilizada por este handle. */
    String seriesKey();

    /** Enfileira uma amostra para o DS raw indicado. */
    void write(String dsName, Sample sample);

    /** Equivalente a {@link #checkpoint()} no formato de série única. */
    void flush();

    /**
     * Materializa o CDP em progresso como parcial, mantendo o estado vivo.
     * Semântica rrdtool-like: o dado fica legível antes do passo do RRA fechar.
     *
     * <p>Em série {@link dev.nishisan.utils.oss.api.Durability#FSYNC} (padrão),
     * também torna o objeto da série durável (fsync no disco / PUT no S3). Em
     * {@link dev.nishisan.utils.oss.api.Durability#OS_CACHE} (não aceita no S3),
     * só grava no cache do sistema, e o {@code fsync} ocorre no
     * {@link #close()}.</p>
     *
     * <p>É um no-op quando nenhuma amostra foi aplicada desde o último
     * checkpoint (idle-skip): a re-emissão parcial seria byte-idêntica, então
     * ela e o {@code fsync}/{@code PUT} são pulados. Não há perda de
     * visibilidade — o slot em progresso já reflete o último estado
     * materializado.</p>
     */
    void checkpoint();

    /**
     * Versão assíncrona de {@link #checkpoint()}: enfileira o checkpoint atrás das
     * escritas já aceitas e devolve uma future, sem esperar o I/O de durabilidade.
     * Permite ao chamador soltar os próprios locks antes de esperar.
     *
     * <p>A future conclui com sucesso quando o checkpoint termina (ou é um no-op de
     * idle-skip) e falha com a mesma exceção que {@link #checkpoint()} lançaria.
     * Handle já fechado: future concluída com sucesso, como {@link #checkpoint()}.
     * Callbacks encadeados nela podem rodar na thread do writer ou, com executor de
     * force configurado ({@code NgrrdBlob.Builder.checkpointForceExecutor}), na thread
     * desse executor: devem ser curtos e nunca bloquear.</p>
     *
     * <p>O padrão desta interface executa {@link #checkpoint()} de forma síncrona na
     * thread chamadora e devolve a future já concluída (ou falha com a exceção):
     * serve às implementações que não têm fila própria, como um handle remoto. O
     * handle local devolvido por {@link Ngrrd} sobrescreve com a versão que não
     * bloqueia.</p>
     *
     * @return future concluída quando o checkpoint termina
     */
    default CompletableFuture<Void> checkpointAsync() {
        try {
            checkpoint();
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Como {@link #checkpointAsync()}, com os tempos medidos ({@link CheckpointTiming}).
     *
     * <p>O padrão desta interface não mede nada: devolve {@link CheckpointTiming#NONE}
     * quando {@link #checkpointAsync()} conclui (e falha como ela). O handle local
     * devolvido por {@link Ngrrd} sobrescreve com a medida real. Callbacks encadeados
     * na future podem rodar na thread do writer ou na thread do executor de force
     * ({@code NgrrdBlob.Builder.checkpointForceExecutor}): devem ser curtos e nunca
     * bloquear.</p>
     *
     * @return future com os tempos, concluída quando o checkpoint termina
     */
    default CompletableFuture<CheckpointTiming> checkpointAsyncTimed() {
        return checkpointAsync().thenApply(v -> CheckpointTiming.NONE);
    }

    /**
     * Tempos de um checkpoint ({@link #checkpointAsyncTimed()}).
     *
     * @param queueWaitNanos do enfileiramento do checkpoint até o início do force. Inclui a
     *                       fila FIFO da série, a fila do pool de writers, a materialização
     *                       dos parciais e, com executor de force, a fila desse executor. Num
     *                       checkpoint coalescido, a espera até o writer processá-lo
     * @param forceNanos     duração do force; {@code 0} quando não houve force (coalescido,
     *                       ou durabilidade {@code OS_CACHE})
     * @param coalesced      {@code true} quando nenhuma amostra nova exigiu force (idle-skip)
     */
    record CheckpointTiming(long queueWaitNanos, long forceNanos, boolean coalesced) {

        /** Sem medida: implementações sem fila própria, handle fechado ou checkpoint concluído pelo fechamento. */
        public static final CheckpointTiming NONE = new CheckpointTiming(0, 0, true);
    }

    /** Lê uma série materializada com base em uma {@link ViewQuery} explícita. */
    SeriesResult read(String dsName, ViewQuery query);

    /** Executa um preset declarativo, retornando uma série por DS listado. */
    Map<String, SeriesResult> read(String presetName);

    /**
     * Variante de {@link #read(String)} com {@code endExclusiveEpochMs}
     * explícito — útil para testes/replays determinísticos onde
     * {@link System#currentTimeMillis()} não reflete o range desejado.
     */
    Map<String, SeriesResult> read(String presetName, long endExclusiveEpochMs);

    /**
     * Variante de {@link #read(String, ViewQuery)} com {@code endExclusiveEpochMs}
     * explícito.
     */
    SeriesResult read(String dsName, ViewQuery query, long endExclusiveEpochMs);

    /**
     * Stop without a final checkpoint, before deletion. Unsupported implementations must fail closed.
     *
     * <p>No handle local, lança {@link IllegalStateException} enquanto um force do checkpoint,
     * preso no fechamento, continuar em voo sobre a região; terminado o force, uma nova chamada
     * volta normalmente (ver {@code NgrrdWriter.closeForDeletion()}).</p>
     */
    default void closeForDeletion() { throw new UnsupportedOperationException("closeForDeletion"); }

    /**
     * Fecha o handle (ver o Javadoc da interface).
     *
     * @throws dev.nishisan.utils.oss.writer.WriterAbandonedException no handle local, se o fechamento encontrou um force do
     *         checkpoint preso e encerrou o writer sem checkpoint final (amostras desde o último
     *         checkpoint podem ter sido perdidas). Repassada sem embrulho e lançada em toda chamada
     *         seguinte; descarte o handle (ver {@code NgrrdWriter.close()})
     */
    @Override
    void close();
}
