package dev.nishisan.utils.oss.cluster.protocol;
/**
 * Inventory probe also fences placement while crash recovery is pending.
 *
 * @param phase fase da entrada do journal local da série ({@code SeriesLifecycleJournal.Phase#name()}), ou
 *              {@code null} sem entrada. Campo opcional e aditivo da 8.16.0: um participante de versão anterior não
 *              o envia, e a resposta dele chega com {@code null} (o codec ignora campos desconhecidos e deixa os
 *              ausentes nulos). Quem lê não distingue "sem entrada" de "versão anterior" e trata os dois do mesmo
 *              jeito.
 */
public record SeriesInspectResponse(boolean exists, boolean quarantined, String generationId, boolean deleting,
        String phase) {

    /** Forma da 8.15, sem {@code phase}. */
    public SeriesInspectResponse(boolean exists, boolean quarantined, String generationId, boolean deleting) {
        this(exists, quarantined, generationId, deleting, null);
    }
}
