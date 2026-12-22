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

package dev.nishisan.utils.oss.cluster.api;

/**
 * Opções do escritor de uma série (8.16.0): o {@code writerEpoch} com que o cliente abre a série e escreve nela,
 * para a cerca por escritor ({@code FENCED}).
 *
 * <p><b>Semântica.</b> O dono da série guarda, por geração, o maior epoch que viu. Um {@code open} ou uma escrita
 * com epoch menor recebe {@link ErrorCode#FENCED}; com epoch igual ou maior, segue (o maior passa a valer). Um
 * escritor zumbi, que perdeu a posse e continua enviando amostras, é barrado assim que outro escritor abre a série com
 * epoch maior. Cada amostra leva o epoch vigente quando foi admitida em {@code write()}, e o cliente nunca a reenvia
 * com outro: as amostras de um epoch cercado falham com {@code FENCED} nas marcas
 * ({@code WriteMarkResult.failuresByStatus()}) e nas barreiras ({@code flush}/{@code checkpoint}), e o handle fica
 * terminal. Um novo {@code open} com epoch {@code >=} o do dono limpa a série.</p>
 *
 * <p><b>Abertura.</b> Com {@code WriterOptions}, o dono precisa anunciar a capacidade {@code write.fencing} e
 * confirmar a cerca na resposta; sem uma ou outra, o {@code open} lança {@link ErrorCode#UNSUPPORTED_BY_NODE}. O
 * mesmo vale quando o cliente segue a série para outro dono (redirecionamento). Um handle já aberto com epoch menor é
 * reaberto com o novo, depois de esperar, dentro do prazo do próprio {@code open}, as amostras admitidas sob o
 * anterior; um {@code open} com epoch menor que o do handle aberto lança {@code FENCED} sem ir ao dono; um
 * {@code open} sem {@code WriterOptions} reaproveita o handle e mantém o epoch dele. {@code WriterOptions} exige
 * handle gravável: com {@code createIfMissing=false} (somente leitura), o {@code open} lança
 * {@link IllegalArgumentException} antes de ir ao dono, e nada é cercado.</p>
 *
 * <p><b>Reabertura e envio sem eco.</b> Se o dono deixar de confirmar a cerca numa reabertura automática ou num
 * lote (por exemplo, um nó revertido para uma versão anterior), a série passa a ser tratada como não cercada: o
 * cliente registra {@code WARNING NGRRD_WRITER_UNFENCED} e conta a série em {@code unfencedSeries}
 * ({@link ClientMetricsSnapshot}). Por padrão a escrita continua; com {@code client.requireFencing: true}
 * ({@link NgrrdClusterConfig#requireFencing()}), a série fica terminal com {@code UNSUPPORTED_BY_NODE}.
 * A detecção vem da resposta do dono, nos dois casos: um lote já enviado a um nó de versão anterior à 8.16 pode ter
 * sido gravado sem a cerca, e as amostras dele contam como enviadas. Para que isso não aconteça, todos os storage
 * nodes precisam estar na 8.16 antes de ligar a opção.</p>
 *
 * <p><b>Ressalva: {@code FENCED} vale enquanto o dono da série não regride nem diverge no catálogo.</b> O epoch é
 * guardado só no nó dono, por geração. O catálogo do cluster é replicado de forma assíncrona, e um líder novo pode
 * assumir com a réplica atrasada; um placement antigo pode, então, levar a escrita a um nó que não viu o epoch maior
 * (um dono anterior ou uma cópia velha), e ela é aceita. Depois de reverter um storage node para uma versão anterior,
 * o epoch das séries que ele regravou também recomeça; suba o epoch de todos os escritores no próximo assign.</p>
 *
 * <p><b>Origem do epoch.</b> Use {@link NgrrdClusterClient#acquireWriterEpoch(String)} a cada troca de posse. Um
 * epoch próprio do chamador precisa ser durável e nunca reiniciar (nem com restart da aplicação, nem com recriação
 * de grupos ou tópicos); não misture os dois na mesma série. Dois escritores com o mesmo epoch são ambos aceitos: a
 * unicidade é do chamador.</p>
 *
 * @param writerEpoch epoch do escritor, {@code > 0}
 * @since 8.16.0
 */
public record WriterOptions(long writerEpoch) {

    public WriterOptions {
        if (writerEpoch <= 0) {
            throw new IllegalArgumentException("writerEpoch deve ser > 0");
        }
    }

    /** Opções com o epoch {@code writerEpoch} ({@code > 0}). */
    public static WriterOptions epoch(long writerEpoch) {
        return new WriterOptions(writerEpoch);
    }
}
