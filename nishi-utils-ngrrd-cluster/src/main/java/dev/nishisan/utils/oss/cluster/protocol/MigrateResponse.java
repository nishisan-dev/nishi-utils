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

package dev.nishisan.utils.oss.cluster.protocol;

/**
 * Resposta comum a todas as operações do protocolo de migração.
 *
 * <p>Os campos de custódia são da 8.16.0 (marca "cedida") e opcionais na rede: um nó 8.15 não os envia (chegam
 * nulos) e os ignora.</p>
 *
 * @param status        resultado da operação
 * @param message       detalhe legível do erro, ou {@code null}
 * @param bytes         tamanho total (bytes) da imagem migrada — preenchido pelo destino quando
 *                      {@code status == COMMITTED} (inclusive em resposta a {@code MIGRATE_STATUS});
 *                      {@code 0} nos demais casos, inclusive quando desconhecido
 * @param custodyEpoch  ({@code MIGRATE_PREPARE}) época de custódia do destino, lida sob o stripe; {@code null} = destino
 *                      sem a capacidade, e a migração segue sem marca
 * @param custodySeq    ({@code MIGRATE_PREPARE}) {@code custodySeq} da chave no destino; {@code null} junto com a época
 * @param ceded         ({@code MIGRATE_START}/{@code MIGRATE_ABORT} na origem) {@code true} se a origem tem marca
 *                      "cedida" na série: o coordenador aborta, bloqueia a chave e pede a reconciliação
 * @param fenceLimit    ({@code MIGRATE_PREPARE}/{@code MIGRATE_START}) {@code true} se o destino recusou a migração por
 *                      cercamentos demais na chave (E3): o coordenador entra em backoff para a chave
 */
public record MigrateResponse(MigrateStatus status, String message, long bytes, Long custodyEpoch, Long custodySeq,
        Boolean ceded, Boolean fenceLimit) {

    /** Construtor de compatibilidade com a assinatura da 8.15 (3 componentes), sem campos de custódia. */
    public MigrateResponse(MigrateStatus status, String message, long bytes) {
        this(status, message, bytes, null, null, null, null);
    }

    /** Atalho para respostas sem tamanho conhecido (tudo exceto {@code COMMITTED}). */
    public static MigrateResponse of(MigrateStatus status, String message) {
        return new MigrateResponse(status, message, 0L);
    }

    /** Indica se a origem declarou marca "cedida" na série. */
    public boolean declaresCeded() {
        return Boolean.TRUE.equals(ceded);
    }

    /** Indica se o destino recusou a migração por cercamentos demais na chave. */
    public boolean declaresFenceLimit() {
        return Boolean.TRUE.equals(fenceLimit);
    }
}
