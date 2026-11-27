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

package dev.nishisan.utils.oss.cluster.catalog;

import java.util.Set;

/**
 * Capacidades de protocolo que um storage node anuncia em {@link StorageNodeStatus#capabilities()}. O
 * cliente confere a capacidade no status do nó antes de usar uma operação que um nó de versão anterior
 * não entende ou trataria de outro jeito, e falha com {@code ErrorCode.UNSUPPORTED_BY_NODE} em vez de
 * enviar o pedido: um status sem a capacidade (inclusive o de uma versão que ainda não publicava
 * capacidades) significa que o nó não a suporta.
 */
public final class StorageCapabilities {

    /**
     * O líder responde {@code ngrrd.catalog.lookup} (consulta ao catálogo sem posicionar) — exigida por
     * {@code exists}/{@code find} e pela resolução de séries existentes.
     */
    public static final String CATALOG_LOOKUP = "catalog.lookup";

    /**
     * O dono honra {@code OpenRequest.createIfMissing=false} (nunca cria a série) — exigida antes de
     * enviar o {@code OPEN} de um handle somente leitura; um nó antigo ignoraria o campo e criaria a
     * série.
     */
    public static final String OPEN_CREATE_IF_MISSING = "open.createIfMissing";

    /** O dono responde {@code ngrrd.series.exists.batch} (existência de objetos em lote no volume). */
    public static final String SERIES_EXISTS_BATCH = "series.exists.batch";

    /** Conditional, durable deletion of every physical copy of a series generation. */
    public static final String SERIES_DELETE = "series.delete";
    /** Explicit reporting/adoption/purging of quarantined series. */
    public static final String RECONCILE = "series.reconcile";
    /**
     * O nó vincula a série à definição no journal e a reabre pelo disco depois de um restart (8.16). Informativa na
     * 8.16.
     */
    public static final String SERIES_DEFINITION_PERSISTED = "series.definition.persisted";
    /**
     * O dono honra {@code writerEpoch} no {@code OPEN} e {@code writerEpochs} no {@code WRITE_BATCH} (8.16): cerca
     * escritas e OPENs de epoch menor com {@code FENCED}. Exigida pelo cliente que abre com {@code WriterOptions}.
     */
    public static final String WRITE_FENCING = "write.fencing";
    /** O líder atende {@code ngrrd.admin.maintenance} (marca e desmarca o nó em manutenção) — exigida pela CLI. */
    public static final String NODE_MAINTENANCE = "node.maintenance";
    /** O líder atende {@code ngrrd.node.statusReport} com merge do status — exigida pelo {@code NodeStatusReporter}. */
    public static final String NODE_STATUS_REPORT = "node.statusReport";
    /**
     * O nó participa do registrador de época do escritor como votante ({@code PROMISE}/{@code READ}/{@code SYNC}),
     * com teto de época válido (arquivo legível ou bootstrap pelos pares) (8.16.0). Dinâmica: fica fora de
     * {@link #ALL}. Anunciar não basta para votar: o líder admite o nó (campo {@code writerEpochVoterSince} de
     * {@link StorageNodeStatus}) depois de propagar a ele o teto lido da maioria.
     */
    public static final String WRITER_EPOCH_PROVIDER = "writer.epoch.provider";
    /**
     * Marcador, não capacidade: o teto de época deste nó está ilegível e ainda não foi reparado pelo bootstrap
     * (8.16.0). O líder e o cliente o usam só para explicar o {@code UNSUPPORTED_BY_NODE} ("teto de época
     * corrompido, sem pares para bootstrap"). Fica fora de {@link #ALL}.
     */
    public static final String WRITER_EPOCH_STATE_CORRUPT = "writer.epoch.stateCorrupt";
    /**
     * Marcador dinâmico (8.16.0): o teto de época deste nó foi reparado por bootstrap no processo atual (estava
     * ausente ou ilegível). O líder o usa só para classificar um teto reportado abaixo do último registrado: reparo
     * por bootstrap ({@code WARNING}) em vez de volume restaurado de backup ({@code SEVERE}). Fica fora de
     * {@link #ALL}.
     */
    public static final String WRITER_EPOCH_REPAIRED = "writer.epoch.repaired";
    /** Motivo mostrado quando um nó com teto de época ilegível impede a alocação. */
    public static final String WRITER_EPOCH_CORRUPT_REASON = "teto de época corrompido, sem pares para bootstrap";
    /**
     * O nó atende {@code ngrrd.writerEpoch.acquire} quando líder (8.16.0) — exigida por {@code acquireWriterEpoch}
     * no líder. É fixa da versão: separa um líder de versão anterior ({@code UNSUPPORTED_BY_NODE} na hora) de um
     * líder 8.16 que ainda faz o bootstrap do próprio teto, que responde com recusa retentável.
     */
    public static final String WRITER_EPOCH_ACQUIRE = "writer.epoch.acquire";
    /** Todas as capacidades anunciadas por um storage node desta versão. */
    public static final Set<String> ALL = Set.of(CATALOG_LOOKUP, OPEN_CREATE_IF_MISSING, SERIES_EXISTS_BATCH,
            SERIES_DELETE, RECONCILE, SERIES_DEFINITION_PERSISTED, WRITE_FENCING, NODE_MAINTENANCE,
            NODE_STATUS_REPORT, WRITER_EPOCH_ACQUIRE);

    private StorageCapabilities() {
    }
}
