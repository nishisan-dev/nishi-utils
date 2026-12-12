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
     * 8.16; a 8.17 vai exigi-la para escolher o caminho do cliente. Dinâmica: anunciada só com a persistência de
     * definições ligada ({@code ngrrd.definitions.persist=true}, o padrão), por isso fica fora de {@link #ALL}.
     */
    public static final String SERIES_DEFINITION_PERSISTED = "series.definition.persisted";
    /**
     * O dono honra {@code writerEpoch} no {@code OPEN} e {@code writerEpochs} no {@code WRITE_BATCH} (8.16): cerca
     * escritas e OPENs de epoch menor com {@code FENCED}. Exigida pelo cliente que abre com {@code WriterOptions}.
     */
    public static final String WRITE_FENCING = "write.fencing";
    /**
     * O dono lê {@code batchWriterEpoch} no {@code WRITE_BATCH} (8.17): época padrão do lote, com {@code writerEpochs}
     * levando só as exceções, e responde o eco {@code batchWriterEpochHonored}. O cliente só manda a forma compacta a
     * quem a anuncia no status local; sem ela, manda o mapa completo da 8.16.
     */
    public static final String WRITE_FENCING_BATCH_EPOCH = "write.fencing.batchEpoch";
    /** O líder atende {@code ngrrd.admin.maintenance} (marca e desmarca o nó em manutenção) — exigida pela CLI. */
    public static final String NODE_MAINTENANCE = "node.maintenance";
    /** O líder atende {@code ngrrd.node.statusReport} com merge do status — exigida pelo {@code NodeStatusReporter}. */
    public static final String NODE_STATUS_REPORT = "node.statusReport";
    /**
     * Informativa (8.16.0): o nó é membro utilizável da configuração de votantes vigente do registrador de época
     * do escritor ({@code usable} em {@code C_s}). Dinâmica: fica fora de {@link #ALL}. Nenhuma decisão a lê — o
     * quórum vem da configuração gravada no {@code writer-epoch.state} dos próprios nós.
     */
    public static final String WRITER_EPOCH_PROVIDER = "writer.epoch.provider";
    /**
     * Marcador consultivo, não capacidade (8.16.0): o {@code writer-epoch.state} deste nó foi recriado a partir de
     * um arquivo ilegível ({@code corruptOrigin}). O {@code writer-epoch-init} recusa o nó; a saída é
     * {@code writer-epoch-reset --expect <nó>}. Fica fora de {@link #ALL}.
     */
    public static final String WRITER_EPOCH_STATE_CORRUPT = "writer.epoch.stateCorrupt";
    /**
     * O nó participa do registrador de época do escritor (comandos {@code ngrrd.writerEpoch.v2.*}) e, quando líder,
     * atende {@code ngrrd.writerEpoch.acquire} (8.16.0). É fixa da versão: o líder só envia comandos do registrador
     * a quem a anuncia, o {@code writer-epoch-init} e o {@code writer-epoch-admit} recusam nó sem ela (versão
     * anterior), e o cliente a exige do líder antes do {@code acquireWriterEpoch}.
     */
    public static final String WRITER_EPOCH_ACQUIRE = "writer.epoch.acquire";

    /**
     * O nó grava a custódia durável da migração (marca "cedida", 8.16.0) e atende {@code ngrrd.series.custody},
     * {@code ngrrd.custody.release} e, como líder, {@code ngrrd.custody.reconcile}. Informativa: a ativação da marca é
     * provada na troca (época no {@code MIGRATE_PREPARE} e {@code custody=true} no {@code MIGRATE_COMMIT}, F7).
     */
    public static final String SERIES_CUSTODY = "series.custody";
    /**
     * O nó atende {@code ngrrd.admin.ngridLineage} (8.16.0): mostra o hold de um tópico do NGrid contra o líder e,
     * com confirmação do operador, aceita a linhagem do líder para ele. Fixa da versão: o cliente a exige do líder e
     * o líder a exige do nó alvo antes de encaminhar o pedido.
     */
    public static final String NGRID_LINEAGE = "ngrid.lineage";
    /**
     * O dono aceita {@code OPEN} só com {@code definitionHash}, sem YAML (8.17): carrega o YAML do repositório de
     * definições ou responde {@code DEFINITION_UNKNOWN}. Fixa da versão. O cliente só manda o OPEN sem YAML a quem a
     * anuncia no status local; sem status ou sem a capacidade, manda o YAML inteiro.
     */
    public static final String OPEN_DEFINITION_REF = "open.definitionRef";
    /**
     * O nó atende {@code ngrrd.admin.definitions.bind} (8.17): vinculação em lote das séries sem vínculo de definição.
     * Dinâmica: anunciada só com a persistência de definições ligada ({@code ngrrd.definitions.persist=true}), como
     * {@link #SERIES_DEFINITION_PERSISTED}, por isso fica fora de {@link #ALL}.
     */
    public static final String DEFINITIONS_BIND = "definitions.bind";
    /**
     * Capacidades fixas anunciadas por todo storage node desta versão. As dinâmicas
     * ({@link #SERIES_DEFINITION_PERSISTED}, {@link #WRITER_EPOCH_PROVIDER} e o marcador
     * {@link #WRITER_EPOCH_STATE_CORRUPT}) dependem da configuração ou do estado do nó e ficam fora.
     */
    public static final Set<String> ALL = Set.of(CATALOG_LOOKUP, OPEN_CREATE_IF_MISSING, SERIES_EXISTS_BATCH,
            SERIES_DELETE, RECONCILE, WRITE_FENCING, WRITE_FENCING_BATCH_EPOCH, NODE_MAINTENANCE,
            NODE_STATUS_REPORT, WRITER_EPOCH_ACQUIRE, SERIES_CUSTODY, NGRID_LINEAGE, OPEN_DEFINITION_REF);

    private StorageCapabilities() {
    }
}
