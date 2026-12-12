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

import java.util.Set;

/**
 * Constantes de comando do protocolo do cluster ngrrd, usadas como
 * {@code ClientRequestPayload.command()} nas mensagens {@code CLIENT_REQUEST}
 * (padrão idêntico ao usado por {@code DistributedQueue}/{@code DistributedMap}
 * no core). Prefixo {@code ngrrd.} em todos os comandos.
 */
public final class Commands {

    /** Coordenador (líder): cria/idempotentemente retorna o placement de uma série. */
    /** Leader: publish or invalidate a series geometry. */
    public static final String GEOMETRY_UPDATE = "ngrrd.geometry.update";

    public static final String PLACE = "ngrrd.place";
    /** Dono: abre (ou confirma aberta) uma série local. */
    public static final String OPEN = "ngrrd.open";
    /** Dono: aplica um lote de amostras. */
    public static final String WRITE_BATCH = "ngrrd.writeBatch";
    /** Dono: força checkpoint de uma série. */
    public static final String CHECKPOINT = "ngrrd.checkpoint";
    /** Dono: força flush de uma série. */
    public static final String FLUSH = "ngrrd.flush";
    /** Dono: lê uma série via {@code ViewQuery}. */
    public static final String READ = "ngrrd.read";
    /** Dono: lê uma série via preset nomeado. */
    public static final String READ_PRESET = "ngrrd.readPreset";
    /** Dono: libera a referência de uma série no registry local. */
    public static final String CLOSE = "ngrrd.close";
    /**
     * Qualquer nó: verifica, sem abrir handle, se o objeto físico da série existe no volume local
     * ({@code volume.storage().exists(key)}) — usado pelo {@code LocalReconciler} para confirmar com o
     * dono forte que ele de fato possui a cópia antes de apagar uma órfã local (seção 0/ALTO-1 do M4).
     */
    public static final String SERIES_EXISTS = "ngrrd.series.exists";
    /**
     * Qualquer nó: variante em lote de {@link #SERIES_EXISTS} — verifica, sem abrir handle e sem
     * checagem de ownership, quais séries de um lote existem fisicamente no volume local.
     */
    public static final String SERIES_EXISTS_BATCH = "ngrrd.series.exists.batch";

    /**
     * Líder: consulta em lote o placement de várias séries no catálogo {@code ngrrd.catalog} —
     * usado para confirmar misses da réplica local antes de responder {@code false} ou
     * {@code SeriesNotFoundException} ao cliente.
     */
    public static final String CATALOG_LOOKUP = "ngrrd.catalog.lookup";

    /** Origem: inicia a migração de uma série para outro storage node. */
    /** Destination: reserve exact bytes before receiving a transfer. */
    public static final String MIGRATE_PREPARE = "ngrrd.migrate.prepare";

    public static final String MIGRATE_START = "ngrrd.migrate.start";
    /** Destino: recebe um chunk de bytes da série em migração. */
    public static final String MIGRATE_CHUNK = "ngrrd.migrate.chunk";
    /** Incremental image changes during live migration. */
    public static final String MIGRATE_PATCH = "ngrrd.migrate.patch";
    /** Destino: confirma a integridade dos bytes recebidos e ativa a cópia. */
    public static final String MIGRATE_COMMIT = "ngrrd.migrate.commit";
    /** Origem/destino: aborta uma migração em curso. */
    public static final String MIGRATE_ABORT = "ngrrd.migrate.abort";
    /** Origem: apaga a cópia local após a migração ter sido confirmada no destino. */
    public static final String MIGRATE_FINISH = "ngrrd.migrate.finish";
    /** Destino: consulta o status de uma migração. */
    public static final String MIGRATE_STATUS = "ngrrd.migrate.status";

    /**
     * Qualquer nó (8.16.0, marca "cedida", §6.1): consulta a custódia de uma série e, com {@code fenceTag != 0}, cerca a
     * migração de forma durável. Responde sob o stripe da série, sem RPC de saída.
     */
    public static final String SERIES_CUSTODY = "ngrrd.series.custody";
    /** Coordenador (líder): reconcilia a custódia das séries apontadas, com reflip pela cadeia de tags (8.16.0, §6.3). */
    public static final String CUSTODY_RECONCILE = "ngrrd.custody.reconcile";
    /** Líder → nó marcado: libera a marca "cedida" por CAS local (8.16.0, liberação administrativa, §4). */
    public static final String CUSTODY_RELEASE = "ngrrd.custody.release";
    /**
     * Coordenador (líder): {@code ngrrd-admin custody <nó> --release <série> [--force]} (8.16.0, §4, D6). Mostra a
     * evidência, regrava o placement e só então libera o nó marcado.
     */
    public static final String ADMIN_CUSTODY_RELEASE = "ngrrd.admin.custody.release";

    /** Coordenador (líder): marca um nó como {@code DRAINING}. */
    public static final String ADMIN_DRAIN = "ngrrd.admin.drain";
    /** Coordenador (líder): marca um nó como {@code ACTIVE} novamente. */
    public static final String ADMIN_ACTIVATE = "ngrrd.admin.activate";
    /**
     * Coordenador (líder): marca ({@code enable=true}) ou desmarca um nó em manutenção, sem mudar o
     * {@code NodeState} (8.16.0).
     */
    public static final String ADMIN_MAINTENANCE = "ngrrd.admin.maintenance";
    /**
     * Coordenador (líder): recebe do storage node os campos que ele mede e os mescla ao status do catálogo
     * sob o lock do nó, preservando {@code state} e manutenção, que pertencem ao admin (8.16.0).
     */
    public static final String NODE_STATUS_REPORT = "ngrrd.node.statusReport";
    /** Coordenador (líder): retorna o status geral do cluster. */
    public static final String ADMIN_STATUS = "ngrrd.admin.status";
    /** Qualquer nó: retorna as métricas locais do nó. */
    public static final String ADMIN_METRICS = "ngrrd.admin.metrics";
    /** Coordenador (líder): dispara um ciclo de rebalanceamento imediato. */
    public static final String ADMIN_REBALANCE = "ngrrd.admin.rebalance";
    /**
     * Esquece um storage node substituído/desativado (revisão #178, B9; desde a 8.8.0). Sem
     * {@code forwarded}: coordenador (líder) — valida que o nó já não tem séries no catálogo nem
     * está alcançável, propaga a ordem a todos os storages alcançáveis e remove o nó do catálogo.
     * Com {@code forwarded}: qualquer nó — só esquece o peer no seu próprio {@code Transport}
     * ({@code NGridNode.decommissionPeer}), saindo da maioria de votantes.
     */
    public static final String ADMIN_FORGET = "ngrrd.admin.forget";
    /**
     * Hold de tópico do NGrid contra o líder (8.16.0). Sem {@code forwarded}: coordenador (líder) — confere que o nó
     * alvo anuncia a capacidade {@code ngrid.lineage}, encaminha o pedido e acrescenta a fronteira do tópico no
     * próprio líder. Com {@code forwarded}: o nó alvo devolve o retrato do tópico e, só com {@code confirm}, aceita a
     * linhagem do líder ({@code NGridNode.acceptLeaderLineage}).
     */
    public static final String ADMIN_NGRID_LINEAGE = "ngrrd.admin.ngridLineage";

    /**
     * Qualquer storage node: lê o registrador de época do escritor (8.16.0, §3.3.6, R1). Os comandos do
     * registrador entre nós levam o prefixo {@code v2}: um nó 8.15 não os conhece e não responde, e um build
     * pré-release da 8.16 falha fechado.
     */
    public static final String WRITER_EPOCH_READ = "ngrrd.writerEpoch.v2.read";
    /** Qualquer storage node: aceita um intervalo de épocas no slot da configuração (8.16.0, R2). */
    public static final String WRITER_EPOCH_PROMISE = "ngrrd.writerEpoch.v2.promise";
    /** Qualquer storage node: fase 1 do Paxos do slot de configuração, ou a cerca do {@code init} (8.16.0, R3). */
    public static final String WRITER_EPOCH_PREPARE = "ngrrd.writerEpoch.v2.prepare";
    /** Qualquer storage node: fase 2 do Paxos do slot de configuração (8.16.0, R4 e R5). */
    public static final String WRITER_EPOCH_ACCEPT = "ngrrd.writerEpoch.v2.accept";
    /** Qualquer storage node: instala uma configuração escolhida e sobe o teto (8.16.0, R6). */
    public static final String WRITER_EPOCH_SYNC = "ngrrd.writerEpoch.v2.sync";
    /** Qualquer storage node: apaga o registrador se ele está no estado esperado, preservando o teto (8.16.0, R7). */
    public static final String WRITER_EPOCH_RESET = "ngrrd.writerEpoch.v2.reset";
    /** Comandos do registrador de época entre storage nodes (8.16.0). */
    public static final Set<String> WRITER_EPOCH_NODE_COMMANDS = Set.of(WRITER_EPOCH_READ, WRITER_EPOCH_PROMISE,
            WRITER_EPOCH_PREPARE, WRITER_EPOCH_ACCEPT, WRITER_EPOCH_SYNC, WRITER_EPOCH_RESET);

    /** Coordenador (líder): aloca uma época de escritor nova por quórum dos storage nodes (8.16.0). */
    public static final String WRITER_EPOCH_ACQUIRE = "ngrrd.writerEpoch.acquire";

    /**
     * Coordenador (líder): {@code writer-epoch-init --expect E [--absent ..]} — forma o slot 1 de uma linhagem nova
     * do registrador de época (8.16.0, §4.4).
     */
    public static final String ADMIN_WRITER_EPOCH_INIT = "ngrrd.admin.writerEpoch.init";
    /** Coordenador (líder): {@code writer-epoch-admit <nó> [--force]} — admite ou reencarna um votante (8.16.0, §4.3). */
    public static final String ADMIN_WRITER_EPOCH_ADMIT = "ngrrd.admin.writerEpoch.admit";
    /** Coordenador (líder): {@code writer-epoch-reset --expect E} — apaga registradores, teto preservado (8.16.0, §4.5). */
    public static final String ADMIN_WRITER_EPOCH_RESET = "ngrrd.admin.writerEpoch.reset";

    /**
     * Comandos atendidos exclusivamente pelo líder do cluster.
     *
     * <p>{@link #ADMIN_METRICS} fica de fora deliberadamente: métricas são
     * locais a cada nó (ver {@code StorageRequestHandler.metricsSnapshot()}) e
     * qualquer storage node — líder ou não — responde por si mesmo.</p>
     */
    public static final Set<String> LEADER_COMMANDS = Set.of(
            PLACE, GEOMETRY_UPDATE, CATALOG_LOOKUP, ADMIN_DRAIN, ADMIN_ACTIVATE, ADMIN_MAINTENANCE, NODE_STATUS_REPORT,
            ADMIN_STATUS, ADMIN_REBALANCE, WRITER_EPOCH_ACQUIRE, ADMIN_WRITER_EPOCH_INIT, ADMIN_WRITER_EPOCH_ADMIT,
            ADMIN_WRITER_EPOCH_RESET, CUSTODY_RECONCILE, ADMIN_CUSTODY_RELEASE);

    /** Comandos atendidos pelo dono da série. */
    public static final Set<String> OWNER_COMMANDS = Set.of(
            OPEN, WRITE_BATCH, CHECKPOINT, FLUSH, READ, READ_PRESET, CLOSE);

    /** Comandos do protocolo de migração, atendidos pela origem e/ou pelo destino. */
    public static final Set<String> MIGRATION_COMMANDS = Set.of(
            MIGRATE_START, MIGRATE_PREPARE, MIGRATE_CHUNK, MIGRATE_PATCH, MIGRATE_COMMIT, MIGRATE_ABORT, MIGRATE_FINISH, MIGRATE_STATUS);

    /** Comandos de custódia atendidos por qualquer storage node (8.16.0), sob o stripe da série. */
    public static final Set<String> CUSTODY_NODE_COMMANDS = Set.of(SERIES_CUSTODY, CUSTODY_RELEASE);

    public static final String SERIES_DELETE = "ngrrd.series.delete";
    public static final String SERIES_DELETE_BATCH = "ngrrd.series.delete.batch";
    public static final String DELETE_PREPARE = "ngrrd.series.delete.prepare";
    public static final String DELETE_COMMIT = "ngrrd.series.delete.commit";
    public static final String DELETE_APPLY = "ngrrd.series.delete.apply";
    public static final String DELETE_ABORT = "ngrrd.series.delete.abort";
    public static final String DELETE_FINISH = "ngrrd.series.delete.finish";
    public static final String DELETE_RECOVER = "ngrrd.series.delete.recover";
    public static final String SERIES_INSPECT = "ngrrd.series.inspect";
    public static final String RECONCILE = "ngrrd.admin.reconcile";
    /**
     * Qualquer storage node com a capacidade {@code definitions.bind} (8.17, §7.4): inicia, consulta ou cancela o
     * trabalho de vinculação em lote das séries sem vínculo de definição deste nó. O admin fala direto com o nó alvo.
     */
    public static final String ADMIN_DEFINITIONS_BIND = "ngrrd.admin.definitions.bind";

    private Commands() {
    }
}
