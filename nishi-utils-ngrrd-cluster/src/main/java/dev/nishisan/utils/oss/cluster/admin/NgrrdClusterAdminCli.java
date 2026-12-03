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

package dev.nishisan.utils.oss.cluster.admin;

import dev.nishisan.utils.oss.cluster.api.*;
import dev.nishisan.utils.oss.cluster.protocol.ReconcileRequest;

import dev.nishisan.utils.oss.cluster.NgrrdCluster;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.api.RebalanceTrigger;
import dev.nishisan.utils.oss.cluster.catalog.CatalogReplicaStatus;
import dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus;
import dev.nishisan.utils.oss.cluster.metrics.NodeMetricsSnapshot;
import dev.nishisan.utils.oss.cluster.protocol.AdminForgetResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminStatusResponse;
import dev.nishisan.utils.oss.cluster.protocol.AdminWriterEpochResponse;
import dev.nishisan.utils.oss.cluster.protocol.NodeStatusView;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * CLI de administração do cluster ngrrd (seção 4 da spec do M4):
 * {@code java -cp ... dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli --seed host:port
 * [--client-id x] <status|metrics <nodeId>|drain <nodeId>|activate <nodeId>|maintenance <nodeId> [--reason "<texto>"|--off]|forget-node <nodeId> [--assume-uninitialized]|writer-epoch-init --expect <n1,n2,..> [--absent <x,y>]|writer-epoch-admit <nodeId> [--force]|writer-epoch-reset --expect <n1,n2,..>|rebalance|series-delete <seriesKey> [--last-write-before <epoch-ms>]|reconcile <nodeId> [--adopt|--purge-orphans] [--series <seriesKey>]|custody <nodeId> --release <seriesKey> [--force]|ngrid-accept-leader-lineage <nodeId> --topic <t> --expect-leader <l> --expect-local <p> [--requested-by <quem>] [--confirm]>}.
 *
 * <p>Entra na malha como cliente transparente ({@code roles client+leader-ineligible}, o mesmo papel de
 * {@link NgrrdClusterClient}), executa um único comando e sai — sem dependência de nenhuma biblioteca de
 * CLI, saída em texto tabular simples. {@link #run(String[], PrintStream, PrintStream)} é o método
 * testável (usado tanto por {@code main} quanto pelos testes, inclusive de cluster real).</p>
 *
 * <p>{@code ngrid-accept-leader-lineage} (8.16.0) resolve um tópico do NGrid segurado contra o líder num nó
 * ({@code NGRID_LEADER_MISSING_TOPIC}, {@code ngridHoldDiverged=} no {@code NGRRD_NODE_STATUS}): o nó descarta o
 * estado local do tópico e passa a seguir a linhagem do líder. Sem {@code --confirm} só mostra o que seria
 * descartado (prévia); com ele, executa se o tópico, o líder esperado e a posição local esperada batem no nó.</p>
 */
public final class NgrrdClusterAdminCli {

    /** Comando de resolução do hold de tópico do NGrid (8.16.0). */
    static final String LINEAGE_COMMAND = "ngrid-accept-leader-lineage";

    /**
     * Motivos de bootstrap que o core trata como confiáveis (o estado local é o de um nó saudável): um bootstrap parado
     * por um deles não se resolve com {@code ngrid-accept-leader-lineage} (o nó responde {@code NOT_HELD}). Espelho de
     * {@code ReplicationManager.BootstrapReason#trusted()}, travado por teste.
     */
    static final Set<String> TRUSTED_BOOTSTRAP_REASONS = Set.of("YIELD", "HANDBACK", "FOLLOWER_AHEAD");

    private static final String USAGE = "uso: NgrrdClusterAdminCli --seed host:port [--client-id x] "
            + "<status|metrics <nodeId>|drain <nodeId>|activate <nodeId>|maintenance <nodeId> [--reason \"<texto>\"|--off]|forget-node <nodeId> [--assume-uninitialized]|writer-epoch-init --expect <n1,n2,..> [--absent <x,y>]|writer-epoch-admit <nodeId> [--force]|writer-epoch-reset --expect <n1,n2,..>|rebalance|series-delete <seriesKey> [--last-write-before <epoch-ms>]|reconcile <nodeId> [--adopt|--purge-orphans] [--series <seriesKey>]|custody <nodeId> --release <seriesKey> [--force]|ngrid-accept-leader-lineage <nodeId> --topic <t> --expect-leader <l> --expect-local <p> [--requested-by <quem>] [--confirm]>";

    public static void main(String[] args) {
        int exitCode = new NgrrdClusterAdminCli().run(args, System.out, System.err);
        System.exit(exitCode);
    }

    /**
     * Executa um único comando administrativo e devolve o código de saída (0 = sucesso, 1 = falha).
     * Nunca lança — toda falha (parsing de argumentos, conexão, erro remoto) é reportada em {@code err}.
     */
    public int run(String[] args, PrintStream out, PrintStream err) {
        return run(args, out, err, NgrrdCluster::connect);
    }

    /**
     * Como {@link #run(String[], PrintStream, PrintStream)}, mas com a conexão ao cluster injetável —
     * visível para teste: permite substituir {@link NgrrdCluster#connect} por um {@link NgrrdClusterClient}
     * fake (sem subir um {@code NGridNode}/rede de verdade) para cobrir parsing de argumentos, formatação
     * de saída e código de retorno.
     */
    int run(String[] args, PrintStream out, PrintStream err,
            Function<NgrrdClusterConfig, NgrrdClusterClient> clientFactory) {
        ParsedArgs parsed;
        try {
            parsed = ParsedArgs.parse(args);
        } catch (IllegalArgumentException e) {
            err.println("erro: " + e.getMessage());
            err.println(USAGE);
            return 1;
        }

        NgrrdClusterConfig config = NgrrdClusterConfig.builder()
                .clientId(parsed.clientId)
                .seed(parsed.seed)
                .build();
        NgrrdClusterClient client;
        try {
            client = clientFactory.apply(config);
        } catch (RuntimeException e) {
            err.println("erro ao conectar ao cluster: " + e.getMessage());
            return 1;
        }
        try {
            return execute(parsed, client, out, err);
        } finally {
            client.close();
        }
    }

    private int execute(ParsedArgs parsed, NgrrdClusterClient client, PrintStream out, PrintStream err) {
        try {
            switch (parsed.command) {
                case "series-delete" -> {
                    DeleteResult result = client.deleteSeries(parsed.nodeId, new DeletePrecondition(parsed.cutoff));
                    out.println(result.status() + " série=" + parsed.nodeId + " dono=" + result.ownerNodeId());
                    if (result.message() != null) err.println(result.errorCode() + ": " + result.message());
                    return result.status() == DeleteStatus.DELETED || result.status() == DeleteStatus.NOT_FOUND ? 0 : 1;
                }
                case "reconcile" -> {
                    var response = client.reconcile(parsed.nodeId, new ReconcileRequest(parsed.reconcileAction, parsed.series));
                    response.results().forEach((key, result) -> out.println(result + " série=" + key));
                    out.println("QUARANTINED_BYTES: " + response.quarantinedBytes());
                    return response.results().values().stream().anyMatch(value -> value.startsWith("ERROR") || value.startsWith("REFUSED")) ? 1 : 0;
                }
                case "status" -> {
                    printStatus(client.clusterStatus(), out);
                    return 0;
                }
                case "metrics" -> {
                    printMetrics(client.nodeMetrics(parsed.nodeId), out);
                    return 0;
                }
                case "drain" -> {
                    printNodeStatus("drain", client.drainNode(parsed.nodeId), out);
                    return 0;
                }
                case "activate" -> {
                    printNodeStatus("activate", client.activateNode(parsed.nodeId), out);
                    return 0;
                }
                case "maintenance" -> {
                    printNodeStatus(parsed.maintenanceOff ? "maintenance --off" : "maintenance",
                            client.maintenanceNode(parsed.nodeId, !parsed.maintenanceOff, parsed.reason), out);
                    return 0;
                }
                case "forget-node" -> {
                    return printForget(parsed.assumeUninitialized ? client.forgetNode(parsed.nodeId, true)
                            : client.forgetNode(parsed.nodeId), out, err);
                }
                case "writer-epoch-init" -> {
                    printWriterEpoch("writer-epoch-init", client.writerEpochInit(new TreeSet<>(parsed.expect),
                            new TreeSet<>(parsed.absent)), out, err);
                    return 0;
                }
                case "writer-epoch-admit" -> {
                    printWriterEpoch("writer-epoch-admit", client.writerEpochAdmit(parsed.nodeId, parsed.force), out,
                            err);
                    return 0;
                }
                case "writer-epoch-reset" -> {
                    printWriterEpoch("writer-epoch-reset", client.writerEpochReset(new TreeSet<>(parsed.expect)), out,
                            err);
                    return 0;
                }
                case "rebalance" -> {
                    printRebalance(client.triggerRebalance(), out);
                    return 0;
                }
                case "custody" -> {
                    var response = client.custodyRelease(parsed.nodeId, parsed.release, parsed.force);
                    out.println(response.status() + " série=" + parsed.release + " nó=" + parsed.nodeId);
                    if (response.message() != null) out.println(response.message());
                    return "RELEASED".equals(response.status()) ? 0 : 1;
                }
                case LINEAGE_COMMAND -> {
                    AdminLineageRequest request = new AdminLineageRequest(parsed.nodeId, parsed.topic,
                            parsed.expectLeader, parsed.expectLocal, parsed.requestedBy, parsed.confirm, false);
                    AdminLineageResponse response;
                    try {
                        response = client.ngridLeaderLineage(request);
                    } catch (NgrrdClusterException e) {
                        if (parsed.confirm && (e.code() == ErrorCode.TIMEOUT || e.code() == ErrorCode.REMOTE_ERROR)) {
                            // O pedido pode ter chegado ao nó e o aceite pode ter sido dado: não dá para afirmar nada.
                            err.println("erro (" + e.code() + "): " + e.getMessage());
                            err.println("RESULTADO DESCONHECIDO: o --confirm pode ter sido executado em " + parsed.nodeId
                                    + ". Rode a prévia (sem --confirm) antes de repetir: ACCEPT_PENDING ou o tópico"
                                    + " sem marca na posição do líder indicam que o aceite foi dado.");
                            return 1;
                        }
                        throw e;
                    }
                    return printLineage(parsed, response, out, err);
                }
                default -> {
                    err.println("erro: comando desconhecido: " + parsed.command);
                    err.println(USAGE);
                    return 1;
                }
            }
        } catch (NgrrdClusterException e) {
            err.println("erro (" + e.code() + "): " + e.getMessage());
            return 1;
        }
    }

    private void printStatus(AdminStatusResponse response, PrintStream out) {
        out.println("LIDER: " + response.leaderNodeId());
        // Issue #167 (item 3): regras do líder; cada nó mostra o próprio fingerprint, com "!" quando diverge.
        out.println("REGRAS: " + orDash(response.placementRulesHash()) + " (" + response.placementRulesCount()
                + " regras)");
        out.printf(Locale.ROOT, "%-24s %-22s %-10s %8s %14s %7s %10s %10s %14s %20s %9s %8s %s%n", "NODE", "STATE",
                "REACHABLE", "SERIES", "BYTES", "FILL%", "MODE", "WEIGHT", "RESERVED", "QUOTA", "RULES", "CAT_LAG",
                "CAPABILITIES");
        for (NodeStatusView view : response.nodes()) {
            StorageNodeStatus status = view.status();
            out.printf(Locale.ROOT, "%-24s %-22s %-10s %8d %14d %6.1f%% %10s %10.3f %14d %20s %9s %8s %s%n",
                    status.nodeId(), formatState(status), view.reachable(), status.seriesCount(), status.usedBytes(),
                    status.fillRatio() * 100.0, status.distributionMode(), status.weight(), status.reservedBytes(),
                    formatQuota(status), formatRules(status, response.placementRulesHash()),
                    CatalogReplicaStatus.describeLag(status.catalogReplica()), formatCapabilities(status));
        }
        if (!response.writerEpochPendingAdmit().isEmpty()) {
            // 8.16.0: membros do registrador de época com encarnação nova, à espera de writer-epoch-admit.
            out.println("EPOCA PENDENTE DE ADMIT: " + String.join(",", response.writerEpochPendingAdmit())
                    + " (rode writer-epoch-admit <nó>, um por vez)");
        }
        out.println("MIGRACOES EM CURSO: " + response.migrationsInFlight());
        out.println("GEOMETRIAS PENDENTES: " + response.geometriesPending());
    }

    /** {@code state}, com {@code " (MAINTENANCE)"} quando o nó está em manutenção (não é um valor de {@code NodeState}). */
    private static String formatState(StorageNodeStatus status) {
        return status.inMaintenance() ? status.state() + " (MAINTENANCE)" : status.state().toString();
    }

    /** {@code <maxSeries|->/<maxBytes|->}: cota dura do nó; {@code -} = sem limite. */
    private static String formatQuota(StorageNodeStatus status) {
        return (status.quotaMaxSeries() > 0 ? String.valueOf(status.quotaMaxSeries()) : "-") + "/"
                + (status.quotaMaxBytes() > 0 ? String.valueOf(status.quotaMaxBytes()) : "-");
    }

    /**
     * Primeiros 8 hex do fingerprint das regras do nó ({@code -} sem regras), com {@code !} quando difere do
     * fingerprint do líder — as regras são configuração uniforme, então {@code !} indica um nó reiniciado com
     * outro YAML (ou ainda não reiniciado após uma mudança).
     */
    private static String formatRules(StorageNodeStatus status, String leaderHash) {
        String own = status.placementRulesHash();
        String shown = own == null ? "-" : own.substring(0, Math.min(8, own.length()));
        return Objects.equals(own, leaderHash) ? shown : shown + "!";
    }

    private static String orDash(String value) {
        return value == null ? "-" : value;
    }

    /**
     * Capacidades anunciadas pelo nó, em ordem alfabética e separadas por vírgula; {@code -} quando o
     * status não traz nenhuma (storage de versão anterior, ou status regravado por um líder anterior a
     * elas) — é por aqui que o operador confirma que todos os storages já as reportam.
     */
    private static String formatCapabilities(StorageNodeStatus status) {
        if (status.capabilities().isEmpty()) {
            return "-";
        }
        return status.capabilities().stream().sorted().collect(Collectors.joining(","));
    }

    private void printMetrics(NodeMetricsSnapshot snapshot, PrintStream out) {
        out.println("NODE: " + snapshot.nodeId());
        out.println("LEADER: " + snapshot.leader());
        out.println("SERIES: " + snapshot.seriesCount());
        out.println("USED_BYTES: " + snapshot.usedBytes());
        out.println("CAPACITY_BYTES: " + snapshot.capacityBytes());
        out.println("OPEN_HANDLES: " + snapshot.openHandles());
        out.println("WRITE_BATCHES: " + snapshot.writeBatches());
        out.println("SAMPLES_WRITTEN: " + snapshot.samplesWritten());
        out.println("SAMPLES_FAILED: " + snapshot.samplesFailed());
        out.println("CHECKPOINTS: " + snapshot.checkpoints());
        out.println("READS: " + snapshot.reads());
        out.println("MIGRATIONS_IN: " + snapshot.migrationsIn());
        out.println("MIGRATIONS_OUT: " + snapshot.migrationsOut());
        out.println("RECONCILE_ADOPTED: " + snapshot.reconcileAdopted());
        out.println("RECONCILE_ORPHANS_DELETED: " + snapshot.reconcileOrphansDeleted());
        out.println("RECONCILE_UNPLACED: " + snapshot.reconcileUnplaced());
        out.println("RECONCILE_MISSING: " + snapshot.reconcileMissing());
        out.println("REDIRECT_CONFIRMATIONS: " + snapshot.redirectConfirmations());
        out.println("REDIRECT_OVERRIDES: " + snapshot.redirectOverrides());
        out.println("REDIRECT_CONFIRMATION_FAILURES: " + snapshot.redirectConfirmationFailures());
        out.println("REDIRECT_CACHE_HITS: " + snapshot.redirectCacheHits());
        if (snapshot.blobStats() != null) {
            // Modo de escrita do volume e bytes lógicos gravados pela camada de volume (8.13.0); "-" = nó anterior.
            out.println("VOLUME_WRITE_MODE: " + orDash(snapshot.blobStats().writeMode()));
            out.println("VOLUME_BYTES_WRITTEN: " + snapshot.blobStats().bytesWritten());
        }
        snapshot.lifecycleMetrics().entrySet().stream().sorted(java.util.Map.Entry.comparingByKey())
                .forEach(entry -> out.println(entry.getKey() + ": " + entry.getValue()));
    }

    /**
     * Confirmação do disparo com as contagens do líder e uma linha por destino excluído pela réplica do
     * catálogo (issue #177), em ordem de {@code nodeId}; só a confirmação quando as contagens são
     * desconhecidas.
     */
    private void printRebalance(RebalanceTrigger trigger, PrintStream out) {
        if (!trigger.countsKnown()) {
            out.println("rebalanceamento disparado");
            return;
        }
        out.println("rebalanceamento disparado: planejados=" + trigger.planned() + " iniciados=" + trigger.started());
        new TreeMap<>(trigger.excludedDestinations()).forEach((nodeId, reason) ->
                out.println("destino excluído: " + nodeId + " (" + reason + ")"));
    }

    /** Código de saída 1 quando algum storage não confirmou: o operador precisa repetir o comando nele. */
    private int printForget(AdminForgetResponse response, PrintStream out, PrintStream err) {
        out.println("forget-node OK: " + response.nodeId() + " removido do catálogo pelo líder "
                + response.leaderNodeId());
        for (String nodeId : response.forgottenOn()) {
            out.println("esquecido em: " + nodeId);
        }
        if (response.failedOn().isEmpty()) {
            return 0;
        }
        for (String nodeId : response.failedOn()) {
            err.println("NAO confirmado em: " + nodeId);
        }
        err.println("erro: repita 'forget-node " + response.nodeId() + "' quando esses storages voltarem; "
                + "até lá continuam a contar o nó na maioria de votantes");
        return 1;
    }

    /** Resultado de um comando do registrador de época: linhagem, slot e votantes (ou os nós apagados no reset). */
    private void printWriterEpoch(String command, AdminWriterEpochResponse response, PrintStream out, PrintStream err) {
        out.println(command + " OK: " + orDash(response.action()) + " pelo líder " + response.leaderNodeId());
        if (response.lineage() != null) {
            out.println("LINHAGEM: " + response.lineage() + " MV: " + response.mv());
            out.println("VOTANTES: " + String.join(",", response.voters().keySet()));
        }
        if (!response.nodes().isEmpty()) {
            out.println(("writer-epoch-reset".equals(command) ? "APAGADOS: " : "writer-epoch-init".equals(command)
                    ? "AUSENTES: " : "NO: ") + String.join(",", response.nodes()));
        }
        if (response.message() != null) {
            err.println("aviso: " + response.message());
        }
    }

    /**
     * Prévia ou resultado de {@code ngrid-accept-leader-lineage}: o que o nó descarta (tópico, posição local, líder e
     * hwm do líder) e, com {@code --confirm}, a mensagem do resultado. Código 0 na prévia em que as pré-condições
     * visíveis batem e no {@code ACCEPTED}; 1 em qualquer outro caso.
     */
    private int printLineage(ParsedArgs parsed, AdminLineageResponse response, PrintStream out, PrintStream err) {
        out.println(parsed.confirm ? LINEAGE_COMMAND + " (executado com --confirm)"
                : "PREVIA de " + LINEAGE_COMMAND + ": nada foi executado");
        out.println("NO: " + response.nodeId());
        out.println("TOPICO: " + response.topic());
        out.println("LIDER DO CLUSTER: " + orDash(response.leaderNodeId()));
        out.println("LIDER ADOTADO PELO NO: " + (response.nodeIsLeader() ? response.nodeId() + " (o próprio nó)"
                : orDash(response.adoptedLeaderId())) + " (esperado: " + parsed.expectLeader + ")");
        out.println("ESTADO DO TOPICO: " + describeHold(response));
        out.println("POSICAO LOCAL: " + formatPosition(response.localPosition()) + " (esperada: " + parsed.expectLocal
                + ")");
        out.println("HWM DO LIDER: " + formatPosition(response.leaderTopicFrontier()) + " (último visto pelo nó: "
                + formatPosition(response.leaderHwmSeenByNode()) + ")");
        out.println("HANDBACK BLOQUEADO NO NO: " + (response.handbackBlocked() ? "sim" : "nao"));
        out.println("SERA DESCARTADO: o estado local de " + response.topic() + " em " + response.nodeId()
                + " (posição " + formatPosition(response.localPosition()) + "); o tópico passa a seguir a linhagem de "
                + parsed.expectLeader + " (hwm " + formatPosition(response.leaderTopicFrontier())
                + "). Até a instalação o nó anuncia -1 e não é elegível a líder.");
        if (!parsed.confirm) {
            List<String> mismatches = lineageMismatches(parsed, response);
            if (response.holdState() == null && mismatches.isEmpty()) {
                err.println("aviso: o tópico não tem marca de hold no nó; o comando só é aceito se ele estiver num "
                        + "bootstrap que recusa o rótulo 0 deste líder (senão: NOT_HELD)");
            }
            if ("BOOTSTRAP_PENDING".equals(response.holdState()) && mismatches.isEmpty()) {
                err.println("aviso: bootstrap parado por motivo não confiável (" + orDash(response.bootstrapReason())
                        + "). O nó só aceita se " + parsed.expectLeader + " estiver respondendo o snapshot com rótulo 0"
                        + " (líder sem o tópico: NGRID_LEADER_MISSING_TOPIC ... action=hold no log do nó); senão"
                        + " recusa com NOT_HELD e nada é feito, e a causa é outra (SYNC sem resposta ou instalação que"
                        + " não avança).");
            }
            if (mismatches.isEmpty()) {
                out.println("pré-condições visíveis conferem; para executar, repita o comando com --confirm");
                return 0;
            }
            mismatches.forEach(mismatch -> err.println("ATENCAO: " + mismatch));
            err.println("com --confirm, o nó recusaria o comando sem efeito");
            return 1;
        }
        String result = response.result();
        String message = describeLineageResult(result, parsed, response);
        if ("ACCEPTED".equals(result)) {
            out.println(message);
            return 0;
        }
        err.println(message);
        return 1;
    }

    /** Pré-condições que a prévia já mostra que não batem, cada uma com o resultado que o nó daria. */
    private static List<String> lineageMismatches(ParsedArgs parsed, AdminLineageResponse response) {
        List<String> mismatches = new ArrayList<>();
        if (!response.topicKnown()) {
            mismatches.add("o nó não replica " + response.topic() + " (UNKNOWN_TOPIC)");
        }
        if (response.nodeIsLeader()) {
            mismatches.add("o nó é o líder (NOT_A_FOLLOWER)");
        } else if (!parsed.expectLeader.equals(response.adoptedLeaderId())) {
            mismatches.add("o líder adotado pelo nó é " + orDash(response.adoptedLeaderId()) + ", não "
                    + parsed.expectLeader + " (LEADER_MISMATCH)");
        }
        boolean bootstrapPending = "BOOTSTRAP_PENDING".equals(response.holdState());
        if ("ACCEPT_PENDING".equals(response.holdState())) {
            mismatches.add("o aceite de " + response.topic() + " já foi dado e espera a instalação (ALREADY_PENDING)");
        } else if (bootstrapPending && TRUSTED_BOOTSTRAP_REASONS.contains(response.bootstrapReason())) {
            mismatches.add("bootstrap parado por motivo confiável (" + response.bootstrapReason() + "): o comando não"
                    + " se aplica (NOT_HELD). Diante de um líder sem o tópico, o nó mantém o estado local sozinho"
                    + " depois de 3 respostas de rótulo 0; parado aqui indica SYNC sem resposta ou instalação que não"
                    + " avança: confira o líder e as linhas NGRID_* no log do nó, ou troque o líder");
        } else if (bootstrapPending && response.leaderTopicFrontier() > 0L) {
            // O snapshot de um líder com dados no tópico vem com rótulo > 0 e nunca é recusado: o core não tem
            // recusa de rótulo 0 para aceitar e responde NOT_HELD.
            mismatches.add("bootstrap parado por motivo não confiável (" + orDash(response.bootstrapReason())
                    + "), mas o líder tem o tópico (hwm " + response.leaderTopicFrontier() + "): o snapshot dele vem"
                    + " com rótulo > 0 e nunca é recusado, então não há linhagem a aceitar (NOT_HELD). Parado aqui"
                    + " indica SYNC sem resposta ou instalação que não avança: confira o líder e as linhas NGRID_* no"
                    + " log do nó, ou troque o líder");
        } else if (bootstrapPending && response.localPosition() <= 0L) {
            // Sem nada local do tópico, o rótulo 0 do líder instala sem recusa: não há o que aceitar.
            mismatches.add("bootstrap parado por motivo não confiável (" + orDash(response.bootstrapReason())
                    + ") sem nada local do tópico (posição " + formatPosition(response.localPosition()) + "): o"
                    + " snapshot de rótulo 0 do líder instala sozinho, sem recusa, então não há linhagem a aceitar"
                    + " (NOT_HELD). Se continuar parado, confira o líder e as linhas NGRID_* no log do nó");
        } else if (response.holdAmbiguous()) {
            mismatches.add("a marca vem só de lotes ociosos com fronteira 0: o líder pode não servir o tópico, não há "
                    + "linhagem a aceitar (AMBIGUOUS_HOLD)");
        }
        if (response.holdState() != null && !bootstrapPending
                && !parsed.expectLeader.equals(response.holdLeaderId())) {
            mismatches.add("o tópico está segurado contra " + response.holdLeaderId() + ", não " + parsed.expectLeader
                    + " (NOT_HELD)");
        }
        if (response.localPosition() != parsed.expectLocal) {
            mismatches.add("a posição local é " + formatPosition(response.localPosition()) + ", não "
                    + parsed.expectLocal + " (LOCAL_POSITION_MISMATCH)");
        }
        return mismatches;
    }

    /** {@code DIVERGED/HELD contra <líder> desde <ms> (posição na marca ...)}, ou a ausência de marca. */
    private static String describeHold(AdminLineageResponse response) {
        if (!response.topicKnown()) {
            return "desconhecido no nó";
        }
        if (response.holdState() == null) {
            return "sem marca de hold";
        }
        String meaning = switch (response.holdState()) {
            case "DIVERGED" -> "o líder já produziu no tópico: as duas linhagens divergiram";
            case "ACCEPT_PENDING" -> "aceite já dado, esperando a instalação do snapshot; o nó não é elegível a líder";
            case "BOOTSTRAP_PENDING" -> "bootstrap armado há mais de 15 s e sem progresso da instalação nos últimos 15 s;"
                    + " o nó não é elegível a líder até instalar o tópico";
            default -> response.holdAmbiguous()
                    ? "ambíguo: só lotes ociosos com fronteira 0; o líder pode não servir o tópico"
                    : "o líder mostrou não ter nada do tópico";
        };
        // No BOOTSTRAP_PENDING o líder do retrato é o líder atual do nó (ou nenhum), não um líder "contra" o qual o
        // tópico está segurado.
        String against = "BOOTSTRAP_PENDING".equals(response.holdState())
                ? " (" + (response.holdLeaderId() == null ? "sem líder" : "líder atual: " + response.holdLeaderId()) + ")"
                : " contra " + response.holdLeaderId();
        return response.holdState() + against + " desde " + response.holdSinceMs()
                + " (" + meaning + "; posição na marca " + formatPosition(response.localAtMark())
                + (response.holdBlocksHandback() ? "; bloqueia o handback" : "")
                + (response.bootstrapReason() != null ? "; motivo do bootstrap " + response.bootstrapReason() : "")
                + ")";
    }

    private static String formatPosition(long position) {
        return position < 0 ? "-" : String.valueOf(position);
    }

    /** Mensagem de cada {@code LineageAcceptResult}. */
    private static String describeLineageResult(String result, ParsedArgs parsed, AdminLineageResponse response) {
        String node = response.nodeId();
        String topic = response.topic();
        if (result == null) {
            return "SEM RESULTADO: o nó não informou o resultado da aceitação";
        }
        return switch (result) {
            case "ACCEPTED" -> "ACEITO: " + node + " descarta o estado local de " + topic + " (posição "
                    + parsed.expectLocal + ") e instala a linhagem de " + parsed.expectLeader + ". Até a instalação o"
                    + " nó anuncia -1 e não é elegível a líder; confirme com NGRID_TOPIC_LINEAGE_INSTALLED no log do"
                    + " nó ou com a prévia (estado sem marca, posição do líder).";
            case "NOT_A_FOLLOWER" -> "RECUSADO (NOT_A_FOLLOWER): " + node
                    + " é o líder; não há outra linhagem a aceitar. Nada foi feito.";
            case "LEADER_MISMATCH" -> "RECUSADO (LEADER_MISMATCH): o líder adotado por " + node + " não é "
                    + parsed.expectLeader + " (é " + orDash(response.adoptedLeaderId())
                    + "). Nada foi feito; rode a prévia de novo.";
            case "NOT_HELD" -> "RECUSADO (NOT_HELD): " + topic + " não está segurado contra " + parsed.expectLeader
                    + " em " + node + "; não há o que resolver. Nada foi feito.";
            case "LOCAL_POSITION_MISMATCH" -> "RECUSADO (LOCAL_POSITION_MISMATCH): a posição local de " + topic
                    + " em " + node + " não é " + parsed.expectLocal + " (é " + formatPosition(response.localPosition())
                    + "); a visão estava velha. Nada foi feito; rode a prévia de novo.";
            case "UNKNOWN_TOPIC" -> "RECUSADO (UNKNOWN_TOPIC): " + node + " não replica " + topic
                    + " em modo stream. Nada foi feito.";
            case "ALREADY_PENDING" -> "RECUSADO (ALREADY_PENDING): já há uma aceitação de " + topic + " em " + node
                    + " esperando a instalação. Nada foi feito; acompanhe NGRID_TOPIC_LINEAGE_INSTALLED.";
            case "HANDBACK_IN_PROGRESS" -> "RECUSADO (HANDBACK_IN_PROGRESS): há um handback de afinidade em curso em "
                    + node + ". Nada foi feito; repita depois que ele terminar.";
            case "AMBIGUOUS_HOLD" -> "RECUSADO (AMBIGUOUS_HOLD): a marca de " + topic + " em " + node
                    + " veio só de lotes ociosos com fronteira 0 de " + parsed.expectLeader + "; o líder pode não servir"
                    + " o tópico, então não há linhagem a aceitar. Nada foi feito. Se " + parsed.expectLeader
                    + " serve o tópico, a marca vira DIVERGED quando ele produzir nele; aí repita.";
            default -> "RESULTADO DESCONHECIDO (" + result + "): versão do nó mais nova que a da CLI";
        };
    }

    private void printNodeStatus(String command, StorageNodeStatus status, PrintStream out) {
        out.println(command + " OK");
        out.printf(Locale.ROOT, "%-24s %-10s %8s %14s%n", "NODE", "STATE", "SERIES", "BYTES");
        out.printf(Locale.ROOT, "%-24s %-10s %8d %14d%n", status.nodeId(), formatState(status), status.seriesCount(),
                status.usedBytes());
        status.maintenance().ifPresent(info -> out.println("manutenção desde " + info.sinceEpochMs()
                + " por " + orDash(info.requestedBy()) + " motivo=" + orDash(info.reason())));
    }

    /** Argumentos já parseados e validados de {@link #run(String[], PrintStream, PrintStream)}. */
    private record ParsedArgs(String seed, String clientId, String command, String nodeId,
                              long cutoff, ReconcileRequest.Action reconcileAction, String series,
                              String reason, boolean maintenanceOff, List<String> expect, List<String> absent,
                              boolean force, boolean assumeUninitialized, String release, String topic,
                              String expectLeader, long expectLocal, String requestedBy, boolean confirm) {

        private static final List<String> NODE_ID_COMMANDS = List.of("metrics", "drain", "activate", "maintenance", "forget-node", "reconcile", "series-delete", "writer-epoch-admit", "custody", LINEAGE_COMMAND);

        static ParsedArgs parse(String[] args) {
            if (args == null) {
                args = new String[0];
            }
            String seed = null;
            String clientId = null;
            long cutoff = System.currentTimeMillis();
            boolean cutoffSpecified = false;
            ReconcileRequest.Action action = ReconcileRequest.Action.REPORT;
            String series = null;
            String reason = null;
            boolean maintenanceOff = false;
            List<String> expect = null;
            List<String> absent = null;
            boolean force = false;
            boolean assumeUninitialized = false;
            String release = null;
            String topic = null;
            String expectLeader = null;
            Long expectLocal = null;
            String requestedBy = null;
            boolean confirm = false;
            List<String> positional = new ArrayList<>();
            int i = 0;
            while (i < args.length) {
                String arg = args[i];
                if ("--seed".equals(arg)) {
                    seed = requireValue(args, i + 1, "--seed");
                    i += 2;
                } else if ("--client-id".equals(arg)) {
                    clientId = requireValue(args, i + 1, "--client-id");
                    i += 2;
                } else if ("--last-write-before".equals(arg)) {
                    cutoff = Long.parseLong(requireValue(args, i + 1, arg)); cutoffSpecified = true; i += 2;
                } else if ("--reason".equals(arg)) {
                    reason = requireValue(args, i + 1, arg); i += 2;
                } else if ("--off".equals(arg)) {
                    maintenanceOff = true; i++;
                } else if ("--expect".equals(arg)) {
                    expect = nodeList(requireValue(args, i + 1, arg), arg); i += 2;
                } else if ("--absent".equals(arg)) {
                    absent = nodeList(requireValue(args, i + 1, arg), arg); i += 2;
                } else if ("--assume-uninitialized".equals(arg)) {
                    assumeUninitialized = true; i++;
                } else if ("--force".equals(arg)) {
                    force = true; i++;
                } else if ("--release".equals(arg)) {
                    release = requireValue(args, i + 1, arg); i += 2;
                } else if ("--topic".equals(arg)) {
                    topic = requireValue(args, i + 1, arg); i += 2;
                } else if ("--expect-leader".equals(arg)) {
                    expectLeader = requireValue(args, i + 1, arg); i += 2;
                } else if ("--expect-local".equals(arg)) {
                    expectLocal = parsePosition(requireValue(args, i + 1, arg)); i += 2;
                } else if ("--requested-by".equals(arg)) {
                    requestedBy = requireValue(args, i + 1, arg); i += 2;
                } else if ("--confirm".equals(arg)) {
                    confirm = true; i++;
                } else if ("--series".equals(arg)) {
                    series = requireValue(args, i + 1, arg); i += 2;
                } else if ("--adopt".equals(arg) || "--purge-orphans".equals(arg)) {
                    if (action != ReconcileRequest.Action.REPORT) throw new IllegalArgumentException("--adopt and --purge-orphans are mutually exclusive");
                    action = "--adopt".equals(arg) ? ReconcileRequest.Action.ADOPT : ReconcileRequest.Action.PURGE;
                    i++;
                } else {
                    positional.add(arg);
                    i += 1;
                }
            }
            if (seed == null || seed.isBlank()) {
                throw new IllegalArgumentException("--seed é obrigatório");
            }
            if (positional.isEmpty()) {
                throw new IllegalArgumentException(
                        "comando é obrigatório: status|metrics|drain|activate|maintenance|forget-node|writer-epoch-init|writer-epoch-admit|writer-epoch-reset|rebalance|" + LINEAGE_COMMAND);
            }
            String command = positional.get(0).toLowerCase(Locale.ROOT);
            String nodeId = positional.size() > 1 ? positional.get(1) : null;
            if (NODE_ID_COMMANDS.contains(command) && (nodeId == null || nodeId.isBlank())) {
                throw new IllegalArgumentException("comando '" + command + "' exige <nodeId>");
            }
            String resolvedClientId = clientId != null && !clientId.isBlank()
                    ? clientId
                    : "ngrrd-cluster-admin-" + UUID.randomUUID().toString().substring(0, 8);
            if ((action != ReconcileRequest.Action.REPORT || series != null) && !"reconcile".equals(command))
                throw new IllegalArgumentException("reconcile options require reconcile");
            if (cutoff < 0 || (cutoffSpecified && !"series-delete".equals(command)))
                throw new IllegalArgumentException("--last-write-before requires series-delete and a non-negative epoch-ms");
            if ((reason != null || maintenanceOff) && !"maintenance".equals(command))
                throw new IllegalArgumentException("--reason e --off exigem o comando maintenance");
            if (maintenanceOff && reason != null)
                throw new IllegalArgumentException("--reason não se aplica a maintenance --off");
            if (("reconcile".equals(command) || "series-delete".equals(command) || "maintenance".equals(command))
                    && positional.size() != 2)
                throw new IllegalArgumentException("unexpected arguments for " + command);
            boolean init = "writer-epoch-init".equals(command);
            boolean reset = "writer-epoch-reset".equals(command);
            if ((init || reset) && (expect == null || expect.isEmpty()))
                throw new IllegalArgumentException("comando '" + command + "' exige --expect <n1,n2,..>");
            if (expect != null && !init && !reset)
                throw new IllegalArgumentException("--expect exige writer-epoch-init ou writer-epoch-reset");
            if (absent != null && !init)
                throw new IllegalArgumentException("--absent exige writer-epoch-init");
            if (assumeUninitialized && !"forget-node".equals(command))
                throw new IllegalArgumentException("--assume-uninitialized exige forget-node");
            boolean custody = "custody".equals(command);
            if (force && !"writer-epoch-admit".equals(command) && !custody)
                throw new IllegalArgumentException("--force exige writer-epoch-admit ou custody");
            if (release != null && !custody)
                throw new IllegalArgumentException("--release exige o comando custody");
            if (custody && (release == null || release.isBlank() || positional.size() != 2))
                throw new IllegalArgumentException("uso: custody <nodeId> --release <seriesKey> [--force]");
            if ((init || reset) && positional.size() != 1)
                throw new IllegalArgumentException("unexpected arguments for " + command);
            if ("writer-epoch-admit".equals(command) && positional.size() != 2)
                throw new IllegalArgumentException("unexpected arguments for " + command);
            boolean lineage = LINEAGE_COMMAND.equals(command);
            if (!lineage && (topic != null || expectLeader != null || expectLocal != null || requestedBy != null
                    || confirm))
                throw new IllegalArgumentException("--topic, --expect-leader, --expect-local, --requested-by e "
                        + "--confirm exigem " + LINEAGE_COMMAND);
            if (lineage) {
                if (positional.size() != 2)
                    throw new IllegalArgumentException("unexpected arguments for " + command);
                if (topic == null || topic.isBlank() || expectLeader == null || expectLeader.isBlank()
                        || expectLocal == null)
                    throw new IllegalArgumentException("comando '" + command + "' exige --topic <t>, "
                            + "--expect-leader <l> e --expect-local <p> (copie da prévia ou do NGRID_LEADER_MISSING_TOPIC)");
                if (requestedBy == null || requestedBy.isBlank())
                    requestedBy = System.getProperty("user.name", "desconhecido");
            }
            return new ParsedArgs(seed, resolvedClientId, command, nodeId, cutoff, action, series, reason, maintenanceOff,
                    expect == null ? List.of() : expect, absent == null ? List.of() : absent, force,
                    assumeUninitialized, release, topic, expectLeader, expectLocal == null ? -1L : expectLocal,
                    requestedBy, confirm);
        }

        /** Lista de nós separada por vírgula, sem vazios. */
        private static List<String> nodeList(String value, String flag) {
            List<String> nodes = new ArrayList<>();
            for (String part : value.split(",")) {
                if (!part.isBlank()) {
                    nodes.add(part.trim());
                }
            }
            if (nodes.isEmpty()) {
                throw new IllegalArgumentException(flag + " exige pelo menos um nó");
            }
            return List.copyOf(nodes);
        }

        /** Posição local esperada: inteiro não negativo. */
        private static long parsePosition(String value) {
            try {
                long position = Long.parseLong(value.trim());
                if (position < 0) {
                    throw new IllegalArgumentException("--expect-local deve ser >= 0: " + value);
                }
                return position;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("--expect-local deve ser um inteiro: " + value, e);
            }
        }

        private static String requireValue(String[] args, int index, String flag) {
            if (index >= args.length) {
                throw new IllegalArgumentException(flag + " exige um valor");
            }
            return args[index];
        }
    }
}
