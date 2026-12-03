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

import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.oss.cluster.api.ErrorCode;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterException;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageRequest;
import dev.nishisan.utils.oss.cluster.protocol.AdminLineageResponse;
import dev.nishisan.utils.oss.cluster.protocol.SeriesStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code ngrid-accept-leader-lineage} (8.16.0) sem cluster real: prévia, {@code --confirm}, a mensagem de cada
 * {@code LineageAcceptResult} e a validação dos argumentos.
 */
class NgrrdClusterAdminCliLineageTest {

    private static final String SEED = "127.0.0.1:9000";
    private static final String TOPIC = "map:ngrrd.catalog";

    private final NgrrdClusterAdminCli cli = new NgrrdClusterAdminCli();

    /** Retrato de um tópico divergente em storage-2, segurado contra storage-0, com posição local 12. */
    private static AdminLineageResponse diverged(String result) {
        return new AdminLineageResponse(SeriesStatus.OK, "storage-0", null, "storage-2", TOPIC, false, "storage-0",
                true, "DIVERGED", "storage-0", 12L, 10L, 3L, 1_700_000_000_000L, false, false, 4L, result,
                false, null);
    }

    private static String[] args(String... extra) {
        List<String> all = new ArrayList<>(List.of("--seed", SEED, NgrrdClusterAdminCli.LINEAGE_COMMAND, "storage-2",
                "--topic", TOPIC, "--expect-leader", "storage-0", "--expect-local", "12"));
        all.addAll(List.of(extra));
        return all.toArray(new String[0]);
    }

    @Test
    void previaMostraOQueSeraDescartadoENaoExecuta() {
        LineageClient client = new LineageClient(request -> diverged(null));

        Capture capture = run(args(), client);

        assertEquals(0, capture.exitCode, capture.err);
        AdminLineageRequest sent = client.requests.get(0);
        assertFalse(sent.confirm(), "sem --confirm o pedido é só a prévia");
        assertFalse(sent.forwarded());
        assertEquals("storage-2", sent.nodeId());
        assertEquals(TOPIC, sent.topic());
        assertEquals("storage-0", sent.expectedLeader());
        assertEquals(12L, sent.expectedLocalPosition());
        assertTrue(capture.out.contains("PREVIA de ngrid-accept-leader-lineage: nada foi executado"), capture.out);
        assertTrue(capture.out.contains("TOPICO: " + TOPIC), capture.out);
        assertTrue(capture.out.contains("POSICAO LOCAL: 12 (esperada: 12)"), capture.out);
        assertTrue(capture.out.contains("LIDER ADOTADO PELO NO: storage-0 (esperado: storage-0)"), capture.out);
        assertTrue(capture.out.contains("HWM DO LIDER: 4 (último visto pelo nó: 3)"), capture.out);
        assertTrue(capture.out.contains("ESTADO DO TOPICO: DIVERGED contra storage-0"), capture.out);
        assertTrue(capture.out.contains("SERA DESCARTADO: o estado local de " + TOPIC + " em storage-2 (posição 12)"),
                capture.out);
        assertTrue(capture.out.contains("repita o comando com --confirm"), capture.out);
        assertTrue(client.closed, "a CLI sai da malha no fim");
    }

    @Test
    void previaComPreCondicaoQueNaoBateRetornaUmEDizOMotivo() {
        LineageClient client = new LineageClient(request -> new AdminLineageResponse(SeriesStatus.OK, "storage-0",
                null, "storage-2", TOPIC, false, "storage-1", true, null, null, 15L, -1L, 3L, 0L, false, false, 4L,
                null, false, null));

        Capture capture = run(args(), client);

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("(LEADER_MISMATCH)"), capture.err);
        assertTrue(capture.err.contains("a posição local é 15, não 12 (LOCAL_POSITION_MISMATCH)"), capture.err);
        assertTrue(capture.err.contains("o nó recusaria o comando sem efeito"), capture.err);
        assertTrue(capture.out.contains("ESTADO DO TOPICO: sem marca de hold"), capture.out);
    }

    @Test
    void previaDeHoldAmbiguoRetornaUmComAmbiguousHold() {
        LineageClient client = new LineageClient(request -> new AdminLineageResponse(SeriesStatus.OK, "storage-0",
                null, "storage-2", TOPIC, false, "storage-0", true, "HELD", "storage-0", 12L, 12L, 0L, 1L, false, false,
                0L, null, true, null));

        Capture capture = run(args(), client);

        assertEquals(1, capture.exitCode, capture.out);
        assertTrue(capture.out.contains("ESTADO DO TOPICO: HELD contra storage-0 desde 1 (ambíguo"), capture.out);
        assertTrue(capture.err.contains("(AMBIGUOUS_HOLD)"), capture.err);
        assertTrue(capture.err.contains("o nó recusaria o comando sem efeito"), capture.err);
    }

    @Test
    void previaComAceitePendenteRetornaUmComAlreadyPending() {
        LineageClient client = new LineageClient(request -> new AdminLineageResponse(SeriesStatus.OK, "storage-0",
                null, "storage-2", TOPIC, false, "storage-0", true, "ACCEPT_PENDING", "storage-0", 12L, 12L, 4L, 1L,
                false, false, 4L, null, false, null));

        Capture capture = run(args(), client);

        assertEquals(1, capture.exitCode, capture.out);
        assertTrue(capture.out.contains("ESTADO DO TOPICO: ACCEPT_PENDING contra storage-0"), capture.out);
        assertTrue(capture.out.contains("esperando a instalação do snapshot"), capture.out);
        assertTrue(capture.err.contains("(ALREADY_PENDING)"), capture.err);
    }

    /** Retrato de um tópico com o bootstrap parado em storage-2 pelo motivo {@code reason}, posição local 12. */
    private static AdminLineageResponse bootstrapPending(String reason) {
        return bootstrapPending(reason, "storage-0", 12L, 0L);
    }

    /** Como {@link #bootstrapPending(String)}, com o líder do retrato, a posição local e o hwm do líder escolhidos. */
    private static AdminLineageResponse bootstrapPending(String reason, String currentLeader, long local,
            long leaderFrontier) {
        return new AdminLineageResponse(SeriesStatus.OK, "storage-0", null, "storage-2", TOPIC, false, "storage-0",
                true, "BOOTSTRAP_PENDING", currentLeader, local, local, 0L, 1L, false, false, leaderFrontier, null,
                false, reason);
    }

    @Test
    void previaDeBootstrapParadoComLiderQueTemOTopicoRetornaUmEDizOQueFazer() {
        Capture capture = run(args(), new LineageClient(request -> bootstrapPending("UNCLEAN", "storage-0", 12L, 7L)));

        assertEquals(1, capture.exitCode, capture.out + capture.err);
        assertTrue(capture.err.contains("mas o líder tem o tópico (hwm 7)") && capture.err.contains("(NOT_HELD)")
                && capture.err.contains("troque o líder"), capture.err);
        assertFalse(capture.err.contains("aviso: bootstrap parado"), capture.err);
    }

    @Test
    void previaDeBootstrapParadoSemNadaLocalRetornaUmPorqueORotuloZeroInstalaSozinho() {
        AdminLineageResponse empty = bootstrapPending("MISSING_STATE", "storage-0", 0L, 0L);

        Capture capture = run(args("--expect-local", "0"), new LineageClient(request -> empty));

        assertEquals(1, capture.exitCode, capture.out + capture.err);
        assertTrue(capture.err.contains("sem nada local do tópico (posição 0)")
                && capture.err.contains("instala sozinho") && capture.err.contains("(NOT_HELD)"), capture.err);
    }

    @Test
    void previaDeBootstrapParadoSemLiderNaoDizContraNull() {
        Capture capture = run(args(), new LineageClient(request -> bootstrapPending("UNCLEAN", null, 12L, 0L)));

        assertTrue(capture.out.contains("ESTADO DO TOPICO: BOOTSTRAP_PENDING (sem líder) desde 1"), capture.out);
        assertFalse(capture.out.contains("contra null"), capture.out);
    }


    @Test
    void previaDeBootstrapParadoNaoConfiavelMostraOMotivoEConfereAsPreCondicoes() {
        Capture capture = run(args(), new LineageClient(request -> bootstrapPending("INSTALL_STARTED")));

        assertEquals(0, capture.exitCode, capture.out + capture.err);
        assertTrue(capture.out.contains("ESTADO DO TOPICO: BOOTSTRAP_PENDING (líder atual: storage-0) desde 1"
                + " (bootstrap armado há mais de 15 s"), capture.out);
        assertTrue(capture.out.contains("motivo do bootstrap INSTALL_STARTED"), capture.out);
        assertTrue(capture.err.contains("motivo não confiável (INSTALL_STARTED)")
                && capture.err.contains("rótulo 0") && capture.err.contains("NOT_HELD"), capture.err);
    }

    @Test
    void previaDeBootstrapParadoConfiavelRetornaUmEDizOQueFazer() {
        for (String reason : NgrrdClusterAdminCli.TRUSTED_BOOTSTRAP_REASONS) {
            Capture capture = run(args(), new LineageClient(request -> bootstrapPending(reason)));

            assertEquals(1, capture.exitCode, capture.out);
            assertTrue(capture.err.contains("motivo confiável (" + reason + "): o comando não se aplica (NOT_HELD)"),
                    capture.err);
            assertTrue(capture.err.contains("troque o líder"), capture.err);
        }
    }

    @Test
    void previaDeAceitePendenteMostraOMotivoDoBootstrap() {
        Capture capture = run(args(), new LineageClient(request -> new AdminLineageResponse(SeriesStatus.OK,
                "storage-0", null, "storage-2", TOPIC, false, "storage-0", true, "ACCEPT_PENDING", "storage-0", 12L,
                12L, 4L, 1L, false, false, 4L, null, false, "OPERATOR_DISCARD")));

        assertEquals(1, capture.exitCode, capture.out);
        assertTrue(capture.out.contains("motivo do bootstrap OPERATOR_DISCARD"), capture.out);
        assertTrue(capture.err.contains("(ALREADY_PENDING)"), capture.err);
    }

    /**
     * Trava o espelho dos motivos confiáveis com o core: {@code ReplicationManager.BootstrapReason} é package-private e
     * é lido por reflexão; se um motivo mudar de confiança, aparecer ou sumir, este teste falha.
     */
    @Test
    void motivosConfiaveisDaCliSaoOsDoCore() throws Exception {
        Class<?> reasons = Class.forName(ReplicationManager.class.getName() + "$BootstrapReason");
        Method trusted = reasons.getDeclaredMethod("trusted");
        trusted.setAccessible(true);
        Set<String> fromCore = new HashSet<>();
        for (Object reason : reasons.getEnumConstants()) {
            if ((Boolean) trusted.invoke(reason)) {
                fromCore.add(((Enum<?>) reason).name());
            }
        }
        assertEquals(fromCore, NgrrdClusterAdminCli.TRUSTED_BOOTSTRAP_REASONS);
    }

    @Test
    void confirmExecutaEImprimeOAceite() {
        LineageClient client = new LineageClient(request -> diverged("ACCEPTED"));

        Capture capture = run(args("--confirm", "--requested-by", "plantao"), client);

        assertEquals(0, capture.exitCode, capture.err);
        AdminLineageRequest sent = client.requests.get(0);
        assertTrue(sent.confirm());
        assertEquals("plantao", sent.requestedBy());
        assertTrue(capture.out.contains("SERA DESCARTADO"), "o que é descartado aparece antes do resultado");
        assertTrue(capture.out.contains("ACEITO: storage-2 descarta o estado local de " + TOPIC
                + " (posição 12) e instala a linhagem de storage-0"), capture.out);
    }

    @ParameterizedTest
    @EnumSource(value = ReplicationManager.LineageAcceptResult.class, names = "ACCEPTED",
            mode = EnumSource.Mode.EXCLUDE)
    void cadaRecusaTemMensagemClaraECodigoUm(ReplicationManager.LineageAcceptResult result) {
        LineageClient client = new LineageClient(request -> diverged(result.name()));

        Capture capture = run(args("--confirm"), client);

        assertEquals(1, capture.exitCode, capture.out);
        assertTrue(capture.err.contains("RECUSADO (" + result.name() + "): "), capture.err);
        assertTrue(capture.err.contains("Nada foi feito"), capture.err);
        assertFalse(capture.err.contains("RESULTADO DESCONHECIDO"), capture.err);
    }

    @Test
    void solicitantePadraoEOUsuarioDoSistema() {
        LineageClient client = new LineageClient(request -> diverged(null));

        run(args(), client);

        assertEquals(System.getProperty("user.name", "desconhecido"), client.requests.get(0).requestedBy());
    }

    @Test
    void argumentosIncompletosOuForaDoComandoFalhamSemConectar() {
        assertArgumentError("exige --topic <t>, --expect-leader <l> e --expect-local <p>",
                "--seed", SEED, NgrrdClusterAdminCli.LINEAGE_COMMAND, "storage-2", "--topic", TOPIC,
                "--expect-leader", "storage-0");
        assertArgumentError("comando 'ngrid-accept-leader-lineage' exige <nodeId>",
                "--seed", SEED, NgrrdClusterAdminCli.LINEAGE_COMMAND);
        assertArgumentError("--expect-local deve ser >= 0", args("--expect-local", "-1"));
        assertArgumentError("--expect-local deve ser um inteiro", args("--expect-local", "doze"));
        assertArgumentError("exigem ngrid-accept-leader-lineage", "--seed", SEED, "drain", "storage-2", "--confirm");
        assertArgumentError("exigem ngrid-accept-leader-lineage", "--seed", SEED, "status", "--topic", TOPIC);
    }

    @Test
    void erroDoClusterViraCodigoUmComOMotivo() {
        LineageClient client = new LineageClient(request -> {
            throw new NgrrdClusterException(ErrorCode.REMOTE_ERROR,
                    "ngrrd.admin.ngridLineage respondeu ERROR (storage-2 não anuncia ngrid.lineage)");
        });

        Capture capture = run(args("--confirm"), client);

        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains("REMOTE_ERROR"), capture.err);
        assertTrue(capture.err.contains("não anuncia ngrid.lineage"), capture.err);
    }

    @Test
    void confirmSemRespostaDizQueOResultadoEDesconhecidoEMandaRodarAPrevia() {
        for (ErrorCode code : List.of(ErrorCode.TIMEOUT, ErrorCode.REMOTE_ERROR)) {
            LineageClient client = new LineageClient(request -> {
                throw new NgrrdClusterException(code, "sem resposta do nó");
            });

            Capture capture = run(args("--confirm"), client);

            assertEquals(1, capture.exitCode);
            assertTrue(capture.err.contains("erro (" + code + "): sem resposta do nó"), capture.err);
            assertTrue(capture.err.contains("RESULTADO DESCONHECIDO: o --confirm pode ter sido executado em storage-2"),
                    capture.err);
            assertTrue(capture.err.contains("Rode a prévia (sem --confirm)") && capture.err.contains("ACCEPT_PENDING"),
                    capture.err);
        }
    }

    @Test
    void semConfirmOuComFalhaAntesDoEnvioNaoHaResultadoDesconhecido() {
        LineageClient timeout = new LineageClient(request -> {
            throw new NgrrdClusterException(ErrorCode.TIMEOUT, "sem resposta do nó");
        });
        Capture preview = run(args(), timeout);
        assertEquals(1, preview.exitCode);
        assertFalse(preview.err.contains("RESULTADO DESCONHECIDO"), preview.err);

        LineageClient noLeader = new LineageClient(request -> {
            throw new NgrrdClusterException(ErrorCode.NO_LEADER, "nenhum líder eleito");
        });
        Capture confirm = run(args("--confirm"), noLeader);
        assertEquals(1, confirm.exitCode);
        assertTrue(confirm.err.contains("erro (NO_LEADER)"), confirm.err);
        assertFalse(confirm.err.contains("RESULTADO DESCONHECIDO"), confirm.err);
    }

    private void assertArgumentError(String expected, String... arguments) {
        Capture capture = cliRun(arguments, config -> {
            throw new AssertionError("argumento inválido não pode conectar");
        });
        assertEquals(1, capture.exitCode);
        assertTrue(capture.err.contains(expected), capture.err);
    }

    private Capture run(String[] arguments, LineageClient client) {
        return cliRun(arguments, config -> client.proxy());
    }

    private Capture cliRun(String[] arguments,
            Function<dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig, NgrrdClusterClient> factory) {
        ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
        ByteArrayOutputStream errBytes = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream out = new PrintStream(outBytes, true, StandardCharsets.UTF_8);
                PrintStream err = new PrintStream(errBytes, true, StandardCharsets.UTF_8)) {
            exitCode = cli.run(arguments, out, err, factory);
        }
        return new Capture(exitCode, outBytes.toString(StandardCharsets.UTF_8), errBytes.toString(StandardCharsets.UTF_8));
    }

    private record Capture(int exitCode, String out, String err) {
    }

    /** Cliente que só atende {@code ngridLeaderLineage} (e {@code close}); qualquer outra chamada falha. */
    private static final class LineageClient {
        private final Function<AdminLineageRequest, AdminLineageResponse> responder;
        private final List<AdminLineageRequest> requests = new ArrayList<>();
        private boolean closed;

        LineageClient(Function<AdminLineageRequest, AdminLineageResponse> responder) {
            this.responder = responder;
        }

        NgrrdClusterClient proxy() {
            return (NgrrdClusterClient) Proxy.newProxyInstance(NgrrdClusterClient.class.getClassLoader(),
                    new Class<?>[] {NgrrdClusterClient.class}, (proxy, method, methodArgs) -> switch (method.getName()) {
                        case "ngridLeaderLineage" -> {
                            AdminLineageRequest request = (AdminLineageRequest) methodArgs[0];
                            requests.add(request);
                            yield responder.apply(request);
                        }
                        case "close" -> {
                            closed = true;
                            yield null;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }
    }
}
