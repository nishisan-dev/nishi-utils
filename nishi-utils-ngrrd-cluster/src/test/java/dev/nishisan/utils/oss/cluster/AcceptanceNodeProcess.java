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

package dev.nishisan.utils.oss.cluster;

import dev.nishisan.utils.ngrid.cluster.coordination.ClusterCoordinator;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import dev.nishisan.utils.oss.cluster.catalog.SeriesPlacement;
import dev.nishisan.utils.oss.cluster.node.NgrrdStorageNode;
import dev.nishisan.utils.oss.cluster.node.SeriesLifecycleJournal;
import dev.nishisan.utils.oss.cluster.node.StorageNodeConfig;

import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * Um storage node de produção em processo próprio que, a pedido de um arquivo, escreve a cópia local do catálogo e as
 * séries que estão no volume dele. Não é uma classe de teste, e só usa o que já existia na v8.15.0.
 */
final class AcceptanceNodeProcess {

    static final String CORE = "ACCEPTANCE_CORE";
    static final String STARTED = "ACCEPTANCE_NODE_STARTED";
    static final String REQUEST = "dump-request";
    static final String PLACEMENT = "P";
    static final String FILE = "F";
    static final String NODE = "N";

    private AcceptanceNodeProcess() {
    }

    public static void main(String[] args) throws Exception {
        Path config = Path.of(args[0]);
        Path home = Path.of(args[1]);
        NgrrdStorageNode node = NgrrdStorageNode.start(StorageNodeConfig.fromYaml(config, System::getenv));
        AcceptanceRequestLog.attach(node.node(), home.resolve("pedidos-" + System.currentTimeMillis() + ".requests"));
        Runtime.getRuntime().addShutdownHook(new Thread(node::close, "acceptance-node-shutdown"));
        Object reconciler = field(node, "localReconciler");
        Method filesInVolume = reconciler.getClass().getDeclaredMethod("seriesKeysInVolume");
        filesInVolume.setAccessible(true);
        System.out.println(coreFingerprint());
        System.out.println(STARTED + " " + node.nodeId());
        Path request = home.resolve(REQUEST);
        while (true) {
            if (Files.exists(request)) {
                List<String> asked = Files.readAllLines(request);
                String token = asked.get(0);
                Files.delete(request);
                for (String line : asked.subList(1, asked.size())) {
                    Planting.apply(node, line.split("\t"));
                }
                List<String> lines = new ArrayList<>();
                node.catalog().placementsLocal().forEach((key, placement) -> lines.add(PLACEMENT + "\t" + key + "\t"
                        + placement.ownerNodeId() + "\t" + placement.state() + "\t" + placement.targetNodeId() + "\t"
                        + placement.generationId() + "\t" + (placement.deletion() != null)));
                node.catalog().nodesLocal().forEach(status -> lines.add(NODE + "\t" + status.nodeId() + "\t" + status.state()));
                ((List<?>) filesInVolume.invoke(reconciler)).forEach(key -> lines.add(FILE + "\t" + key));
                Path partial = Files.write(home.resolve(token + ".tmp"), lines);
                Files.move(partial, home.resolve(token), StandardCopyOption.ATOMIC_MOVE);
            }
            Thread.sleep(50L);
        }
    }

    /** De onde este processo carregou o core e o resumo das classes que ele usa, para provar a versão em execução. */
    static String coreFingerprint() throws Exception {
        StringBuilder text = new StringBuilder(CORE);
        for (Class<?> type : List.of(ClusterCoordinator.class, ReplicationManager.class, NgrrdStorageNode.class)) {
            try (InputStream bytes = type.getResourceAsStream(type.getSimpleName() + ".class")) {
                byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes.readAllBytes());
                text.append(' ').append(type.getSimpleName()).append('=').append(HexFormat.of().formatHex(digest, 0, 6));
            }
        }
        return text.append(" origem=").append(ClusterCoordinator.class.getProtectionDomain().getCodeSource().getLocation()).toString();
    }

    /** Estados que só uma sequência rara de falhas produz, postos à força. Classe à parte: só carrega quando pedida. */
    private static final class Planting {
        private static final Map<String, SeriesPlacement> SAVED = new HashMap<>();

        private static void apply(NgrrdStorageNode node, String[] command) {
            String key = command[1];
            switch (command[0]) {
                // No líder: guarda o registro, e depois o repõe, como um catálogo que perdeu a cauda.
                case "save" -> SAVED.put(key, node.catalog().placementStrong(key).orElseThrow());
                case "restore" -> node.catalog().putPlacement(key, SAVED.get(key));
                // Em cada nó: a entrada que o PURGE do reconcile deixa, sem a reserva que prova a exclusão. Uma lápide que
                // sobrasse, mesmo fora do dono, faria o líder repetir a exclusão.
                case "unprove" -> {
                    SeriesLifecycleJournal journal = node.registry().lifecycle().journal();
                    SeriesLifecycleJournal.Entry entry = journal.get(key);
                    if (entry == null) {
                        return;
                    }
                    journal.put(key, new SeriesLifecycleJournal.Entry(entry.generationId(), entry.receivedThrough(),
                            SeriesLifecycleJournal.Phase.DELETED, null));
                }
                // No dono de uma série sadia: só o registro de uma geração anterior, sem arquivo, para o cliente ter de reabrir.
                case "outdate" -> {
                    node.registry().closeForDeletion(key);
                    node.volume().storage().delete("series/" + key + ".ngrr");
                    node.registry().lifecycle().journal().put(key, new SeriesLifecycleJournal.Entry("anterior", 0L,
                            SeriesLifecycleJournal.Phase.FINISHED, null));
                }
                default -> throw new IllegalArgumentException(command[0]);
            }
        }
    }

    static Object field(Object holder, String name) throws ReflectiveOperationException {
        Field field = holder.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(holder);
    }
}
