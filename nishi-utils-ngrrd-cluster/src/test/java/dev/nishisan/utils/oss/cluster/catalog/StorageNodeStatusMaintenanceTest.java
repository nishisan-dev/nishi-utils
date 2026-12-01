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

import dev.nishisan.utils.ngrid.cluster.transport.codec.JacksonMessageCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCodec;
import dev.nishisan.utils.ngrid.map.MapReplicationCommand;
import dev.nishisan.utils.oss.cluster.placement.DistributionMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.lang.reflect.Constructor;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Manutenção em {@link StorageNodeStatus} (8.16.0, D30/D32): campos do JDK, construtores de compatibilidade
 * com a assinatura da 8.15 e leitura cruzada com a classe da 8.15 (rollback do {@code ngrrd.nodes}).
 */
class StorageNodeStatusMaintenanceTest {

    private static final String STATUS_CLASS = "dev.nishisan.utils.oss.cluster.catalog.StorageNodeStatus";

    private static StorageNodeStatus base() {
        return new StorageNodeStatus("storage-a", NodeState.ACTIVE, 4, 1_000, 10_000, 5_000L, DistributionMode.WEIGHT,
                2.5, 100, StorageCapabilities.ALL, null, 7, 8, "abc123");
    }

    @Test
    void construtorDaAssinaturaDa815PreencheManutencaoNula() {
        StorageNodeStatus status = base();

        assertFalse(status.inMaintenance());
        assertTrue(status.maintenance().isEmpty());
        assertNull(status.maintenanceSinceEpochMs());
        assertNull(status.maintenanceRequestedBy());
        assertNull(status.maintenanceReason());
        assertEquals("abc123", status.placementRulesHash());
    }

    @Test
    void construtoresAntigosContinuamCompilandoEPreenchendoOPadrao() {
        assertFalse(new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L).inMaintenance());
        assertFalse(new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L, DistributionMode.COUNT, 1, 0)
                .inMaintenance());
        assertFalse(new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L, DistributionMode.COUNT, 1, 0,
                Set.of()).inMaintenance());
        assertFalse(new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L, DistributionMode.COUNT, 1, 0,
                Set.of(), null).inMaintenance());
        assertFalse(new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L, DistributionMode.COUNT, 1, 0,
                Set.of(), null, 0L, 0L, null).inMaintenance());
    }

    @Test
    void withMaintenanceMarcaELimpaSemMudarOState() {
        StorageNodeStatus draining = base().withState(NodeState.DRAINING, 6_000L);

        StorageNodeStatus marked = draining.withMaintenance(new MaintenanceInfo(9_000L, "admin", "reboot"), 9_500L);

        assertEquals(NodeState.DRAINING, marked.state());
        assertTrue(marked.inMaintenance());
        assertEquals(new MaintenanceInfo(9_000L, "admin", "reboot"), marked.maintenance().orElseThrow());
        assertEquals(9_500L, marked.reportedAtEpochMs());

        StorageNodeStatus cleared = marked.withMaintenance(null, 10_000L);

        assertEquals(NodeState.DRAINING, cleared.state());
        assertFalse(cleared.inMaintenance());
        assertNull(cleared.maintenanceRequestedBy());
        assertNull(cleared.maintenanceReason());
    }

    @Test
    void withLoadEWithStatePreservamAManutencao() {
        StorageNodeStatus marked = base().withMaintenance(new MaintenanceInfo(9_000L, "admin", "reboot"), 9_500L);

        assertEquals(marked.maintenance(), marked.withLoad(1, 2, 3, 10_000L).maintenance());
        assertEquals(marked.maintenance(), marked.withState(NodeState.DRAINING, 10_000L).maintenance());
    }

    @Test
    void semInstanteOsOutrosDoisCamposDaManutencaoSaoDescartados() {
        StorageNodeStatus status = new StorageNodeStatus("n", NodeState.ACTIVE, 0, 0, 0, 1L, DistributionMode.COUNT, 1,
                0, Set.of(), null, 0L, 0L, null, null, "alguém", "motivo");

        assertFalse(status.inMaintenance());
        assertNull(status.maintenanceRequestedBy());
        assertNull(status.maintenanceReason());
    }

    @Test
    void manutencaoSobreviveAReplicacaoDoMapaEAoObjectOutputStream() throws Exception {
        StorageNodeStatus original = base().withMaintenance(new MaintenanceInfo(9_000L, "admin", "reboot"), 9_500L);

        MapReplicationCommand decoded = MapReplicationCodec.decode(
                MapReplicationCodec.encode(MapReplicationCommand.put(original.nodeId(), original)));
        assertEquals(original, decoded.value());

        assertEquals(original, javaRoundTrip(original, null));
    }

    @Test
    void statusJsonDaVersaoAnteriorSemOsCamposDeManutencaoDesserializa() throws IOException {
        StorageNodeStatus legacy = JacksonMessageCodec.createDefaultMapper().readValue(
                "{\"nodeId\":\"node-a\",\"state\":\"DRAINING\",\"seriesCount\":5,\"usedBytes\":1000,"
                        + "\"capacityBytes\":10000,\"reportedAtEpochMs\":5000,\"distributionMode\":\"COUNT\","
                        + "\"weight\":1.0,\"reservedBytes\":0,\"quotaMaxSeries\":3,\"placementRulesHash\":\"h\"}",
                StorageNodeStatus.class);

        assertEquals(NodeState.DRAINING, legacy.state());
        assertFalse(legacy.inMaintenance());
        assertEquals(3, legacy.quotaMaxSeries());
    }

    @Test
    void statusJsonComManutencaoFazRoundTripEMembroAntigoIgnoraOsCampos() throws IOException {
        var mapper = JacksonMessageCodec.createDefaultMapper();
        StorageNodeStatus original = base().withMaintenance(new MaintenanceInfo(9_000L, "admin", "reboot"), 9_500L);

        String json = mapper.writeValueAsString(original);

        assertEquals(original, mapper.readValue(json, StorageNodeStatus.class));
        assertTrue(json.contains("maintenanceSinceEpochMs"), json);
        assertFalse(json.contains("\"maintenance\""), "MaintenanceInfo não é serializado: " + json);
    }

    /**
     * Rollback do {@code ngrrd.nodes} (D30): o snapshot/WAL gravados pela 8.16 com manutenção ativa são lidos
     * pela classe da 8.15 (numa cópia carregada por um classloader separado) sem {@code ClassNotFoundException},
     * e o inverso — um registro da 8.15 lido pela classe nova — volta com a manutenção nula.
     */
    @Test
    void registroDa816ComManutencaoEhLidoPelaClasseDa815ENoSentidoInverso(@TempDir Path tempDir) throws Exception {
        ClassLoader legacyLoader = compileLegacyClass(tempDir);
        Class<?> legacyClass = Class.forName(STATUS_CLASS, true, legacyLoader);
        assertNotSame(StorageNodeStatus.class, legacyClass);
        StorageNodeStatus original = base().withMaintenance(new MaintenanceInfo(9_000L, "admin", "reboot"), 9_500L);

        Object read = javaRoundTrip(original, legacyLoader);

        assertEquals(legacyClass, read.getClass());
        assertEquals("storage-a", legacyClass.getMethod("nodeId").invoke(read));
        assertEquals(NodeState.ACTIVE, legacyClass.getMethod("state").invoke(read));
        assertEquals(4L, legacyClass.getMethod("seriesCount").invoke(read));
        assertEquals("abc123", legacyClass.getMethod("placementRulesHash").invoke(read));
        assertEquals(StorageCapabilities.ALL, legacyClass.getMethod("capabilities").invoke(read));

        Constructor<?> legacyCtor = legacyClass.getConstructor(String.class, NodeState.class, long.class, long.class,
                long.class, long.class, DistributionMode.class, double.class, long.class, Set.class,
                CatalogReplicaStatus.class, long.class, long.class, String.class);
        Object legacyStatus = legacyCtor.newInstance("storage-b", NodeState.DRAINING, 2L, 3L, 4L, 5L,
                DistributionMode.COUNT, 1.0, 0L, StorageCapabilities.ALL, null, 0L, 0L, null);

        StorageNodeStatus fromLegacy = (StorageNodeStatus) readWithLoaderMapping(writeJava(legacyStatus), null);

        assertEquals("storage-b", fromLegacy.nodeId());
        assertEquals(NodeState.DRAINING, fromLegacy.state());
        assertFalse(fromLegacy.inMaintenance());
        assertFalse(fromLegacy.writerEpochVoter(), "registro antigo sem o votante de época volta com o campo nulo");

        // 8.16 com o votante de época pegajoso também é lido pela classe da 8.15.
        StorageNodeStatus voter = new StorageNodeStatus("storage-c", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1.0, 0L, StorageCapabilities.ALL, null, 0L, 0L, null, null, null, null, 4L);
        assertEquals("storage-c", legacyClass.getMethod("nodeId").invoke(javaRoundTrip(voter, legacyLoader)));

        // 8.16 com o teto de época reportado e as capacidades dinâmicas do registrador (writer.epoch.provider e
        // writer.epoch.stateCorrupt) também é lido pela classe da 8.15, que ignora o campo novo.
        Set<String> dynamic = new TreeSet<>(StorageCapabilities.ALL);
        dynamic.add(StorageCapabilities.WRITER_EPOCH_PROVIDER);
        dynamic.add(StorageCapabilities.WRITER_EPOCH_STATE_CORRUPT);
        StorageNodeStatus withCeiling = new StorageNodeStatus("storage-d", NodeState.ACTIVE, 1, 2, 3, 4L,
                DistributionMode.COUNT, 1.0, 0L, Set.copyOf(dynamic), null, 0L, 0L, null, null, null, null, 4L)
                .withWriterEpochCeiling(1_234L);
        assertEquals(1_234L, withCeiling.writerEpochCeiling());
        Object readCeiling = javaRoundTrip(withCeiling, legacyLoader);
        assertEquals(legacyClass, readCeiling.getClass());
        assertEquals("storage-d", legacyClass.getMethod("nodeId").invoke(readCeiling));
        assertEquals(Set.copyOf(dynamic), legacyClass.getMethod("capabilities").invoke(readCeiling));
    }

    // ---------------------------------------------------------------- apoio

    private static byte[] writeJava(Object value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
        }
        return bytes.toByteArray();
    }

    private static Object javaRoundTrip(Object value, ClassLoader statusLoader) throws Exception {
        return readWithLoaderMapping(writeJava(value), statusLoader);
    }

    /** Lê o stream resolvendo {@code StorageNodeStatus} em {@code statusLoader} (ou no loader normal se nulo). */
    private static Object readWithLoaderMapping(byte[] bytes, ClassLoader statusLoader) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass desc) throws IOException, ClassNotFoundException {
                if (statusLoader != null && STATUS_CLASS.equals(desc.getName())) {
                    return Class.forName(STATUS_CLASS, false, statusLoader);
                }
                return super.resolveClass(desc);
            }
        }) {
            return in.readObject();
        }
    }

    /**
     * Compila a cópia da 8.15 de {@code StorageNodeStatus} (recurso de teste) e devolve um classloader que a
     * carrega primeiro, delegando todo o resto (NodeState, DistributionMode...) ao loader normal.
     */
    private static ClassLoader compileLegacyClass(Path tempDir) throws Exception {
        Path sourceDir = Files.createDirectories(tempDir.resolve("src/dev/nishisan/utils/oss/cluster/catalog"));
        Path source = sourceDir.resolve("StorageNodeStatus.java");
        try (InputStream in = StorageNodeStatusMaintenanceTest.class.getResourceAsStream(
                "/legacy/StorageNodeStatus815.java.txt")) {
            Files.write(source, in.readAllBytes());
        }
        Path out = Files.createDirectories(tempDir.resolve("classes"));
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertTrue(compiler != null, "o teste exige um JDK (javax.tools)");
        String classpath = Path.of(StorageNodeStatus.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                .toString();
        int result = compiler.run(null, null, null, "-proc:none", "-classpath", classpath, "-d", out.toString(),
                source.toString());
        assertEquals(0, result, "falha ao compilar a cópia da 8.15");
        return new URLClassLoader(new URL[] {out.toUri().toURL()}, StorageNodeStatusMaintenanceTest.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                synchronized (getClassLoadingLock(name)) {
                    if (STATUS_CLASS.equals(name)) {
                        Class<?> loaded = findLoadedClass(name);
                        if (loaded == null) {
                            loaded = findClass(name);
                        }
                        if (resolve) {
                            resolveClass(loaded);
                        }
                        return loaded;
                    }
                    return super.loadClass(name, resolve);
                }
            }
        };
    }
}
