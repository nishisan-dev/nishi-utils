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

package dev.nishisan.utils.ngrid.structures;

import dev.nishisan.utils.ngrid.replication.ReplicationConfig;
import dev.nishisan.utils.ngrid.replication.ReplicationManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Os dois prazos da devolução de liderança definidos no {@link NGridNodeBuilder} chegam, cada um no seu
 * lugar, à {@link NGridConfig} e à {@link ReplicationConfig} efetivas do nó. O builder não tem padrão nem
 * validação próprios: valem os do {@link NGridConfig.Builder}.
 */
class NGridNodeBuilderHandoverTimeoutsTest {

    @Test
    void semAsChamadasOsDoisPrazosFicamEmCentoEVinteSegundos(@TempDir Path dataDir) throws Exception {
        assertEffectiveTimeouts(dataDir, UnaryOperator.identity(), Duration.ofSeconds(120), Duration.ofSeconds(120));
    }

    @Test
    void osDoisPrazosChegamSemTrocaAConfiguracaoEfetiva(@TempDir Path dataDir) throws Exception {
        assertEffectiveTimeouts(dataDir, builder -> builder
                .handoverMaxDuration(Duration.ofSeconds(301))
                .handoverSnapshotTimeout(Duration.ofSeconds(302)), Duration.ofSeconds(301), Duration.ofSeconds(302));
    }

    @Test
    void definirUmPrazoNaoMudaOOutro(@TempDir Path dataDir) throws Exception {
        assertEffectiveTimeouts(dataDir.resolve("max"), builder -> builder
                .handoverMaxDuration(Duration.ofSeconds(301)), Duration.ofSeconds(301), Duration.ofSeconds(120));
        assertEffectiveTimeouts(dataDir.resolve("snapshot"), builder -> builder
                .handoverSnapshotTimeout(Duration.ofSeconds(302)), Duration.ofSeconds(120), Duration.ofSeconds(302));
    }

    @Test
    void valorInvalidoERecusadoPelaRegraDoNGridConfig(@TempDir Path dataDir) {
        for (Duration invalid : new Duration[] {Duration.ZERO, Duration.ofSeconds(-1)}) {
            assertRefused("handoverMaxDuration", NGrid.node("127.0.0.1", 0).dataDir(dataDir)
                    .handoverMaxDuration(invalid));
            assertRefused("handoverSnapshotTimeout", NGrid.node("127.0.0.1", 0).dataDir(dataDir)
                    .handoverSnapshotTimeout(invalid));
        }
        assertThrows(NullPointerException.class, () -> NGrid.node("127.0.0.1", 0).handoverMaxDuration(null));
        assertThrows(NullPointerException.class, () -> NGrid.node("127.0.0.1", 0).handoverSnapshotTimeout(null));
    }

    private static void assertRefused(String property, NGridNodeBuilder builder) {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> builder.start().close());
        assertTrue(error.getMessage().contains(property), error.getMessage());
    }

    private static void assertEffectiveTimeouts(Path dataDir, UnaryOperator<NGridNodeBuilder> customizer,
            Duration maxDuration, Duration snapshotTimeout) throws Exception {
        try (NGridNode node = customizer.apply(NGrid.node("127.0.0.1", 0).dataDir(dataDir)).start()) {
            assertEquals(maxDuration, node.config().handoverMaxDuration());
            assertEquals(snapshotTimeout, node.config().handoverSnapshotTimeout());
            ReplicationConfig effective = effectiveReplicationConfig(node);
            assertEquals(maxDuration, effective.handoverMaxDuration());
            assertEquals(snapshotTimeout, effective.handoverSnapshotTimeout());
        }
    }

    /** O {@link ReplicationManager} não expõe a configuração que usa: lida por reflexão. */
    private static ReplicationConfig effectiveReplicationConfig(NGridNode node) throws ReflectiveOperationException {
        Field config = ReplicationManager.class.getDeclaredField("config");
        config.setAccessible(true);
        return (ReplicationConfig) config.get(node.replicationManager());
    }
}
