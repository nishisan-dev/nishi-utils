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

package dev.nishisan.utils.oss.cluster.client;

import dev.nishisan.utils.oss.cluster.api.DefinitionRef;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.client.DefinitionInterner.InternedDefinition;
import dev.nishisan.utils.oss.format.DefinitionHash;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cobre a face pública {@link DefinitionRef} (8.17, §6.1): a implementação do cliente, o conversor único que recusa
 * implementações da aplicação e a validade da referência acima do teto de internação.
 */
class DefinitionRefTest {

    private static final Path FIXTURE = Path.of("src/test/resources/iface-traffic-blob.yaml");

    @Test
    void referenciaInternadaExpoeHashNomeGeometriaEChave() {
        String yaml = fixture();
        DefinitionRef ref = new DefinitionInterner().intern(yaml);

        assertEquals(DefinitionHash.hex(yaml), ref.hash());
        assertEquals("iface-traffic-blob", ref.definitionName());
        assertEquals(((InternedDefinition) ref).geometry().id(), ref.geometryId());
        assertEquals("device:r1/iface:eth0", ref.seriesKey(Map.of("deviceId", "r1", "interfaceId", "eth0")));
        assertThrows(IllegalArgumentException.class, () -> ref.seriesKey(Map.of("deviceId", "r1")));
        assertFalse(ref.toString().contains("seriesKeyTemplate"), "toString não despeja o YAML");
    }

    @Test
    void conversorDevolveAMesmaInstanciaDoCliente() {
        InternedDefinition definition = new DefinitionInterner().intern(fixture());

        assertSame(definition, DefinitionInterner.fromRef(definition));
    }

    @Test
    void conversorRecusaImplementacaoDaAplicacaoComMensagemClara() {
        DefinitionRef foreign = new DefinitionRef() {
            @Override
            public String hash() {
                return "0".repeat(64);
            }

            @Override
            public String definitionName() {
                return "x";
            }

            @Override
            public String geometryId() {
                return "g";
            }

            @Override
            public String seriesKey(Map<String, String> tags) {
                return "k";
            }
        };

        IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
                () -> DefinitionInterner.fromRef(foreign));
        assertTrue(refused.getMessage().contains("NgrrdClusterClient#definition"), refused.getMessage());
        assertThrows(NullPointerException.class, () -> DefinitionInterner.fromRef(null));
    }

    @Test
    void acimaDoTetoAReferenciaNaoInternadaContinuaValida() {
        DefinitionInterner interner = new DefinitionInterner(0, yaml -> new DefinitionInterner().intern(yaml));
        String yaml = fixture();

        InternedDefinition first = interner.intern(yaml);
        InternedDefinition second = interner.intern(yaml);

        assertNotSame(first, second, "acima do teto, cada chamada calcula de novo");
        assertEquals(2, interner.notInternedCount(), "as duas chamadas passaram do teto");
        assertSame(first, DefinitionInterner.fromRef(first));
        assertEquals(DefinitionHash.hex(yaml), first.hash());
        assertEquals(first, second, "mesmo conteúdo, mesma referência por valor");
    }

    @Test
    void apiPublicaEhInterfaceNaoSeladaComQuatroMetodos() throws Exception {
        assertTrue(DefinitionRef.class.isInterface());
        assertFalse(DefinitionRef.class.isSealed());
        assertEquals(4, DefinitionRef.class.getDeclaredMethods().length);
        assertTrue(Modifier.isPublic(DefinitionRef.class.getModifiers()));
        NgrrdClusterClient.class.getMethod("definition", String.class);
        NgrrdClusterClient.class.getMethod("definition", Path.class);
    }

    @Test
    void defaultsDaInterfaceDoClienteLancamUnsupportedOperation() {
        // Implementação da interface que só tem os métodos abstratos: os default da 8.17 respondem por si.
        NgrrdClusterClient client = (NgrrdClusterClient) Proxy.newProxyInstance(
                NgrrdClusterClient.class.getClassLoader(), new Class<?>[] {NgrrdClusterClient.class},
                (proxy, method, args) -> {
                    if (method.isDefault()) {
                        return InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    throw new AssertionError("método abstrato não deveria ser chamado: " + method.getName());
                });
        DefinitionRef ref = new DefinitionInterner().intern(fixture());

        assertThrows(UnsupportedOperationException.class, () -> client.definition(fixture()));
        assertThrows(UnsupportedOperationException.class, () -> client.definition(FIXTURE));
        assertThrows(UnsupportedOperationException.class, () -> client.open(ref, Map.of(), null, null));
    }

    private static String fixture() {
        try {
            return Files.readString(FIXTURE, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
