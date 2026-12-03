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

package dev.nishisan.utils.oss.cluster.perf;

import dev.nishisan.utils.oss.Ngrrd;
import dev.nishisan.utils.oss.NgrrdHandle;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterClient;
import dev.nishisan.utils.oss.cluster.api.NgrrdClusterConfig;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Ponto de extensão do que só existe numa das versões comparadas: a cerca por escritor da 8.16 (T7). É o único
 * lugar do harness que depende da versão; o resto só usa API presente na 8.15.0 e na 8.16.
 *
 * <p>O mesmo arquivo compila nas duas árvores porque a API da T7 ({@code WriterOptions}, o {@code open} de quatro
 * argumentos e {@code NgrrdClusterConfig.Builder.requireFencing}) é resolvida por reflexão, uma vez, na carga da
 * classe. Na 8.15.0 a resolução falha, {@link #fencingSupported()} devolve {@code false} e o harness só mede o modo
 * sem cerca. O custo da reflexão por {@code open} (um {@link Method#invoke} com o método já resolvido) é desprezível
 * perto do RPC.</p>
 *
 * <p>Com cerca ligada ({@code fenced=true}):</p>
 * <ul>
 *   <li>o cliente é criado com {@code requireFencing(true)} (o modo estrito dos caminhos automáticos);</li>
 *   <li>toda série é aberta com {@code WriterOptions.epoch(e)}, em que {@code e} é a época corrente do harness;</li>
 *   <li>{@link #advanceEpoch} sobe a época antes da rajada de OPEN, simulando a troca de posse que o rebalance de
 *       partições do consumidor provoca: cada OPEN da rajada sobe o {@code storedEpoch} da série no dono, o que
 *       exige o commit síncrono do journal antes do OK (spec 8.16.0, §3.3.1).</li>
 * </ul>
 * <p>A época é manual (contador do harness, começando em 1), e não de {@code acquireWriterEpoch}: a alocação pela
 * lib exige o {@code writer-epoch-init} do registrador e custa um RTT por troca de posse, fora do caminho medido.
 * O que o gate mede é o custo da cerca no OPEN e na escrita, que é o mesmo para as duas origens da época.</p>
 */
final class PerfVersionAdapter {

    private static final Class<?> WRITER_OPTIONS = classOrNull("dev.nishisan.utils.oss.cluster.api.WriterOptions");
    private static final Method WRITER_OPTIONS_EPOCH = WRITER_OPTIONS == null ? null
            : methodOrNull(WRITER_OPTIONS, "epoch", long.class);
    private static final Method OPEN_WITH_WRITER = WRITER_OPTIONS == null ? null
            : methodOrNull(NgrrdClusterClient.class, "open", String.class, Map.class, Ngrrd.OpenOptions.class,
                    WRITER_OPTIONS);
    private static final Method REQUIRE_FENCING = methodOrNull(NgrrdClusterConfig.Builder.class, "requireFencing",
            boolean.class);

    /** Época corrente do escritor do harness (manual, só sobe). */
    private static final AtomicLong EPOCH = new AtomicLong(1L);

    private PerfVersionAdapter() {
    }

    /** Indica se esta árvore sabe abrir séries com cerca por escritor (8.16, T7). */
    static boolean fencingSupported() {
        return WRITER_OPTIONS_EPOCH != null && OPEN_WITH_WRITER != null && REQUIRE_FENCING != null;
    }

    /** Ajusta a config do cliente ao modo medido: com cerca, liga {@code requireFencing}. */
    static NgrrdClusterConfig.Builder configure(NgrrdClusterConfig.Builder builder, boolean fenced) {
        if (!fenced) {
            return builder;
        }
        requireSupported();
        invoke(REQUIRE_FENCING, builder, true);
        return builder;
    }

    /** Abre uma série; com {@code fenced}, com a época corrente do harness. */
    static NgrrdHandle open(NgrrdClusterClient client, String yaml, Map<String, String> tags, boolean fenced) {
        if (!fenced) {
            return client.open(yaml, tags);
        }
        requireSupported();
        Object writer = invoke(WRITER_OPTIONS_EPOCH, null, EPOCH.get());
        return (NgrrdHandle) invoke(OPEN_WITH_WRITER, client, yaml, tags, Ngrrd.OpenOptions.defaults(), writer);
    }

    /**
     * Sobe a época do escritor antes da rajada de OPEN. Devolve {@code true} quando houve época nova (só com cerca
     * ligada); sem cerca não há o que trocar e a rajada equivale à da 8.15.0.
     */
    static boolean advanceEpoch(boolean fenced) {
        if (!fenced) {
            return false;
        }
        requireSupported();
        EPOCH.incrementAndGet();
        return true;
    }

    private static void requireSupported() {
        if (!fencingSupported()) {
            throw new UnsupportedOperationException("cerca por escritor (T7) não existe nesta árvore");
        }
    }

    private static Object invoke(Method method, Object target, Object... args) {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("falha em " + method.getName(), cause);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("sem acesso a " + method, e);
        }
    }

    private static Class<?> classOrNull(String name) {
        try {
            return Class.forName(name);
        } catch (ClassNotFoundException e) {
            return null;
        }
    }

    private static Method methodOrNull(Class<?> owner, String name, Class<?>... parameterTypes) {
        try {
            return owner.getMethod(name, parameterTypes);
        } catch (NoSuchMethodException e) {
            return null;
        }
    }
}
