package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import dev.nishisan.utils.oss.api.Durability;

import java.io.IOException;
import java.util.Objects;

/**
 * Vínculo persistido entre uma série e a definição (YAML) com que ela foi aberta.
 *
 * <p>Imutável. O journal de lifecycle canonicaliza as instâncias: entradas com o mesmo vínculo
 * compartilham o mesmo objeto, de modo que o custo por série é uma referência.</p>
 *
 * <p>{@code onGeometryChange} não é persistido: a reabertura automática usa sempre
 * {@code OnGeometryChange.FAIL} e {@code createIfMissing=false}.</p>
 *
 * @param definitionHash SHA-256 hex (minúsculo, 64 caracteres) do YAML, como em {@code DefinitionHash.hex}
 * @param durability     durabilidade pedida no OPEN; nulo significa o padrão do nó ({@code ngrrd.defaultDurability}),
 *                       o mesmo efeito de um OPEN sem override de durabilidade. A leitura tolera valor
 *                       desconhecido, que vira nulo: por isso {@link Durability} pode ganhar valores em versões
 *                       futuras, ao contrário de {@code SeriesLifecycleJournal.Phase}, que segue congelado (D35).
 *                       Num rollback, um override desconhecido cai no padrão do nó, o que pode deixar a
 *                       durabilidade mais fraca que a pedida.
 */
public record DefinitionBinding(
        String definitionHash,
        @JsonInclude(JsonInclude.Include.NON_NULL)
        @JsonDeserialize(using = DefinitionBinding.TolerantDurabilityDeserializer.class) Durability durability) {

    /**
     * Atributo de leitura do Jackson com um {@link UnknownDurabilitySink}, que recebe cada valor de
     * {@code durability} desconhecido. Sem o atributo, o valor desconhecido só vira nulo.
     */
    static final String UNKNOWN_DURABILITY_ATTRIBUTE = DefinitionBinding.class.getName() + ".unknownDurability";

    /** Comprimento do hash hex de um SHA-256. */
    public static final int HASH_HEX_LENGTH = 64;

    public DefinitionBinding {
        Objects.requireNonNull(definitionHash, "definitionHash é obrigatório");
        if (!isValidHash(definitionHash))
            throw new IllegalArgumentException("definitionHash inválido: esperado SHA-256 hex minúsculo");
    }

    /**
     * Indica se o valor é um SHA-256 hex minúsculo. O hash vira nome de arquivo no repositório local de
     * definições, então nada além de {@code [0-9a-f]{64}} é aceito.
     */
    public static boolean isValidHash(String hash) {
        if (hash == null || hash.length() != HASH_HEX_LENGTH) return false;
        for (int i = 0; i < hash.length(); i++) {
            char c = hash.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f')) return false;
        }
        return true;
    }

    /** Recebe os valores de {@code durability} desconhecidos encontrados numa leitura. */
    @FunctionalInterface
    interface UnknownDurabilitySink {
        void unknown(String value);
    }

    /**
     * Lê {@code durability} tolerando valor desconhecido (vira nulo e é entregue ao sink da leitura). Só escalares são
     * interpretados: um objeto ou array tem os filhos pulados, para que o parser continue alinhado e os campos
     * seguintes da entrada não sejam corrompidos, e é reportado ao sink como {@value #OBJECT_MARKER} ou
     * {@value #ARRAY_MARKER}.
     */
    static final class TolerantDurabilityDeserializer extends JsonDeserializer<Durability> {
        static final String OBJECT_MARKER = "<objeto>";
        static final String ARRAY_MARKER = "<array>";

        @Override
        public Durability deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            JsonToken token = parser.currentToken();
            if (token == JsonToken.START_OBJECT || token == JsonToken.START_ARRAY) {
                parser.skipChildren();
                report(context, token == JsonToken.START_OBJECT ? OBJECT_MARKER : ARRAY_MARKER);
                return null;
            }
            String raw = parser.getValueAsString();
            if (raw == null) raw = parser.getText();
            try {
                return Durability.from(raw);
            } catch (IllegalArgumentException e) {
                report(context, raw);
                return null;
            }
        }

        private static void report(DeserializationContext context, String value) {
            if (context.getAttribute(UNKNOWN_DURABILITY_ATTRIBUTE) instanceof UnknownDurabilitySink sink)
                sink.unknown(value);
        }
    }
}
