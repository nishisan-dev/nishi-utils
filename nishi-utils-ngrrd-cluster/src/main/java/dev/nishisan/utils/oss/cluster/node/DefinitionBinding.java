package dev.nishisan.utils.oss.cluster.node;

import com.fasterxml.jackson.annotation.JsonInclude;
import dev.nishisan.utils.oss.api.Durability;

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
 * @param durability     durabilidade pedida no OPEN; nulo significa o padrão do nó
 */
public record DefinitionBinding(
        String definitionHash,
        @JsonInclude(JsonInclude.Include.NON_NULL) Durability durability) {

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
}
