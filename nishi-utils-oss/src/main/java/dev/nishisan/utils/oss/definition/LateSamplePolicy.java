package dev.nishisan.utils.oss.definition;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import dev.nishisan.utils.oss.api.LateSampleAction;

/**
 * Tolerância e ação para amostras que chegam fora do step esperado.
 *
 * <p>É lida e validada, mas o writer não a aplica: amostra de um passo-base
 * anterior ao que está aberto na coluna é sempre descartada, e amostra do passo
 * ainda aberto é aplicada de novo.</p>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record LateSamplePolicy(
        @JsonProperty("maxLatenessSec") int maxLatenessSec,
        @JsonProperty("onLate") LateSampleAction onLate
) {
}
