package dev.nishisan.utils.oss.api;

import com.fasterxml.jackson.annotation.JsonCreator;

/**
 * Política para amostras que chegam fora do step esperado, como declarada na
 * definição.
 *
 * <p><strong>O writer não a aplica:</strong> os dois valores são aceitos e têm o
 * mesmo efeito. Amostra de um passo-base anterior ao que está aberto na coluna é
 * sempre descartada (sem erro, com {@code onLateSample}); amostra do passo ainda
 * aberto é aplicada de novo.</p>
 *
 * <ul>
 *     <li>{@link #BUCKET_IF_POSSIBLE} — intenção declarada de encaixar a amostra
 *     atrasada dentro de {@code maxLatenessSec}.</li>
 *     <li>{@link #LATE_DROP} — intenção declarada de descartar a amostra atrasada.</li>
 * </ul>
 */
public enum LateSampleAction {
    BUCKET_IF_POSSIBLE,
    LATE_DROP;

    @JsonCreator
    public static LateSampleAction from(String value) {
        if (value == null) {
            return null;
        }
        return LateSampleAction.valueOf(value.trim().toUpperCase());
    }
}
