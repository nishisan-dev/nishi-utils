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

package dev.nishisan.utils.oss.cluster.protocol;

import dev.nishisan.utils.oss.api.Durability;

/**
 * Pedido ao destino para confirmar a integridade dos bytes recebidos e ativar
 * a cópia migrada.
 *
 * <p>Os campos {@code definitionYaml}, {@code durability} e {@code writerEpoch} são da 8.16 e opcionais na rede: uma
 * origem 8.15 não os envia (chegam nulos), e um destino 8.15 os ignora.</p>
 *
 * @param seriesKey       chave lógica da série
 * @param migrationId     identificador único da migração
 * @param sha256Hex       hash SHA-256, em hexadecimal, do arquivo completo
 * @param totalBytes      tamanho total esperado, em bytes
 * @param storageKey      chave física do objeto no {@code BlobStorage} (ex.: {@code series/<seriesKey>.ngrr},
 *                        conforme o {@code ObjectNaming} da definição) — resolvida pela ORIGEM (que tem a
 *                        definição YAML em cache, por já servir a série) e repassada ao destino, que nunca
 *                        viu essa definição antes de receber a migração
 * @param receivedThrough limite superior das amostras já recebidas pela origem; {@code null} = origem sem journal
 * @param definitionYaml  YAML do vínculo corrente da série na origem; {@code null} = origem sem vínculo (ou 8.15). É a
 *                        fonte de verdade do vínculo no destino (D28): nulo grava vínculo nulo, sem herdar o de uma
 *                        entrada antiga do destino
 * @param durability      durabilidade do vínculo da origem; {@code null} = padrão do nó. Ignorada sem
 *                        {@code definitionYaml}
 * @param writerEpoch     epoch do escritor da série na origem; {@code null} ou {@code <= 0} = sem epoch. O destino
 *                        grava o máximo entre o dele e o recebido, na mesma geração
 * @param custody         (8.16.0) {@code true} quando a origem gravou a marca "cedida" antes de enviar este commit: o
 *                        destino grava a reivindicação {@code inTag}. Ausente = commit sem custódia (custódia vazia)
 * @param sourceCustodyEpoch (8.16.0) época de custódia da origem, junto com {@code custody}
 */
public record MigrateCommitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes,
        String storageKey, Long receivedThrough, String definitionYaml, Durability durability, Long writerEpoch,
        Boolean custody, Long sourceCustodyEpoch) {

    /** Construtor com a assinatura da 8.16 sem custódia (9 componentes). */
    public MigrateCommitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes,
            String storageKey, Long receivedThrough, String definitionYaml, Durability durability, Long writerEpoch) {
        this(seriesKey, migrationId, sha256Hex, totalBytes, storageKey, receivedThrough, definitionYaml, durability,
                writerEpoch, null, null);
    }

    /** Indica se o commit leva custódia ({@code custody=true} com a época da origem). */
    public boolean carriesCustody() {
        return Boolean.TRUE.equals(custody) && sourceCustodyEpoch != null && sourceCustodyEpoch != 0L;
    }

    /** Construtor de compatibilidade com a assinatura da 8.15 (6 argumentos), sem vínculo nem epoch. */
    public MigrateCommitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes,
            String storageKey, Long receivedThrough) {
        this(seriesKey, migrationId, sha256Hex, totalBytes, storageKey, receivedThrough, null, null, null);
    }

    public MigrateCommitRequest(String seriesKey, String migrationId, String sha256Hex, long totalBytes, String storageKey) {
        this(seriesKey, migrationId, sha256Hex, totalBytes, storageKey, null);
    }
}
