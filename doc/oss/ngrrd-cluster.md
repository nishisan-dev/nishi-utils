# ngrrd Cluster — armazenamento distribuído

> **Módulo:** `nishi-utils-ngrrd-cluster` (`dev.nishisan:nishi-utils-ngrrd-cluster`), pacote raiz
> `dev.nishisan.utils.oss.cluster`. Depende de `nishi-utils-core` (NGrid) e `nishi-utils-oss`
> (ngrrd); nenhum dos dois passa a depender dele.

Para começar, veja o [quickstart](ngrrd-cluster-quickstart.md). Para expansão com tráfego,
exemplos de balanceamento, drenagem e recuperação, consulte o
[guia de operação](ngrrd-cluster-operacao.md).

## 1. Visão geral e motivação

O `ngrrd-consumer` (TEMS) persiste dezenas de milhares de séries via `nishi-utils-oss` num único
processo com um único volume blob. O troubleshooting em produção apontou o disco como limitador
provável conforme o volume cresce — mas **sem medição precisa** (IOPS, capacidade ou latência de
leitura). Até aqui a única saída disponível era crescer verticalmente a máquina.

O ngrrd cluster permite crescer **horizontalmente**: um conjunto de **storage nodes** guarda as
séries, cada uma em exatamente um nó; um **coordenador** — o líder eleito entre os próprios storage
nodes — decide onde cada série mora, redistribui quando um nó entra e drena quando um nó sai. Para
quem consome o ngrrd a API não muda: o mesmo `NgrrdHandle` (`write`, `flush`, `checkpoint`, `read`,
`close`), só que atrás de um cliente que fala com o cluster em vez de abrir o volume localmente.

As métricas por nó (seção 10) existem justamente para **confirmar** o gargalo de disco antes de
investir mais nessa direção — o desenho não presume onde o limite está.

## 2. Modelo

- **Storage node** (`NgrrdStorageNode`): um `NGridNode` com role `storage`, um `BlobVolume` local e
  os handlers do protocolo. Todo storage node é elegível a líder.
- **Líder = coordenador:** o nó eleito líder do NGrid roda, além de servir séries como qualquer
  storage node, o `PlacementRequestHandler`, o `Rebalancer`/`MigrationCoordinator` e o
  `AdminService`. Papéis de coordenação são ativados/desativados por `LeadershipListener` — não há
  processo de coordenador separado.
- **Cliente** (`NgrrdClusterClient`/`RemoteSeriesHandle`): entra na malha do NGrid como membro pleno
  (participa de handshake/gossip), mas com roles `client` + `leader-ineligible` — **nunca** é
  candidato a líder, mesmo sozinho na malha com a maior prioridade configurada (é a exclusão de
  papel introduzida no core, `NodeInfo.ROLE_LEADER_INELIGIBLE`, filtrada em todos os pontos de
  eleição do `ClusterCoordinator`). O cliente não tem `BlobVolume`; seu `dataDir` do NGrid é
  efêmero quando não informado em `NgrrdClusterConfig` (criado por `connect()`, apagado no
  `close()`). Desde a 8.17.0, o cliente replica só `ngrrd.nodes` (o status dos storage nodes), e não o
  catálogo de séries nem as geometrias. **O `dataDir` de um cliente nunca pode ser o de um storage
  node**, nem o de outro cliente em execução.
- **Sem réplica — decisão explícita e definitiva do desenho.** Cada série vive em exatamente um
  storage node. Redundância é responsabilidade da infraestrutura (disco redundante, backup), não do
  cluster ngrrd. **Consequência direta:** a queda de um storage node deixa as séries dele
  **indisponíveis até ele voltar** — não existe re-placement automático de uma série de um nó caído
  para outro nó, porque isso implicaria reconstruir dados que só existem na cópia caída (perda de
  dados, não redistribuição). `status`/métricas mostram o nó como `UNREACHABLE`; leituras e
  checkpoints das séries dele falham com `SERIES_UNAVAILABLE`; escritas continuam sendo aceitas no
  `WriteBuffer` do cliente até o limite configurado, e retomam sozinhas quando o nó volta (o
  catálogo continua válido, nada precisa ser refeito).
- **Dimensionamento do cluster: ≥ 3 storage nodes para tolerar a queda de 1.** A liderança do NGrid
  exige maioria entre os membros **elegíveis** a líder — clientes `leader-ineligible` não contam
  para o quórum. Com **2** storage nodes, a queda de um deles já derruba a maioria: o cluster fica
  **sem líder**, e tudo que depende do líder para (`ngrrd.place` de séries novas, `admin.status`,
  `admin.metrics` — este último não, ver nota abaixo —, `admin.rebalance`, rebalanceamento
  automático) para até o nó voltar. Escrita/leitura nas séries do nó sobrevivente continuam
  funcionando normalmente, porque são atendidas pelo dono, não pelo líder. Com **3** storage nodes,
  a queda de 1 ainda deixa maioria (2 de 3) e o cluster continua coordenando normalmente. Esse é o
  motivo pelo qual o dimensionamento mínimo recomendado é 3, não 2.
- `ngrrd.admin.metrics` é servido por **qualquer** storage node (líder ou não) — métricas são
  sempre locais ao nó consultado (ver seção 10), então não depende de haver líder eleito.

## 3. Catálogo

Dois `DistributedMap` do NGrid, replicados entre os storage nodes (desde a 8.17.0, o cliente registra
só `ngrrd.nodes`, e só lê):

```java
record SeriesPlacement(String ownerNodeId, String targetNodeId /* null fora de migração */,
                        PlacementState state /* ACTIVE | MIGRATING */, String migrationId /* null */,
                        long createdAtEpochMs, long updatedAtEpochMs) implements Serializable {}

record StorageNodeStatus(String nodeId, NodeState state /* ACTIVE | DRAINING | DRAINED */,
                          long seriesCount, long usedBytes, long capacityBytes,
                          long reportedAtEpochMs) implements Serializable {}
```

- `ngrrd.catalog: DistributedMap<seriesKey, SeriesPlacement>` — onde cada série está hoje e, durante
  migração, para onde vai. `SeriesPlacement` é **auto-validado** no construtor compacto:
  `MIGRATING` exige `targetNodeId`/`migrationId` não nulos; `ACTIVE` exige ambos nulos — não há
  caminho para construir uma instância inconsistente.
- `ngrrd.nodes: DistributedMap<nodeId, StorageNodeStatus>` — último status conhecido de cada
  storage node, publicado pelo próprio nó a cada `statusReportInterval` (via `NodeStatusReporter`).
- **Escrita sempre pelo líder.** Placement é decidido e gravado só pelo `PlacementRequestHandler`,
  no líder. Storage nodes leem sua **cópia local** do catálogo (consistência **eventual** — a
  mesma do `DistributedMap` do NGrid); ao decidir algo que depende de uma verdade mais recente
  (adoção, deleção de órfã, resolução de migração), o código consulta o líder com leitura **forte**
  (`CatalogView.placementStrong`/`nodeStatusStrong`).
- **`Serializable` é obrigatório.** Os dois records implementam `Serializable` porque o
  `NMapPersistence` do core grava o WAL via `ObjectOutputStream` — sem isso o append falha em
  silêncio (`NotSerializableException` engolida) e o catálogo persistente nunca é gravado de fato,
  mesmo com `persistenceMode = ASYNC_WITH_FSYNC` configurado (bug real encontrado e corrigido
  durante o M1c: um nó reiniciado voltava com catálogo vazio).
- **`seriesObjectPrefix` deve ser único e idêntico em todo o cluster.** Todas as definições YAML
  servidas por um mesmo cluster ngrrd precisam usar (ou herdar por omissão) o mesmo
  `storage.objectNaming.seriesPrefix` que o storage node está configurado para reconhecer
  (`StorageNodeConfig#seriesObjectPrefix`, default: o próprio default do `nishi-utils-oss`,
  obtido programaticamente via `ObjectNaming#seriesPrefixOrDefault()` — nunca hardcoded). Isso
  porque o `LocalReconciler` decodifica o `seriesKey` a partir da chave física do objeto no volume
  (`{prefix}/{seriesKey}.ngrr`) sem ter como saber, só olhando o volume, qual prefixo uma definição
  customizada usaria antes de abri-la. Um `OPEN` cuja definição usa um prefixo diferente do
  configurado no nó é **rejeitado** com `SeriesStatus#ERROR`.
- **Lag da réplica local do catálogo (`StorageNodeStatus.catalogReplica`, issue #177, desde a
  8.7.0).** Cada storage publica, junto do resto do status, um `CatalogReplicaStatus` (`leader`,
  `lag`, `leaderHighWatermark`, `nextExpectedSequence`, `syncing`, `pendingBootstrap`, `streaming`)
  com o lag **por tópico** (`map:ngrrd.catalog`) do `ReplicationManager` do NGrid — diferente do
  `HIGH_REPLICATION_LAG` global do snapshot operacional, que fica dessincronizado entre líder e
  seguidores (issue #178, ainda aberta) e não serve para decidir se a réplica do catálogo deste nó
  é confiável. `lag = 0` só é significativo quando o high-watermark do líder já é conhecido
  (`leaderHighWatermark > 0`); o campo é `null` num status publicado por um nó anterior a esta
  versão. Ver a coluna `CAT_LAG` (seção 11) e o gate de rebalance (seção 8).

## 4. Protocolo

Mesmo padrão de `DistributedQueue`/`DistributedMap` do core: cada serviço implementa um
`TransportListener`, filtra `ClientRequestPayload.command()` e responde via `CLIENT_RESPONSE`.
Prefixo `ngrrd.` em todo comando (`Commands`).

| Comando | Atendido por | Corpo | Resposta |
|---|---|---|---|
| `ngrrd.place` | líder (`LEADER_COMMANDS`) | seriesKey, definitionHash, preferredOwnerNodeId | `SeriesPlacement` (idempotente: se já existir, devolve o mesmo) |
| `ngrrd.open` | dono (`OWNER_COMMANDS`) | seriesKey, yaml, tags, durability, onGeometryChange, placementHint | OK / `WRONG_OWNER(owner)` / `MIGRATING` |
| `ngrrd.writeBatch` | dono | lote de `(seriesKey, dsName, Sample)` | status por série: OK / `WRONG_OWNER` / `MIGRATING` / `NOT_OPEN` / `ERROR` |
| `ngrrd.checkpoint` / `ngrrd.flush` | dono | seriesKey | OK / erro |
| `ngrrd.read` | dono | seriesKey, dsName, windowMs, targetStepSec, cf, maxPoints, endExclusiveEpochMs opcional | `SeriesResult` |
| `ngrrd.readPreset` | dono | seriesKey, presetName, endExclusive opcional | `Map<String, SeriesResult>` |
| `ngrrd.close` | dono | seriesKey | OK (libera a referência no registry local) |
| `ngrrd.series.exists` | qualquer nó | seriesKey | existência física no volume local, sem abrir handle |
| `ngrrd.series.inspect` | qualquer storage | seriesKey | `SeriesInspectResponse`: `exists`, `quarantined`, `generationId` e `deleting` da série no volume e no journal local, e, desde a 8.16.0, `phase` (fase da entrada do journal, ou nulo sem entrada; campo opcional e aditivo: um storage anterior não o envia, e a resposta dele chega com `phase` nulo) |
| `ngrrd.migrate.start` | origem (`MIGRATION_COMMANDS`) | seriesKey, migrationId, dstNodeId | OK/erro |
| `ngrrd.migrate.chunk` | destino | seriesKey, migrationId, seq, total, bytes | OK |
| `ngrrd.migrate.commit` | destino | seriesKey, migrationId, sha256Hex, totalBytes, storageKey | OK / `HASH_MISMATCH` |
| `ngrrd.migrate.abort` | origem/destino | seriesKey, migrationId | OK |
| `ngrrd.migrate.finish` | origem | seriesKey, migrationId | OK (apaga a cópia local) |
| `ngrrd.migrate.status` | destino | seriesKey, migrationId | `COMMITTED` / `PARTIAL` / `UNKNOWN` / `HASH_MISMATCH` / `ERROR` |
| `ngrrd.admin.drain` / `ngrrd.admin.activate` | líder | nodeId | `StorageNodeStatus` |
| `ngrrd.admin.status` | líder | — | líder, nós, séries/bytes/fill, migrações em curso |
| `ngrrd.admin.metrics` | **qualquer** storage node | — | `NodeMetricsSnapshot` (métricas locais) |
| `ngrrd.admin.rebalance` | líder | — | dispara um ciclo imediato |

Status de série (`SeriesStatus`): `OK`, `WRONG_OWNER`, `MIGRATING`, `NOT_OPEN`, `NOT_LEADER`,
`NO_STORAGE_NODE_AVAILABLE`, `ERROR`.

- **`NOT_OPEN`:** o dono não tem o handle/definição em memória (ex.: reiniciou e ainda não recebeu
  o `ngrrd.open`, ou o `SeriesHandleRegistry` fechou por ociosidade e a auto-cura falhou). O cliente
  reabre e repete a operação. Desde a 8.4.1, checkpoint, flush e leituras toleram
  `WRONG_OWNER` seguido de `NOT_OPEN`, inclusive novas migrações durante a reabertura,
  compartilhando um único `retryTimeout` com o `OPEN` e a consulta ao líder.
- **`WRONG_OWNER`:** o nó contatado não é (mais) o dono segundo seu catálogo local — normalmente
  logo após uma migração. O cliente invalida o cache de placement, releitura (ou pergunta ao
  líder) e reenfileira.
- **Redirecionamento confirmado no líder (issue #177, desde a 8.7.0).** Um `WRONG_OWNER`/`MIGRATING`
  derivado só da réplica local do catálogo pode estar atrasado — o sintoma em produção era um
  pingue-pongue entre origem e destino de um rebalance durante minutos, cada um apontando para o
  outro. `StorageRequestHandler` confirma no líder, numa única consulta em lote por request
  (`ngrrd.catalog.lookup`, prazo de 2 s), todo redirecionamento que a réplica local geraria, exceto
  quando o próprio nó já é o líder; o líder encontrar outro dono ou nenhum vira a resposta enviada
  ao cliente, uma confirmação positiva fica em cache por 5 s (nunca autoriza criar), e o líder
  inalcançável faz o nó cair no comportamento da 8.6.0 (responder pela réplica local), com cooldown
  de 1 s entre tentativas de confirmar de novo. Do lado do cliente, `WriteDispatcher`/
  `RemoteSeriesHandle` classificam uma dica de `WRONG_OWNER` como **contraditória** — aponta para o
  próprio nó, para um nó já visitado no episódio de redirecionamento, diverge do dono já confirmado
  pelo líder, ou o episódio já tem 4 saltos — e resolvem no líder com uma consulta coalescida antes
  de reenviar, em vez de seguir a dica cegamente; a cadeia legítima de poucos saltos continua sem
  RPC extra. Métricas, ordem de atualização e troubleshooting em
  [`ngrrd-cluster-operacao.md`](ngrrd-cluster-operacao.md#confirmação-de-redirecionamento-no-líder-e-lag-do-catálogo-issue-177).
- **`MIGRATING`:** a série está em trânsito; cliente faz backoff (100 ms → 2 s), governado pela
  `RetryPolicy` construída a partir de `NgrrdClusterConfig#retryTimeout` (default 5 min); esgotado
  esse prazo, lança `NgrrdClusterException(MIGRATING)` — não `SERIES_UNAVAILABLE`.
- **Corrida líder→dono:** quando o líder acabou de criar um placement novo, a réplica local do
  catálogo no dono pode ainda não ter convergido. Por isso `ngrrd.open` aceita a operação mesmo com
  o catálogo local "atrasado" **se** o request já carrega o próprio `SeriesPlacement` retornado pelo
  `ngrrd.place` com `owner == self` (`placementHint`) — sem essa exceção, todo `open` logo após um
  `place` falharia com `WRONG_OWNER` por uma corrida de replicação, não por um erro real de dono.
  `writeBatch`/`checkpoint`/`flush`/`read` não carregam esse hint (só fazem sentido depois de um
  `open` bem-sucedido); com o catálogo local ainda atrasado nesses comandos, o nó consulta o líder
  com leitura forte (`placementStrong`) antes de responder `WRONG_OWNER` sem dono.

## 5. Cliente transparente

```java
NgrrdClusterClient client = NgrrdCluster.connect(NgrrdClusterConfig.fromYaml(path, System::getenv));
NgrrdHandle h = client.open(yamlDefinition, tags);   // mesma interface de sempre
h.write("in_octets", new Sample(ts, v));
h.checkpoint();
SeriesResult r = h.read("in_octets", query);
h.close();
client.close();
```

`RemoteSeriesHandle implements NgrrdHandle` — cada operação é roteada ao dono atual, com
retentativa transparente:

- **`open`:** resolve o `seriesKey` (mesmo `resolveSeriesKey` do `nishi-utils-oss`), chama
  `ngrrd.place` no líder e depois `ngrrd.open` no dono retornado. A abertura sem criar e a reabertura
  automática partem do cache de rotas do cliente e, sem entrada nele, do líder. `WRONG_OWNER` e
  `MIGRATING` ao abrir retentam com backoff até o prazo de retentativa.
- **Cache de rotas (8.17.0).** O cliente guarda o dono das séries que usa num cache com teto
  (`client.routes.maxEntries`); ele não tem réplica do catálogo. Uma entrada pode ficar velha enquanto
  a série não é usada, e se corrige no uso: `WRONG_OWNER` traz o dono novo, e um dono que não responde
  ao `OPEN` faz o cliente perguntar ao líder antes de insistir.
- **`write`:** enfileira no `WriteBuffer`, um buffer por nó de destino (não por série) — agrupa
  lotes de séries diferentes que compartilham dono no mesmo `ngrrd.writeBatch`. Flush automático por
  tamanho (`batchMaxSamples`, default 500) ou tempo (`batchMaxDelay`, default 200 ms). O buffer de
  cada nó tem capacidade limitada (`maxBufferedSamplesPerNode`, default 100 000); ao encher, a
  política default é `BLOCK` (o `write()` do chamador bloqueia até haver espaço — backpressure real
  para quem produz via Kafka, por exemplo) ou `FAIL` (lança `BUFFER_FULL` imediatamente). Não existe
  política `DROP`. Uma escrita admitida **não tem prazo**: `MIGRATING`, troca de dono, reabertura e
  falha de transporte retentam até uma resposta final do cluster ou o `close()` do cliente. O
  `retryTimeout` vale só para as operações síncronas (`open`, `flush`, `checkpoint`, `read`).
- **`flush`/`checkpoint`:** aguardam as escritas pendentes da série, inclusive as redirecionadas,
  antes de enviar o comando. A espera e a recuperação usam o mesmo `retryTimeout`.
- **`read`/`readPreset`:** RPC direto ao dono; `Consistency` não se aplica (dono único da série).
- **`WRONG_OWNER` com dono já conhecido na resposta:** o handle atualiza `owner` imediatamente
  (`ownerChanged`), sem esperar um novo `open()` — isso preserva a ordem do backlog reenfileirado
  pelo `WriteDispatcher` (uma versão anterior só atualizava o dono via `open()`/`noteOwner`, e o
  `write()` seguinte continuava enfileirando no dono antigo, fazendo cada lote reroteado "furar a
  fila" na frente do backlog que já tinha migrado).
- **Orçamento TOTAL de `close()`, não por handle.** `NgrrdClusterConfig#closeTimeout` (default 30 s)
  é o prazo **compartilhado** entre todos os handles abertos pelo cliente: `flush` de cada handle
  consome desse mesmo orçamento, e o `CLOSE` remoto (quando sobra tempo) também. Handles que não
  couberem no prazo (dono morto, rede lenta) fecham **sem flush** — a referência local é sempre
  liberada — e a amostra descartada é logada em `ERROR` (contabilizada em `samplesFailed` nas
  métricas do cliente). Esse é o trade-off deliberado: preferir fechar em tempo previsível a travar
  o `close()` indefinidamente esperando um nó morto.
- **Dono inalcançável, série sem réplica:** leituras e checkpoints falham com `SERIES_UNAVAILABLE`;
  escritas ficam no `WriteBuffer` até o cap configurado. Não há re-placement automático (ver seção 2).
- **Retentativa de falha de transporte** (não de aplicação) usa backoff exponencial clampado ao
  deadline efetivo da chamada — uma tentativa contra um nó morto nunca consome mais que o menor
  entre `requestTimeout` e o tempo restante do orçamento chamador (`retryTimeout` normal, ou o
  orçamento de `close()`).
- **`dataDir` herdado da 8.16.** O cliente 8.17 não apaga o que a 8.16 deixou no diretório. A réplica
  antiga do catálogo ocupa disco sem ser lida, e o cliente continua anunciando ao cluster a posição
  antiga do tópico `map:ngrrd.catalog`. Para liberar o disco e eliminar isso:
  1. **Confira que o diretório não é o de um storage node**, comparando com o `node.dataDir` de cada um.
     Os nomes são os mesmos, e lá o catálogo pode ser a única cópia. Na dúvida, não apague nada.
  2. **Esvazie o buffer e o spill.** O spill não sobrevive ao reinício (seção 5.2). Pare de escrever e
     espere o resultado final do que já foi admitido: `mark()` e a conclusão da marca sem falhas
     (`samplesFailed() == 0`), no modo `marks`, ou `flushAll()` sem exceção, no modo `barrier`.
     `flushAll()` espera no máximo `closeTimeout`; se lançar `TIMEOUT`, repita até concluir. Se lançar
     uma falha de escrita anterior, repetir não resolve: no modo `barrier` ele continua lançando até o
     reinício do cliente, e pode lançar antes de as outras séries terminarem. Nesse caso, e quando a
     marca traz falhas, a aplicação reenvia o que falhou. Confira em `metrics().bufferByNode()` que
     `bufferSamples()` e `spillSamples()` estão em zero em todos os nós, e só então chame `close()`, que
     ainda espera os lotes em voo até `closeTimeout`.
  3. **Aponte o cliente para um `dataDir` novo.** É o caminho recomendado. O diretório antigo pode ser
     apagado depois, salvo os arquivos que a aplicação guardar nele: mova-os antes. A alternativa é
     manter o mesmo diretório e, com o cliente parado, apagar dele à mão, todos juntos: `replication/`,
     `leader-epoch.dat`, `maps/ngrrd.catalog/`, `maps/ngrrd.geometries/`, `maps/ngrrd.nodes/`,
     `maps/_ngrid-queue-offsets/` e `queues/default/`. Apagar só os mapas não basta: a posição do tópico
     está em `replication/`. O `spill/` pode ficar (o cliente o administra), assim como todo arquivo da
     aplicação.

  O que se perde na troca é só estado do NGrid que o cliente refaz com o cluster: a cópia de
  `ngrrd.nodes`, a posição de replicação dos tópicos e a última época de líder vista. A identidade do
  cliente vem de `clientId`, na configuração. As marcas de escrita vivem só na memória, e a época do
  escritor é a que a aplicação passa em `WriterOptions`; nenhuma das duas está no `dataDir`. O cliente
  ngrrd não consome filas do NGrid, então não tem offset de fila próprio.

  **Para voltar um cliente à 8.16, use também um diretório limpo.** No diretório antigo, ele partiria da
  réplica do catálogo de antes da atualização.

### 5.1. Consultar existência e abrir sem criar

Por padrão, `open` posiciona (`ngrrd.place`) e cria a série quando ela ainda não existe no
catálogo. Para um consumidor que percorre um catálogo externo com centenas de milhares de
chaves e precisa saber quais têm dados sem materializar séries vazias, `NgrrdClusterClient`
expõe uma consulta que nunca cria e um `open` que nunca posiciona:

```java
import dev.nishisan.utils.oss.api.Sample;
import dev.nishisan.utils.oss.api.SeriesNotFoundException;
import dev.nishisan.utils.oss.cluster.api.SeriesInfo;

boolean one = client.exists("iface:eth0:in_octets");
Map<String, Boolean> many = client.exists(List.of("iface:eth0:in_octets", "iface:eth1:in_octets"));
Optional<SeriesInfo> info = client.find("iface:eth0:in_octets");

Ngrrd.OpenOptions readOnly = Ngrrd.OpenOptions.defaults().withCreateIfMissing(false);
try (NgrrdHandle handle = client.open(yaml, tags, readOnly)) {
    SeriesResult r = handle.read("in_octets", query);           // leitura normal
    handle.write("in_octets", new Sample(ts, v));               // lança IllegalStateException
} catch (SeriesNotFoundException e) {
    switch (e.reason()) {
        case NOT_PLACED -> { /* não existe no cluster: remover do catálogo externo */ }
        case MISSING_ON_OWNER -> { /* placement sem arquivo: inconsistência, NÃO remover */ }
        default -> throw e;   // ABSENT não ocorre no cluster
    }
}
```

Exemplo de conciliação de um catálogo externo (ex.: Mongo) contra o cluster, usando `verify`
para confirmar fisicamente antes de decidir:

```java
import dev.nishisan.utils.oss.cluster.api.SeriesVerification;

Map<String, SeriesVerification> report = client.verify(externalCatalogKeys);
for (var entry : report.entrySet()) {
    switch (entry.getValue()) {
        case NOT_PLACED -> externalCatalog.remove(entry.getKey());       // ausência confirmada
        case PRESENT -> { /* nada a fazer */ }
        case MISSING_ON_OWNER -> alerting.reportInconsistency(entry.getKey()); // NUNCA remover
        case UNVERIFIED -> { /* falha ao confirmar: reagenda para a próxima rodada */ }
    }
}
```

**Existência = placement no catálogo (`ngrrd.catalog`), não presença física do arquivo.**
`exists`/`find` só consultam o mapa de placement, sempre no líder (`ngrrd.catalog.lookup`): o cache de
rotas do cliente não responde por eles. Para muitas chaves, passe a coleção de uma vez. Ela vai em
páginas de `NgrrdClusterConfig.catalogLookupBatchSize` chaves (default 2000, 1..10000), enquanto uma
chamada por chave custa uma RPC cada. `MIGRATING` conta como existente. Um placement sem
arquivo (cliente que caiu entre `PLACE` e `OPEN`, ou disco perdido) aparece como `true` em
`exists` — use `verify` para confirmar fisicamente com o dono antes de decidir.

**Contrato de consistência:**

- Depois de um `open`/`PLACE` feito por outro cliente: devolve `true`, porque a resposta é a do
  líder, que já tem o placement. Do mesmo modo, uma série apagada por outro cliente devolve `false`.
- Durante migração (`MIGRATING`): devolve `true`; `open` sem criar segue o fluxo normal de
  espera/redirect.
- `false` significa "o líder atual não tem placement para a chave no momento da consulta" —
  não é atômico com um `open` concorrente de outro cliente que crie a série logo em seguida.
- `exists` não lê o storage: um placement sem arquivo aparece como `true`, e o `open` sem criar
  dessa série lança `SeriesNotFoundException` com `Reason.MISSING_ON_OWNER`.
- Falha ao confirmar com o líder (sem líder, timeout, falha de transporte, líder antigo sem a
  capacidade `catalog.lookup`) **nunca** vira `false` — sempre `NgrrdClusterException`.

**`verify` é a verificação física**, diferente de `exists`/`find` (só catálogo): confirma no
dono de cada série se o objeto existe de fato no volume. Devolve um `SeriesVerification` por
chave — `PRESENT`, `MISSING_ON_OWNER`, `NOT_PLACED` ou `UNVERIFIED` (não foi possível confirmar
com o dono; nunca interpretado como ausência). É o ponto natural para um relatório de
conciliação sob demanda, mais caro que `exists` (RPC a cada dono, não só ao líder).

**`open` sem criar abre um handle SOMENTE LEITURA.** O cliente nunca chama `ngrrd.place`: o
dono vem do catálogo e o storage recusa abrir série inexistente. `write`, `flush` e
`checkpoint` lançam `IllegalStateException`; o `close()` é local (sem `CLOSE` remoto nem
drenagem de buffers — o storage fecha a série por ociosidade). Série ausente faz o `open` (ou
uma leitura posterior, se ela deixar de existir) lançar `SeriesNotFoundException`; o handle se
fecha e sai do cache do cliente. Um handle somente leitura nunca dispara migração nem recriação
de geometria: o storage abre sem criar sempre com `OnGeometryChange.FAIL`, ignorando o
`onGeometryChange` pedido — se a definição do leitor diverge da geometria gravada, o `open`
falha com erro e o arquivo não é regravado. Se a série já estiver aberta no storage (por um
gravável, por exemplo), o handle existente é reaproveitado e nada muda. A única exceção é um
arquivo presente mas truncado (menor que o header fixo): ele passa na checagem de existência e
o writer o reinicializa como série vazia — caso raro, descrito em
[`doc/oss/ngrrd.md`](ngrrd.md#abrir-sem-criar-e-consultar-existência).

No máximo um handle principal por `seriesKey` fica em cache. As combinações entre abrir com e
sem criação:

- **com criação + gravável já em cache:** devolve o mesmo handle (compartilhado);
- **com criação + somente leitura já em cache:** abre um gravável NOVO com as opções de quem
  pediu criar e o coloca no lugar do somente leitura no cache — o somente leitura antigo segue
  válido e lendo para quem já o tinha, `close()` dele continua local, sem afetar o gravável;
- **sem criar + gravável já em cache:** devolve uma VISTA somente leitura nova a CADA chamada —
  leituras delegam ao gravável, escrita lança `IllegalStateException`, `close()` da vista fecha
  só a vista (nunca o gravável, que segue escrevendo);
- **sem criar + somente leitura já em cache:** devolve o existente (compartilhado).

O `close()` de um gravável compartilhado fecha o handle para **todos** os chamadores que o
obtiveram (contrato desde a 8.5.0); um somente leitura compartilhado tem o mesmo
comportamento entre quem o recebeu, mas uma vista aberta sobre um gravável é sempre exclusiva
de quem a pediu.

**Como o consumidor deve reagir:**

| Resultado | Ação |
|---|---|
| `exists` → `false`, ou `SeriesNotFoundException` com `NOT_PLACED` | Série confirmada ausente no cluster — seguro remover do catálogo externo. |
| `SeriesNotFoundException` com `MISSING_ON_OWNER`, ou `verify` → `MISSING_ON_OWNER` | Inconsistência do cluster (placement sem arquivo) — **nunca** remover; investigar. |
| `NgrrdClusterException` (inclusive `UNSUPPORTED_BY_NODE`), ou `verify` → `UNVERIFIED` | Falha ao consultar — nenhuma decisão sobre o catálogo externo; retentar depois. |

`open` sem criar exige que o dono anuncie `open.createIfMissing` no status publicado (e
`exists`/`find`/`verify` exigem `catalog.lookup` no líder); um storage de versão anterior faz a
operação falhar com `NgrrdClusterException` de código `ErrorCode.UNSUPPORTED_BY_NODE` **antes**
de qualquer RPC — nunca arriscando criar a série ou devolver `false` por engano. Atualize todos
os storages antes de usar `exists`, `find`, `verify` ou `open` sem criar nos clientes (ordem
detalhada no [guia de operação](ngrrd-cluster-operacao.md)).

**Mudanças no caminho que cria (8.6.0).** Mesmo quem não usa as APIs novas percebe três
diferenças em relação à 8.5.0:

- `open` durante um `close()` lento do mesmo handle abre um handle **novo** — a 8.5.0 devolvia
  o handle que estava fechando.
- A reabertura automática de uma série no storage (depois de um fechamento por ociosidade/LRU)
  **nunca cria**: se o objeto sumiu nesse meio-tempo, o storage responde `NOT_OPEN` e o `OPEN`
  do cliente, que decide `createIfMissing` por si, recria a série — um round-trip a mais.
- `PLACE` de séries novas aguarda `placementGraceAfterLeadership` (3 s por padrão) também depois
  que o **primeiro** líder do boot assume: a criação das primeiras séries logo após subir o
  cluster atrasa até esse prazo (o cliente retenta `NOT_LEADER` dentro do `retryTimeout`).

### 5.2. Marcas de escrita (8.12.0)

Para quem precisa confirmar lotes sem parar a produção, como um consumidor Kafka que faz commit
de offset por janela, o cliente oferece **marcas** no lugar do `flushAll()` síncrono. É preciso
ligar o modo na configuração:

```yaml
client:
  writeFailureReporting: marks   # default: barrier (comportamento anterior)
```

```java
WriteMark mark = client.mark();            // não espera ACK; captura tudo o que foi admitido até aqui
// ... continua produzindo ...
if (mark.isDone()) {                       // consulta sem bloqueio (ou mark.completion())
    WriteMarkResult r = mark.result().orElseThrow();
    if (r.samplesFailed() > limite) { /* política do chamador */ }
    // commit do offset correspondente
}
```

- **Fronteira:** `mark()` fotografa a posição de cada série com escrita pendente, a um custo
  proporcional a essas séries. A marca conclui quando toda escrita admitida antes dela recebe
  resposta final do cluster, com sucesso ou falha, segundo a política de confirmação vigente. Hoje
  essa política é o ACK do dono, sem fsync. Escritas em retentativa só atrasam a conclusão, e a
  biblioteca não aplica prazo.
- **Ordem:** o resultado da marca N só fica disponível depois do da N−1. A conclusão é dirigida
  pelas próprias confirmações, sem varredura periódica. Callbacks de `completion()` sem `*Async`
  rodam numa thread interna.
- **Falhas:** cada falha final de escrita é atribuída a **exatamente uma** marca, a primeira cuja
  fronteira cobre a amostra. Entram ERROR, `SERIES_DELETED`, `QUARANTINED`, `NOT_FOUND`, status
  inesperado e geração substituída (contada como `SERIES_DELETED`). Uma recusa síncrona em
  `write()` não foi admitida e não entra. Um `ERROR` parcial do nó conta o grupo inteiro da série
  no lote, então `samplesFailed` é um teto. `samplesAdmitted` é aproximado na fronteira e serve
  para taxa e métrica. `failedSeriesSample` lista até 100 séries.
- **Barreiras no modo `marks`:** `flushAll()` e o `flush()`/`checkpoint()` do handle esperam as
  escritas, mas **não lançam por falha de escrita**, que chega só pela marca. Série removida ou em
  quarentena continua sinalizada nas operações da série (`write`, `flush`, `checkpoint`) como
  `NgrrdClusterException` com `code()` `SERIES_DELETED` ou `QUARANTINED`. A causa pode vir
  encadeada. `QUARANTINED` exige recuperação operacional ([purga](ngrrd-cluster-purga.md)). Falhas
  do próprio comando (`CHECKPOINT`/`FLUSH` com erro, prazo de `retryTimeout`) continuam lançando.
- **Modo `barrier` (default):** comportamento anterior. A primeira falha de escrita de uma série
  faz toda barreira que a cubra lançar exceção até o restart do cliente, e `mark()` lança
  `IllegalStateException`.
- **`close()`:** marcas não concluídas falham com `NgrrdClusterException(CLOSED)`.
- **Storage node fora:** como não há re-placement nem prazo por escrita, a marca só conclui quando
  o nó volta. Com `BLOCK`, o buffer daquele nó enche e `write()` bloqueia o produtor. O consumidor
  deve tratar isso como pausa (por exemplo, `pause()` das partições Kafka mantendo o `poll()`), não
  como erro.
- **Reinício do cliente: o que não foi confirmado, a aplicação reenvia.** Uma escrita admitida que
  ainda não teve resposta do dono está na memória do cliente ou, com `bufferFullPolicy: SPILL`, também
  em `<dataDir>/spill`. O spill amplia o buffer da execução corrente e não é um log de recuperação:
  ele é apagado no `close()` e na subida seguinte, e **as amostras que uma execução anterior deixou nele
  não são entregues**. A garantia é a da marca. Confirme o progresso na origem (o offset, por exemplo) só
  depois que a marca concluir sem falhas e, ao reiniciar, reenvie tudo o que veio depois dela.

### 5.3. Liberação de séries e entrega entre clientes (8.15.0)

Quando as séries são particionadas de forma disjunta entre clientes (um consumidor Kafka por
partição, por exemplo) e uma partição muda de cliente, o cliente que a perde precisa **entregar** as
séries dela: confirmar que toda escrita admitida teve resposta final do dono e soltar o estado local
(handle, rota de escrita, dono em cache). É o que o `release` faz.

```java
CompletableFuture<ReleaseResult> f = client.release(seriesKeys);                  // ReleaseOptions.defaults()
CompletableFuture<ReleaseResult> g = client.release(seriesKeys, ReleaseOptions.defaults()
        .withCheckpoint(true).withTimeout(Duration.ofSeconds(20)));
ReleaseResult r = f.join();
if (r.allReleased()) { /* confirma o offset da partição */ }
else { log.warn("não entregues: {}", r.notReleased()); }
```

**API** (`NgrrdClusterClient`, `dev.nishisan.utils.oss.cluster.api`):

- `release(Collection<String> seriesKeys)` e `release(seriesKeys, ReleaseOptions)` devolvem
  `CompletableFuture<ReleaseResult>`. Não bloqueiam: a future conclui num executor próprio de virtual
  threads. Ela **nunca falha por causa de uma série**; só falha com `NgrrdClusterException(CLOSED)`
  (cliente fechado antes ou durante) ou `NullPointerException` (lista nula ou com `null`).
- `ReleaseOptions` (record imutável, **por chamada**, não é chave de YAML), com `defaults()` e `withX`:

| Campo | Padrão | Efeito |
|---|---|---|
| `checkpoint` | `false` | `true`: depois do dreno, pede `CHECKPOINT` ao dono de cada série sem falha. Custa uma RPC por série |
| `closeOnNode` | `false` | `true`: manda `CLOSE` ao dono de cada série drenada (desativação planejada) |
| `timeout` | `null` = `closeTimeout` do cliente | prazo **total** do release (dreno, checkpoint e close); positivo quando informado |
| `maxConcurrentPerNode` | `32` | teto de RPCs de `CHECKPOINT`/`CLOSE` simultâneas por nó dono; `>= 1` |

- `ReleaseResult` traz um `SeriesRelease` por chave pedida (repetidas contam uma vez, na ordem
  pedida), com `allReleased()`, `notReleased()` e `failedSamples()`. `SeriesRelease` traz `status`,
  `failedSamplesByStatus` (amostras com falha final entregues por este release), `errorCode` e `message`.
- `ReleaseStatus`:

| Status | Significado | Pode confirmar o progresso? |
|---|---|---|
| `RELEASED` | toda escrita admitida antes do release teve `OK` final do dono, sem falha ainda não reportada (e o `CHECKPOINT` confirmou, se pedido) | sim |
| `NOT_HELD` | o cliente não tinha handle nem rota de escrita da série | sim |
| `WRITE_FAILURES` | drenou, mas há escritas anteriores com falha final ainda não reportadas a uma marca; elas vêm em `failedSamplesByStatus` e não vão mais a nenhuma marca | não |
| `CHECKPOINT_FAILED` | as escritas tiveram `OK`, mas o `CHECKPOINT` pedido falhou, estourou o prazo ou **não foi executado**: as escritas vieram de um handle que já estava fechando quando o release começou, e não há handle gravável deste release para mandar o `CHECKPOINT` (`errorCode` `CLOSED`) | não |
| `TIMED_OUT` | o dreno não terminou no prazo (`errorCode` `TIMEOUT`) | não |
| `SERIES_DELETED` | a geração foi removida ou posta em quarentena durante o release | não |

**Semântica por série**, nesta ordem:

1. **Admissão encerrada.** Sob o lock de abertura da chave (o mesmo do `open`), o handle sai do cache
   e é fechado localmente, e a rota de escrita é aposentada com a fronteira fotografada (tudo o que
   foi admitido até ali). Um `write` concorrente no handle liberado lança `CLOSED`: **pare de escrever
   nas séries antes de chamar o `release`**. Um `open` concorrente espera esse lock, de modo que nenhuma
   escrita dele entra na fronteira; um `open` posterior cria um handle novo. A rota só é aposentada se o
   handle liberado for o único a segurá-la. Se **outro handle gravável do mesmo cliente** (aberto por
   fora do release) também a segura, o release **só drena**: a rota segue viva e o handle alheio não é
   fechado nem impedido de escrever. O status é o do dreno (`RELEASED` ou `WRITE_FAILURES`), e o que
   esse outro handle escrever depois da fronteira não é coberto pelo release.
2. **Dreno.** Espera a resposta final de toda escrita até a fronteira, sem lançar. No modo `marks`
   (seção 5.2), as falhas até a fronteira que ainda não foram reportadas a uma marca são entregues no
   resultado e não vão mais a nenhuma marca. Marcas criadas **depois do início do release** não colhem as
   falhas da série liberada até a fronteira: elas são do release. Só uma marca aberta **antes** do release
   pode tê-las colhido; as que ela colheu foram reportadas por ela e **não aparecem** no `ReleaseResult`.
   Cada falha vai a uma única marca, ou a todo release ainda ativo da mesma série cuja fronteira a
   cubra; um release que começa depois de outro já ter colhido a série não a vê de novo, e o release que
   admitiu a escrita sempre a recebe. No modo `barrier`, a
   primeira falha da série, se estiver até a fronteira, vira `WRITE_FAILURES`, e
   `failedSamplesByStatus` fica vazio.
3. **Checkpoint opcional**, só nas séries sem falha de escrita.
4. **`CLOSE` no nó, opcional.** O padrão é **não mandar**: na entrega entre clientes, o próximo dono
   reabre a série no mesmo nó, e o `CLOSE` faria o nó fazer checkpoint, fechar e reabrir à toa, além de
   descartar a definição no nó, o que custa um `NOT_OPEN` e um `OPEN` ao cliente que já abriu a
   série. Uma série abandonada de vez fecha pela ociosidade do nó (seção 6.3). Use `closeOnNode` na
   desativação planejada. Uma falha do `CLOSE` só vai para o log.
5. **Limpeza local.** A rota sai do cliente quando não há mais escrita em voo, e o dono em cache é
   esquecido.
6. **`TIMED_OUT`.** O handle já está fechado e a rota fica sem dono: as escritas pendentes continuam
   sendo entregues em segundo plano, e as falhas que surgirem depois vão para a próxima marca (`marks`)
   ou ficam na rota (`barrier`). **Não confirme** o progresso dessas séries.

**Durabilidade.** Sem `checkpoint`, `RELEASED` tem a mesma garantia de uma marca de escrita: **ACK do
dono, sem fsync**. Uma queda abrupta do nó logo depois pode perder as últimas amostras; o checkpoint
local periódico do nó (seção 6.7) só limita essa janela quando `ngrrd.checkpoint` está ligado no nó
(desligado por padrão); sem ele, a janela não tem esse limite. Com `checkpoint: true`, a garantia é **fsync confirmado no dono**, ao custo de uma RPC por série. Sem
`checkpoint` nem `closeOnNode`, o custo do release é só local (dreno e limpeza), sem RPC por série.

**Prazo e concorrência.** O `timeout` vale para dreno, checkpoint e `CLOSE`, mas **não** inclui a espera
pelo lock de abertura da chave: ela só acontece se um `open()` da mesma chave estiver em curso neste
cliente (o `OPEN` remoto roda sob esse lock, limitado pelo `retryTimeout`), o que o protocolo de entrega
abaixo não prevê. O `maxConcurrentPerNode` vale **por chamada** de `release`, não por cliente: releases
simultâneos somam seus tetos.

**Protocolo de entrega entre clientes** (cliente A perde a partição P; cliente B a ganha):

1. A para de chamar `write` nas séries de P.
2. No callback de revogação, A chama `release(séries de P).join()`.
3. A só confirma o offset de P se `ReleaseResult.allReleased()`. Senão, não confirma (ou confirma até
   a última marca concluída sem falha) e registra `notReleased()`.
4. B, no callback de atribuição, abre as séries de P sob demanda (`open`) e retoma a partir do offset
   confirmado.

- **Ordem garantida pelo grupo.** Nos protocolos *eager* e *cooperative*, a atribuição de P a B só
  acontece depois de o callback de revogação de A terminar. O `release` precisa caber nesse callback:
  use `timeout` **menor** que o prazo do grupo (`max.poll.interval.ms` ou equivalente), com folga.
- **Reescrita depois do offset.** B reprocessa a partir do offset confirmado. Amostras que A já tinha
  gravado depois desse offset são reescritas; com o mesmo timestamp, vale a `lateSamplePolicy` da série.
- **Limite: entrega sem cerca na 8.15.** Se A estourar o prazo e o grupo reatribuir P, A e B podem
  escrever ao mesmo tempo, e vale o último escritor. Desde a 8.16.0, B fecha essa janela abrindo as séries com
  `WriterOptions.epoch(client.acquireWriterEpoch(scope))`: o dono passa a responder `FENCED` às escritas de A
  (seção 13.1 e [guia de operação](ngrrd-cluster-operacao.md#cerca-por-escritor-writeroptions-fenced)).
- **Sem `release`**, o comportamento é o de sempre: funcional, mas sem garantia de fronteira.

![Sequência de liberação e entrega de séries](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_sequence_release.puml)

## 6. Storage node

Para compilar, preparar as dependências, salvar o YAML e iniciar um ou três processos Java,
siga o [guia de execução passo a passo](ngrrd-cluster-quickstart.md). Ele inclui o comando
completo de inicialização, a consulta de status e o encerramento. O YAML abaixo é a referência
das opções; o módulo gera um JAR comum, sem dependências embutidas e sem launcher `java -jar`.

`NgrrdStorageNode` sobe um `NGridNode` (role `storage`), o `BlobVolume` local (via
`NgrrdBlob.registry()`), o `SeriesHandleRegistry`, o `StorageRequestHandler`, o
`NodeStatusReporter`, o `LocalReconciler` e, quando líder, os serviços de coordenação
(`PlacementRequestHandler`, `Rebalancer`/`MigrationCoordinator`, `AdminService`).
`NgrrdStorageNodeMain` é o processo standalone de deploy (`--config <yaml>`), sem Spring.

### 6.1. Configuração YAML (`StorageNodeConfig.fromYaml`)

```yaml
node:
  id: storage-1
  host: 10.0.1.11
  port: 7101
  priority: 100                       # opcional, default 100
  dataDir: /var/ngrrd-cluster/storage-1/ngrid
  seed: 10.0.1.11:7101                # opcional
  peers:                               # opcional
    - 10.0.1.12:7101
    - 10.0.1.13:7101

ngrrd:
  volume:
    dir: /var/ngrrd-cluster/storage-1/volume
    name: ifaceStats
    shardCount: 64                     # opcional, default BlobVolumeConfig.DEFAULT_SHARD_COUNT
    segmentBytes: 1073741824           # opcional
    initialShardCapacityBytes: 1073741824  # opcional
    capacityBytes: 2000000000000       # opcional, <= 0/omitido = desconhecida
    writeMode: mmap                    # opcional, mmap|pwrite (sem diferenciar caixa), default mmap — 8.13.0
  statusReportInterval: 10s            # opcional, default 10s
  nodeStatusStaleAfter: 50s            # opcional, default max(5x statusReportInterval, 15s)
  handleIdleTtl: 15m                   # opcional, default 15m
  handleIdleTtlStepFactor: 2           # opcional, inteiro >= 0, default 2 (0 = só handleIdleTtl) — 8.15.0
  maxOpenHandles: 10000                # opcional, default 10000
  requestTimeout: 20s                  # opcional, default 20s
  defaultDurability: FSYNC             # opcional
  defaultOnGeometryChange: FAIL        # opcional
  seriesObjectPrefix: series           # opcional — ver seção 3; default: ObjectNaming.seriesPrefixOrDefault()
  rebalance:
    enabled: true                      # opcional, default true
    interval: 60s                      # opcional, default 60s
    minDelta: 50                       # opcional, default 50
    tolerance: 0.10                    # opcional, default 0.10
    maxConcurrentMigrations: 2         # opcional, default 2
    maxMovesPerCycle: 50               # opcional, default 50
    migrationTimeout: 10m              # opcional, default 10m
    chunkBytes: 262144                 # opcional, default 256 KiB
    maxSeriesBytes: 67108864           # opcional, default 64 MiB
    maxDestinationCatalogLag: 1000     # opcional, default 1000 — issue #177; -1 desliga, 0 exige réplica em dia
  reconcile:
    interval: 10m                      # opcional, default 10m
    orphanGrace: 5m                    # opcional, default 5m
  quota:                               # opcional; 0/omitido = sem limite (issue #167, item 3)
    maxSeries: 200000
    maxBytes: 68719476736
  placement:
    inspectTimeout: 2s                 # opcional, default 2s — prazo do gate de criação (seção 6.6)
    rules:                             # avaliadas em ordem; a primeira que casa vence
      - name: tems-core
        definition: ifaceStats         # metadata.name da definição (opcional)
        keyPrefix: "br-sp/"            # prefixo da seriesKey (opcional) — ao menos um dos dois
        pin: [storage-1, storage-2]
      - name: no-lab-on-3
        keyPrefix: "lab/"
        exclude: [storage-3]           # exatamente um de pin/exclude
  checkpoint:                          # opcional — checkpoint local das séries sujas (8.14.0, seção 6.7)
    enabled: false                     # opcional, default false (nenhum executor é criado)
    interval: 300s                     # opcional, default 300s; > 0
    maxInFlight: 8                     # opcional, default min(8, max(2, nCPU)); >= 1
    threads: 0                         # opcional, default 0; >= 0 — pool dedicado de force (8.15.0, seção 6.7)
    spreadFraction: 0.8                # opcional, default 0.8; em (0, 1] — espalhamento do ciclo (8.15.0, seção 6.7)
```

**Modo de escrita do volume (`ngrrd.volume.writeMode`, 8.13.0).** `mmap` (default, ausente = `mmap`) grava
os shards por `MappedByteBuffer.put`; `pwrite` grava por `seek`+`write` do `RandomAccessFile` (serializado por shard) e continua lendo
pelo mmap (mesmo page cache, coerente sem `force`). Em XFS/ext4 recentes com folios grandes no page cache
(kernel 6.6+), a escrita via mmap suja o folio inteiro e o writeback o regrava por completo; o `pwrite`
rastreia por bloco de 4 KB e reduz essa amplificação. O valor é case-insensitive; um valor desconhecido
falha o boot com `ngrrd.volume.writeMode: writeMode inválido: '…'; valores aceitos: mmap, pwrite`. Isso inclui a string vazia explícita (`writeMode: ""`), que **falha a subida** com essa mesma mensagem. Atenção: `writeMode: ${VAR:}` com a variável ausente expande para `writeMode: ` (nulo em YAML), que equivale a omitir a chave e cai no default `mmap`, como nos demais campos opcionais; se a variável for obrigatória, não declare default vazio. O nome `pwrite` designa a escrita bufferizada posicional (`lseek`+`write` via `java.io` sob lock por shard), não o
syscall `pwrite(2)` literalmente; o efeito no kernel é o mesmo caminho bufferizado. Dá
para alternar entre os modos apenas reiniciando o nó (o formato on-disk é o mesmo). O modo aparece no
log de subida (`NGRRD_STORAGE_NODE_STARTED nodeId=… port=… writeMode=…`) e em `blobStats` do
`NodeMetricsSnapshot` (`writeMode`, `bytesWritten`). Detalhes e recomendação em
[`ngrrd-blob-volume.md`](./ngrrd-blob-volume.md) §10.1.

**Cota e regras de placement (issue #167, item 3).** `ngrrd.quota.maxSeries`/`maxBytes` são a cota
**dura** deste nó como destino (`0`/omitido = sem limite; negativo falha o boot): o líder não coloca
nem migra para cá uma série que a ultrapasse, e o próprio nó recusa `MIGRATE_PREPARE` além dela
(seções 7 e 8). `ngrrd.placement.rules` é uma lista ordenada de regras — cada uma com `name`
(único), ao menos um critério (`definition` = `metadata.name` da definição ngrrd; `keyPrefix` =
prefixo da chave da série; os dois juntos valem em E) e exatamente um efeito não vazio (`pin`: a
série só vive nos nós listados; `exclude`: em qualquer nó menos os listados). A primeira regra que
casa vence; sem casamento a série é irrestrita. Uma regra malformada ou um nome duplicado falha o
boot com `ngrrd.placement.rules[i]: …`. As regras são **configuração uniforme**: todo storage node
carrega a mesma lista (mesmo precedente de `distribution.mode`) e o líder aplica a cópia dele; cada
nó publica o fingerprint da sua lista em `StorageNodeStatus.placementRulesHash` (SHA-256 do texto
canônico, 16 hex) e o líder loga `NGRRD_PLACEMENT_RULES divergent leader=<hash> nodes=<id>(<hash|->),…`
em `WARNING` (uma vez por mudança) quando um nó `ACTIVE` alcançável diverge — as regras nunca são
descartadas por divergência. Ver [operação](ngrrd-cluster-operacao.md#cotas-e-regras-de-placement-issue-167-item-3).

Interpolação `${VAR}`/`${VAR:default}` disponível em qualquer valor string, como no restante do
projeto. **`bootDiscoveryWindow`, `affinityHandbackMode`, `placementGraceAfterLeadership`,
`migrationStatusPollInterval` e `metricsListener` não são expostos no YAML** — usam sempre o
default do builder (3 s, `true`, 3 s, 500 ms e nenhum listener, respectivamente); para outro valor,
monte o `StorageNodeConfig` via `builder()` em vez de `fromYaml`.

### 6.2. Parâmetros de eleição herdados do NGrid

Repassados ao `NGridNodeBuilder` por baixo do `StorageNodeConfig`:

- **`bootDiscoveryWindow` (default 3 s):** um nó recém-subido adia a auto-eleição por essa janela
  enquanto descobre peers e seus watermarks de replicação, antes de decidir se reivindica a
  liderança. Mitiga a deferência mútua observada quando um terceiro nó entra na malha
  (`RebalanceClusterTest`/`PlacementUnderLeaderChurnClusterTest`). `ZERO` desliga a deferral
  (comportamento legado do NGrid, eleição imediata).
- **`affinityHandbackMode` (default `true`, ligado nos storage nodes):** liga o handback
  orquestrado de liderança (D11) do NGrid. Sem ele, um nó de maior afinidade que volta à malha sob
  carga contínua pode reclamar a liderança pelo gate de watermark simples, o que sob carga
  sobrepõe dois líderes produzindo ao mesmo tempo — o mecanismo de resolução de dual-leader do core
  descarta a cauda do perdedor, e isso já reverteu flips de catálogo **já confirmados** (imagem
  migrada e apagada na origem, catálogo revertendo para a origem → o próximo `open` recria a série
  **vazia**). Com o handback ligado, o incumbente congela a produção, entrega um snapshot e só
  então cede.
  **Custo aceito do `true`:** se um handback é abortado (o candidato cai, o snapshot não fecha a
  tempo, etc.), o core aplica um **cooldown de 60 s** (`reclaimQuiesceCooldown`) antes de permitir
  que outro handback seja tentado — um nó de maior afinidade que acabou de reiniciar pode passar
  até esse período inteiro sem conseguir **reassumir** a liderança, mesmo já saudável e alcançável
  (a malha continua sendo servida normalmente pelo incumbente atual nesse meio-tempo; só a
  reassunção de liderança fica represada). Aceito porque a alternativa — reclaim imediato por
  watermark — é exatamente o cenário de perda de dados acima.
- **`placementGraceAfterLeadership` (default 3 s, não exposto no YAML):** janela após este nó
  assumir a liderança durante a qual `PlacementRequestHandler` recusa criar placements **novos**
  (responde `NOT_LEADER`, o cliente retenta) — dá tempo da réplica local do catálogo convergir
  antes de decidir sobre séries que já podem existir. Placements **já existentes** continuam
  respondidos normalmente, sem passar por essa janela. A mesma janela vale para os misses de
  `ngrrd.catalog.lookup` (`exists`/`find`/`verify`), que também respondem `NOT_LEADER` enquanto
  a réplica do líder ainda sincroniza um mandato anterior. A janela é marcada antes de qualquer
  outro trabalho da posse, e também no primeiro líder eleito durante o boot.

### 6.3. `SeriesHandleRegistry`

Mapa `seriesKey → NgrrdHandle` aberto localmente via `Ngrrd.open(volume, locator, yaml, options)`.
Fecha handles ociosos após o TTL efetivo da série, `max(handleIdleTtl, handleIdleTtlStepFactor × baseStepSec)`
(`baseStepSec` de `spec.time`, lido uma vez por definição), e limita `maxOpenHandles`. Com os padrões, uma série de
passo 900 s fica aberta por 30 min em vez de 15, o que evita fechar e reabrir a série a cada passo; o custo é mais
handles abertos, limitados por `maxOpenHandles` (confira `openHandles` contra `maxOpenHandles` antes do upgrade).
`handleIdleTtlStepFactor: 0` restaura o comportamento anterior. A métrica `handles.idleTtlExtended`
(`lifecycleMetrics`) conta as entradas abertas com TTL maior que o global.

**Efeito de durabilidade do TTL estendido.** O fechamento por ociosidade faz checkpoint do handle. Com
o TTL global, uma série de passo longo era fechada (e, portanto, recebia um checkpoint incidental) a
cada passo; com o TTL estendido, ela deixa de receber esse checkpoint. **Sem `ngrrd.checkpoint` ligado e
sem `CHECKPOINT`/`CLOSE` do cliente**, essas séries só ganham checkpoint no despejo por
`maxOpenHandles` ou no shutdown do nó. Se a durabilidade dessas séries dependia do fechamento por
ociosidade, ligue o checkpoint local (seção 6.7) ou volte a `handleIdleTtlStepFactor: 0`.

**Contadores de churn e `NOT_OPEN` (8.15.0).** O fechamento por ociosidade e o despejo LRU **não**
geram `NOT_OPEN`: a definição continua conhecida e a autocura reabre a série. O custo real de um TTL
curto aparece nos contadores `handles.idleClosed`, `handles.evicted` e `handles.selfHealed`
(`lifecycleMetrics`). Já o `NOT_OPEN` só sai quando a definição é desconhecida neste processo ou a
reabertura falha, e passa a ser contado por causa: `notOpen.restart` (reinício do nó, ou série nunca
aberta aqui), `notOpen.clientClosed` (`CLOSE` explícito de um cliente), `notOpen.migrated` (destino de
migração depois do `discard`), `notOpen.reopenFailed` e `notOpen.frozen` (série congelada por
migração). `errorsByStatus.NOT_OPEN` continua sendo o total. As causas `clientClosed` e `migrated` vêm de
conjuntos limitados a 65.536 chaves cada: acima disso a classificação cai em `restart`, então ela é
aproximada.

**Writer abandonado.** O `close()` de um handle com force preso além do teto do writer
(`WriterAbandonedException`, ver [blob volume §10.0](ngrrd-blob-volume.md)) não trava o registry.
O fechamento do registry (ociosidade, despejo, migração, `CLOSE` remoto, shutdown) segura o lock da série
e tem dois tetos em sequência: espera o checkpoint prévio por no máximo `CLOSE_CHECKPOINT_WAIT` (20 s) e,
estourado ele (ou se o checkpoint falhar), segue para o `close()` do handle, que tem o teto próprio do writer
(20 s). **Pior caso: cerca de 40 s por série presa**, com o lock da série tomado. Se o force continuar
preso, a série é tratada como **abandonada**: o nó registra `SEVERE` com o marcador
`NGRRD_WRITER_ABANDONED seriesKey=...`, incrementa `handles.writerAbandoned`, remove a entrada do registry
e reabre a série do disco no próximo acesso. As amostras confirmadas desde o último checkpoint concluído
podem ter sido perdidas.

Por isso, o **primeiro `CHECKPOINT`/`FLUSH` remoto da série depois do abandono é recusado**: o nó responde
com status `ERROR` (no cliente vira `REMOTE_ERROR`, **sem retentativa**) e conta
`handles.abandonedCheckpointRejected`, para o cliente não receber uma confirmação de durabilidade falsa;
o checkpoint seguinte volta ao normal. A marca de abandono sai no primeiro `CHECKPOINT`/`FLUSH`, na
exclusão da série ou por despejo do LRU (65.536 chaves; acima disso a mais antiga sai e o checkpoint
seguinte responde normalmente), e **sobrevive a `CLOSE` e à reabertura** da série. Escritas depois do
abandono seguem o fluxo normal (reabrem a série).

**Falhas comuns de fechamento.** Uma falha de fechamento que não é abandono (erro no checkpoint ou no
`close()`) mantém a entrada. Nas varreduras do registry (ociosidade, despejo por `maxOpenHandles` e
`close()` do registry) o log é um `WARNING` **agrupado**: no máximo um a cada 10 s, com a contagem das
ocorrências suprimidas. Nos caminhos explícitos de `discard` e de migração o `WARNING` é direto, sem
agrupamento. As varreduras só tentam fechar de novo a mesma série depois de 60 s, para que k séries presas
não custem k vezes o teto a cada varredura; os caminhos explícitos ignoram esse intervalo.

**Migração.** O checkpoint do corte e o snapshot da cópia online esperam no máximo `CLOSE_CHECKPOINT_WAIT`.
Estourado o prazo, a migração falha (o handle segue disponível para o aborto, ou é fechado e abandonado se
o force continuar preso) e é refeita num ciclo posterior de rebalanceamento.

Toda operação passa por
`withHandle`, que serializa contra fechamento concorrente; `withHandleSelfHealing` tenta
`reopenIfKnown` antes de devolver `NOT_OPEN` — mas **não** reabre uma série fechada por `CLOSE`
explícito do cliente: o `CLOSE` descarta a definição em cache da série (mesmo que o handle já
tenha sido fechado por ociosidade), e sem ela `reopenIfKnown` não reabre; só um novo `open` a
devolve. Nenhuma marca por série fechada fica em memória. Migração de uma série faz
`checkpoint` + `close` do handle local e marca a série `MIGRATING` (rejeita writes locais nesse
meio-tempo).

### 6.4. `LocalReconciler` — reconciliação e quarentena

Executa no boot, depois de confirmar a conectividade com o catálogo, a cada
`reconcileInterval` e ao virar líder. Reconhece `{seriesObjectPrefix}/{seriesKey}.ngrr`.

- **Sem placement:** confirma a ausência com leitura forte e coloca o objeto em quarentena
  persistente. Nunca adota nem apaga automaticamente. Falha na consulta preserva o objeto.
  `OPEN` e escrita respondem `QUARANTINED`, com o comando de recuperação na mensagem.
  `ngrrd-admin reconcile <nó>` inventaria; `--adopt` ou `--purge-orphans` resolvem explicitamente.
- **Cópia antiga de migração:** coleta somente depois do primeiro ciclo, sem handle aberto
  nem migração local, após `orphanGrace`, reconfirmando fortemente `ACTIVE` em outro dono
  e a existência física nesse dono. Objetos em quarentena continuam preservados.
- **Placement local sem objeto:** registra `MISSING_SERIES` e incrementa `reconcileMissing`;
  nunca inventa uma série vazia.

O campo histórico `ReconcileReport.adopted` permanece por compatibilidade, com valor zero
nos ciclos automáticos. `reconcileMaxAdoptionsPerCycle` permanece aceito, mas não autoriza adoção.

### 6.5. Exclusão condicional de séries (8.9.0)

`NgrrdClusterClient.deleteSeries(key, new DeletePrecondition(lastWriteBefore))` e
`deleteSeriesBatch(Map<String, DeletePrecondition>)` retornam um resultado por chave:
`DELETED`, `NOT_FOUND`, `REFUSED_RECENT_WRITE`, `REFUSED_MIGRATING` ou `ERROR`.
A ausência de placement é `NOT_FOUND`; `ERROR` inclui `errorCode` e `message` e não confirma ausência.
O lote não é atômico. O cliente pagina pelo `catalogLookupBatchSize`, com máximo protocolar
10.000 pedidos por RPC, e usa um prazo total de `retryTimeout` para a chamada.

O líder reserva a geração no catálogo. Todos os storages registrados precisam anunciar
`series.delete` e preparar uma marca durável antes do commit. O dono compara o limite
superior da última **recepção** com o corte: marca **menor** permite excluir, igualdade recusa.
Migração ou rebalance em curso recusa. A preparação bloqueia novas admissões e opens;
escritas admitidas anteriormente precedem a reserva ou estão protegidas pela marca durável.
Depois de todos os participantes gravarem o commit local, cada um encerra o writer confirmado,
sem checkpoint final de exclusão, e remove sua cópia física. Só então o líder remove o placement.

`series-lifecycle.wal`, ao lado dos shards no diretório do volume, guarda marcas, quarentena
e tombstones por geração, com CRC, fsync e compactação atômica. Reinícios e troca de líder
retomam operações confirmadas; preparações canceladas liberam a série. O journal deve ser
incluído no backup do volume. Restaurar um catálogo anterior ao commit não ressuscita a
mesma geração. Pedidos atrasados com a geração antiga nunca excluem a recriação.
A remoção do placement marca a operação como concluída: um participante que pede recuperação
depois dela (por exemplo, porque o líder trocou antes de finalizar o tombstone) só recebe a
finalização. O líder, atual ou novo, não recria o placement nem refaz as fases; só conduz de novo
se o próprio participante ainda não tiver apagado a cópia, sinal de que o catálogo perdeu a reserva.

**Recuperação de exclusões pendentes (8.15.0).** O líder mantém um **índice de exclusões pendentes**
(placements com `deletion` não nulo) em vez de copiar o catálogo inteiro a cada segundo. O índice é
ressincronizado com o catálogo a cada 60 s e atualizado de forma oportunista quando uma exclusão é
reservada; as leituras do laço de recuperação custam O(pendentes). Cada série tem **backoff por
operação** (`seriesKey` + `operationId`), de 1 s a 60 s: uma exclusão presa deixa de gerar tentativas
a cada segundo. A recuperação não recria o placement de uma exclusão já concluída (a remoção do
placement é o marco de conclusão).

O **reenvio do participante** (o pedido de recuperação que cada storage faz ao líder a partir do seu
journal) é limitado por geração: uma entrada `PREPARED`, `COMMITTED` ou `FINISHED` cuja geração já foi
substituída no catálogo não reenvia nada, porque não há fase a conduzir; uma entrada `DELETED` sempre
pede, e o líder responde só com um `DELETE_FINISH` idempotente, depois do qual a entrada para. O líder
manda esse `FINISH` da geração substituída **fora do lock de condução** da série. No participante, as
entradas `FINISHED` já resolvidas (que, numa leitura do catálogo, não tinham mais o que pedir) **não leem o
catálogo a cada ciclo**: ficam só em memória e são reconferidas uma vez a cada 10 a 12 minutos, com
espalhamento por série para não concentrar as leituras. Depois de um restart, cada uma é conferida uma vez.
O custo por ciclo é O(exclusões pendentes do nó), não O(histórico do journal).
Uma exclusão presa por mais de 5 ciclos seguidos emite `NGRRD_DELETE_PENDING count=... oldestOperationId=...`
em `WARNING`, no máximo uma vez por minuto.

**Participante sem a geração em exclusão (8.16.0).** Depois que a reserva está confirmada no catálogo
(`deletion.committed=true`), um participante pode não ter nada da geração em exclusão: nenhuma entrada dela
no `series-lifecycle.wal` e nenhum objeto. É o caso de uma reserva ressuscitada pelo catálogo, ou de uma
série que nunca chegou a ser preparada naquele nó. Até a 8.15, o `DELETE_COMMIT` falhava nele para sempre
(`local deletion preparation missing`) e a exclusão ficava presa, com `MISSING_SERIES` no reconciliador e a
chave recusando `PLACE`/`OPEN`. Na 8.16.0, quando o `DELETE_COMMIT` ou o `DELETE_APPLY` de um participante
falha, o líder o sonda com `ngrrd.series.inspect` e decide só pelo estado durável da resposta:

- **ausente** (sem objeto e sem entrada da geração em exclusão, e sem entrada viva de outra geração): o líder
  pula o participante, sem nenhuma escrita nele, e conclui. Sai o `WARNING` `NGRRD_DELETE_PARTICIPANT_ABSENT` e
  conta `seriesDelete.participantSkipped`;
- **conflito** (objeto presente de outra geração, ou sem entrada no journal; ou, mesmo sem objeto, entrada de
  outra geração em fase viva, `ACTIVE`): o líder para, sem apagar nada (seção "Exclusão em conflito", abaixo).
  A entrada viva sem bytes é, por exemplo, uma geração nova recém-aberta por um líder novo enquanto um líder
  deposto ainda vê a reserva antiga: pular removeria o placement da geração nova. Entradas de outra geração
  sem objeto em `FINISHED`, `DELETED`, `COMMITTED` (exclusão confirmada), `PREPARED` (exclusão em preparo) ou
  `QUARANTINED` não impedem o pulo. A exclusão preparada de outra geração segue depois o próprio caminho no
  journal do participante, que a cancela quando a reserva dela não está mais no catálogo. A fase vem do campo `phase` do `ngrrd.series.inspect`; um storage anterior à 8.16.0 não o
  envia, e para ele vale só a regra do objeto e da geração;
- **sonda que falhou** (prazo, erro, sem liderança, sem resposta) ou mesma geração: a tentativa falha com a
  causa original, como antes. Um participante inalcançável nunca é tratado como ausente; um participante
  removido de vez (`forget-node` depois da reserva) continua prendendo a exclusão.

Nada novo é persistido: a decisão é recalculada a cada tentativa a partir do catálogo e do journal do
participante, vale igual para um líder novo, e o participante não muda (um storage 8.14/8.15 responde à
sonda). O efeito vale enquanto o líder for 8.16. Se os bytes de um participante pulado reaparecerem depois
(por exemplo, um disco que estava desmontado e volta), eles viram quarentena, ou a exclusão é conduzida de
novo pelo journal dele; uma série viva nunca é apagada.

#### Exclusão em conflito

`NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT série=... nó=... geração=... geraçãoLocal=... quarentena=...
faseLocal=... operação=... fase=...` (`SEVERE`, uma vez por tentativa, então no máximo uma por minuto por
operação) indica que o participante `nó` tem uma entrada viva de outra geração (`faseLocal=ACTIVE`, mesmo sem
bytes; normalmente transitório, numa troca de líder, e resolvido quando o líder deposto para) ou bytes da série
que não são, comprovadamente, da geração em exclusão `geração`:
`geraçãoLocal=<G'>` é uma entrada do journal de outra geração (a série viva pode ser G', se o catálogo
regrediu), e `geraçãoLocal=null` são bytes sem journal. A sonda pode pôr esses bytes em quarentena
(`quarentena=true`), pela mesma regra do prepare ("catálogo diverge do volume durável"). A exclusão continua
pendente e a chave segue bloqueada; nada é apagado. A métrica `seriesDelete.attemptFailed.GENERATION_CONFLICT`
conta as tentativas, e o gauge `seriesDelete.conflicted` mostra quantas exclusões pendentes estão em conflito
agora (no líder).

Saída do operador, só com o que já existe:

1. Decida quem tem razão: compare `geraçãoLocal`, o `updatedAtEpochMs` do placement (`find`) e o histórico
   da chave na aplicação.
2. Com o nó `nó` **parado**, mova o objeto da série (`series/<chave>.ngrr`) para fora do volume, como cópia
   de segurança, e religue o nó. A próxima tentativa (no máximo 1 min) vê o participante ausente e conclui.
3. **Obrigatório quando o alarme trouxe `quarentena=true`**, mesmo que os bytes vão ser descartados: depois da
   conclusão, devolva o objeto ao volume e rode `ngrrd-admin reconcile <nó> --series <chave> --adopt` (cria um
   placement novo com o nó como dono e reaproveita os bytes) ou `--purge-orphans` (descarta os bytes). Sem isso,
   o journal do nó fica com a chave em quarentena sem objeto, e um `OPEN` de geração nova com esse nó como dono
   responde `QUARANTINED` para sempre; o `reconcile` só enxerga a chave com o objeto no volume. Com
   `quarentena=false` o passo é opcional: serve só para reaproveitar os bytes. Se eles eram da geração
   excluída (journal perdido), descarte a cópia.
4. **Nunca** edite o `series-lifecycle.wal`.

**Conflito persistente sem bytes (`faseLocal=ACTIVE`, `quarentena=false`).** O sintoma é o
`NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT` repetido, minuto a minuto, depois de qualquer troca de líder ter
terminado, com o objeto ausente no nó. A causa exige perda de escrita do catálogo: o nó abriu uma geração nova G'
(entrada `ACTIVE` no journal) e a gravação dela no catálogo se perdeu, de modo que o catálogo voltou a mostrar a
reserva confirmada de G. O procedimento acima não se aplica, porque não há objeto para tirar nem devolver. A
saída virá com um comando administrativo de follow-up; até lá, a série fica com a exclusão presa e a chave
bloqueada, **sem perda de dados**: nada é apagado e nenhum placement é removido.

A marca inicial de séries sem journal usa `lastUpdate` validado do `.ngrr`, incluindo CRC;
só séries válidas vazias usam o relógio atual. Metadado ilegível bloqueia a exclusão.
Recepções posteriores usam limites superiores arredondados para o próximo intervalo de uma
hora: um fsync por `WRITE_BATCH` que avance qualquer marca, nenhum no intervalo já coberto.
Configure igualmente nos storages com `-Dngrrd.series.receiptIntervalMillis=3600000`.
A migração transporta essa marca. O arredondamento pode atrasar a elegibilidade em até um intervalo.

Handles e buffers carregam a geração. A geração removida retorna `SERIES_DELETED`,
invalida o handle no cache do cliente e falha as barreiras das escritas antigas. A aplicação
remove também seu próprio cache e executa um novo `open(..., createIfMissing=true)`.
Quarentena retorna `QUARANTINED`: registre a causa, alerte na tela Sistema com o comando
`ngrrd-admin reconcile <nó> --adopt` e suspenda tentativas de recriação até a recuperação.
As definições YAML e descritores de geometria são compartilhados e permanecem intactos;
o único objeto físico por série é o `.ngrr`. O alocador recupera bytes usados, sem reduzir os shards.

`ngrrd-admin metrics <nó>` inclui `seriesDeleted`, `seriesDelete.<motivo>` (**obsoleto** desde a
8.15.0, ver abaixo), `receiptFsyncs`, `quarantinedSeries` e `quarantinedBytes`. Na 8.15.0, as
chaves `seriesDelete.*` ganham a leitura por resultado final e causa (seção 10): o contador sem prefixo
conta **tentativas**, inclusive as da recuperação, e infla numa exclusão presa. O dono registra
`NGRRD_SERIES_DELETED série=... dono=...`; quarentena registra `NGRRD_SERIES_QUARANTINED`.
Consulte o [runbook de purga e recuperação](ngrrd-cluster-purga.md) antes de habilitar a purga.

### 6.6. Gate de criação e `PLACEMENT_UNAVAILABLE` (8.10.0)

Antes de posicionar uma série **nova**, o líder consulta (`ngrrd.series.inspect`) todos os
storages registrados que anunciam `series.delete`, para não criar uma geração nova por cima de
dados em quarentena ou de uma remoção em curso. Séries já posicionadas e a adoção explícita
(`reconcile --adopt`) não passam pelo gate.

- Participante fora da lista de nós alcançáveis do líder é considerado indisponível na hora,
  sem RPC. Os alcançáveis são inspecionados em paralelo, cada um com o prazo
  `ngrrd.placement.inspectTimeout` (padrão 2 s). Timeout ou falha de transporte também contam
  como indisponibilidade. O prazo efetivo é o menor entre esse valor e o `requestTimeout`;
  mantenha-o bem abaixo do timeout de `PLACE` dos clientes.
- Precedência do resultado: `QUARANTINED` > remoção em curso (`MIGRATING`, retentado pelo
  cliente) > `PLACEMENT_UNAVAILABLE`.
- As inspeções rodam **fora** do lock de stripe do placement e do lock de admissão. Ao voltar,
  o líder revalida liderança, ausência de placement e janela de carência antes de gravar. Um
  storage lento não bloqueia mais a criação de outras séries.
- `PLACEMENT_UNAVAILABLE` chega ao cliente como `NgrrdClusterException` com
  `ErrorCode.PLACEMENT_UNAVAILABLE` e `unavailableNodeIds()` com os nós que não responderam.
  O cliente **não** retenta: a falha é transitória por série e a aplicação decide o backoff.
  O líder registra `NGRRD_PLACEMENT_UNAVAILABLE` com taxa limitada.

**Compatibilidade.** O `PlaceRequest` 8.10.0 anuncia `acceptsPlacementUnavailable`. Para clientes
anteriores, o líder mantém o erro de aplicação legado (`REMOTE_ERROR`, mensagem contendo
`ngrrd.series.inspect`), agora sem esperar o nó pendurado. Clientes 8.10.0 tratam status
desconhecido como `REMOTE_ERROR`. A ordem de deploy continua: storages primeiro.

**Operação.** Um storage desligado ou drenado que não passou por `ngrrd-admin forget` continua
participante do gate e bloqueia a criação de **qualquer** série nova até voltar. Restaure o nó
ou conclua sua retirada operacional.

### 6.7. Checkpoint local (8.14.0)

**Fim do comboio do `FLUSH`/`CHECKPOINT` remoto.** Até a 8.13.0, o `StorageRequestHandler` segurava
o stripe de operação da série (um de 256) e o lock da série durante todo o checkpoint: a fila FIFO
da série no `ngrrd-writer-pool` mais o `fsync` (em `FSYNC`). Um `WRITE_BATCH` pega o stripe de
cada série do lote, até 256, e por isso esperava o checkpoint de qualquer série que caísse num
desses stripes. Com o flush periódico remoto do coordinator, ~2 mil `FLUSH`/s por nó, a ida e volta
de um `WRITE_BATCH` chegava a ~70 ms com `handle.write` em microssegundos.

Desde a 8.14.0, sob o stripe e o lock da série ficam só o gate de lifecycle, a checagem de dono,
a autocura (`reopenIfKnown`) e o **enfileiramento** do checkpoint
(`NgrrdHandle.checkpointAsync()`, que devolve uma `CompletableFuture`). Os dois locks são soltos e
só então a resposta espera a future. A autocura não sai do stripe, porque corre contra o delete
(`closeForDeletion`) e contra o `MIGRATE_COMMIT` (`discard` + `atomicReplaceReserved`), que seguram
o mesmo stripe. Como a fila do writer é FIFO, um `close`/`closeForDeletion` posterior é processado
depois do checkpoint já enfileirado. `checkpointLatency` passa a medir de ponta a ponta, com a
espera. `READ`, `READ_PRESET`, `OPEN`, `CLOSE` e `WRITE_BATCH` não mudam. Os stripes de operação
agora carregam o próprio `ReentrantLock` (`CoordinationLocks.newStripe()`): adquiri-los não passa
mais pelo monitor global do `CoordinationLocks`.

**Checkpoint local (`ngrrd.checkpoint`, opt-in).** Com `enabled: true`, o nó faz o checkpoint das
séries sujas por conta própria e o flush periódico remoto do coordinator fica dispensável (ver a
[operação](ngrrd-cluster-operacao.md#checkpoint-local-e-fim-do-comboio-do-flush-8140)).

- **Série suja:** cada entrada do `SeriesHandleRegistry` conta as escritas admitidas (`writeSeq`,
  sob o lock da série) e guarda a maior `writeSeq` já coberta por um checkpoint bem-sucedido
  (`checkpointedSeq`). Todo checkpoint, seja local, remoto, de close ou de migração, captura a seq no
  enfileiramento e só a grava no sucesso. Um checkpoint que falha deixa a série suja.
- **Ciclo:** um executor de thread única (`ngrrd-local-checkpoint`) roda com
  `scheduleWithFixedDelay(interval)`: o próximo ciclo começa `interval` depois do fim do anterior e
  nunca se sobrepõe a ele. O ciclo tira um instantâneo das séries candidatas e espalha os disparos por
  `spreadFraction` do intervalo (`ngrrd.checkpoint.spreadFraction`, padrão `0.8`, em `(0, 1]`), com
  cadência por prazo: o disparo `i` de `n` sai em `início + i × spreadFraction × interval / n`. Um valor
  menor espalha menos e deixa mais folga no fim do intervalo.
- **Índice incremental de sujas (8.15.0).** Com o checkpoint local ligado, o registry mantém um índice
  de séries que é um **superconjunto** das sujas, atualizado na escrita e podado sob o lock da entrada,
  no ciclo e nos fechamentos. O ciclo e as métricas leem o índice em vez de varrer todas as entradas do
  registry a cada ciclo e a cada tick de status. Com o checkpoint local desligado, não há índice e
  `dirtySeries` continua calculado por varredura.
- **Por série:** `tryLock` do lock da série, sem renovar o TTL de ociosidade (`handleIdleTtl`). Série
  ocupada fica para o próximo ciclo (`skippedBusy`). Série congelada por migração, fechada ou ausente
  é pulada. O checkpoint é enfileirado sob o lock, que é solto na hora. Um semáforo de `maxInFlight`
  limita os checkpoints em voo: a vaga é pega antes do enfileiramento, fora de qualquer lock, e
  devolvida quando a future conclui.
- **Falhas:** contadas em `failures` e logadas em `WARNING` no máximo uma vez por minuto (as demais
  em `FINE`). Ciclo mais longo que `interval`: `WARNING` `NGRRD_LOCAL_CHECKPOINT_OVERRUN` com a
  duração e o número de séries, contado em `overruns`.
- **Encerramento:** `NgrrdStorageNode.close()` para o checkpoint local antes dos handlers e do
  `registry.close()`. O close acorda na hora a cadência de um ciclo em curso, que abandona o restante,
  e espera até 5 s o executor e até 5 s os checkpoints em voo. Depois disso, eles
  são abandonados sem risco, porque o `registry.close()` faz checkpoint e close de cada handle atrás
  deles na mesma fila.
- **Métricas:** em `NodeMetricsSnapshot.lifecycleMetrics`, impressas pelo `ngrrd-admin metrics`:
  `localCheckpoint.enabled` (0/1), `.dirtySeries`, `.cycles`, `.lastCycleMs`, `.lastCycleSeries`,
  `.checkpointed`, `.skippedBusy`, `.failures` e `.overruns`. Com a opção desligada saem `enabled=0`,
  contadores zerados e `dirtySeries` calculado. A linha `NGRRD_NODE_STATUS` ganha no fim `lcEnabled`,
  `lcDirty`, `lcCycles`, `lcLastCycleMs`, `lcLastCycleSeries`, `lcCheckpointed`, `lcSkippedBusy`,
  `lcFailures` e `lcOverruns`. **Semântica desde a 8.15.0** (com o checkpoint local ligado):
  `.dirtySeries` é o tamanho do índice, um **limite superior atrasado em um ciclo** (uma série limpa só sai
  do índice na poda seguinte); `.lastCycleSeries` conta as **candidatas** do último ciclo (sujas e limpas
  ainda no índice), e `.lastCycleStarted` conta os checkpoints de fato enfileirados nele. Desligado,
  `dirtySeries` é exato e `lastCycleSeries` fica como antes.

**Pool dedicado de force (`ngrrd.checkpoint.threads`, 8.15.0).** Por padrão (`threads: 0`), o
`msync`/`fdatasync` de cada checkpoint roda dentro da fila FIFO do writer da série, e um disco com
`fsync` lento segura a fila daquela série e o `ngrrd-writer-pool`. Com `threads` > 0, o nó cria um pool
fixo `ngrrd-checkpoint-force-N` (threads daemon, fila sem limite; a entrada já é limitada por
`maxInFlight` e pela concorrência de RPC) e o **force** do checkpoint (local, `CHECKPOINT`/`FLUSH` remoto
e migração) sai do writer e roda nesse pool, no desenho de duas fases do
[blob volume §10.0](ngrrd-blob-volume.md): a fase A (materializar o CDP) continua na fila da série, e só a
fase B (o force) é destacada. Vale também com `ngrrd.checkpoint.enabled: false`. O pool só entra em
ação com o volume em `SHARDED_BLOB`; o padrão `0` preserva o comportamento da 8.14. Ele é encerrado
depois do `registry.close()`, que espera os forces em voo de cada writer; passados 5 s, o nó registra
`NGRRD_CHECKPOINT_FORCE_POOL ... dropped=N` e interrompe o que sobrou.

Métricas do pool e da fila (`lifecycleMetrics`; medem **só o checkpoint local**):
`localCheckpoint.queueWaitMsP99` e `.queueWaitMsMax` (do enfileiramento até o início do force: fila FIFO,
fila do pool de writers, fase A e fila do pool de force), `localCheckpoint.forceMsP99` e `.forceMsMax`
(duração do force) e `localCheckpoint.coalesced` (checkpoints sem amostra nova, que não fizeram force). Os
valores estão em **milissegundos truncados**: um p99 abaixo de 1 ms aparece como `0`. Os `*Max` são o
**máximo recente** (60 a 120 s, não o máximo desde a subida). A linha `NGRRD_NODE_STATUS` traz `lcQwP99=` e
`lcForceP99=`.

![Checkpoint com force destacado](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/checkpoint_force_detached.puml)

**Falha de checkpoint no close.** Ao fechar um handle (`CLOSE` remoto, ociosidade, LRU, shutdown do
nó), o registry faz checkpoint e close. Uma falha desse checkpoint final só é logada
(`closeQuietly`, `WARNING`): o cliente que pediu o `CLOSE` recebe `OK` e não fica sabendo da falha.
Quem precisa de confirmação de durabilidade deve pedir `CHECKPOINT` antes do `CLOSE`.

## 7. Placement (`LeastLoadedPlacementPolicy`)

Ordem total e determinística — o resultado nunca depende da ordem de iteração do catálogo local:

1. **Candidatos:** `state == ACTIVE`, membro alcançável do `ClusterCoordinator`, e (quando a
   capacidade é conhecida) `fillRatio < 0.95`, incluindo a projeção dos bytes da nova geometria e das entradas pendentes.
   **Exceção de frescor:** se o filtro de "status não velho" (`isFresh`, dentro de
   `nodeStatusStaleAfter`) eliminar **todos** os candidatos ACTIVE+alcançáveis de uma vez — sintoma
   típico de handoff de liderança recente, não de queda real — o filtro é ignorado para aquele
   ciclo; do contrário um handoff concentraria 100% das séries novas no primeiro nó a reportar ao
   novo líder.
2. **Cota e regras (issue #167, item 3):** depois da guarda de capacidade, `DestinationEligibility`
   descarta o candidato cuja cota dura não comporta mais uma série —
   `quota_series(<seriesCount + pendentes + 1>/<maxSeries>)` ou
   `quota_bytes(<usados + max(reservados, pendentes) + pedidos>/<maxBytes>)` — e depois o que a
   primeira regra casada pela série (`seriesKey` + `definitionName` vindos do `PlaceRequest`) não
   admite: `rule_pinned_elsewhere(<regra>)` ou `rule_excluded(<regra>)`. Uma série cujo
   `definitionName` é desconhecido (placement legado, cliente anterior a este campo) só casa regras
   sem o critério `definition`. Um `pin` **nunca transborda**: sem nó fixado elegível a decisão é
   vazia mesmo havendo outros nós livres. Quando este filtro esvazia um conjunto que tinha
   candidatos, o líder loga `NGRRD_PLACEMENT_NO_CANDIDATE series=<chave> excluded=<id>(<motivo>),…`.
   A ordem completa de elegibilidade é: `ACTIVE` → alcançável → capacidade (95 %) → cota → regras →
   frescor → dono preferido.
3. Se `preferredOwnerNodeId` (adoção administrativa, ou reafirmação de um dono já existente)
   sobreviver aos filtros acima, ele vence direto, sem passar pelo desempate — e **ignora cota e
   regras** (log `FINE`): a série já existe naquele volume; o rebalance corrige depois (fase 0).
4. Caso contrário, desempate em ordem: **(a)** menor carga efetiva dividida pelo peso (`COUNT` usa peso 1). A carga efetiva soma `seriesCount` reportado +
   placements feitos pelo líder desde o último reporte daquele nó (`pendingSeriesByNode` — sem
   isso, uma rajada de séries novas cairia inteira no mesmo nó até o próximo status); **(b)** menor
   `fillRatio` (capacidade desconhecida conta como `0.0`); **(c)** menor `nodeId` — sempre decide,
   garantindo uma ordem total mesmo com tudo empatado.

Sem candidato algum, o líder responde `NO_STORAGE_NODE_AVAILABLE`. `PlacementPolicy` é uma
interface — trocável em teste.

## 8. Rebalanceamento e migração

Procedimentos e exemplos numéricos estão no [guia de operação](ngrrd-cluster-operacao.md).
O rebalanceamento acontece online, com espera temporária para operações da série em migração.
A entrada de um nó não obriga a mover séries: a diferença de contagens precisa superar o
limite configurado. Por exemplo, `20 / 20 / 0` não gera migração com os defaults.

`Rebalancer` roda no líder a cada `rebalanceInterval` (default 60 s; também disparado por
`MembershipListener`, com debounce de 5 s, e por `ngrrd.admin.rebalance`). O intervalo periódico
conta a partir do término do ciclo anterior. O planejamento (`RebalancePlanner`) é puro,
determinístico e ordena por chave antes de decidir, para nunca depender de ordem de iteração:

1. Nós `DRAINING`: todas as séries entram na fila de saída para o nó `ACTIVE` alcançável de menor
   carga corrente (recalculada a cada movimento). Sem destino disponível, nenhum movimento de
   drenagem é planejado neste ciclo.
2. Nós `ACTIVE`, em `COUNT`: enquanto `max − min > max(rebalanceMinDelta, rebalanceTolerance × média)`, move a
   série de menor chave do nó mais carregado para o menos carregado.
3. Respeita `maxConcurrentMigrations` (default 2, no cluster inteiro) e `maxMovesPerCycle`
   (default 50, por ciclo).

Em `CAPACITY` e `WEIGHT`, placement e rebalance compartilham pesos e metas proporcionais.
Drenagem e rebalance só movem séries com geometria confirmada para destinos que comportem os
bytes reais, incluindo reservas; saídas ainda pendentes não liberam orçamento.
Veja [configuração e atualização coordenada](ngrrd-cluster-operacao.md#capacidade-e-distribuição-ponderada-issue-167-itens-1-e-2).

**Cota dura e regras de placement no rebalance (issue #167, item 3).** Cota e regras gateiam só
**destinos**; um nó que já está acima da própria cota (adoção, dono preferido, cota reduzida) é
tratado como **fonte**: em `COUNT` uma fonte com `carga > maxSeries` sempre cede, sem esperar o
limiar de `minDelta`/`tolerance`. No planejador (`CapacityAwarePlanner`):

- **Fase 0**, antes da drenagem: toda série cujo dono `ACTIVE` as regras não admitem vai para o
  primeiro destino elegível que caiba, mesmo com o cluster equilibrado (limitada por
  `maxMovesPerCycle`) — é o que corrige uma adoção, um dono preferido ou uma regra nova.
- Um nó com `carga >= maxSeries` sai da lista de destinos; um destino cuja cota de bytes não
  comporta `usados + entrando + bytes da série` não recebe; um destino que a regra da série exclui
  é pulado tanto na drenagem quanto no balanceamento.
- Em `CAPACITY`/`WEIGHT` os alvos são calculados por *water-filling*: o alvo de um nó é limitado à
  sua `maxSeries` e o excedente é redistribuído por peso entre os nós sem teto, até nenhum estourar
  (determinístico, ids ordenados).
- `Rebalancer.excludedDestinations` (devolvido por `ngrrd.admin.rebalance`) passa a listar também
  os motivos de nó `quota_series(<n>/<max>)`/`quota_bytes(<n>/<max>)`, além dos de réplica
  atrasada; `MigrationCoordinator` recheca cota e regra do destino quando a migração vai começar
  (`SKIPPED` com `destino <dst> inelegível: <motivo>`), e o **próprio destino** recusa
  `MIGRATE_PREPARE` com `MigrateStatus.QUOTA_EXCEEDED` quando `entradas do volume + alvos de
  migração abertos >= maxSeries` ou `usados + reservados + totalBytes > maxBytes` da configuração
  local — a origem falha e o líder aborta.

**Destino excluído por réplica do catálogo atrasada (issue #177).** `CatalogLagGate` retira da
lista de destinos elegíveis, em qualquer modo de distribuição, um nó cuja `CatalogReplicaStatus`
publicada (seção 3) tenha lag acima de `ngrrd.rebalance.maxDestinationCatalogLag` (default 1000),
lag desconhecido, sincronização por snapshot em curso ou bootstrap do relay pendente — um destino
nessas condições responde pela réplica durante o corte de dono e alimenta o pingue-pongue de
`WRONG_OWNER` descrito na seção 4. A exclusão vale só para **destino**: o nó continua podendo ser
origem e continua contado no cálculo da distribuição alvo. `-1` desliga a porta; `0` exige a
réplica em dia; um nó sem o campo (rolling upgrade a partir da 8.6.0) é elegível. O líder nunca é
excluído (a réplica dele é a fonte). A condição é reconferida quando cada migração vai começar de
fato (`MigrationCoordinator`) — se o destino deixou de ser elegível nesse meio-tempo, o movimento
é `SKIPPED`; migrações já em andamento retomadas por um novo líder (`resumeInFlight()`) não passam
por essa checagem. `NGRRD_REBALANCE_DEST_EXCLUDED` sai em `INFO` só quando o conjunto de exclusões
muda de um ciclo para o outro (evita repetir a mesma linha a cada ciclo).

`MigrationCoordinator` executa cada movimento como máquina de estados idempotente por
`migrationId` (UUID):

```
ACTIVE(src) --[migrate()]--> catálogo := MIGRATING(owner=src, target=dst)
    --> src: migrate.start           (src faz quiesce: checkpoint + close + marca MIGRATING local)
    --> src -> dst: migrate.prepare  (dst verifica capacidade e reserva os bytes reais)
    --> src -> dst: migrate.chunk*   (256 KiB por chunk default; src lê BlobStorage.get, envia N chunks)
    --> src -> dst: migrate.commit   (dst valida SHA-256, ativa a cópia)
    --> catálogo := ACTIVE(owner=dst)
    --> src: migrate.finish          (src apaga a cópia local)
```

- **Falha antes do `COMMITTED`:** o líder grava primeiro a reversão do catálogo para `ACTIVE(src)`
  (só se o placement forte ainda for `MIGRATING` com o mesmo `migrationId`) e só **depois**, se essa
  gravação tiver sucesso, envia `abort` a origem e destino — a origem reabre normalmente. Se a
  gravação não puder ser confirmada (pré-condição não satisfeita, ou liderança perdida), nenhum
  `abort` é enviado; o próximo líder resolve via `resumeInFlight()`.
- **`COMMITTED` confirmado mas o líder cai antes de flipar o catálogo:** o **novo** líder, ao
  assumir, varre sua cópia local do catálogo em busca de placements `MIGRATING`
  (`resumeInFlight()`, até 20 tentativas com backoff de 500 ms — cobre a janela em que a réplica
  local do catálogo do nó recém-eleito ainda não convergiu o `MIGRATING` gravado pelo líder
  anterior) e consulta `migrate.status` no destino: `COMMITTED` → flipa para `ACTIVE(dst)` e manda
  `finish` à origem (20 tentativas, 500 ms de backoff); qualquer outro status → aborta e devolve
  a série à origem.
- **Reversão sempre antes de notificar os nós.** Tanto o flip para `ACTIVE(dst)` quanto a reversão
  para `ACTIVE(src)` **revalidam, a cada tentativa de escrita**, que o placement forte ainda é
  `MIGRATING` com o **mesmo** `migrationId` antes de gravar — sem essa revalidação, um `abort()`
  que perde uma corrida contra outro líder (num dual-leader transitório) podia mandar
  `MIGRATE_ABORT` ao destino depois que ele **já tinha sido** commitado de verdade por outra via,
  apagando a única cópia real e revertendo o catálogo para uma origem já vazia — o próximo `open`
  recriava a série do zero. Esse foi um bloqueador de perda de dados encontrado e corrigido durante
  o M3; a notificação aos nós só é enviada **depois** que a escrita decisiva no catálogo é
  confirmada, nunca antes.
- **`finish` perdido:** a cópia órfã na origem é apagada pelo `LocalReconciler` dela, seguindo as
  salvaguardas da seção 6.4.
- **Origem depois do `finish`:** a origem marca a série como esquecida (`forget`: solta o handle,
  descarta a definição em cache) e apaga a cópia local. Enquanto a réplica local do catálogo dela
  ainda disser `ACTIVE(src)`, a marca faz toda requisição da série ser decidida pelo líder; quando
  a réplica mostra o novo dono, a marca é descartada (na própria requisição ou no ciclo seguinte do
  `LocalReconciler`). A marca é só em memória: se a origem **reiniciar** logo após o `finish` com a
  réplica ainda atrasada, um `open` com criação encontra `ACTIVE(src)` e nenhum objeto no volume — e
  aí o storage confirma o dono no líder antes de criar, respondendo `WRONG_OWNER(dst)` em vez de
  recriar a série vazia na origem (issue #174). Custo em
  [operação](ngrrd-cluster-operacao.md#confirmação-do-dono-antes-de-criar-issue-174).
- **Cliente durante `MIGRATING`:** vê o status por poucos segundos (série típica ≈ 1,6 MiB em rede
  local) e retenta com backoff — ver seção 5.

## 9. Drenagem e manutenção

- `NgrrdClusterAdminCli --seed host:port drain <nodeId>` (seção 11): o líder marca o nó `DRAINING`
  (idempotente); a `LeastLoadedPlacementPolicy` para de escolhê-lo para séries novas; o próximo ciclo do
  `Rebalancer` (disparado imediatamente pelo próprio comando) começa a esvaziá-lo. Ao atingir
  `seriesCount == 0` **e** nenhuma migração em curso como origem, o `Rebalancer` promove o nó a
  `DRAINED` (nunca antes disso, mesmo que o status pareça vazio momentaneamente). Aí sim o
  operador pode parar o processo.
- **Drenagem sob cota e regras (issue #167, item 3):** uma série presa por `pin` (nenhum nó fixado
  `ACTIVE`, alcançável, com cota e capacidade) ou sem destino admitido pela sua regra **não sai**
  do nó — o drain fica pendente, o nó permanece `DRAINING` (nunca é promovido a `DRAINED` com séries)
  e o líder loga `NGRRD_DRAIN_PENDING reason=no_admissible_destination_or_confirmed_geometry_or_quota_or_rules
  rulesSkipped=<n>` (`n` = séries sem destino por causa das regras). Cabe ao operador ampliar o
  `pin`/cota (reinício coordenado) ou reativar o nó.
- `activate <nodeId>`: reverte para `ACTIVE`, idempotente; o nó volta a ser candidato no próximo
  ciclo de placement/rebalanceamento.
- `status`: líder, nós (estado, alcançável, séries, bytes, fill%), migrações em curso.
  `metrics <nodeId>`: `NodeMetricsSnapshot` completo daquele nó.
- **Movimentação de nó** (novo host/porta, mesmo `nodeId`, mesmo volume): o catálogo referencia só
  `nodeId` — o NGrid propaga o novo endereço via handshake/gossip automaticamente. Nenhuma ação no
  catálogo é necessária.
- **Queda sem drenagem:** ver seção 2 — indisponibilidade das séries do nó até ele voltar, por
  desenho.
- **Substituir ou desativar um storage de vez (`forget-node <nodeId>`, 8.8.0):** o NGrid nunca
  esquece um votante por conta própria (um LEAVE só o marca inativo), então um storage substituído
  sob outro id inflava a maioria de votantes para sempre. `forget-node` vai ao líder
  (`ngrrd.admin.forget`), que recusa enquanto o nó ainda estiver alcançável ou tiver séries/migrações
  de entrada no catálogo (drene e pare o processo antes); senão propaga a ordem a todos os storages
  alcançáveis (cada um esquece o peer no transporte: `NGridNode.decommissionPeer`, tombstone de 24 h
  contra o gossip de quem ainda o lista), esquece-o localmente e remove o nó do catálogo. A CLI lista
  `esquecido em: <nó>` e, para os storages que não confirmaram (caídos no momento), devolve 1 com
  `NAO confirmado em: <nó>` — repita o comando quando voltarem. Um nó que suba de novo com o mesmo id
  é readmitido pelo próprio handshake.

## 10. Métricas

`NodeMetricsSnapshot` (por storage node, via `ngrrd.admin.metrics` de **qualquer** nó — não só o
líder): `leader` (se este nó é líder agora), `seriesCount`, `usedBytes`/`capacityBytes`,
`openHandles`, contadores de `writeBatches`/`samplesWritten`/`samplesFailed`/`checkpoints`/
`flushes`/`reads`, histogramas de latência (`writeBatchLatency`, `checkpointLatency`,
`readLatency`), `errorsByStatus` (por `SeriesStatus`), `blobStats` (resumo de
`BlobVolumeStats`), `migrationsIn`/`migrationsOut` e, desde o M4, `reconcileAdopted`/
`reconcileOrphansDeleted`/`reconcileUnplaced`/`reconcileMissing`/`reconcileLastDurationMs`
e, desde a 8.6.0, `leaderConfirmations`/`leaderConfirmationLatency` (leituras fortes no líder para
confirmar o dono de uma série sem objeto no volume antes de criá-la ou de responder `NOT_FOUND`) e,
desde a 8.7.0, `redirectConfirmations`/`redirectOverrides`/`redirectConfirmationFailures`/
`redirectCacheHits` — confirmações no líder de um redirecionamento (`WRONG_OWNER`/`MIGRATING`)
derivado da réplica local do catálogo (issue #177): `redirectConfirmations` conta as séries
confirmadas numa consulta ao líder, `redirectOverrides` quantas vezes o líder divergiu da réplica
local, `redirectConfirmationFailures` quantas vezes a resposta caiu para a réplica local por falha
ou indisponibilidade do líder, e `redirectCacheHits` quantas foram respondidas por uma confirmação
recente em cache (TTL de 5 s) sem nova consulta. Desde a 8.14.0, `checkpointLatency` mede o
checkpoint remoto de ponta a ponta, incluindo a espera pelo writer, e `lifecycleMetrics` traz as
chaves `localCheckpoint.*` (seção 6.7).

**Novas na 8.15.0 (nó).**

- `blobStats` (`BlobVolumeSummary`): `declaredCapacityBytes`, `reservedBytes` e
  `fillOfDeclaredCapacity` (`(live + reservado) / declarada`, a conta da recusa a 95%; pode passar de
  1,0; `0` = capacidade declarada desconhecida, inclusive de um nó anterior à 8.15.0). O
  `maxFillRatio` continua existindo, mas **não serve para alerta** (dente de serra, ver
  [blob volume §11](ngrrd-blob-volume.md)).
- `LatencySnapshot.recentMaxMicros` em todos os histogramas: o máximo dos últimos 60 a 120 s (o
  `maxMicros` segue sendo o máximo desde a subida). Um nó anterior à 8.15.0 devolve `0`.
- `lifecycleMetrics`:
  - `volume.shardGrows`, `volume.shardGrowMsTotal`, `.shardGrowMsMax` e `.shardGrowMsLast`: crescimentos
    de shard e quanto tempo cada um bloqueou o volume (ms truncados);
  - `localCheckpoint.queueWaitMsP99`/`.queueWaitMsMax`/`.forceMsP99`/`.forceMsMax`/`.coalesced`/
    `.lastCycleStarted` (seção 6.7);
  - `handles.idleTtlExtended`, `handles.idleClosed`, `handles.evicted`, `handles.selfHealed` e
    `handles.writerAbandoned` e `handles.abandonedCheckpointRejected` (`CHECKPOINT`/`FLUSH` remotos
    recusados por serem os primeiros depois de um abandono) (seção 6.3);
  - `notOpen.restart`, `.clientClosed`, `.migrated`, `.reopenFailed` e `.frozen` (seção 6.3);
  - `seriesDelete.requests.<STATUS>` (resposta a cada pedido de **cliente**, uma por chave),
    `seriesDelete.completed` (exclusões concluídas, uma por operação), `seriesDelete.cancelled` (reservas
    canceladas), `seriesDelete.attemptFailed.{NO_LEADER,TIMEOUT,PARTICIPANT,STALE,GENERATION_CONFLICT,OTHER}`
    (tentativas que falharam, por causa; `GENERATION_CONFLICT` desde a 8.16.0), `seriesDelete.recoveryAttempts`
    (chamadas vindas da recuperação), `seriesDelete.pending` (gauge: exclusões pendentes no último ciclo de
    recuperação) e, desde a 8.16.0, `seriesDelete.participantSkipped` (participantes pulados por não terem a
    geração em exclusão) e `seriesDelete.conflicted` (gauge: exclusões pendentes em conflito de geração)
    (seção 6.5).
- **Obsoletas:** as chaves `seriesDelete.<STATUS>` sem prefixo (contam **tentativas**, inclusive as da
  recuperação a cada ciclo, então uma exclusão presa as infla) continuam preenchidas na 8.15.x e saem na
  **9.0**; use `seriesDelete.requests.*`, `completed` e `attemptFailed.*`.
- **Semântica alterada:** com o checkpoint local ligado, `localCheckpoint.dirtySeries` é um limite
  superior atrasado em um ciclo, e `lastCycleSeries` conta candidatas (seção 6.7).

**Novas na 8.15.0 (cliente, `ClientMetricsSnapshot`).** `rpcLatencyByCommand` (latência por comando,
cada uma com `recentMaxMicros`; comandos além de 64 entradas vão para `"other"`), `routes` (rotas de escrita
no buffer agora; uma por série com handle gravável aberto ou com escrita sem desfecho), `routesRemoved`
(rotas removidas por ficarem sem handle e ociosas) e `internedDefinitions` (definições YAML internadas
pelo cliente agora; teto fixo de 4.096). O `rpcLatency` agregado é **obsoleto**
(`@Deprecated(since = "8.15.0")`), continua preenchido na 8.15.x e sai na **9.0**.

`ClientMetricsSnapshot` (no cliente): `samplesEnqueued`/`samplesSent`/`samplesFailed`,
`batchesSent`, `retriesByStatus`, `bufferedSamples` por nó de destino, `openHandles`,
`rpcLatency` (agregada, não quebrada por comando; **obsoleta** desde a 8.15.0, ver abaixo), `placeCount` e, desde a 8.7.0, `ownerLookups`
(consultas ao líder feitas pelo `WriteDispatcher` para desempatar uma dica de dono contraditória) e
`redirectCycles` (dicas de `WRONG_OWNER` classificadas como contraditórias — apontam para o próprio
nó, para um nó já visitado no episódio, divergem do dono confirmado, ou excedem 4 saltos).

Integração opcional via `NgrrdClusterMetricsListener` (storage node e cliente); log periódico
`NGRRD_NODE_STATUS` (a 8.15.0 acrescenta `fillDeclared=`, `lcQwP99=` e `lcForceP99=`; marker de log do projeto — base para futuros Docker ITs; inclui
`leaderConfirmations`/`leaderConfirmationP99us`, as confirmações de dono no líder antes de criar
uma série ou responder `NOT_FOUND`, `catalogLag=` — forma curta do lag da réplica local do
catálogo, seção 3 — e `redirectConfirmations`/`redirectOverrides`/`redirectConfirmationFailures`/
`redirectCacheHits` e, desde a 8.14.0, os campos `lc*` do checkpoint local, seção 6.7), `NGRRD_REBALANCE`/
`NGRRD_REBALANCE_MOVE` a cada ciclo de rebalanceamento, `NGRRD_REBALANCE_DEST_EXCLUDED` quando o
conjunto de destinos excluídos por lag do catálogo muda de um ciclo para o outro (issue #177),
`NGRRD_NODE_DRAINED` quando o `Rebalancer`
promove um nó a `DRAINED`, `NGRRD_RECONCILE`/`NGRRD_RECONCILE_ORPHAN_DELETED`/`RECONCILE_UNPLACED`
a cada ciclo do reconciliador (com `forgottenPruned`, marcas de série esquecida descartadas no
ciclo), `NGRRD_OWNER_REDIRECT_OVERRIDE` (nível `FINE`, por série, quando o líder diverge da réplica
local ao confirmar um redirecionamento), e `NGRRD_STORAGE_NODE_STARTED` (processo pronto, emitido por
`NgrrdStorageNodeMain`). Marcadores novos da 8.15.0:

- `NGRRD_VOLUME_FILL nodeId=... level=... previous=... fill=... declaredCapacityBytes=... reservedBytes=...`,
  emitido **só na mudança de faixa** do `fillOfDeclaredCapacity`: `WARNING` ao subir para
  `level=WARN` (>= 0,80), `CRITICAL` (>= 0,90) ou `REFUSING` (>= 0,95), e `INFO` com `level=NORMAL` na
  volta. Histerese de 1 ponto percentual na descida. Capacidade declarada `0` (desconhecida) não muda
  a faixa. Os limiares não são configuráveis;
- `NGRRD_DELETE_PENDING count=... oldestOperationId=...` (`WARNING`, no máximo uma vez por minuto):
  exclusão pendente por mais de 5 ciclos de recuperação seguidos (seção 6.5);
- (8.16.0) `NGRRD_DELETE_PARTICIPANT_ABSENT série=... nó=... geração=... geraçãoLocal=...` (`WARNING`):
  participante pulado numa exclusão confirmada por não ter a geração em exclusão (seção 6.5);
- (8.16.0) `NGRRD_DELETE_STUCK motivo=GENERATION_CONFLICT série=... nó=...` (`SEVERE`): exclusão parada
  por bytes de outra geração num participante (seção 6.5, "Exclusão em conflito");
- (8.16.0) `NGRRD_MIGRATE_COMMIT_KEPT série=... migrationId=... causa=...` (`WARNING`): o commit-in de uma migração
  falhou no destino depois da troca do objeto, e não é certo que o registro não ficou durável (journal em falha, ou
  a entrada já prova a migração). A imagem recebida fica e o journal decide no restart. Quando é certo que o registro
  não ficou durável, a imagem anterior volta (`NGRRD_MIGRATE_COMMIT_RESTORED`, ou
  `NGRRD_MIGRATE_COMMIT_RESTORE_FAILED` se a restauração também falhar);
- (8.16.0) `NGRRD_CUSTODY_COPY_RETAINED série=... nó=... dono=... tag=... cededTo=... motivo=...` (`WARNING`, na
  entrada): o reconciliador local manteve uma cópia com marca "cedida" porque o dono forte não provou a entrega
  (não é o `cededTo`, ou não tem a reivindicação da marca na geração, ou está sem o objeto). O catálogo forte pode
  regredir depois de uma troca de líder, e a cópia marcada pode ser a única atual. Gauge
  `custody.retainedMarkedCopies`;
- (8.16.0) `NGRRD_CUSTODY_COPY_RETAINED_STALE nó=... séries=... idadeMaxMs=... exemplos=[...]` (`WARNING`, no
  máximo um a cada 10 minutos por nó): cópias marcadas retidas há mais de 1 hora. Confira a cadeia da migração e
  libere a marca com `custody <nó> --release <série>` (com `--force` se o destino recebeu) **antes** de qualquer
  `reconcile --adopt`/`--purge-orphans`; sem a marca, a coleta normal das órfãs volta a valer;
- `NGRRD_WRITER_ABANDONED seriesKey=...` (`SEVERE`): writer abandonado com force preso (seção 6.3);
- `NGRRD_CHECKPOINT_FORCE_POOL ... dropped=N` (`WARNING`): forces em voo não terminaram no shutdown
  do pool (seção 6.7).

**Outros marcadores da 8.16.0** (procedimentos no [guia de operação](ngrrd-cluster-operacao.md#atualização-para-8160)):

- **Registrador de época (no líder e no nó):** `NGRRD_WRITER_EPOCH_INIT`/`_INIT_FAILED` (`etapa=cerca|accept`)/
  `_INIT_FLOOR_ONLY` (`SEVERE`: nenhum teto anterior preservado), `_CONFIG`, `_ADMITTED`, `_ADMIT_FENCED` (`acao=`
  traz a saída exata), `_MEMBER_REINCARNATED` (`acao="writer-epoch-admit X"`), `_FOREIGN`, `_LINEAGE_TIE`
  (`SEVERE`), `_FORGET_ASSUMED_UNINITIALIZED` (`WARNING`; métrica `writerEpoch.forgetAssumedUninitialized`),
  `_RESET`/`_RESET_DONE` e, sobre o `writer-epoch.state`, `_STATE_CORRUPT`/`_STATE_MIGRATED`/`_STATE_WRITE_FAILED`.
  `NGRRD_WRITER_EPOCH_ACQUIRE`/`_ACQUIRED` saem só em `FINE`. Métricas `writerEpoch.*` em `lifecycleMetrics`
  (não na linha `NGRRD_NODE_STATUS`).
- **Definição persistida e reabertura:** `NGRRD_DEFINITION_STORE_OPENED`, `NGRRD_DEFINITIONS_FULL`/`_FULL_CLEARED`
  (`definitions.full`), `NGRRD_DEFINITION_TOO_LARGE`, `NGRRD_DEFINITION_BIND_FAILED` (no máximo um a cada 10 min;
  `definitions.bindFailed.*`), `NGRRD_DEFINITION_CORRUPT`, `NGRRD_DEFINITION_READ_FAILED`,
  `NGRRD_DEFINITION_DURABILITY_UNKNOWN`, `NGRRD_DEFINITION_GC`/`_GC_FAILED`/`_GC_STOP_TIMEOUT`,
  `NGRRD_BINDING_COMMIT_FAILED`/`NGRRD_BINDING_COMMITTER_STOP_TIMEOUT` e `NGRRD_REOPEN_OWNER_UNCONFIRMED` (`FINE`:
  sem líder para confirmar o dono, a reabertura responde `NOT_OPEN`; `reopen.ownerRefused`).
- **Líder:** `NGRRD_NODES_CATCHUP_PENDING recusados= lider=` (`WARNING`, no máximo um por minuto: `drain`,
  `activate`, `maintenance` e o relatório de status dos nós recusados enquanto o líder recém-eleito ainda sincroniza
  `ngrrd.nodes`) e `NGRRD_MAINTENANCE_LOST nó= motivo=` (`WARNING`).
- **Chave de série:** `NGRRD_SERIES_KEY_SLASH série= comando=OPEN|PLACE motivo=leading|trailing|emptySegment`
  (`WARNING`, no máximo um por minuto; `seriesKey.slashEdge`): só detecção, a 9.0 vai recusar a chave.
- **Cliente:** `NGRRD_WRITER_UNFENCED nó= série= epoch= via=OPEN|WRITE_BATCH|REDIRECT requireFencing= suprimidos=`
  (`WARNING`, no máximo um por nó a cada 60 s: o dono não confirmou a cerca por escritor),
  `NGRRD_CLIENT_NODE_MAINTENANCE`/`_END` (`INFO`), e do spill `NGRRD_CLIENT_SPILL_FULL` e
  `NGRRD_CLIENT_SPILL_UNDERSIZED` (`WARNING`), `NGRRD_CLIENT_SPILL_FAILURE`, `NGRRD_CLIENT_SPILL_LOST`,
  `NGRRD_CLIENT_SPILL_RESERVE_VIOLATION` e `NGRRD_CLIENT_SPILL_ORDER_VIOLATION` (`SEVERE`; os dois últimos indicam
  defeito).

**Hold de tópico do NGrid (8.16.0).** O core segura um tópico replicado (por exemplo `map:ngrrd.catalog`) quando o
líder adotado mostra não ter nada dele e o nó tem: o nó não descarta nem ingere nada do tópico e registra
`NGRID_LEADER_MISSING_TOPIC ... action=hold`. Se o líder depois produz no tópico, as duas linhagens divergiram
(`action=hold-diverged`) e só o operador decide. Num storage node, o mesmo que o motor de alertas do core vê chega
ao operador do ngrrd por três caminhos:

- gauges em `lifecycleMetrics` (e no `NgrrdClusterMetricsListener` e no `metrics <nodeId>` da CLI), os três
  primeiros contados exatamente como o snapshot operacional e os alertas do core:
  `ngrid.topicsHeldAgainstLeader` (segurados: o líder ainda não produziu, o aceite do operador espera a
  instalação ou o bootstrap do tópico está parado), `ngrid.topicsHoldDiverged` (divergentes: alerta crítico) e `ngrid.handbackBlocked` (0/1: o nó
  preferido não pede o handback porque a líder não tem um tópico que ele tem). O hold **ambíguo** (só lotes ociosos
  com fronteira 0: o líder pode simplesmente não servir o tópico) não conta, como no core. O quarto,
  `ngrid.topicsAcceptPending`, é só deste módulo: tópicos com o aceite do operador esperando a instalação do
  snapshot (o nó não é elegível a líder até lá), já incluídos em `ngrid.topicsHeldAgainstLeader`. O quinto,
  `ngrid.topicsBootstrapPending`, também só deste módulo e também incluído nos segurados, conta os tópicos com o
  bootstrap **parado** (`BOOTSTRAP_PENDING`): armado, por qualquer motivo, há mais de 15 s e sem progresso da
  instalação nos últimos 15 s (o prazo `SYNC_STUCK_TIMEOUT_MS` do core, sem chave de configuração). Uma instalação
  rotineira que avança nunca aparece; o nó não é elegível a líder enquanto o tópico não instala;
- os mesmos valores no fim da linha `NGRRD_NODE_STATUS`: `ngridHeld=`, `ngridHoldDiverged=`,
  `ngridHandbackBlocked=`, `ngridAcceptPending=` e `ngridBootstrapPending=`;
- o comando `ngrid-accept-leader-lineage` da CLI (seção 11), que mostra o tópico no nó e resolve o hold aceitando a
  linhagem do líder. Cada execução confirmada registra no nó `NGRRD_NGRID_LINEAGE nodeId= topic= expectedLeader=
  expectedLocal= result= requestedBy= source=` (`WARNING`; `source=` é o nó de onde o pedido chegou). Um pedido
  encaminhado que chega a um nó que não é o alvo é recusado sem efeito. O aceite em si é auditado pelo core
  (`NGRID_TOPIC_LINEAGE_ACCEPTED` e, na instalação, `NGRID_TOPIC_LINEAGE_INSTALLED`, em `SEVERE`).

Os campos não entram no `StorageNodeStatus` replicado em `ngrrd.nodes` (cujo formato fica igual ao da 8.15): o
hold é um estado local e transitório de cada nó, lido no próprio nó.

## 11. CLI de administração

```
java -cp ... dev.nishisan.utils.oss.cluster.admin.NgrrdClusterAdminCli \
  --seed host:port [--client-id x] <status|metrics <nodeId>|drain <nodeId>|activate <nodeId>
  |maintenance <nodeId> [--reason "<texto>"|--off]|forget-node <nodeId> [--assume-uninitialized]
  |writer-epoch-init --expect <n1,n2,..> [--absent <x,y>]|writer-epoch-admit <nodeId> [--force]
  |writer-epoch-reset --expect <n1,n2,..>|rebalance|series-delete <seriesKey> [--last-write-before <epoch-ms>]
  |reconcile <nodeId> [--adopt|--purge-orphans] [--series <seriesKey>]|custody <nodeId> --release <seriesKey> [--force]
  |ngrid-accept-leader-lineage <nodeId> --topic <t> --expect-leader <l> --expect-local <p> [--requested-by <quem>] [--confirm]>
```

Comandos da 8.16.0, com procedimento no [guia de operação](ngrrd-cluster-operacao.md#atualização-para-8160):

- `maintenance <nodeId> [--reason "<texto>"]` / `maintenance <nodeId> --off`: marca e desmarca o nó em manutenção
  (o líder exige a capacidade `node.maintenance`). O `status` mostra `<STATE> (MAINTENANCE)`; o `state` não muda.
  `drain` num nó em manutenção é recusado até o `--off`.
- `writer-epoch-init`, `writer-epoch-admit` e `writer-epoch-reset`: formam e mudam a configuração de votantes do
  registrador de época do escritor (base de `acquireWriterEpoch`). Saída `<comando> OK: <ação> pelo líder <id>`
  com `LINHAGEM`/`MV`/`VOTANTES`; um aviso sai em `stderr` com código `0`. O `status` mostra
  `EPOCA PENDENTE DE ADMIT: <nós>` quando um membro voltou com o arquivo recriado.
- `forget-node <nodeId> --assume-uninitialized`: o mesmo `forget-node`, com a afirmação do operador de que o
  cluster **nunca** rodou `writer-epoch-init`. Sem ela, num cluster assim o líder recusa esquecer um nó parado (a
  leitura do registrador nele nunca responde) e explica as duas saídas.
- `custody <nodeId> --release <seriesKey> [--force]`: libera a marca "cedida" de uma cópia retida ou ambígua
  (código `0` só com `RELEASED`).

Entra na malha como cliente transparente (mesmo papel `client`+`leader-ineligible` de
`NgrrdClusterClient`), executa um único comando e sai — sem dependência de biblioteca de CLI,
saída tabular em texto simples. Código de saída `0` em sucesso, `1` em qualquer falha (parsing,
conexão ou erro remoto), sempre reportada em `stderr` — nunca lança para o chamador.

`status` traz, desde a issue #167 (item 3), a linha `REGRAS: <hash|-> (<n> regras)` (fingerprint e
contagem das regras do **líder**) e, depois de `RESERVED`, as colunas `QUOTA`
(`<maxSeries|->/<maxBytes|->`, `-` = sem limite) e `RULES` (8 primeiros hex do fingerprint do nó ou
`-`, com sufixo `!` quando difere do fingerprint do líder — nó reiniciado com outro YAML, ou ainda
não reiniciado após uma mudança). `rebalance` lista também os destinos excluídos por cota
(`quota_series(<n>/<max>)`/`quota_bytes(<n>/<max>)`).

`forget-node <nodeId>` (8.8.0) esquece um storage substituído ou desativado em todo o cluster
(seção 9): código `0` quando todos os storages confirmaram, `1` com a lista `NAO confirmado em:` em
`stderr` quando algum estava caído (repita nele) ou quando o líder recusou (nó ainda alcançável ou
com séries no catálogo). Desde a 8.16.0 ele passa antes pelo registrador de época: se o nó é votante, sai da
configuração por uma decisão da maioria dela; se a leitura do registrador fica sem resposta, o líder recusa e
**não** remove o nó do catálogo (`teto de época não propagado: ...`, com a saída no texto).

`status` traz, desde a 8.7.0, a coluna `CAT_LAG` — forma curta do `CatalogReplicaStatus` do nó
(seção 3): `lider`, o lag numérico, `sync` (sincronizando por snapshot), `boot` (bootstrap do relay
pendente), `?` (lag desconhecido, HWM do líder ainda não visto) ou `-` (nó anterior à 8.7.0, campo
ausente no status). `rebalance` imprime `rebalanceamento disparado: planejados=N iniciados=M`
seguido de uma linha `destino excluído: <nó> (<motivo>)` por nó excluído do ciclo pela réplica do
catálogo atrasada (issue #177; motivo é `lag desconhecido`, `sincronizando`, `bootstrap pendente`
ou `lag=<N>><limite>`); sem contagens conhecidas (implementação de cliente sem acesso a elas),
imprime só a confirmação do disparo, como antes.

**Resolver um tópico segurado contra o líder (`ngrid-accept-leader-lineage`, 8.16.0).** Quando um nó mostra
`ngridHoldDiverged=1` (ou `NGRID_LEADER_MISSING_TOPIC ... action=hold-diverged`), o operador decide qual linhagem
vale. Este comando aplica a decisão "vale a do líder": o nó descarta o estado local do tópico e instala o snapshot
do líder. O sentido oposto (vale a cópia do nó, o líder é que está sem o tópico) não tem comando: é tirar o líder.

```
ngrid-accept-leader-lineage storage-2 --topic map:ngrrd.catalog --expect-leader storage-0 --expect-local 12
```

- Vai ao líder, que encaminha ao nó alvo. O líder exige que o nó anuncie a capacidade `ngrid.lineage` (um nó 8.15
  é recusado sem receber nada), e o cliente exige o mesmo do líder.
- **Sem `--confirm` é só a prévia**: mostra o que seria descartado (o tópico, a posição local, o líder adotado pelo
  nó, o hwm do líder no tópico e o estado do hold) e confere as três pré-condições contra o que o nó vê. Código `0`
  quando elas conferem; `1` com o motivo em `stderr` (`LEADER_MISMATCH`, `LOCAL_POSITION_MISMATCH` etc.) quando não.
  Também sai com `1` um hold **ambíguo** (`HELD` só de lotes ociosos com fronteira 0: o líder pode não servir o
  tópico, `AMBIGUOUS_HOLD`) e um tópico em `ACCEPT_PENDING` (aceite já dado, esperando a instalação,
  `ALREADY_PENDING`).
  Copie `--expect-local` da `POSICAO LOCAL` da prévia ou do `local=` do `NGRID_LEADER_MISSING_TOPIC`.
- **Com `--confirm`** o nó confere de novo as pré-condições e executa só se todas batem; não há como forçar. O
  solicitante (`--requested-by`, padrão o usuário do sistema) vai para a auditoria, junto do id do cliente.
  Resultados: `ACEITO` (código `0`; até a instalação o nó anuncia `-1` e não é elegível a líder) ou `RECUSADO
  (<motivo>)` (código `1`, nada feito): `NOT_A_FOLLOWER` (o nó é o líder), `LEADER_MISMATCH`, `NOT_HELD` (o tópico
  não está segurado contra esse líder), `LOCAL_POSITION_MISMATCH` (visão velha: rode a prévia de novo),
  `UNKNOWN_TOPIC`, `ALREADY_PENDING` (já há um aceite esperando a instalação), `HANDBACK_IN_PROGRESS` e
  `AMBIGUOUS_HOLD` (a marca veio só de lotes ociosos com fronteira 0: o líder pode não servir o tópico, então não há
  linhagem a aceitar; se ele serve, a marca vira `DIVERGED` quando ele produzir, e aí o comando vale).
- O aceite vale uma vez e é revogado se o nó adotar outro líder antes da instalação (o estado local fica); repita
  contra o líder novo, se ainda for o caso. Vale por nó: quem quer descartar o tópico em dois nós roda nos dois.
- **Bootstrap parado (`BOOTSTRAP_PENDING`).** Um tópico armado para bootstrap, por qualquer motivo, que passa de
  15 s sem progresso da instalação (prazo `SYNC_STUCK_TIMEOUT_MS` do core, sem chave de configuração) aparece em
  `ngridBootstrapPending=` no `NGRRD_NODE_STATUS` e na prévia, com o motivo (`motivo do bootstrap X`). Antes dos
  15 s, ou enquanto a instalação avança, nada aparece: espere esse tempo antes de concluir que está parado. O que
  fazer depende do motivo:
  - motivo **não confiável** (`UNCLEAN`, `MISSING_STATE`, `INSTALL_STARTED`): se o líder não tem o tópico, ele
    responde o snapshot com rótulo 0 e o nó o recusa (`NGRID_LEADER_MISSING_TOPIC ... action=hold` no log do nó). Aí
    aceitar a linhagem do líder resolve: a prévia sai com `0` e o `--confirm` instala o tópico vazio do líder. Se o
    líder não está respondendo com rótulo 0, o nó recusa com `NOT_HELD` sem efeito: a causa é outra (SYNC sem
    resposta ou instalação que não avança). A prévia já sai com `1` nos dois casos em que a recusa é certa: o
    líder tem o tópico (`HWM DO LIDER` > 0: o snapshot dele vem com rótulo > 0 e nunca é recusado; confira o líder e
    o log, ou troque o líder) e o nó não tem nada local do tópico (`POSICAO LOCAL` 0: o rótulo 0 instala sozinho);
  - motivo **confiável** (`YIELD`, `HANDBACK`, `FOLLOWER_AHEAD`): o comando não se aplica e a prévia sai com `1`.
    Diante de um líder sem o tópico, o nó mantém o estado local sozinho depois de 3 respostas de rótulo 0; parado
    aqui indica SYNC sem resposta ou instalação que não avança: confira o líder e as linhas `NGRID_*` no log do nó,
    ou troque o líder.
- **Handback bloqueado (`ngridHandbackBlocked=1`).** O nó preferido tem um tópico que a líder não tem e não pede o
  handback a ela, por tempo indefinido: a saída é manual. Se vale a cópia do nó, pare a líder de forma graciosa; se
  vale a linhagem da líder, rode este comando no nó preferido, e o handback volta depois da instalação.
- **Troca de líder entre o reset e o cutover de um aceite.** Se o nó adota outro líder depois que a instalação do
  snapshot aceito começou (o estado local já foi zerado) e antes do cutover, o aceite é revogado, mas o tópico segue
  armado com o motivo `INSTALL_STARTED`. Se o líder novo tem o tópico, o nó instala dele sozinho. Se não tem, o
  tópico fica parado: depois de ~15 s aparece em `ngridBootstrapPending=1` no `NGRRD_NODE_STATUS` e, na prévia, como
  `BOOTSTRAP_PENDING ... motivo do bootstrap INSTALL_STARTED`. Rode a prévia contra o líder novo
  (`--expect-leader <novo>`, `--expect-local` da `POSICAO LOCAL` mostrada) e, conferindo, o `--confirm`: o nó aceita
  a linhagem do líder novo e instala o tópico dele.

**Semente que ainda não reconhece o líder (8.16.0).** Um cliente (o CLI inclusive) que entra pela semente de
um storage recém-subido pode adotar como líder esse storage, que recusa as leituras fortes do catálogo enquanto
não reconhece o líder real. No `reconcile` (o comando administrativo do CLI), a conferência de capacidades deixa
de esperar o prazo inteiro nesse caso: depois de `leaderWaitTimeout` (padrão 30 s) de recusa contínua, o comando
falha com `NO_LEADER` e a orientação de conectar de novo com outra `--seed` (um storage já estável). O
`reconcile` também passa a usar um prazo só (`retryTimeout`) para a conferência e para o RPC, em vez de um prazo
para cada. As operações de dados do cliente (`open`, `exists`/`find`, `deleteSeries`) não mudam: continuam
esperando até `retryTimeout`, para atravessar uma troca de liderança longa. Isso limita a espera do CLI, mas não
faz o cliente convergir para o líder real: a convergência é da eleição do NGrid (core).

## 12. Testes

- **Unitários (`mvn -pl nishi-utils-ngrrd-cluster test`, padrão do dia a dia):** políticas de
  placement, planejador de rebalanceamento sobre snapshots puros, coordenador de migração com
  transporte fake, `WriteBuffer`/`WriteDispatcher` (limites, `BLOCK`/`FAIL`, agrupamento por nó),
  `PlacementResolver` (invalidação em `WRONG_OWNER`), round-trip Jackson dos payloads do protocolo,
  `LocalReconciler` com volume real em `@TempDir`. Mais de 330 testes unitários, cobertura de linha
  na casa dos 84%.
- **Cluster in-process (profile `ngrrd-cluster`, mesmo espírito do `-Presilience` do core):**
  `mvn -pl nishi-utils-ngrrd-cluster verify -Pngrrd-cluster`. Sobem múltiplos `NGridNode` de
  verdade em processo (handshake, gossip, eleição real) via `NgrrdClusterTestHarness` — mais lentos
  e sensíveis a tempo/recursos da máquina que a suíte unitária. Cobrem: distribuição de séries
  novas entre nós e write/read/checkpoint transparentes (`DistributedWriteReadClusterTest`);
  robustez a reinício de nó (`NodeRestartClusterTest`); rebalanceamento ao entrar nó
  (`RebalanceClusterTest`); queda do líder no meio de uma migração
  (`LeaderFailoverDuringMigrationClusterTest` — ver seção 13); churn de liderança durante placement
  (`PlacementUnderLeaderChurnClusterTest`); drenagem até zero séries (`DrainClusterTest`); adoção de
  volume single-node existente (`AdoptExistingVolumeClusterTest`); status/CLI administrativos
  (`AdminStatusClusterTest`, `AdminCliClusterTest`); destino com réplica do catálogo atrasada
  confirmando no líder, issue #177 (`StaleReplicaRedirectClusterTest`, via um gancho de teste que
  decora o `PlacementLookup` do storage para congelar a réplica local — o core não permite pausar a
  replicação diretamente); cota por nó e regras de placement, issue #167 item 3 (`QuotaClusterTest`,
  `PlacementRulesClusterTest`); esquecimento de um storage substituído em todo o cluster e
  sobrevivência à segunda queda com 4 → 3 votantes (`ForgetNodeClusterTest`, revisão #178 B9).
- **Fora do CI hospedado, por desenho** — mesmo motivo e mesmo padrão da suíte de resiliência do
  NGrid (`doc/testes-vermelhos-conhecidos.md`): os `*ClusterTest` deste módulo são sensíveis a
  tempo e recursos do executor e não passam de forma confiável em runner hospedado. `pr-validation.yml`
  constrói este módulo e roda apenas dois deles escolhidos a dedo
  (`CheckpointAfterMigrationClusterTest` e `ContinuousIngestionRebalanceClusterTest`, este com
  `-Djdk.virtualThreadScheduler.parallelism=2`); o restante roda localmente com
  `mvn -pl nishi-utils-ngrrd-cluster verify -Pngrrd-cluster`.
- **Docker IT:** fora do escopo deste marco — follow-up natural reaproveitando `NGridNodeContainer`
  e os markers de log da seção 10, no módulo `ngrid-test`.
- Nomes de `@Test` em PT-BR (padrão do TEMS); classes auxiliares, campos e métodos de apoio em
  inglês.

## 13. Limites conhecidos, vermelhos conhecidos e trabalhos futuros

### 13.1. Limites de desenho aceitos

- **Chunks de migração em JSON+Base64.** O transporte do NGrid não tem um caminho binário puro para
  este protocolo — cada `migrate.chunk` viaja como JSON com o payload em Base64 (LZ4 acima de
  512 B, frame até 64 MB). Adequado para séries de poucos MiB (uma série típica ≈ 1,6 MiB vira ~7
  chunks de 256 KiB); se surgir uma série muito maior, medir antes de considerar um frame binário
  dedicado no codec (fora deste plano).
- **Churn de bootstrap do NGrid.** Handoffs de liderança durante o boot de um cluster novo (dois ou
  três nós disputando afinidade/prioridade nos primeiros segundos) são ruído padrão observado em
  todos os marcos — não é um defeito deste módulo, é como o `ClusterCoordinator` do core se
  comporta sob entrada simultânea de peers. `bootDiscoveryWindow` (seção 6.2) mitiga, não elimina.
  Métrica prática: em vez de "cada storage node recebe ≈ 1/4 das séries novas" sob esse churn, o
  critério de aceite observado nos testes é "≥ 1/4 por nó" — a distribuição perfeita só se
  estabiliza depois que a liderança assenta.
- **Cota e regras de placement (issue #167, item 3).** (a) `SeriesPlacement.definitionName` só é
  conhecido a partir do `PLACE` de um cliente desta versão: um placement legado (ou criado por
  adoção administrativa) fica com `null` e **só casa regras sem o critério `definition`**; o
  próximo `PLACE` do cliente para a série (todo `open` que não a encontra no cache local) preenche o
  nome oportunisticamente — **não há backfill em lote**, então uma regra por `definition` só passa a
  valer para as séries antigas depois que os clientes as reabrirem (ou, se for preciso, use
  `keyPrefix`). (b) As regras são uniformes por configuração e mudam com **reinício coordenado** de
  todos os storages: o líder aplica a cópia dele, divergência só gera `WARNING` e `!` na CLI. (c) A
  cota é rechecada pelo destino, mas o placement decide com o status mais recente: uma série pode
  escapar pela janela entre o `PLACE` e o próximo status (o rebalance corrige, tratando o nó como
  fonte acima da cota). (d) `MigrateStatus.QUOTA_EXCEEDED` fica no fim do enum: uma origem 8.7.0 não
  o conhece e falha ao decodificar a resposta (aborta a migração) — aceitável, versões mistas não
  são suportadas.
- **`ngrrd.admin.status`/`ngrrd.admin.drain`/`ngrrd.admin.activate`/`ngrrd.admin.rebalance`
  bloqueiam sem líder.** São comandos do líder (`LEADER_COMMANDS`); sem maioria elegível eleita
  (seção 2), eles simplesmente não respondem até haver líder — não há timeout curto dedicado além
  do `requestTimeout` do RPC. O tick do `NodeStatusReporter` (`putNodeStatus` → `invokeLeader`)
  tem o mesmo comportamento: pode ficar bloqueado por até ~28 s sem líder eleito. Esse
  comportamento é **pré-existente no core** (não introduzido por este módulo) e já está
  documentado como tal desde o M4.

- **Cerca por escritor vale enquanto o dono não regride (8.16.0).** O `release` (seção 5.3) garante a
  fronteira de quem entrega; a cerca por época (`WriterOptions`, `FENCED`) impede que um cliente que estourou o
  prazo do grupo continue escrevendo depois que outro assumiu a partição. O epoch fica só no nó dono, por
  geração: se o catálogo forte regride depois de uma troca de líder e um placement antigo leva a escrita a um nó
  que não viu o epoch maior, ela é aceita. Sem `WriterOptions`, vale o último escritor, como na 8.15. Detalhes no
  [guia de operação](ngrrd-cluster-operacao.md#cerca-por-escritor-writeroptions-fenced).
- **Replicação assíncrona do NGrid.** No modo `RELAY_STREAM` (o único desde a 5.0.0) o líder confirma a escrita
  no próprio op-log com quórum efetivo 1, e os seguidores puxam depois. Uma escrita confirmada no catálogo pode se
  perder numa queda abrupta do líder, e um líder novo pode assumir com a réplica atrasada. A marca "cedida" da
  migração (8.16.0) protege as séries migradas; as séries **sem** marca seguem expostas a essa regressão na coleta
  de órfãs, como antes da 8.16. O registrador de época não depende do catálogo.
- **Durabilidade do `release` sem checkpoint.** `RELEASED` sem `checkpoint: true` é ACK do dono, sem
  fsync (seção 5.3): uma queda abrupta do nó logo depois pode perder as últimas amostras.

### 13.2. Vermelho conhecido deste módulo

Intermitentes conhecidos do perfil `-Pngrrd-cluster`, todos presentes também na base anterior à 8.16.0 (compare
com a `main` antes de tratar uma falha deles como regressão):

- `ForgetNodeClusterTest`, asserção de líder único (issue #217): a eleição por afinidade admite uma sobreposição
  curta de dois líderes enquanto o cluster forma, e a asserção pega essa janela. Só com a suíte completa.
- `ReleaseHandoverClusterTest.releaseComCloseOnNodeCustaUmNotOpenAoClienteQueJaAbriu` (issue #218): uma amostra a
  menos na leitura; sem causa conhecida.
- `ContinuousIngestionRebalanceClusterTest`: o p99 do ack de `CHECKPOINT` durante a migração passa do teto com
  poucas amostras; a cauda está no `CHECKPOINT` do nó.

Até a 8.8.0, `LeaderFailoverDuringMigrationClusterTest` falhava intermitentemente
(~1 em 4 execuções) por duas causas do core, ambas corrigidas na 8.8.0 (issue #178 e revisão do
NGrid; ver `doc/CHANGELOG.md`): a rota PROXY para o líder morto que nunca voltava a DIRECT e
ganhava graça de evicção indevida, e o `op-log append failed … write not durable` no líder
moribundo (ordem de fechamento do `NGridNode`). Além disso, o novo líder só retoma migrações
`MIGRATING` depois do **fence do catálogo** (seção 8): a réplica local do tópico `map:ngrrd.catalog`
precisa ter drenado o relay e alcançado a maior fronteira anunciada pelos peers elegíveis
(`TopicReplicationStatus.maxPeerFrontier`), com prazo de 30 s e `NGRRD_RESUME_FENCE_TIMEOUT` se
vencer; e o storage declara `priorityTopics(map:ngrrd.catalog)` ao NGrid, para que, entre dois
sobreviventes com fronteiras incomparáveis, o catálogo decida quem lidera.

### 13.3. Trabalhos futuros — pontos abertos no core (fora do escopo deste módulo)

Encontrados durante o desenvolvimento do ngrrd cluster, mas pertencem ao NGrid (`nishi-utils-core`)
e afetam qualquer usuário do NGrid, não só este módulo:

- **Ressincronização de mapa não persistente após restart.** Um `DistributedMap` configurado sem
  persistência (`NMapPersistenceMode.DISABLED`) não recupera seu conteúdo automaticamente ao
  reingressar num cluster já convergido após reiniciar — depende de o líder reenviar um snapshot
  completo por outro gatilho.
- **Higiene do `TcpTransport`.** Resolvido na 8.8.0 (revisão do NGrid, onda B): backoff exponencial
  com cache negativo de discagem, relay só com link vivo ao destino (e nunca um cliente inelegível
  nem o próprio destino), rota PROXY que volta a DIRECT quando o relay não entrega, `sendAndAwait`
  sem discagem na thread do chamador e pendentes que falham quando o próximo salto cai. Ver
  `doc/CHANGELOG.md`.
- **`NMapPersistence` falha em silêncio para valor não serializável.** Um valor sem `Serializable`
  gravado num `DistributedMap` persistente falha o append do WAL sem propagar a exceção — o mapa
  parece persistir, mas não persiste (a causa raiz do bug de catálogo vazio corrigido no M1c; ver
  seção 3). Deveria falhar alto (exceção explícita), não em silêncio.
- **Reclaim de liderança cego à linhagem.** Mitigado na 8.8.0 (issue #178): os gates comparam a
  fronteira aplicada **por tópico** (vetor no heartbeat) em vez de um contador escalar, o epoch do
  líder passou a ser persistido e o handback re-ancora todos os tópicos. A ordenação epoch-aware de
  linhagem no protocolo (o follow-up referenciado como PR #142) continua pendente: sequências de
  linhagens divergentes ainda são numericamente comparáveis.
- **Janela de bootstrap padrão e logs de handoff.** Desde a 8.7.0 o NGrid tem saída graciosa
  (`LEAVE`, ver `doc/ngrid/arquitetura.md`): clientes e a CLI administrativa são esquecidos pelos
  storages assim que saem, e o `LEAVE` de um storage (votante) confirma a saída na hora, sem o grace
  de disconnect — ele segue conhecido como votante. Continuam em aberto o default de janela de
  bootstrap do próprio core (fora do `bootDiscoveryWindow` específico do `NGridNodeBuilder` usado
  por este módulo), que contribui para o churn de bootstrap citado em 13.1, e o nível de detalhe
  dos logs de handoff de liderança. **Ainda não confirmado em código** — item registrado a partir
  de observação de campo; os demais pontos desta seção foram confirmados nos artefatos de
  planejamento (`checkpoint.md`) e no `doc/CHANGELOG.md`.

Nenhum destes pontos bloqueia o uso do ngrrd cluster hoje — ficam registrados aqui porque foram
encontrados no caminho e afetam a base sobre a qual este módulo é construído.

## 14. Migração de um ngrrd single-node existente

Pare as escritas do processo single-node antes de abrir seu volume no storage do cluster.
Aponte `ngrrd.volume.dir`/`ngrrd.volume.name` para o volume existente e aguarde o consenso.
Os objetos sem placement entram em quarentena. Confira o inventário e execute explicitamente
`ngrrd-admin reconcile <nó> --adopt`. Repita em todos os storages com dados importados e
verifique catálogo e métricas antes de retomar a ingestão. O `.ngrr` continua intacto.
Veja o [runbook](ngrrd-cluster-purga.md); nunca mantenha dois processos escrevendo no mesmo volume.

## Diagramas

Visão de containers (cliente, storage nodes, catálogo replicado, volume por nó):

![C4 Container do ngrrd cluster](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_c4_container.puml)

Fluxo de escrita/leitura (open → place → open → writeBatch/checkpoint → read, com WRONG_OWNER/NOT_OPEN):

![Sequência de escrita e leitura](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_sequence_write.puml)

Fluxo de migração e rebalanceamento (start, chunks, commit, flip, finish; abort e resolução por novo líder):

![Sequência de migração](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_sequence_migration.puml)

Liberação de séries e entrega entre clientes (revoke → release → commit; assign → open):

![Sequência de liberação de séries](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_sequence_release.puml)

Checkpoint com force destacado do writer, no pool `ngrrd.checkpoint.threads`:

![Checkpoint com force destacado](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/checkpoint_force_detached.puml)

Estados de `SeriesPlacement` e do destino durante uma migração (`MigrateStatus`):

![Estados de migração](https://uml.nishisan.dev/proxy?src=https://raw.githubusercontent.com/nishisan-dev/nishi-utils/main/doc/oss/diagrams/ngrrd_cluster_state_migration.puml)
