# NGrid - Integracao com NQueue

## Contexto

Ja existe uma implementacao de fila local persistente em filesystem chamada:

- `NQueue<T extends Serializable>` (implementa `Closeable`).

Essa classe:

- Ja cuida da **persistencia local** da fila em disco.
- Ja oferece a semantica de fila local necessaria.
- **Nao deve ser reimplementada**, apenas reutilizada.

---

## Objetivo da integracao

Na parte de **fila distribuida** do NGrid:

- Cada no do cluster deve ter uma instancia local de `NQueue`.
- A fila distribuida deve usar essa `NQueue` como backend para armazenamento local das mensagens.

Em outras palavras:

- A logica distribuida (cluster, lider, replicacao) fica por conta do NGrid.
- A logica de armazenamento local em disco ja esta resolvida pela `NQueue`.

---

## Regras de uso da NQueue

1. **Nao alterar a API publica existente de `NQueue`.**
2. **Nao duplicar a logica de persistencia de fila que ja existe.**
3. Utilizar `NQueue` apenas como:
   - Fila de armazenamento local (por no),
   - Onde os itens ja foram aceitos pelo lider (op-log duravel do lider; os followers recebem pelo stream).

---

## Papel da NQueue em cada no

Para cada no do cluster:

- Havera uma instancia de `NQueue<T>` responsavel por:
  - Guardar localmente os itens da fila distribuida que pertencem a aquele no.
  - Garantir que, apos uma replicacao bem-sucedida, o item esteja salvo em disco.

A logica de **ordenacao** e **decisao de entrega** vem do lider (via `ReplicationManager`), nao da NQueue.

---

## Fluxo de operacoes com integracao

Cada fila possui um **topico proprio** (`queue:{nome}`) e comandos com o nome da fila (ex.: `queue.offer:orders`). Isso permite multi-queue sem conflitos.

### `offer(item)`

Implementacao atual (resumo):

1. Cliente chama `offer` em qualquer no (`DistributedQueue.offer`).
2. Se o no for follower, ele envia `CLIENT_REQUEST(queue.offer:{queue})` ao lider e aguarda `CLIENT_RESPONSE`.
3. No lider, `QueueClusterService.offer` dispara `ReplicationManager.replicate("queue:{queue}", OFFER(value))`.
4. O `ReplicationManager` grava a operacao no op-log duravel do lider; o lider aplica localmente e confirma ao cliente (`RELAY_STREAM`, quorum efetivo 1: nao espera follower).
5. Os followers puxam o stream (`RELAY_STREAM_FETCH`) no proprio ritmo, persistem e aplicam.
6. Uma escrita confirmada pode se perder numa queda abrupta do lider antes de algum follower recebe-la, e um lider novo pode assumir atrasado.

```mermaid
sequenceDiagram
participant Client as Client
participant F as FollowerNode
participant L as LeaderNode
participant DQ as DistributedQueue
participant QS as QueueClusterService
participant RM as ReplicationManager
participant NQ as NQueue
participant F1 as Follower1

Client->>F: offer(value)
F->>DQ: offer(value)
DQ->>L: CLIENT_REQUEST("queue.offer:orders", value)
L->>DQ: onMessage(CLIENT_REQUEST)
DQ->>QS: offer(value)
QS->>RM: replicate("queue:orders", OFFER(value))
RM->>NQ: offer(value) (leader apply, op-log duravel)
RM-->>DQ: commit ok
DQ-->>Client: ok
F1->>RM: RELAY_STREAM_FETCH (assincrono, depois)
RM-->>F1: lote com OFFER
F1->>F1: offer(value) na NQueue local
```

### `poll()`

No NGrid moderno, a fila declarada na configuracao e **TIME_BASED**. A obtida por `getQueue(...)` ou `queue(...)` sem
estar declarada nasce em **DELETE_ON_CONSUME**, como as do legado (`queueDirectory`), salvo se as opcoes dela pedirem
`TIME_BASED`.

- **TIME_BASED**: poll por offset (log mode) associado ao `NodeId` do consumidor.
- **DELETE_ON_CONSUME (legado e filas nao declaradas)**: poll destrutivo replicado para todos os nos. So funciona no lider: chamado num follower, e sempre recusado com `IllegalStateException`, sem consumir item. Quem consome de qualquer no declara a retencao `TIME_BASED`.

A entrega e **best effort**; os casos em que um item pode se repetir ou ser pulado estao em "Garantia de entrega" no
[guia de utilizacao](guia-utilizacao.md).

### `openConsumer(groupId, consumerId)`

O caminho recomendado para consumo no modelo atual e abrir um consumidor logico explicito:

```java
DistributedQueue<String> queue = node.getQueue("orders", String.class);
DistributedQueueConsumer<String> consumer = queue.openConsumer("billing", "worker-1");

consumer.peek();      // le sem avancar
consumer.poll();      // avanca o cursor
consumer.position();  // offset atual
consumer.seek(offset); // so avanca
```

- `groupId` + `consumerId` identificam o cursor de leitura.
- `seek()` para tras nao tem efeito depois que o consumidor ja leu. Para reler, abra um `consumerId` ainda nao usado: ele comeca no registro mais antigo que a retencao guardou.
- O offset e persistido de forma independente do `NodeId` fisico.
- `DistributedQueue.poll()` continua existindo como compatibilidade do modelo legado baseado no no local.
- `openConsumer(...)` exige `TIME_BASED`; em `DELETE_ON_CONSUME` o comportamento recomendado continua sendo o caminho legado.

```mermaid
sequenceDiagram
participant Client as Client
participant Any as AnyNode
participant L as LeaderNode
participant QS as QueueClusterService
participant RM as ReplicationManager
participant NQL as NQueueLeader
participant F1 as Follower1
participant NQF as NQueueFollower

Client->>Any: poll()
Any->>L: CLIENT_REQUEST("queue.poll:orders")
L->>QS: poll(consumerId)
alt retention=TIME_BASED
  QS->>NQL: readRecordAtIndex(offset)
  QS->>RM: replicate(offsets, offset + 1)
  QS-->>Client: Optional(value)
else retention=DELETE_ON_CONSUME (so no lider)
  QS->>NQL: peek()
  QS->>RM: replicate("queue:orders", POLL(value))
  RM->>NQL: remove o primeiro registro
  RM-->>Client: Optional(value)
  F1->>RM: RELAY_STREAM_FETCH (assincrono, depois)
  F1->>NQF: remove o primeiro registro
end
```

> Nota: offsets sao persistidos por `NodeId`. Em log mode, consumidores devem manter IDs estaveis para continuidade apos restart.

### `peek()`

1. Cliente chama `peek()` em qualquer no.
2. A fachada roteia ao lider.
3. O lider faz `NQueue.peek()` e devolve `Optional<T>`.

```mermaid
sequenceDiagram
participant Client as Client
participant Any as AnyNode
participant L as LeaderNode
participant DQ as DistributedQueue
participant QS as QueueClusterService
participant NQ as NQueue

Client->>Any: peek()
Any->>DQ: peek()
DQ->>L: CLIENT_REQUEST("queue.peek:orders", null)
L->>QS: peek()
QS->>NQ: peek()
NQ-->>QS: Optional(value)
QS-->>DQ: Optional(value)
DQ-->>Client: Optional(value)
```

---

## Resiliencia: reenvio e catch-up

- **Reenvio de sequencias**: quando um follower detecta um gap, solicita ao lider as sequencias faltantes.
- **Catch-up por snapshot**: se o atraso for grande, o follower pede snapshot em chunks e reconstrui a fila local.

Isso evita travas logicas em multi-queue e acelera recuperacao apos downtime.

---

## Persistencia e recuperacao

- Em caso de reinicio de um no:
  - A `NQueue` local e reaberta.
  - Os itens previamente persistidos em disco sao carregados.
- O `ReplicationManager` restaura o estado de sequencia a partir do arquivo `sequence-state.dat`.

### Ciclo de vida da `NQueue` dentro do `NGridNode`

- `NGridNode.start()` cria `QueueClusterService` para cada fila, abrindo `NQueue` (`NQueue.open(baseDir, queueName)`).
- `DistributedQueue.close()` fecha o `QueueClusterService`, que fecha a `NQueue`.

```mermaid
sequenceDiagram
participant Node as NGridNode
participant QS as QueueClusterService
participant NQ as NQueue
participant DQ as DistributedQueue

Node->>QS: new QueueClusterService(dataDir/queues/{queue}, queueName, replicationManager)
QS->>NQ: NQueue.open(...)
Node->>DQ: new DistributedQueue(..., QS)
Node->>DQ: close()
DQ->>QS: close()
QS->>NQ: close()
```

Detalhes como:

- Como diferenciar itens apenas enfileirados de itens ja consumidos,
- Como lidar com mensagens “in-flight” no momento da parada,

nao fazem parte do modelo atual (o `poll()` ja avanca definitivamente a fila via replicacao). Caso voce precise de semantica “ack”/reentrega, isso deve ser implementado **acima** do NGrid (por exemplo, com um protocolo de confirmacao e uma estrutura separada de “em processamento”).
