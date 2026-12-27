# NQueue Agent Guide

Guia canônico para agentes integrarem a `NQueue` em outros projetos sem copiar código-fonte.

## Quando usar NQueue

Use `NQueue` quando o projeto precisar de:

- fila FIFO local (single process) com persistência em disco;
- concorrência com múltiplos produtores/consumidores;
- retomada após restart com estado reconstruído;
- compactação de log para controlar crescimento de disco.

Evite `NQueue` quando a necessidade for broker distribuído nativo (Kafka/Rabbit/SQS etc.).

## Dependência

Coordenadas atuais neste repositório (`pom.xml`):

- `groupId`: `dev.nishisan`
- `artifactId`: `nishi-utils`
- `version`: `3.7.0`

Maven:

```xml
<dependency>
  <groupId>dev.nishisan</groupId>
  <artifactId>nishi-utils</artifactId>
  <version>3.7.0</version>
</dependency>
```

## API mínima que o agente deve conhecer

- `NQueue.open(baseDir, queueName)`
- `NQueue.open(baseDir, queueName, options)`
- `offer(T value)` -> `long offset`
- `poll()` / `poll(timeout, unit)` -> `Optional<T>`
- `peek()` -> `Optional<T>`
- `flushExpired()` -> `long` (descarta o prefixo expirado, retorna a quantidade)
- `size()`, `isEmpty()`, `close()`

Observação importante:

- `NQueue.OFFSET_HANDOFF` (`-2`) indica entrega direta para consumidor em espera (sem persistir no disco naquele caminho), quando short-circuit está ativo.

## Opções mais importantes (`NQueue.Options`)

Base:

```java
NQueue.Options options = NQueue.Options.defaults();
```

Controles principais:

- `withFsync(boolean)`: durabilidade mais forte vs throughput.
- `withRetentionPolicy(DELETE_ON_CONSUME|TIME_BASED)`: política de retenção.
- `withRetentionTime(Duration)`: retenção em `TIME_BASED`.
- `withExpireAfterWrite(Duration)`: expiração por tempo de escrita (ortogonal à política; `0` desabilita). Itens expirados são descartados no `poll`/`peek` ou via `flushExpired()`.
- `withCompactionWasteThreshold(double)` e `withCompactionInterval(Duration)`: compactação.
- `withMemoryBuffer(boolean)` e `withMemoryBufferSize(int)`: buffering em memória para burst. O `offer` serializa o item na thread de quem chama, e o custo cresce com o tamanho do objeto: numa thread sensível a latência, entregue o item a outra thread antes do `offer`.
- `withShortCircuit(boolean)`: handoff direto para consumidor bloqueado.
- `withOrderDetection(boolean)`: detector interno de violação de ordem.
- `withResetOnRestart(boolean)`: ignora `queue.meta` e reconstrói do log.

Defaults atuais relevantes:

- `withFsync = true`
- `retentionPolicy = DELETE_ON_CONSUME`
- `allowShortCircuit = true`
- `enableMemoryBuffer = false`
- `enableOrderDetection = false`

## Perfis recomendados

Confiabilidade alta:

- `withFsync(true)`
- `withShortCircuit(false)` se o fluxo exigir persistência estrita antes da entrega
- compaction conservadora

Baixa latência / alto throughput:

- `withFsync(false)` (aceitando risco de perda em crash abrupto)
- `withMemoryBuffer(true)`
- `withShortCircuit(true)`

Streaming local com replay por tempo:

- `withRetentionPolicy(TIME_BASED)`
- `withRetentionTime(Duration.ofHours(...))`

## Do / Don't para agentes

Do:

- fechar com `try-with-resources`, com os produtores já parados: com `withFsync(true)` e produtores ativos, o `close()` pode não voltar;
- tratar `ClosedChannelException` de `offer` durante o `close()`: o item não foi confirmado;
- garantir que o tipo de payload é `Serializable`;
- versionar explicitamente as coordenadas da dependência;
- criar teste de integração com restart real para fluxos críticos;
- tratar `IOException` de `offer`, `poll` e `close`: `offer` que lança não enfileirou, `poll` que lança não consumiu (o próximo traz o mesmo item), e `close` que lança diz quantos itens não foram gravados;
- conferir o sinal de interrupção depois de tratar o item: `poll` em thread interrompida devolve o item normalmente.

Don't:

- não assumir semântica exatamente-once (do ponto de vista da app);
- não compartilhar o mesmo diretório de fila entre processos diferentes sem desenho explícito;
- não alterar o objeto enquanto o `offer` dele está em andamento: ele pode ser recusado com `IOException` ou gravado pela metade; com `withShortCircuit(true)`, não alterar nem depois, porque o consumidor pode ter recebido o próprio objeto;
- não ativar `withFsync(false)` em caminhos críticos sem aceite de risco;
- não esperar que `expireAfterWrite` afete itens no `MemoryBuffer` ou em handoff (só o segmento durável expira), nem que `size()`/`getRecordCount()` disparem a varredura de expirados — chame `flushExpired()` para forçar.

## Cuidados na 8.15.0 e anteriores

A fila podia perder itens já confirmados, sem erro. Até atualizar:

- parar os produtores e esperar que terminem antes do `close()`;
- entregar ao `offer` uma cópia que nenhuma outra thread altera;
- não reabrir logo depois do `close()` uma fila com vários GB por consumir.

As situações estão no [CHANGELOG](CHANGELOG.md), na seção da NQueue da 8.16.0.

## Checklist de validação em projeto consumidor

- enqueue/dequeue básico (`offer`/`poll`) passa;
- concorrência com múltiplas threads passa;
- restart mantém consistência esperada;
- retenção/compactação funciona para o perfil configurado.

## Referências internas deste repositório

- `README.md` (visão geral e exemplos)
- `doc/nqueue-readme.md` (documentação técnica da NQueue)
- `doc/nqueue-examples.md` (receitas prontas)
- `src/test/java/dev/nishisan/utils/queue/NQueueTest.java` (comportamento base)
- `src/test/java/dev/nishisan/utils/queue/NQueueCompactionTest.java` (compactação)
