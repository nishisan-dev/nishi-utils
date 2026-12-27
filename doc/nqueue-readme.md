# NQueue: Fila Persistente em Java

`NQueue` e uma biblioteca Java que implementa uma fila FIFO (First-In, First-Out) persistente, baseada em arquivos. Ela foi projetada para ser simples, eficiente e segura para uso em ambientes com multiplos produtores e consumidores concorrentes.

Os objetos sao serializados e armazenados em disco, garantindo que os dados nao sejam perdidos mesmo que a aplicacao seja reiniciada (dentro das garantias de durabilidade configuradas).

## Principais funcionalidades

- **Fila FIFO persistente:** armazena objetos `Serializable` em disco, mantendo a ordem de insercao.
- **Segura para concorrencia:** multiplas threads podem adicionar e remover itens com seguranca.
- **Recuperacao automatica:** ao abrir, reconstrui o estado a partir dos arquivos de dados/metadata.
- **Compactacao de arquivo:** remove espaco nao utilizado automaticamente.
- **Operacoes bloqueantes:** `poll()` bloqueante e `poll(timeout)` com timeout.
- **Buffer de memoria opcional:** absorve rajadas e mantem throughput durante compacao.
- **Short-circuit opcional:** entrega direta para consumidor aguardando quando a fila esta vazia.

## Dependencia (Maven)

```xml
<dependency>
    <groupId>dev.nishisan</groupId>
    <artifactId>nishi-utils</artifactId>
    <version>1.0.14</version>
</dependency>
```

## Como usar (basico)

```java
import dev.nishisan.utils.queue.NQueue;
import java.nio.file.Path;
import java.util.Optional;

Path baseDir = Path.of("/tmp/queues");
String queueName = "minha-fila";

try (NQueue<String> queue = NQueue.open(baseDir, queueName)) {
    queue.offer("primeira");
    queue.offer("segunda");

    Optional<String> item = queue.poll();
    item.ifPresent(System.out::println);
}
```

**Importante:** use `try-with-resources` ou chame `close()` para garantir a liberacao de recursos.

## Arquitetura (alto nivel)

A `NQueue` cria um diretorio por fila e usa dois arquivos principais:

- `data.log`: log append-only com os registros.
- `queue.meta`: metadados com offsets e contadores.

```mermaid
flowchart TD
  NQ[NQueue<T>]
  Data[data.log]
  Meta[queue.meta]
  Temp[data.log.compacting]
  Worker[nqueue-compaction-worker]

  NQ --> Data
  NQ --> Meta
  NQ --> Worker
  Worker --> Temp
  Worker --> Data
```

## API publica (resumo)

- `NQueue.open(baseDir, name)`
- `NQueue.open(baseDir, name, options)`
- `long offer(T item)`
- `Optional<T> poll()`
- `Optional<T> poll(long timeout, TimeUnit unit)`
- `Optional<T> peek()`
- `Optional<NQueueRecord> peekRecord()`
- `Optional<T> readAt(long offset)`
- `Optional<NQueueReadResult> readRecordAt(long offset)`
- `long size()`
- `long size(boolean optimistic)`
- `long getRecordCount()`
- `boolean isEmpty()`
- `long flushExpired()`
- `StatsUtils getStats()`
- `void close()`

## Politica de Retencao (Stream Mode vs Queue Mode)

A `NQueue` suporta dois modos de operacao principais:

1. **Queue Mode (Padrao):** `RetentionPolicy.DELETE_ON_CONSUME`. O item e considerado "removido" assim que consumido (`poll`). A compactacao remove os itens ja consumidos para economizar espaco.
2. **Stream Mode (Log):** `RetentionPolicy.TIME_BASED`. Os itens persistem por um tempo determinado (`retentionTime`) independente do consumo. Isso permite que multiplos consumidores leiam o mesmo log em posicoes diferentes (leitura nao destrutiva).

Configuracao do modo Stream:

```java
NQueue.Options options = NQueue.Options.defaults()
    .withRetentionPolicy(NQueue.Options.RetentionPolicy.TIME_BASED)
    .withRetentionTime(Duration.ofHours(24)); // Retem mensagens por 24h

// A compactacao ocorrera apenas para mensagens mais antigas que 24h
try (NQueue<String> queue = NQueue.open(baseDir, "stream-topic", options)) {
    queue.offer("evento-1");
}
```

### Expiracao por tempo de escrita (`expireAfterWrite`)

Ortogonal a `RetentionPolicy`, o `expireAfterWrite` descarta itens cuja idade
(desde o `offer`) ultrapasse a duracao configurada, **independentemente de serem
consumidos**. O descarte e **oportunista**: a cada `poll`/`peek` o prefixo de
itens expirados na cabeca da fila e descartado silenciosamente (sem ser entregue)
e o primeiro item ainda valido e retornado. Como os timestamps sao monotonicos
(FIFO), os itens expirados sempre formam um prefixo contiguo na cabeca.

```java
NQueue.Options options = NQueue.Options.defaults()
    .withExpireAfterWrite(Duration.ofMinutes(10)); // descarta itens com mais de 10 min

try (NQueue<String> queue = NQueue.open(baseDir, "fila-com-expiracao", options)) {
    queue.offer("evento");
    // ... 11 minutos depois ...
    Optional<String> next = queue.poll(); // "evento" foi descartado; retorna o proximo valido (ou vazio)

    // Disparo manual: descarta o prefixo expirado e retorna quantos foram removidos.
    long removidos = queue.flushExpired();
}
```

Caracteristicas e limites:

- Funciona em conjunto com `DELETE_ON_CONSUME` e `TIME_BASED` (duracao `0` desabilita; padrao).
- O descarte apenas **avanca o cursor de consumo** (O(1) por item); o espaco fisico
  e recuperado depois pela compactacao automatica.
- Aplica-se somente ao **segmento duravel** (`data.log`). Itens em `MemoryBuffer`
  e entregas por **short-circuit** (handoff) nao sao expirados — passam a estar
  sujeitos a expiracao apenas quando se tornam duraveis.
- `size()`/`getRecordCount()` **nao** disparam varredura: itens expirados ainda nao
  varridos continuam contabilizados ate que um `poll`/`peek`/`flushExpired` os
  descarte. Para uma contagem exata pos-expiracao, chame `flushExpired()` antes.

## Offsets e retorno do offer

- Quando o item e persistido diretamente, `offer` retorna o **offset** (posicao) do registro no `data.log`.
- Quando a fila usa **buffer de memoria**, `offer` pode retornar **-1** (item ainda nao persistido).
- Quando o **short-circuit** esta ativo e ha consumidor aguardando, `offer` pode retornar `NQueue.OFFSET_HANDOFF` (valor `-2`).

**Regra pratica:** offsets >= 0 sao validos para `readAt/readRecordAt`. Valores negativos indicam entrega/estagio fora do `data.log`.

## Semantica de entrega

- **At-most-once:** ao retornar um item em `poll`, a fila avanca o cursor e persiste essa posicao. O item nao sera entregue novamente apos restart. Excecao: se o processo cai no instante em que a compactacao troca o arquivo, itens ja consumidos podem voltar; nenhum se perde.
- **Peek nao consome:** `peek()` e `peekRecord()` apenas inspecionam o proximo item.
- **Confianca na serializacao:** objetos devem ser `Serializable` e compataveis entre execucoes.
- **Item que nao serializa:** `offer` lanca `IOException`, com ou sem buffer de memoria, e so esse item e recusado. Uma
  `RuntimeException` da serializacao (por exemplo, `ConcurrentModificationException` de uma colecao alterada por outra
  thread) vem como causa. A excecao e uma `ObjectStreamException`, o que a separa de uma falha de disco: repetir so
  adianta depois de corrigir o objeto. Um `Error` sobe como esta.
- **Objeto mutavel:** o que e gravado e o estado do objeto durante o `offer`. Altera-lo depois que o `offer` voltou nao
  muda o registro, mesmo que ele ainda esteja no buffer; altera-lo durante o `offer` pode recusar o item ou gravar um
  estado intermediario. As excecoes sao a entrega direta (`withShortCircuit`), que passa ao consumidor o proprio objeto,
  sem copia, e o `peek()` de um item ainda no buffer, que devolve o proprio objeto.

### Interrupcao de thread

- Uma thread interrompida conclui a E/S normalmente, e o sinal continua ligado na volta: `poll` devolve o item, e
  `offer` grava. Confira `Thread.currentThread().isInterrupted()` depois de tratar o resultado.
- So a espera por item reage a interrupcao: `poll(timeout)` com a fila vazia volta logo, sem item.

### Falha de disco

- **Excecao quer dizer que nada aconteceu.** `offer` que lanca nao enfileirou, e pode ser repetido. `poll` que lanca nao
  consumiu, e o proximo `poll` traz o mesmo item. A unica excecao e a queda do processo logo depois de uma falha de
  sincronizacao: o disco pode ter ficado com o estado novo.
- Uma falha ao gravar o cursor sai do `poll` como `IOException`. Ate a 8.15.0, saia dentro de uma `RuntimeException`.
- **Buffer de memoria:** enquanto os itens em memoria nao puderem ser gravados, novos `offer` lancam `IOException`. Os
  ja aceitos continuam em memoria e sao tentados de novo.
- **`close()`** lanca `IOException` se restarem itens que nao puderam ser gravados. Os arquivos sao fechados mesmo
  assim, e esses itens nao estao no disco.
- **Ouvinte de estatistica que lanca** e compactacao que nao pode ser disparada nao afetam a operacao, que ja foi
  concluida: sai um `WARNING`, no maximo um por minuto.

### Fechamento

- **Pare os produtores antes do `close()`.** Com `withFsync(true)` e produtores que nao param de chamar `offer`, o
  `close()` pode nao voltar. Isso ja acontecia na 8.15.0.
- `offer` chamado durante o `close()` ou confirma, e o item fica gravado, ou lanca `ClosedChannelException`, e o item nao
  entra.
- Depois que o `close()` volta, a fila pode ser reaberta na hora, com qualquer tamanho.

**Ate a 8.15.0**, o fechamento podia perder itens ja confirmados, sem erro. Enquanto usar uma dessas versoes:

1. pare os produtores e espere que terminem antes de chamar `close()`;
2. entregue ao `offer` uma copia do objeto que nenhuma outra thread altera: com o buffer de memoria, uma excecao na
   serializacao perdia o lote inteiro, de ate 256 itens confirmados;
3. nao reabra logo depois do `close()` uma fila com varios GB por consumir: a compactacao podia continuar depois do
   fechamento e trocar o arquivo sob a fila ja reaberta.

### Queda de energia

- Com `withFsync(true)` (padrao), o que foi confirmado sobrevive a queda da maquina, exceto os itens ainda no buffer de
  memoria. Ha uma excecao, igual na 8.15.0: uma queda da maquina logo depois de uma compactacao pode trazer o log
  anterior de volta com o cursor novo. Itens consumidos voltam, e itens confirmados podem se perder.
- Sem fsync nao ha garantia: a queda da maquina pode perder itens confirmados. A queda so do processo nao e afetada.

### Recuperacao depois de uma falha

Ate a versao 8.15.0, uma interrupcao de thread podia fechar o arquivo da fila em uso. O sinal e a mesma fila lancar
`ClosedChannelException` (as vezes dentro de uma `RuntimeException`) em toda chamada. Nessas versoes:

1. Pare de usar a fila. Cada `poll` a mais pode pular um item, e com buffer de memoria os `offer` podem ser confirmados
   sem ser gravados.
2. Feche a fila e **nao a reabra ainda**. Reabrir com o `queue.meta` antigo pode descartar o que restou.
3. Copie so o `data.log` para um diretorio novo, com o nome da fila, **sem o `queue.meta`**.
4. Abra a copia. A fila e reconstruida pelo log, com tudo o que esta nele. Itens ja consumidos podem voltar.

Os itens dos `poll` que falharam nao voltam se o `close()` ja compactou o arquivo.

## Short-circuit (handoff direto)

Quando ativado (padrao), se a fila estiver vazia e houver consumidor aguardando em `poll`, um `offer` pode entregar diretamente para o consumidor sem gravar em disco. Isso reduz latencia, mas evita persistencia daquele item. O consumidor recebe o proprio objeto oferecido, sem serializar nem copiar: nao o altere depois. O indice do item entregue assim nao e gravado: fica um buraco na numeracao, e o numero volta a ser usado depois de reabrir a fila.

Para forcar persistencia antes da entrega:

```java
NQueue.Options options = NQueue.Options.defaults()
    .withShortCircuit(false);
```

## Buffer de memoria

Quando `withMemoryBuffer(true)`:

- Itens podem ser enfileirados em memoria e drenados para o `data.log` em lotes.
- Ajuda durante compaction ou alta contencao.
- O tamanho e controlado por `withMemoryBufferSize(int)`.
- Quando o buffer esta cheio, produtores podem bloquear ate haver espaco.
- O item e serializado dentro do `offer`, na thread do produtor e fora do lock da fila. Ate a 8.15.0, isso acontecia
  depois, na gravacao em lote.
- **O custo da serializacao e de quem chama o `offer`, e cresce com o tamanho do objeto.** Em media, 8 us com 600 B e
  59 us com 8 KB, numa placa ARM de 8 nucleos com JDK 21. Com 4 produtores, o p99 do `offer` foi de 58 us com 600 B a
  10 mil itens/s, e de 252 us com 8 KB a 3 mil itens/s; na 8.15.0, 13 e 25 us. Com produtores sem pausa, a vazao e
  maior que a da 8.15.0. As medidas estao no [CHANGELOG](CHANGELOG.md).
- Se a thread e sensivel a latencia, nao chame o `offer` nela: entregue o item a outra thread, que chama o `offer`, e
  nao altere o objeto ate la.
- Mantenha o consumidor acompanhando os produtores. Com ele muito atrasado e o buffer cheio, um `offer` pode parar por
  mais de 1 s enquanto a compactacao troca o arquivo. Acontece tambem na 8.15.0.
- Quando os itens em memoria nao podem ser gravados, `offer` lanca `IOException` em vez de aceitar mais um.
- Cada item em espera ocupa o objeto e os bytes serializados. Conte cerca do dobro de memoria por item em relacao a
  8.15.0; o tamanho do buffer continua em numero de itens.

## Compactacao

- Remove espaco de registros ja consumidos.
- Pode ser disparada por:
  - **waste threshold** (`withCompactionWasteThreshold`) ou
  - **intervalo de tempo** (`withCompactionInterval`).
- Usa arquivo temporario `data.log.compacting` e faz troca atomica. Se a copia falha, o arquivo atual e mantido.
- O `close()` espera a compactacao em andamento por ate 10 s; depois disso, ela e cancelada e o arquivo atual e mantido.
  A espera pelo cancelamento nao tem prazo: se a E/S travar no sistema de arquivos, o `close()` nao volta.

```mermaid
sequenceDiagram
participant Q as NQueue
participant Worker as CompactionWorker
participant DF as data.log
participant TMP as data.log.compacting
participant MF as queue.meta

Q->>Worker: maybeStartCompaction()
Worker->>DF: read(remainingRecords)
Worker->>TMP: write(compactedRecords)
Worker->>DF: replaceWith(TMP)
Worker->>MF: persistMeta(updatedOffsets)
```

## Opcoes avancadas (Options)

```java
NQueue.Options options = NQueue.Options.defaults()
    .withFsync(true) // durabilidade mais forte
    .withShortCircuit(false) // sem handoff direto
    .withMemoryBuffer(true)
    .withMemoryBufferSize(5000)
    .withCompactionWasteThreshold(0.3)
    .withCompactionInterval(Duration.ofMinutes(10))
    .withCompactionBufferSize(256 * 1024)
    .withLockTryTimeout(Duration.ofMillis(10))
    .withRevalidationInterval(Duration.ofMillis(100))
    .withMaintenanceInterval(Duration.ofSeconds(5))
    .withMaxSizeReconciliationInterval(Duration.ofMinutes(1))
    .withResetOnRestart(false);
```

### O que cada opcao controla

- `withFsync(boolean)`: solicita flush sincrono em operacoes criticas.
- `withShortCircuit(boolean)`: permite ou nao handoff direto para consumidores.
- `withMemoryBuffer(boolean)`: habilita buffer de memoria.
- `withMemoryBufferSize(int)`: capacidade do buffer em numero de itens.
- `withCompactionWasteThreshold(double)`: percentual de dados consumidos para disparar compactacao.
- `withCompactionInterval(Duration)`: intervalo minimo entre compactacoes.
- `withCompactionBufferSize(int)`: buffer usado na compactacao.
- `withLockTryTimeout(Duration)`: timeout ao tentar adquirir lock interno.
- `withRevalidationInterval(Duration)`: intervalo de revalidacao do modo memoria.
- `withMaintenanceInterval(Duration)`: intervalo de tarefas de manutencao.
- `withMaxSizeReconciliationInterval(Duration)`: intervalo maximo sem reconciliar tamanho.
- `withResetOnRestart(boolean)`: ignora `queue.meta` e reconstrui do `data.log`.

## Inspecao de registros (diagnostico)

Use `peekRecord` e `readRecordAt` para inspecionar metadados sem consumir.

```java
try (NQueue<String> queue = NQueue.open(baseDir, "audit")) {
    queue.offer("a");
    queue.offer("b");

    NQueueRecord head = queue.peekRecord().orElseThrow();
    System.out.println(head.meta().getIndex());
    System.out.println(head.meta().getClassName());

    long offset = queue.offer("c");
    if (offset >= 0) {
        NQueueReadResult read = queue.readRecordAt(offset).orElseThrow();
        System.out.println(read.getRecord().meta().getIndex());
        System.out.println("nextOffset=" + read.getNextOffset());
    }
}
```

## Metricas e validacao de ordem

A fila expõe contadores via `StatsUtils`:

- `NQueueMetrics.OFFERED_EVENT`
- `NQueueMetrics.PEEK_EVENT`
- `NQueueMetrics.POLL_EVENT`
- `nqueue.out_of_order`: contador interno para detectar violacoes de FIFO.

```java
try (NQueue<String> queue = NQueue.open(baseDir, "metrics")) {
    queue.offer("x");
    queue.poll();

    Long offered = queue.getStats().getCounterValueOrNull(NQueueMetrics.OFFERED_EVENT);
    Long outOfOrder = queue.getStats().getCounterValueOrNull("nqueue.out_of_order");
    System.out.println("offered=" + offered + ", outOfOrder=" + outOfOrder);
}
```

## Formato do registro (data.log)

Cada registro possui um cabecalho seguido do payload serializado:

```
[ MAGIC(4) ][ VER(1) ][ HEADER_LEN(4) ]
[ INDEX(8) ][ PAYLOAD_LEN(4) ][ CLASSNAME_LEN(2) ][ CLASSNAME(N) ]
[ PAYLOAD(PAYLOAD_LEN) ]
```

- `INDEX` e um indice sequencial interno.
- `CLASSNAME` e o nome canonico da classe serializada.

## Exemplo completo: produtor/consumidor

```java
import dev.nishisan.utils.queue.NQueue;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class NQueueDemo {
    public static void main(String[] args) throws Exception {
        Path baseDir = Path.of("/tmp/queues");

        try (NQueue<String> queue = NQueue.open(baseDir, "prod-cons")) {
            ExecutorService exec = Executors.newFixedThreadPool(2);

            exec.submit(() -> {
                try {
                    for (int i = 0; i < 10; i++) {
                        queue.offer("msg-" + i);
                        Thread.sleep(25);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            exec.submit(() -> {
                try {
                    for (int i = 0; i < 10; i++) {
                        queue.poll(5, TimeUnit.SECONDS)
                                .ifPresent(m -> System.out.println("consumiu=" + m));
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            exec.shutdown();
            exec.awaitTermination(30, TimeUnit.SECONDS);
        }
    }
}
```

## Exemplo: modo duravel estrito

```java
NQueue.Options options = NQueue.Options.defaults()
    .withShortCircuit(false)
    .withFsync(true);

try (NQueue<String> queue = NQueue.open(baseDir, "duravel", options)) {
    queue.offer("persistente");
    System.out.println(queue.poll().orElseThrow());
}
```

## Exemplo: buffer de memoria e compactacao agressiva

```java
NQueue.Options options = NQueue.Options.defaults()
    .withMemoryBuffer(true)
    .withMemoryBufferSize(2000)
    .withCompactionWasteThreshold(0.2)
    .withCompactionInterval(Duration.ofSeconds(5))
    .withFsync(false);

try (NQueue<Integer> queue = NQueue.open(baseDir, "burst", options)) {
    for (int i = 0; i < 1000; i++) {
        queue.offer(i);
    }
    while (!queue.isEmpty()) {
        queue.poll();
    }
}
```

## Integracao com NGrid

Veja `doc/ngrid/nqueue-integration.md` para detalhes de uso da `NQueue` como backend de fila distribuida.

