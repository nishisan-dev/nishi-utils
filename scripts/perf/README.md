# Harness de comparação de desempenho do cluster ngrrd (T12 da 8.16.0)

Compara a versão de referência (padrão `v8.15.0`) com a árvore atual, **na mesma máquina e com a mesma
configuração**, intercalando as execuções (ref, atual, ref, atual, ...) e reportando média e desvio.

## Peças

| Arquivo | Papel |
|---|---|
| `nishi-utils-ngrrd-cluster/src/test/java/dev/nishisan/utils/oss/cluster/perf/PerfMain.java` | ponto de entrada (`main`), não é teste JUnit |
| `.../perf/PerfScenarios.java` | os cenários do gate |
| `.../perf/PerfCluster.java`, `PerfWorkload.java`, `PerfSupport.java` | cluster in-process, carga de escrita, estatística e saída |
| `.../perf/PerfCheckpointProbe.java` | sonda do ack de `CHECKPOINT` (p99 e máximo) durante a carga |
| `.../perf/PerfVersionAdapter.java` | **único** ponto que depende da versão (cerca por escritor da T7, por reflexão) |
| `nishi-utils-ngrrd-cluster/src/test/resources/logback-perf.xml` | log só de erros, para o resultado não se perder |
| `scripts/perf/ngrrd-cluster-compare.sh` | orquestração (monta a árvore da referência, roda, extrai) |
| `scripts/perf/summarize.py` | tabela com média, desvio e variação sobre a referência |

O harness usa só API presente nas duas versões e fica fora da suíte normal: a classe `PerfMain` não casa com o
padrão do surefire (`*Test`) e só roda via `exec:exec`. O script copia as classes do harness para a árvore da
referência (`git archive`) antes de rodar.

**Por que não é um teste JUnit:** o surefire está com `redirectTestOutputToFile`, que esconde o stdout do teste e
não pode ser desligado pela linha de comando (a configuração explícita do POM vence). Rodando como processo
próprio (`org.codehaus.mojo:exec-maven-plugin:exec`), o stdout vai direto para o log do Maven e o resultado sai na
linha `NGRRD_PERF_RESULT {json}`, que o script extrai. Também é gravado em `target/ngrrd-perf/results.jsonl`.

## Como rodar

O caminho do `remote-mvn.sh` (que serializa por host) vem da variável de ambiente `REMOTE_MVN`:

```bash
export REMOTE_MVN=<caminho do remote-mvn.sh>

# gate completo: 3 execuções de cada lado, intercaladas, todos os cenários
scripts/perf/ngrrd-cluster-compare.sh --host cloud --runs 3 --out <diretório de resultados>

# 8.16 com e sem cerca por escritor (a 8.15.0 só tem o modo "off")
scripts/perf/ngrrd-cluster-compare.sh --host cloud --runs 3 --fencing off,on

# restart em escala (cenário à parte: precisa de heap maior)
scripts/perf/ngrrd-cluster-compare.sh --host cloud --runs 3 --fencing off,on --scenario restart-scale \
  --jvm-args "-Xmx12g" --out <diretório>

# só montar a árvore da referência
scripts/perf/ngrrd-cluster-compare.sh --prepare-only --out <diretório>
```

Cada invocação do Maven mede todos os cenários pedidos num só processo; a cloud é compartilhada e o
`remote-mvn.sh` trava por host, então uma execução entra na fila atrás das demais. Resultado em
`<out>/results.jsonl` (um JSON por cenário e execução), `<out>/summary.md` (a tabela) e um log por execução.

### Opções do script

`--host`, `--runs`, `--ref` (tag/commit de referência), `--tree` (árvore atual), `--fencing off|on|off,on`,
`--scenario write,open-burst,restart,leader,restart-scale|all` (`all` = os quatro primeiros), `--jvm-args` (padrão `-Xmx3g`), `--only ref|current`,
`--param K=V` (repetível, vira `-Dngrrd.perf.K=V`).

### Parâmetros (`--param`)

| Parâmetro | Padrão | Cenário | Significado |
|---|---|---|---|
| `series` | 3000 (write), 2000 (restart, leader) | write, restart, leader | séries abertas e escritas |
| `durationSec` / `warmupSec` | 60 / 10 | write | janela medida / aquecimento |
| `openCount` | 10000 | open-burst | séries pré-criadas e reabertas na rajada |
| `burstParallelism` | 32 | open-burst | OPENs concorrentes da rajada |
| `baselineSec` | 15 | restart, leader | tempo escrevendo antes do evento |
| `afterSec` | 30 (restart), 15 (leader) | restart, leader | cauda depois da recuperação/estabilização |
| `degradedSec` | 10 | leader | tempo com o líder antigo fora, antes do retorno |
| `recoveryTimeoutSec` | 180 | restart | teto de espera pela recuperação |
| `writers` | 4 | todos | threads de escrita |
| `openParallelism` | 16 | todos | threads que abrem as séries |
| `requestTimeoutSec` | 10 | todos | timeout de cada RPC do cliente (uma escrita em voo para um nó caído pode levar esse tempo) |
| `rebalance` | false | todos | rebalance dos storage nodes (desligado nas duas versões) |
| `checkpointProbesPerNode` | 2 | com escrita | séries sondadas por nó dono pela sonda de checkpoint |
| `checkpointIntervalMs` | 100 | com escrita | pausa entre dois `checkpoint()` de cada série sondada |
| `scaleSeries` | 40000 | restart-scale | séries criadas (o nó reiniciado fica com `peso/(peso+2)` delas) |
| `scaleWeight` | 8 | restart-scale | peso do nó 1 (o reiniciado) na distribuição `WEIGHT`; os outros têm peso 1 |
| `scaleRows5m` / `scaleRows1h` | 288 / 168 | restart-scale | linhas das duas RRAs na geometria reduzida |
| `scaleBaselineSec` / `scaleAfterSec` | 30 / 30 | restart-scale | escrita antes da queda / cauda depois da recuperação |
| `scaleRecoveryTimeoutSec` | 1800 | restart-scale | teto de espera pela recuperação |
| `scaleOpenParallelism` | 32 | restart-scale | threads que criam as séries |
| `scaleInspectTimeoutSec` | 8 | restart-scale | prazo da inspeção dos participantes na criação (o padrão do nó é 2 s) |

Fixos: 3 storage nodes em loopback, `bufferFullPolicy=BLOCK` (**SPILL desligado**, item 5 do gate) e
`writeFailureReporting=MARKS`.

### Cerca por escritor (`--fencing on`)

Só na 8.16. O cliente sobe com `requireFencing(true)` e toda série é aberta com `WriterOptions.epoch(e)`; a
época é um contador manual do harness (começa em 1), e não `acquireWriterEpoch`, que exige o `writer-epoch-init`
do registrador e custa um RTT por troca de posse, fora do caminho medido. No `open-burst`, a época sobe antes da
rajada (`epochAdvanced=true`): cada OPEN da rajada sobe o `storedEpoch` da série no dono, com o commit síncrono do
journal antes do OK. Na árvore da 8.15.0 o modo `on` sai como `status=SKIPPED_FENCING_UNSUPPORTED`.

O `PerfVersionAdapter` resolve essa API por reflexão, de modo que o mesmo arquivo compila nas duas árvores.

### Ack de `CHECKPOINT`

Nos cenários com escrita, uma sonda chama `checkpoint()` em laço em até `checkpointProbesPerNode` séries de cada
nó dono, entre as que a carga escreve. A latência é a do `checkpoint()` inteiro (drenagem das amostras pendentes
da série mais o RPC `CHECKPOINT` até o storage confirmar). Cada linha traz `<prefixo>Count`, `P50Ms`, `P99Ms`,
`MaxMs` e `Failed`:

- `sustained-write`: `checkpoint*` na janela medida;
- `restart-recovery` e `restart-scale`: `baselineCheckpoint*` (antes da queda), `checkpoint*` (todas as séries
  sondadas, da queda em diante), `checkpointHealthy*` (só as dos outros nós, no mesmo período) e
  `checkpointVictim*` (só as do nó reiniciado, chamadas iniciadas depois do start: a reabertura delas);
- `leader-switch` e `handback`: `checkpoint*` na janela do evento e `baselineCheckpoint*` antes da troca.

## Cenários e como ler

Todos os tempos em milissegundos. Uma "iteração" escreve um passo (2 amostras COUNTER por série) em todas as
séries e chama `flushAll`; a latência dela é o tempo até o storage confirmar a última amostra.

1. **`sustained-write`** (item 1): `samplesPerSec` (maior é melhor), `iterationP99Ms`, `writeBatchP50Ms`/`P99Ms`
   (histograma de `WRITE_BATCH` do cliente: p50/p99 sobre a janela recente do histograma, máximo desde a conexão).
   Critério: sem regressão acima do ruído (coluna `ruído ref` do resumo).
2. **`open-burst`** (item 2): um cliente novo reabre `openCount` séries já existentes; `totalMs`, `openP99Ms`.
   `epochAdvanced=true` só com `--fencing on` (a rajada sobe a época de todas as séries); sem cerca, a rajada é a
   mesma da 8.15.0.
3. **`restart-recovery`** (item 3): derruba e sobe um nó não-líder dono de séries, com o cliente escrevendo.
   `recoveryAfterStartMs` = do fim do `start` do nó até a primeira iteração "limpa" seguida de outras 3
   (sem falha, sem `NOT_OPEN` do cliente e com duração até `max(3 x mediana de antes, 200 ms)`). Na 8.15.0 é a
   tempestade de OPEN do cliente; na 8.16 é a reabertura pelo journal (`reopenFromJournal` aparece só nela).
   Critério: a 8.16 mais rápida. `recovered=false` e `-1` = não recuperou dentro de `recoveryTimeoutSec`.
   `clientOpensDuringRecovery` = OPENs que o cliente mandou da queda até o fim (a tempestade da 8.15.0);
   `stopMs`/`startMs` separam o fechamento e a subida do nó; `node.reopen.*`/`node.notOpen.*` são os contadores
   de reabertura do nó reiniciado.

   **`restart-scale`** (item 3 em escala): o mesmo restart, com o nó 1 dono de dezenas de milhares de séries
   (`victimSeries`), para comparar com a referência de campo (reabertura pelo cliente de ~860 mil séries num
   cluster de cliente). O limite é a **criação** das séries no cluster in-process: na VM x86 de 8 vCPUs ela fica
   em ~80 séries/s (~35/s com cerca), concentrada no nó com peso, e mais concorrência só estoura a inspeção da
   criação. Com o padrão de 40 mil séries (32 mil no nó reiniciado), a criação leva ~8 min por execução; o
   resultado se compara por série e se extrapola para a escala de campo. Para caber num host só:
   - **distribuição `WEIGHT`:** o nó 1 (não líder) tem peso `scaleWeight` e fica com `peso/(peso+2)` das séries;
   - **teto de handles:** `maxOpenHandles` de cada nó sobe para 1,2 x `scaleSeries`, para que o LRU de handles
     não interfira (o padrão é 10 000);
   - **geometria reduzida:** o mesmo `iface-traffic-blob` com 288/168 linhas nas RRAs (~12 KB por série em vez
     de ~346 KB). O efeito do tamanho da imagem na reabertura fica **fora** desta medida;
   - **criação:** o prazo da inspeção dos participantes sobe para `scaleInspectTimeoutSec` e a preparação repete
     até 5 vezes um OPEN que falhe (só na criação; a rajada do `open-burst` não repete);
   - **heap:** rode com `--jvm-args "-Xmx12g"` (cluster de 3 nós e cliente no mesmo processo;
     `heapUsedMbAfterCreate` diz quanto foi usado).

   Também traz `createMs` (criação das séries) e `baselineIterationP50Ms` (uma iteração escreve todas as séries).
4. **`leader-switch`** e **`handback`** (item 4): com o nó 0 (maior prioridade) líder, ele é derrubado e depois
   devolvido. `leader-switch`: `newLeaderElectedMs`, `stallMs` (iteração mais lenta que se sobrepõe à janela),
   `windowP99Ms`. Só escreve nas séries que o líder derrubado **não** possui (o campo `seriesWritten` diz
   quantas): sem rebalance, as séries dele ficam indisponíveis até o nó voltar, e isso esconderia a troca de
   liderança. `handback`: `meshStableMs`, `handbackMs` (tempo até o nó 0 voltar a ser líder; `leaderReturned`
   diz se voltou em 90 s), `stallMs`, `windowP99Ms`. `baselineIterationP99Ms` é a referência de antes.
5. **SPILL desligado**: ver os parâmetros fixos acima.

A tabela do `summarize.py` traz, por métrica e por lado, `n`, média, desvio (amostral), o maior valor entre as
execuções (`máx`), a variação da média sobre a referência e o **ruído da referência** (desvio em % da média).
Uma variação dentro do ruído não é regressão.
Com `--runs 3`, o desvio é estimativa grosseira: prefira mais execuções para métricas ruidosas (cauda, `stall`).


## Smoke

Para só provar que compila e extrai o resultado, num host pequeno:

```bash
scripts/perf/ngrrd-cluster-compare.sh --host <opi> --runs 1 --param series=100 --param openCount=100 \
  --param durationSec=5 --param warmupSec=2 --param baselineSec=3 --param afterSec=3 --param degradedSec=3 \
  --jvm-args "-Xmx1g"
```

Os números de um smoke não dizem nada sobre desempenho.
