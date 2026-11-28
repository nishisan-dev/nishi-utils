# Harness de comparação de desempenho do cluster ngrrd (T12 da 8.16.0)

Compara a versão de referência (padrão `v8.15.0`) com a árvore atual, **na mesma máquina e com a mesma
configuração**, intercalando as execuções (ref, atual, ref, atual, ...) e reportando média e desvio.

## Peças

| Arquivo | Papel |
|---|---|
| `nishi-utils-ngrrd-cluster/src/test/java/dev/nishisan/utils/oss/cluster/perf/PerfMain.java` | ponto de entrada (`main`), não é teste JUnit |
| `.../perf/PerfScenarios.java` | os cenários do gate |
| `.../perf/PerfCluster.java`, `PerfWorkload.java`, `PerfSupport.java` | cluster in-process, carga de escrita, estatística e saída |
| `.../perf/PerfVersionAdapter.java` | **único** ponto que depende da versão (fencing da T7) |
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

# 8.16 com e sem fencing (o "on" só mede depois da T7; antes disso sai SKIPPED_FENCING_API_PENDING)
scripts/perf/ngrrd-cluster-compare.sh --host cloud --runs 3 --fencing off,on

# só montar a árvore da referência
scripts/perf/ngrrd-cluster-compare.sh --prepare-only --out <diretório>
```

Cada invocação do Maven mede todos os cenários pedidos num só processo; a cloud é compartilhada e o
`remote-mvn.sh` trava por host, então uma execução entra na fila atrás das demais. Resultado em
`<out>/results.jsonl` (um JSON por cenário e execução), `<out>/summary.md` (a tabela) e um log por execução.

### Opções do script

`--host`, `--runs`, `--ref` (tag/commit de referência), `--tree` (árvore atual), `--fencing off|on|off,on`,
`--scenario write,open-burst,restart,leader|all`, `--jvm-args` (padrão `-Xmx3g`), `--only ref|current`,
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

Fixos: 3 storage nodes em loopback, `bufferFullPolicy=BLOCK` (**SPILL desligado**, item 5 do gate) e
`writeFailureReporting=MARKS`.

## Cenários e como ler

Todos os tempos em milissegundos. Uma "iteração" escreve um passo (2 amostras COUNTER por série) em todas as
séries e chama `flushAll`; a latência dela é o tempo até o storage confirmar a última amostra.

1. **`sustained-write`** (item 1): `samplesPerSec` (maior é melhor), `iterationP99Ms`, `writeBatchP50Ms`/`P99Ms`
   (histograma de `WRITE_BATCH` do cliente; é cumulativo desde a conexão, então inclui o aquecimento).
   Critério: sem regressão acima do ruído (coluna `ruído ref` do resumo).
2. **`open-burst`** (item 2): um cliente novo reabre `openCount` séries já existentes; `totalMs`, `openP99Ms`.
   `epochAdvanced=false` enquanto a T7 não existir: a rajada equivale à da 8.15.0, sem época nova.
3. **`restart-recovery`** (item 3): derruba e sobe um nó não-líder dono de séries, com o cliente escrevendo.
   `recoveryAfterStartMs` = do fim do `start` do nó até a primeira iteração "limpa" seguida de outras 3
   (sem falha, sem `NOT_OPEN` do cliente e com duração até `max(3 x mediana de antes, 200 ms)`). Na 8.15.0 é a
   tempestade de OPEN do cliente; na 8.16 é a reabertura pelo journal (`reopenFromJournal` aparece só nela).
   Critério: a 8.16 mais rápida. `recovered=false` e `-1` = não recuperou dentro de `recoveryTimeoutSec`.
4. **`leader-switch`** e **`handback`** (item 4): com o nó 0 (maior prioridade) líder, ele é derrubado e depois
   devolvido. `leader-switch`: `newLeaderElectedMs`, `stallMs` (iteração mais lenta que se sobrepõe à janela),
   `windowP99Ms`. Só escreve nas séries que o líder derrubado **não** possui (o campo `seriesWritten` diz
   quantas): sem rebalance, as séries dele ficam indisponíveis até o nó voltar, e isso esconderia a troca de
   liderança. `handback`: `meshStableMs`, `handbackMs` (tempo até o nó 0 voltar a ser líder; `leaderReturned`
   diz se voltou em 90 s), `stallMs`, `windowP99Ms`. `baselineIterationP99Ms` é a referência de antes.
5. **SPILL desligado**: ver os parâmetros fixos acima.

A tabela do `summarize.py` traz, por métrica e por lado, `n`, média, desvio (amostral), variação da média sobre a
referência e o **ruído da referência** (desvio em % da média). Uma variação dentro do ruído não é regressão.
Com `--runs 3`, o desvio é estimativa grosseira: prefira mais execuções para métricas ruidosas (cauda, `stall`).

## Ponto de extensão pendente: fencing da T7

A API de cliente com época de escritor (`WriterOptions`) ainda não existe. Tudo que depende dela está em
`PerfVersionAdapter`:

1. `fencingSupported()` devolve `false`: com `--fencing on` o harness emite `status=SKIPPED_FENCING_API_PENDING`
   em vez de medir;
2. `open(..., fenced)` deve abrir com as opções que carregam a época quando `fenced` for verdadeiro;
3. `advanceEpoch(client)` deve forçar a troca de época antes da rajada do `open-burst`.

Depois de completar esses três pontos, `--fencing off,on` mede a 8.16 nos dois modos e compara com a 8.15.0.

## Smoke

Para só provar que compila e extrai o resultado, num host pequeno:

```bash
scripts/perf/ngrrd-cluster-compare.sh --host <opi> --runs 1 --param series=100 --param openCount=100 \
  --param durationSec=5 --param warmupSec=2 --param baselineSec=3 --param afterSec=3 --param degradedSec=3 \
  --jvm-args "-Xmx1g"
```

Os números de um smoke não dizem nada sobre desempenho.
