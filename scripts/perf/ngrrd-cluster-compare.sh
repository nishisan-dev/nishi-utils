#!/usr/bin/env bash
# Compara o desempenho do cluster ngrrd entre a versão de referência (padrão v8.15.0) e a árvore atual (8.16),
# intercalando as execuções (ref, atual, ref, atual, ...) num host remoto via remote-mvn.sh.
# Uso e parâmetros: scripts/perf/README.md
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Uso: REMOTE_MVN=<caminho do remote-mvn.sh> ngrrd-cluster-compare.sh [opções]
  --host H          host remoto do remote-mvn.sh (padrão: cloud)
  --runs N          execuções por lado, intercaladas (padrão: 3)
  --ref REF         tag/commit de referência (padrão: v8.15.0)
  --tree DIR        árvore atual a medir (padrão: raiz do repositório onde o script está)
  --fencing LIST    off | on | off,on — modos medidos na árvore atual (padrão: off; 'on' exige a API da T7)
  --scenario LIST   write,open-burst,restart,leader ou all (padrão: all)
  --param K=V       propriedade do harness (-Dngrrd.perf.K=V); repetível. Ver o README
  --jvm-args "..."  argumentos da JVM do harness (padrão: -Xmx3g)
  --only SIDE       mede só 'ref' ou 'current' (para smoke)
  --out DIR         onde guardar logs e resultados (padrão: diretório temporário novo)
  --prepare-only    só monta a árvore da referência e sai
O caminho do remote-mvn.sh vem da variável de ambiente REMOTE_MVN.
USAGE
  exit 2
}

host=cloud; runs=3; ref=v8.15.0; tree=""; fencing=off; scenario=all; jvm_args="-Xmx3g"
only=""; out=""; prepare_only=0; params=()
while [ $# -gt 0 ]; do
  case "$1" in
    --host) host="$2"; shift 2;;
    --runs) runs="$2"; shift 2;;
    --ref) ref="$2"; shift 2;;
    --tree) tree="$2"; shift 2;;
    --fencing) fencing="$2"; shift 2;;
    --scenario) scenario="$2"; shift 2;;
    --param) params+=("$2"); shift 2;;
    --jvm-args) jvm_args="$2"; shift 2;;
    --only) only="$2"; shift 2;;
    --out) out="$2"; shift 2;;
    --prepare-only) prepare_only=1; shift;;
    -h|--help) usage;;
    *) echo "opção desconhecida: $1" >&2; usage;;
  esac
done

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
[ -n "$tree" ] || tree=$(cd "$script_dir/../.." && pwd)
: "${REMOTE_MVN:?defina REMOTE_MVN com o caminho do remote-mvn.sh}"
[ -x "$REMOTE_MVN" ] || { echo "REMOTE_MVN não é executável: $REMOTE_MVN" >&2; exit 2; }
[ -n "$out" ] || out=$(mktemp -d -t ngrrd-perf-XXXXXX)
mkdir -p "$out"

module=nishi-utils-ngrrd-cluster
perf_pkg=src/test/java/dev/nishisan/utils/oss/cluster/perf
ref_label=${ref#v}
ref_tree="$out/tree-$ref_label"

# Árvore da referência: git archive da tag + as classes do harness da árvore atual (só API comum às duas versões).
if [ ! -d "$ref_tree" ]; then
  mkdir -p "$ref_tree"
  git -C "$tree" archive "$ref" | tar -x -C "$ref_tree"
fi
mkdir -p "$ref_tree/$module/$perf_pkg"
cp "$tree/$module/$perf_pkg/"*.java "$ref_tree/$module/$perf_pkg/"
cp "$tree/$module/src/test/resources/logback-perf.xml" "$ref_tree/$module/src/test/resources/"
echo "[perf] árvore da referência pronta: $ref_tree" >&2
[ $prepare_only -eq 0 ] || exit 0

current_label=$(git -C "$tree" describe --tags --always --dirty 2>/dev/null || echo current)
current_label="current-$current_label"

# run_side <árvore> <rótulo> <fencing> <execução>: uma invocação do Maven mede todos os cenários pedidos.
run_side() {
  local dir="$1" label="$2" fenc="$3" run="$4"
  local props="-Dngrrd.perf.label=$label -Dngrrd.perf.fencing=$fenc -Dngrrd.perf.scenario=$scenario"
  local p
  for p in "${params[@]+"${params[@]}"}"; do props="$props -Dngrrd.perf.$p"; done
  echo "[perf] execução $run: $label (fencing=$fenc)" >&2
  local stderr_file="$out/run$run-$label-fencing-$fenc.remote.txt"
  set +e
  "$REMOTE_MVN" --host "$host" --dir "$dir" -- -pl "$module" test-compile \
    org.codehaus.mojo:exec-maven-plugin:3.5.0:exec \
    -Dexec.executable=java -Dexec.classpathScope=test \
    "-Dexec.args=$jvm_args -Dlogback.configurationFile=logback-perf.xml $props -cp %classpath dev.nishisan.utils.oss.cluster.perf.PerfMain" \
    >"$stderr_file" 2>&1
  local rc=$?
  set -e
  local log
  log=$(sed -n 's/^\[remote-mvn\] exit=[0-9]* log=//p' "$stderr_file" | tail -1)
  if [ -z "$log" ] || [ ! -f "$log" ]; then
    echo "[perf] sem log do remote-mvn para $label (exit=$rc); veja $stderr_file" >&2
    return 0
  fi
  cp "$log" "$out/run$run-$label-fencing-$fenc.log"
  # Cada linha NGRRD_PERF_RESULT {json} vira uma linha jsonl com a execução e o log de origem.
  grep -o 'NGRRD_PERF_RESULT {.*}' "$log" | sed "s/^NGRRD_PERF_RESULT {/{\"run\":$run,/" >> "$out/results.jsonl" || \
    echo "[perf] nenhum NGRRD_PERF_RESULT em $log (exit=$rc)" >&2
}

: > "$out/results.jsonl"
for run in $(seq 1 "$runs"); do
  if [ "$only" != "current" ]; then run_side "$ref_tree" "$ref_label" off "$run"; fi
  if [ "$only" != "ref" ]; then
    IFS=',' read -ra modes <<< "$fencing"
    for mode in "${modes[@]}"; do
      run_side "$tree" "$current_label" "$mode" "$run"
    done
  fi
done

python3 -I "$script_dir/summarize.py" "$out/results.jsonl" "$ref_label" | tee "$out/summary.md"
echo "[perf] resultados em $out" >&2
