#!/usr/bin/env python3
"""Resume results.jsonl do harness de desempenho: média e desvio por cenário/rótulo/métrica.

Uso: summarize.py results.jsonl <rótulo-da-referência>
A coluna "Δ vs ref" é a variação percentual da média em relação à referência; "ruído ref" é o desvio da
referência em % da sua média (a regressão só conta acima disso); "máx" é o maior valor entre as execuções
(útil nas métricas de cauda, como o máximo do ack de checkpoint).
"""
import json
import statistics
import sys
from collections import defaultdict

# (cenário, métrica, menor é melhor)
METRICS = {
    "sustained-write": ["samplesPerSec", "iterationP99Ms", "writeBatchP50Ms", "writeBatchP99Ms",
                        "iterationMaxMs", "failedIterations", "checkpointP99Ms", "checkpointMaxMs"],
    "open-burst": ["totalMs", "opensPerSec", "openP50Ms", "openP99Ms", "openMaxMs"],
    "restart-recovery": ["recoveryAfterStartMs", "recoveryAfterCloseMs", "restartMs", "meshAndCatalogReadyMs",
                         "clientNotOpenRetries", "clientOpensDuringRecovery", "failedIterations",
                         "baselineCheckpointP99Ms", "baselineCheckpointMaxMs", "checkpointP99Ms", "checkpointMaxMs",
                         "checkpointHealthyP99Ms", "checkpointHealthyMaxMs",
                         "checkpointVictimP99Ms", "checkpointVictimMaxMs"],
    "restart-scale": ["victimSeries", "recoveryAfterStartMs", "recoveryAfterCloseMs", "stopMs", "startMs",
                      "meshAndCatalogReadyMs", "clientOpensDuringRecovery", "clientNotOpenRetries", "reopenFromJournal",
                      "failedIterations", "samplesFailed", "baselineIterationP50Ms", "createMs", "heapUsedMbAfterCreate",
                      "baselineCheckpointP99Ms", "baselineCheckpointMaxMs", "checkpointP99Ms", "checkpointMaxMs",
                      "checkpointHealthyP99Ms", "checkpointHealthyMaxMs",
                      "checkpointVictimP99Ms", "checkpointVictimMaxMs"],
    "leader-switch": ["newLeaderElectedMs", "stallMs", "windowP99Ms", "failedIterations",
                      "baselineCheckpointP99Ms", "checkpointP99Ms", "checkpointMaxMs"],
    "handback": ["handbackMs", "meshStableMs", "stallMs", "windowP99Ms", "failedIterations",
                 "checkpointP99Ms", "checkpointMaxMs"],
}


def label_of(row):
    return f'{row["label"]} (fencing={row.get("fencing", "off")})'


def main():
    path, ref_label = sys.argv[1], sys.argv[2]
    rows = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    if not rows:
        print("Nenhum resultado em", path)
        return 1

    values = defaultdict(list)
    problems = defaultdict(list)
    for row in rows:
        key = (row["scenario"], label_of(row))
        status = row.get("status")
        if status:
            problems[key].append(status)
            continue
        for metric in METRICS.get(row["scenario"], []):
            if metric in row and isinstance(row[metric], (int, float)):
                values[(row["scenario"], label_of(row), metric)].append(float(row[metric]))

    ref_prefix = f"{ref_label} ("
    print("| cenário | métrica | lado | n | média | desvio | máx | Δ vs ref | ruído ref |")
    print("|---|---|---|---|---|---|---|---|---|")
    for scenario, metrics in METRICS.items():
        labels = sorted({k[1] for k in values if k[0] == scenario},
                        key=lambda l: (not l.startswith(ref_prefix), l))
        for metric in metrics:
            ref_values = next((values[(scenario, l, metric)] for l in labels
                               if l.startswith(ref_prefix) and (scenario, l, metric) in values), None)
            ref_mean = statistics.fmean(ref_values) if ref_values else None
            ref_sd = statistics.stdev(ref_values) if ref_values and len(ref_values) > 1 else 0.0
            for label in labels:
                data = values.get((scenario, label, metric))
                if not data:
                    continue
                mean = statistics.fmean(data)
                sd = statistics.stdev(data) if len(data) > 1 else 0.0
                delta = noise = ""
                if ref_mean and not label.startswith(ref_prefix):
                    delta = f"{(mean - ref_mean) / ref_mean * 100:+.1f}%"
                    noise = f"{ref_sd / ref_mean * 100:.1f}%"
                print(f"| {scenario} | {metric} | {label} | {len(data)} | {mean:.3f} | {sd:.3f} | {max(data):.3f} "
                      f"| {delta} | {noise} |")
    for (scenario, label), statuses in sorted(problems.items()):
        print(f"\n* {scenario} / {label}: {len(statuses)} execução(ões) sem medição ({', '.join(sorted(set(statuses)))})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
