"""Akış ilerleme günlüğünü özetler: python analiz/akis_ozet.py kanit/akis-progress-*.jsonl"""
import json, statistics as st, sys


def yuzdelik(x, p):
    x = sorted(x)
    return x[min(len(x) - 1, int(p * len(x)))]


for yol in sys.argv[1:]:
    g = {}
    for l in open(yol, encoding="utf-8"):
        p = json.loads(l)
        g.setdefault(p["name"], []).append(p)
    for ad, ps in sorted(g.items()):
        ps = ps[1:] or ps                          # ilk yığın: soğuk başlangıç
        gir = sum(p["numInputRows"] for p in ps)
        dus = sum(s["numRowsDroppedByWatermark"] for p in ps for s in p["stateOperators"])
        T = [p["durationMs"]["triggerExecution"] for p in ps]
        print(yol, ad, "yığın", len(ps), "girdi", gir, "düşen", dus, f"%{100*dus/max(gir,1):.3f}",
              "yığın ms p50/p99", yuzdelik(T, .5), yuzdelik(T, .99),
              {k: round(st.median(p["durationMs"].get(k, 0) for p in ps)) for k in ps[0]["durationMs"]},
              [(s["operatorName"], s["numRowsTotal"], s["memoryUsedBytes"] // 1000, "kB", s["commitTimeMs"]) for s in ps[-1]["stateOperators"]])
