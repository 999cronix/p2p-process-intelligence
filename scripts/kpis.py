"""KPIs aus dem Gold-Event-Log nachrechnen (ohne Databricks und Celonis).

Nutzung: python scripts/kpis.py activities.csv
Erwartet die Spalten CASE_KEY, ACTIVITY_EN, EVENT_TIME, SORTING_FLAG.
Der Export darf unbereinigt sein: Duplikate und Zeitstempel außerhalb
2018-2020 werden wie im Silver-Layer entfernt.
"""
import csv
import statistics
import sys
from collections import defaultdict
from datetime import datetime

PO, GR, IR, CLEAR = ("Create Purchase Order Item", "Record Goods Receipt",
                     "Record Invoice Receipt", "Clear Invoice")
REWORK = {"Change Price", "Change Quantity", "Set Payment Block",
          "Cancel Invoice Receipt", "Delete Purchase Order Item"}


def in_order(seq, *steps):
    it = iter(seq)
    return all(step in it for step in steps)


def days(timestamp):
    return datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp() / 86400


def main(path):
    seen, cases = set(), defaultdict(list)
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            key = (row["CASE_KEY"], row["ACTIVITY_EN"], row["EVENT_TIME"])
            if key in seen or not "2018" <= row["EVENT_TIME"][:4] <= "2020":
                continue
            seen.add(key)
            cases[key[0]].append((int(row["SORTING_FLAG"]), key[1], days(key[2])))

    total = len(cases)
    traces = [sorted(events) for events in cases.values()]
    seqs = [[activity for _, activity, _ in trace] for trace in traces]
    lead = []
    for trace in traces:
        first = {}
        for _, activity, time in trace:
            first.setdefault(activity, time)
        if PO in first and GR in first:
            lead.append(first[GR] - first[PO])
    durations = [max(t for *_, t in trace) - min(t for *_, t in trace) for trace in traces]

    def share(condition):
        return f"{100 * sum(map(condition, seqs)) / total:.1f} %"

    print(f"Events: {len(seen)} | Cases: {total}")
    print(f"Durchlaufzeit Mittel/Median: {statistics.mean(durations):.1f} / {statistics.median(durations):.1f} Tage")
    print(f"Lieferzeit (PO bis Wareneingang): {statistics.mean(lead):.1f} Tage")
    print("First Time Right:", share(lambda s: not REWORK & set(s)))
    print("Conformance:", share(lambda s: s[0] == PO and s[-1] == CLEAR and in_order(s, PO, GR, IR, CLEAR)))
    print("Zahlsperre aufgehoben:", share(lambda s: "Remove Payment Block" in s))
    print("Maverick Buying:", share(lambda s: in_order(s, "Vendor creates invoice", PO)))
    print("Endet bei Bestellung:", share(lambda s: s[-1] == PO))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    main(sys.argv[1])
