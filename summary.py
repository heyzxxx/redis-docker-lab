"""Print a small offline summary of a successful lab run (standard library only)."""

import argparse
import json
from pathlib import Path
from statistics import median


def show(data):
    print("Чтение включает декодирование. Медианы по числу повторов:", data["repeats"])
    print("  Записей   Формат       МиБ   Байт/зап.   Запись/с   Чтение/с")
    for count in data["sizes"]:
        for kind in ("string", "hash"):
            rows = [r for r in data["benchmark"] if r["records"] == count and r["format"] == kind]
            memory = median(r["memory"]["delta_bytes"] for r in rows)
            write = median(r["write"]["records_per_second"] for r in rows)
            read = median(r["read_decoded"]["records_per_second"] for r in rows)
            print(f"{count:9}   {kind:6} {memory / 2**20:9.2f} {memory / count:11.2f} {write:10.0f} {read:10.0f}")

    print("\nПосле SIGKILL       Первая группа   Вторая группа   Всего")
    for row in data["recovery"]:
        a, b = (row["cohorts"][k] for k in ("baseline", "after_checkpoint"))
        first, second = (item["verified_after_restart"] for item in (a, b))
        label = {"none": "Без сохранения", "aof": "AOF always", "rdb": "RDB"}[row["persistence"]]
        print(f"{label:18} {first:8}/{a['written']:<6} {second:8}/{b['written']:<6} {first + second:5}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path, help="JSON produced by lab.py")
    show(json.loads(parser.parse_args().file.read_text(encoding="utf-8")))
