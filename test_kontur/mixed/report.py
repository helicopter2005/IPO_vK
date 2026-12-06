"""Build Markdown tables and PNG charts from a customer benchmark results directory."""

import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

WEB, POLL = "webhook", "poll"
PALETTE = {WEB: "#155ab8", POLL: "#8749a4"}


def load(directory, file):
    with (directory / (file + ".csv")).open(newline="", encoding="utf-8-sig") as handle:
        return list(csv.DictReader(handle))


def quantile(values, fraction):
    ordered = sorted(values)
    return ordered[math.ceil(fraction * len(ordered)) - 1] if ordered else math.nan


def cell(value):
    if value is None or value == "" or isinstance(value, float) and not math.isfinite(value):
        return "—"
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


def table(headers, rows):
    return "\n".join(
        [
            "| " + " | ".join(headers) + " |",
            "| " + " | ".join("---" for _ in headers) + " |",
            *("| " + " | ".join(map(cell, row)) + " |" for row in rows),
        ]
    )


def seconds(value):
    return float(value) / 1000 if value else math.nan


def save(fig, directory, name):
    for ax in fig.axes:
        ax.grid(axis="y", alpha=0.25)
        ax.spines[["right", "top"]].set_visible(False)
        ax.set_axisbelow(True)
    fig.savefig(directory / name, dpi=160, bbox_inches="tight")
    plt.close(fig)


def actual_traffic(events, first, last, started):
    """Count sent HTTP requests and events that actually reached the inbox via polling."""
    bins = {WEB: defaultdict(int), POLL: defaultdict(int)}
    for row in events:
        if row["channel"] == WEB and row["http_code"]:
            bins[WEB][int(float(row["sent_seconds"]) // 60)] += 1
        if row["received_via"] == POLL and row.get("received_at"):
            instant = datetime.fromisoformat(row["received_at"])
            bins[POLL][int((instant - started).total_seconds() // 60)] += 1
    minutes = range(int(first // 60), int(last // 60) + 1)
    return minutes, bins


def mixed_chart(directory, scope, events, queue, milestones, start):
    fig, axes = plt.subplots(3, 1, figsize=(12, 9), layout="constrained")
    first = min(float(row["seconds"]) for row in milestones)
    last = max(float(row["seconds"]) for row in milestones)
    minutes, traffic = actual_traffic(events, first, last, start)
    for mode, label in ((WEB, "Отправлено вебхуков"), (POLL, "Принято через опрос")):
        axes[0].step(
            minutes,
            [traffic[mode][index] for index in minutes],
            where="post",
            label=label,
            color=PALETTE[mode],
        )
    for row in milestones:
        if row["marker"] == "publish":
            axes[0].axvline(float(row["seconds"]) / 60, color="#556577", alpha=0.48, linestyle="--")
    axes[0].set(title="Поток по минутным интервалам", ylabel="событий/мин", xlabel="минута прогона")
    axes[0].legend()
    phases = list(dict.fromkeys(row["phase"] for row in scope))
    for mode, label in ((WEB, "Вебхук"), (POLL, "Опрос")):
        values = {
            row["phase"]: seconds(row["e2e_p95_ms"]) for row in scope if row["channel"] == mode
        }
        axes[1].plot(
            phases,
            [values.get(phase, math.nan) for phase in phases],
            "o-",
            label=label,
            color=PALETTE[mode],
        )
    axes[1].tick_params(axis="x", labelrotation=28)
    axes[1].set(title="Сквозной p95 по этапам", ylabel="секунды")
    axes[1].legend()
    rows = [row for row in queue if first <= float(row["seconds"]) <= last]
    axes[2].plot(
        [float(row["seconds"]) / 60 for row in rows],
        [int(row["ready"]) for row in rows],
        color="#af451d",
    )
    axes[2].set(
        title="Готовые задачи в очереди PostgreSQL", ylabel="задачи", xlabel="минута прогона"
    )
    save(fig, directory, "01-mixed.png")


def bulk_chart(directory, bulk):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4), layout="constrained")
    for ax, mode, label in zip(
        axes,
        ("full", "incremental"),
        ("Первичное чтение", "Чтение после 100 изменений"),
        strict=True,
    ):
        rows = [row for row in bulk if row["mode"] == mode]
        good = [row for row in rows if row["tick_completed"] == "True"]
        timed_out = [row for row in rows if row["tick_completed"] != "True"]
        ax.plot(
            [int(row["inventory"]) for row in good],
            [float(row["from_due_s"]) for row in good],
            "o-",
            color="#155ab8",
        )
        if timed_out:
            ax.scatter(
                [int(row["inventory"]) for row in timed_out],
                [float(row["from_due_s"]) for row in timed_out],
                marker="x",
                color="#b62424",
                label="таймаут наблюдения",
            )
            ax.legend()
        ax.set(
            title=label,
            xscale="log",
            xlabel="записей в источнике",
            ylabel="секунд от срока запуска опроса",
        )
    save(fig, directory, "02-inventory.png")


def fault_chart(directory, events, rows, queue, timeline):
    timeline = [item for item in timeline if item["marker"] in {"fault_start", "fault_end"}]
    stages = [
        "faultbaseline",
        "slow",
        "slowrecovery",
        "targetfail",
        "targetfailrecovery",
        "sourcefail",
        "sourcefailrecovery",
    ]
    labels = [
        "До сбоя",
        "Медленная 1С",
        "После замедления",
        "503 записи",
        "После записи",
        "503 опроса",
        "После опроса",
    ]
    affected = rows[0]["affected_pair"]
    grouped = []
    for phase in stages:
        for group, selector in (("Проблемная", True), ("Остальные", False)):
            for mode in (WEB, POLL):
                subset = [
                    row
                    for row in events
                    if row["phase"] == phase
                    and row["channel"] == mode
                    and (row["pair"] == affected) == selector
                ]
                e2e = [
                    seconds(row["e2e_ms"])
                    for row in subset
                    if row["correct"] == "True" and row["status"] == "succeeded"
                ]
                grouped.append(
                    (
                        phase,
                        group,
                        mode,
                        len(subset),
                        len(e2e),
                        quantile(e2e, 0.95),
                        quantile(e2e, 0.99),
                    )
                )
    fig, axes = plt.subplots(3, 1, figsize=(12, 8), layout="constrained")
    for mode, ax, name in ((WEB, axes[0], "Вебхуки"), (POLL, axes[1], "Опрос")):
        for group, color in (("Проблемная", "#b62424"), ("Остальные", "#155ab8")):
            ax.plot(
                labels,
                [entry[5] for entry in grouped if entry[1] == group and entry[2] == mode],
                "o-",
                color=color,
                label=group,
            )
        ax.set(title=name, ylabel="сквозной p95, с")
        ax.legend()
    first = float(timeline[0]["seconds"]) / 60 - 2
    last = float(timeline[-1]["seconds"]) / 60 + 3
    selected = [row for row in queue if first <= float(row["seconds"]) / 60 <= last]
    for field, label in (("ready", "Готовые задачи"), ("scheduled_retry", "Отложенные повторы")):
        axes[2].plot(
            [float(row["seconds"]) / 60 for row in selected],
            [int(row[field]) for row in selected],
            label=label,
        )
    for start, end in zip(timeline[::2], timeline[1::2], strict=True):
        axes[2].axvspan(
            float(start["seconds"]) / 60, float(end["seconds"]) / 60, color="#b62424", alpha=0.12
        )
    axes[2].set(
        title="Очередь и повторы во время отказов", xlabel="минута прогона", ylabel="задачи"
    )
    axes[2].legend()
    save(fig, directory, "03-failures.png")
    with (directory / "fault_comparison.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            ["phase", "group", "channel", "generated", "verified", "e2e_p95_s", "e2e_p99_s"]
        )
        writer.writerows(
            [
                cell(value) if isinstance(value, float) and not math.isfinite(value) else value
                for value in row
            ]
            for row in grouped
        )
    return grouped


def pass_limits(row):
    if row["generated"] != row["verified"] or int(row["generator_skipped_phase"]):
        return False
    if row["channel"] == WEB:
        return (
            seconds(row["e2e_p95_ms"]) <= 30
            and seconds(row["e2e_p99_ms"]) <= 60
            and float(row["api_p95_ms"]) <= 200
            and float(row["api_p99_ms"]) <= 500
        )
    return seconds(row["e2e_p95_ms"]) <= 90 and seconds(row["e2e_p99_ms"]) <= 120


def resource_peaks(directory):
    if not (directory / "resources.csv").exists():
        return []
    by_service = defaultdict(list)
    conversion = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
    for row in load(directory, "resources"):
        service = row["container"].removeprefix("ipo-vk-customer-bench-").split("-")[0]
        used = row["memory"].split(" / ")[0]
        unit = next((name for name in ("GiB", "MiB", "KiB", "B") if used.endswith(name)), None)
        if unit:
            by_service[service].append(
                (float(row["cpu"].rstrip("%")), float(used.removesuffix(unit)) * conversion[unit])
            )
    return [
        (key, len(values), max(row[0] for row in values), max(row[1] for row in values))
        for key, values in sorted(by_service.items())
    ]


def main(directory):
    config = json.loads((directory / "configuration.json").read_text(encoding="utf-8"))
    events = load(directory, "events")
    summaries = load(directory, "mixed_summary")
    bulk = load(directory, "bulk")
    faults = load(directory, "faults")
    queue = load(directory, "queue")
    timeline = load(directory, "timeline")
    start = datetime.fromisoformat(config["started_utc"])
    scope = [
        row
        for row in summaries
        if row["pair"] == "all" and row["phase"].startswith(("add", "baseline", "stress"))
    ]
    mixed_events = [row for row in events if row["phase"] in {item["phase"] for item in scope}]
    first_fault = next(
        float(row["seconds"])
        for row in timeline
        if row["marker"] == "traffic_start"
        and json.loads(row["details"])["phase"] == "faultbaseline"
    )
    mixed_chart(
        directory,
        scope,
        mixed_events,
        queue,
        [item for item in timeline if float(item["seconds"]) < first_fault],
        start,
    )
    bulk_chart(directory, bulk)
    comparisons = fault_chart(directory, events, faults, queue, timeline)
    publish_rows = [json.loads(row["details"]) for row in timeline if row["marker"] == "publish"]
    publication = [
        (item["pair"].split("-pair-")[1], item["duration_ms"])
        for item in publish_rows
        if "-pair-" in item["pair"]
    ]
    overdue = [row for row in scope if row["phase"].startswith("stress") and not pass_limits(row)]
    first_overdue = (
        overdue[0]["target_per_min"] if overdue else "в проверенном диапазоне не зафиксировано"
    )
    first_error = next(
        (
            row["target_per_min"]
            for row in scope
            if row["phase"].startswith("stress")
            and (row["generated"] != row["verified"] or int(row["generator_skipped_phase"]))
        ),
        "в проверенном диапазоне не зафиксировано",
    )
    routine = [row for row in scope if row["phase"] == "baseline"]
    text = [
        "# Результаты нагрузочного тестирования",
        f"Начало прогона UTC — {config['started_utc']}. Расчётный пик — 26 операций/мин для 13 КМ. Основание расчёта — 2 176 новых записей за III квартал и две операции на КМ в минуту как предположение для испытания.",
        "Стенд запускает FastAPI, один штатный планировщик, воркер с очередью в PostgreSQL и HTTP-имитаторы. Пять интеграций используют независимые данные и адреса источников и приёмников. Дополнительные пары используют контракты Bitrix REST и OData. Полное чтение проверяется до записи в inbox и завершения триггерного запуска. В смешанном сценарии сверяются поля и маршруты реальных заказов в тестовом приёмнике.",
        "## Сводка критериев",
        table(
            ["Проверка", "Цель", "Факт", "Статус"],
            [
                (
                    "Пик 13 КМ",
                    "26 операций/мин, 5 интеграций, 15 мин. API p95/p99 ≤ 200/500 мс, вебхук ≤ 30/60 с, опрос ≤ 90/120 с",
                    f"Подтверждено {sum(int(row['verified']) for row in routine)} из {sum(int(row['generated']) for row in routine)}",
                    "Пройдено" if routine and all(map(pass_limits, routine)) else "Отклонение",
                ),
                (
                    "Запас нагрузки",
                    "Зафиксировать первое отклонение и первую неполную сверку",
                    f"Первая ступень с отклонением — {first_overdue}. Первая неполная сверка — {first_error}",
                    "Измерено",
                ),
                (
                    "Опрос",
                    "Сверить полный и инкрементный опрос, ноль пропусков и дублей",
                    f"{len(bulk)} прогонов до {max(int(row['inventory']) for row in bulk):,} записей",
                    "Пройдено"
                    if all(
                        row["verified"] == row["expected"] == row["inbox_delta"]
                        and row["tick_completed"] == "True"
                        and not any(
                            int(row[key])
                            for key in ("unexpected", "duplicates", "bad_timestamp", "failed_runs")
                        )
                        for row in bulk
                    )
                    else "Отклонение",
                ),
                (
                    "Восстановление",
                    "Восстановление до 300 с и полная сверка",
                    f"{len(faults)} воздействий",
                    "Пройдено"
                    if all(
                        row["recovery_s"]
                        and float(row["recovery_s"]) <= 300
                        and int(row["injected_calls"]) > 0
                        for row in faults
                    )
                    else "Отклонение",
                ),
            ],
        ),
        "## 1. Подключение интеграций и рост потока",
        table(["Интеграция", "Публикация, мс"], publication),
        table(
            [
                "Этап",
                "Интеграций",
                "Цель, оп/мин",
                "Канал",
                "Подано",
                "Подтверждено",
                "API p95/p99, мс",
                "E2E p95/p99, с",
                "HTTP ошибки",
                "Запуск failed",
                "В работе",
                "Не найдено",
            ],
            [
                (
                    r["phase"],
                    r["active"],
                    r["target_per_min"],
                    r["channel"],
                    r["generated"],
                    r["verified"],
                    f"{cell(r['api_p95_ms'])} / {cell(r['api_p99_ms'])}",
                    f"{cell(seconds(r['e2e_p95_ms']))} / {cell(seconds(r['e2e_p99_ms']))}",
                    r["http_errors"],
                    r["failed"],
                    r["pending"],
                    r["missing"],
                )
                for r in scope
            ],
        ),
        "![Смешанное испытание](01-mixed.png)",
        "## 2. Полное и инкрементное чтение по расписанию",
        table(
            [
                "Записей",
                "Режим",
                "HTTP-страниц",
                "Получено по HTTP",
                "Ожидалось",
                "Сверено",
                "Не найдено",
                "Дубли",
                "Время от срока запуска, с",
            ],
            [
                tuple(
                    r[key]
                    for key in (
                        "inventory",
                        "mode",
                        "http_pages_including_empty",
                        "http_rows_including_overlap",
                        "expected",
                        "verified",
                        "missing",
                        "duplicates",
                        "from_due_s",
                    )
                )
                for r in bulk
            ],
        ),
        "![Проверка объёма источника](02-inventory.png)",
        "## 3. Замедление и временный отказ",
        table(
            [
                "Воздействие",
                "Вызовов под воздействием",
                "Сверено/подано",
                "Восстановление, с",
                "Курсор в период сбоя",
            ],
            [
                (
                    r["scenario"],
                    r["injected_calls"],
                    f"{r['verified']} / {r['affected_ops']}",
                    r["recovery_s"],
                    ("сохранён" if r["cursor_unchanged_during_fault"] == "True" else "изменился")
                    if r["fault_path"] == "source"
                    else "—",
                )
                for r in faults
            ],
        ),
        table(["Этап", "Группа", "Канал", "Подано", "Сверено", "p95, с", "p99, с"], comparisons),
        "![Сбой внешней системы](03-failures.png)",
        "## Ресурсы стенда",
        table(
            ["Контейнер", "Замеров", "Максимум CPU, % одного ядра", "Максимум памяти, МиБ"],
            resource_peaks(directory),
        ),
        f"Максимум готовых задач — {max(int(row['ready']) for row in queue)}. Максимальный возраст готовой задачи — {max(float(row['oldest_ready_s']) for row in queue):.2f} с. Максимум подключений PostgreSQL — {max(int(row['connections']) for row in queue)}, подключений в ожидании блокировки — {max(int(row['waiting_locks']) for row in queue)}.",
        "## Исходные данные",
        "- [Замеры каждого события](events.csv)\n- [Сводка этапов и отдельных интеграций](mixed_summary.csv)\n- [Опрос и сверка](bulk.csv)\n- [Воздействия](faults.csv)\n- [Сравнение маршрутов](fault_comparison.csv)\n- [Очередь и PostgreSQL](queue.csv)\n- [Ресурсы контейнеров](resources.csv)\n- [Хронология](timeline.csv)\n- [Параметры](configuration.json)",
        "p95 и p99 задержки рассчитаны по подтверждённым завершениям. При малом числе замеров на отдельном маршруте p99 близок к максимуму. Готовые задачи и отложенные повторы измерены в PostgreSQL. Отсутствие результата к концу окна сверки учтено отдельно от ошибки HTTP и статуса `failed`.",
    ]
    (directory / "report.md").write_text("\n\n".join(text) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    main(parser.parse_args().directory)
