"""Generate a four-sheet management snapshot from the committed cycle."""

from collections import defaultdict
from decimal import Decimal, localcontext
from io import BytesIO

from openpyxl import Workbook
from openpyxl.formatting.rule import Rule
from openpyxl.styles import Font, PatternFill
from openpyxl.styles.differential import DifferentialStyle
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.worksheet import Worksheet

from core.contracts import METRIC_CONTEXT
from core.orchestrator import CycleResult, DealResult

EXCEL_FILENAME = "execution_radar_report.xlsx"
CURRENCY = '#,##0.00" ₽";[Red]-#,##0.00" ₽"'
PERCENT = "0.00%"
TITLES = (
    "Сводка и прогноз выручки",
    "Риск-радар сделок",
    "Аудит SLA и линий",
    "Дисциплина менеджеров",
)


def build_excel(result: CycleResult) -> bytes:
    """Serialize a filterable workbook with numeric money and percentage cells."""
    workbook = Workbook()
    overview = workbook.active
    assert isinstance(overview, Worksheet)
    overview.title = TITLES[0]
    risk, sla, discipline = (workbook.create_sheet(name) for name in TITLES[1:])

    overview.append(["Показатель", "Значение"])
    outcome, period = result.forecast, result.period
    for label, value in (
        ("Цикл", result.cycle_id),
        ("Режим", result.mode),
        ("Срез данных", result.as_of.isoformat()),
        ("Начало периода", period.start_date),
        ("Конец периода (исключая)", period.end_date),
        ("Начальный остаток", period.opening_cash_rub),
        ("Ожидаемая выручка", outcome.expected_revenue_rub),
        ("Ожидаемые поступления", outcome.expected_receipts_rub),
        ("Отток", period.outflows_rub),
        ("Конечный остаток", outcome.closing_cash_rub),
        ("Кассовый разрыв", outcome.cash_gap_rub),
        ("Сделки вне прогноза", result.forecast_excluded_count),
        ("Пробелы E2 среди сделок прогноза", outcome.missing_e2_count),
    ):
        overview.append([label, value])
        cell = overview.cell(overview.max_row, 2)
        if isinstance(value, Decimal):
            cell.number_format = CURRENCY

    risk.append(
        [
            "Сделка",
            "Менеджер",
            "Балл риска",
            "Уровень",
            "Возвраты",
            "Пробел E1",
            "Вне прогноза",
        ]
    )
    sla.append(
        [
            "Сделка",
            "Сессия",
            "Первый ответ, раб. с",
            "Решение, раб. с",
            "Календарь",
            "Вердикт",
            "Пробел E2",
        ]
    )
    discipline.append(
        [
            "Менеджер",
            "Сделки",
            "CRITICAL",
            "Тихие сливы",
            "Пробелы",
            "Доля CRITICAL среди оценённых",
        ]
    )
    managers: dict[str, list[DealResult]] = defaultdict(list)
    for deal in result.deals:
        risk.append(
            [
                deal.deal_id,
                deal.manager_alias,
                deal.score,
                deal.level,
                deal.bounces,
                deal.e1_gap,
                deal.forecast_gap,
            ]
        )
        sla.append(
            [
                deal.deal_id,
                deal.session_id,
                deal.first_response_sec,
                deal.resolution_sec,
                deal.schedule_source,
                deal.verdict,
                deal.e2_gap,
            ]
        )
        managers[deal.manager_alias or "Без назначения"].append(deal)

    for alias, rows in sorted(managers.items()):
        critical = sum(row.level == "CRITICAL" for row in rows)
        assessed = sum(row.level is not None for row in rows)
        with localcontext(METRIC_CONTEXT):
            rate = (
                (Decimal(critical) / assessed).quantize(Decimal("0.0001"))
                if assessed
                else None
            )
        discipline.append(
            [
                alias,
                len(rows),
                critical,
                sum(row.verdict == "quiet_drop" for row in rows),
                sum(bool(row.e1_gap or row.e2_gap) for row in rows),
                rate,
            ]
        )
        discipline.cell(discipline.max_row, 6).number_format = PERCENT

    if result.deals:
        for level, color in (
            ("LOW", "DCFCE7"),
            ("MEDIUM", "FEF3C7"),
            ("CRITICAL", "FEE2E2"),
        ):
            _highlight(risk, "D", level, color)
        for sheet, column in ((risk, "F"), (sla, "G")):
            for gap in ("no_access", "insufficient_evidence"):
                _highlight(sheet, column, gap, "EDE9FE")

    for sheet in workbook.worksheets:
        sheet.freeze_panes = "A2"
        sheet.sheet_view.showGridLines = False
        if sheet is not overview:
            sheet.auto_filter.ref = sheet.dimensions
        for index, column in enumerate(sheet.columns, 1):
            width = max(
                (len(str(cell.value)) for cell in column if cell.value is not None),
                default=0,
            )
            sheet.column_dimensions[get_column_letter(index)].width = min(
                46, max(14, width + 3)
            )
        for cell in sheet[1]:
            cell.fill = PatternFill("solid", fgColor="17324D")
            cell.font = Font(name="Calibri", bold=True, color="FFFFFF")
    with BytesIO() as output:
        workbook.save(output)
        return output.getvalue()


def _highlight(sheet: Worksheet, column: str, text: str, color: str) -> None:
    sheet.conditional_formatting.add(
        f"{column}2:{column}{sheet.max_row}",
        Rule(
            type="expression",
            formula=[f'{column}2="{text}"'],
            dxf=DifferentialStyle(fill=PatternFill("solid", fgColor=color)),
        ),
    )
