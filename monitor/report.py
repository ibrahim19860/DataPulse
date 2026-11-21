"""Downloadable reports: a PDF summary (with diagnosis and charts) and a CSV
of the check history. `units` is a list of dicts:
    {"name": str, "status": str, "stages": [(stage_label, PipelineConfiguration)], "diagnosis": dict}
"""
from __future__ import annotations

import csv
import io
from datetime import datetime, timezone

from reportlab.graphics.charts.legends import Legend
from reportlab.graphics.charts.lineplots import LinePlot
from reportlab.graphics.shapes import Drawing, String
from reportlab.lib import colors
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import (KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table,
                                TableStyle)

from .checks import CHECK_REGISTRY
from .database import Database

INK, STEEL, HAIR = colors.HexColor("#14213d"), colors.HexColor("#5b6b86"), colors.HexColor("#dde2ea")
STATUS = {"Healthy": colors.HexColor("#138a5b"), "Warning": colors.HexColor("#b8730a"),
          "Critical": colors.HexColor("#d23b3b"), "Not checked": STEEL}
STAGE = {"extract": colors.HexColor("#2a78d6"), "transform": colors.HexColor("#eb6834"),
         "load": colors.HexColor("#1baf7a"), "": colors.HexColor("#2a78d6")}


def _styles():
    ss = getSampleStyleSheet()
    base = ParagraphStyle("b", parent=ss["BodyText"], fontName="Helvetica", fontSize=9.5, leading=13, textColor=INK)
    return {
        "title": ParagraphStyle("t", parent=base, fontName="Helvetica-Bold", fontSize=20, leading=24, spaceAfter=4),
        "h1": ParagraphStyle("h1", parent=base, fontName="Helvetica-Bold", fontSize=15, leading=19, spaceBefore=4, spaceAfter=4),
        "h2": ParagraphStyle("h2", parent=base, fontName="Helvetica-Bold", fontSize=11.5, leading=15, spaceBefore=10, spaceAfter=4),
        "body": base,
        "muted": ParagraphStyle("m", parent=base, textColor=STEEL, fontSize=8.5, leading=11),
        "cell": ParagraphStyle("c", parent=base, fontSize=8.5, leading=11, alignment=TA_LEFT),
    }


def _when(iso):
    return (iso or "").replace("T", " ").replace("+00:00", " UTC")


def _status_text(s):
    return f'<font color="{STATUS.get(s, STEEL).hexval().replace("0x", "#")}"><b>{s}</b></font>'


def _table(rows, widths, header=True):
    t = Table(rows, colWidths=widths, repeatRows=1 if header else 0)
    style = [("FONT", (0, 0), (-1, -1), "Helvetica", 8.5), ("TEXTCOLOR", (0, 0), (-1, -1), INK),
             ("VALIGN", (0, 0), (-1, -1), "TOP"), ("LINEBELOW", (0, 0), (-1, -1), 0.5, HAIR),
             ("TOPPADDING", (0, 0), (-1, -1), 4), ("BOTTOMPADDING", (0, 0), (-1, -1), 4)]
    if header:
        style += [("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 8.5), ("TEXTCOLOR", (0, 0), (-1, 0), STEEL),
                  ("LINEBELOW", (0, 0), (-1, 0), 0.8, STEEL)]
    t.setStyle(TableStyle(style))
    return t


def _rows_chart(db: Database, stages, width=170 * mm, height=55 * mm):
    series, names = [], []
    for label, cfg in stages:
        pts = [(datetime.fromisoformat(r.checked_at).timestamp(), r.row_count)
               for r in reversed(db.list_results(cfg.id, 60)) if r.row_count is not None]
        if pts:
            series.append(pts)
            names.append((STAGE.get(label, STAGE[""]), (label or "output").capitalize()))
    if not series:
        return None
    d = Drawing(width, height)
    lp = LinePlot()
    lp.x, lp.y, lp.width, lp.height = 36, 18, width - 50, height - 40
    lp.data = series
    for i, (col, _) in enumerate(names):
        lp.lines[i].strokeColor, lp.lines[i].strokeWidth = col, 1.6
    xs = [p[0] for s in series for p in s]
    lp.xValueAxis.valueMin, lp.xValueAxis.valueMax = min(xs), max(xs) if max(xs) > min(xs) else min(xs) + 60
    lp.xValueAxis.labelTextFormat = lambda v: datetime.fromtimestamp(v, timezone.utc).strftime("%H:%M")
    lp.xValueAxis.labels.fontSize = lp.yValueAxis.labels.fontSize = 7
    lp.xValueAxis.labels.fontName = lp.yValueAxis.labels.fontName = "Helvetica"
    lp.xValueAxis.labels.fillColor = lp.yValueAxis.labels.fillColor = STEEL
    lp.xValueAxis.strokeColor = lp.yValueAxis.strokeColor = HAIR
    lp.yValueAxis.valueMin = 0
    lp.yValueAxis.gridStrokeColor, lp.yValueAxis.visibleGrid = HAIR, True
    d.add(lp)
    lg = Legend()
    lg.x, lg.y, lg.alignment = 36, height - 6, "right"
    lg.columnMaximum, lg.fontSize, lg.fontName = 1, 7.5, "Helvetica"
    lg.colorNamePairs = names
    lg.dx = lg.dy = 6
    lg.deltax = 60
    d.add(lg)
    d.add(String(width - 4, height - 10, "Rows per check (UTC)", fontSize=7, fontName="Helvetica", fillColor=STEEL, textAnchor="end"))
    return d


def build_pdf(units: list[dict], db: Database, mode: str = "") -> bytes:
    st = _styles()
    buf = io.BytesIO()
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(STEEL)
        canvas.drawString(18 * mm, 10 * mm, f"Data Pipeline Health Monitor · report generated {now}")
        canvas.drawRightString(A4[0] - 18 * mm, 10 * mm, f"Page {doc.page}")
        canvas.restoreState()

    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=18 * mm, rightMargin=18 * mm, topMargin=16 * mm,
                            bottomMargin=18 * mm, title="Pipeline Health Report", author="Data Pipeline Health Monitor")
    story = [Paragraph("Pipeline Health Report", st["title"]),
             Paragraph(f"Generated {now}" + (f" · {mode} mode" if mode else "") + f" · {len(units)} pipeline"
                       + ("s" if len(units) != 1 else ""), st["muted"]), Spacer(1, 10)]

    bad = [u for u in units if u["status"] in ("Warning", "Critical")]
    story.append(Paragraph(f"{len(bad)} of {len(units)} pipeline{'s' if len(units) != 1 else ''} need attention."
                           if bad else "All pipelines are healthy.", st["h1"]))
    rows = [["Pipeline", "Status", "Stages", "Main finding", "Last checked"]]
    for u in units:
        last = max((db.latest_result(c.id).checked_at for _, c in u["stages"] if db.latest_result(c.id)), default=None)
        rows.append([Paragraph(f"<b>{u['name']}</b>", st["cell"]), Paragraph(_status_text(u["status"]), st["cell"]),
                     Paragraph(" → ".join((s or "output").capitalize() for s, _ in u["stages"]), st["cell"]),
                     Paragraph(u["diagnosis"]["headline"], st["cell"]), Paragraph(_when(last) or "Never", st["cell"])])
    story.append(_table(rows, [32 * mm, 20 * mm, 32 * mm, 60 * mm, 30 * mm]))
    from collections import Counter
    c = Counter(r.status.value for u in units for _, cfg in u["stages"] for r in db.list_results(cfg.id, 100))
    if c:
        story += [Spacer(1, 8), Paragraph(
            f"Across the most recent checks ({sum(c.values())} in total): {c.get('Healthy', 0)} healthy, "
            f"{c.get('Warning', 0)} warning, {c.get('Critical', 0)} critical.", st["muted"])]

    for u in units:
        story += [PageBreak(), Paragraph(u["name"], st["h1"]),
                  Paragraph(f"Status: {_status_text(u['status'])}", st["body"])]
        d = u["diagnosis"]
        if d.get("broken_since"):
            story.append(Paragraph(f"Problems since {_when(d['broken_since'])}"
                                   + (f"; last healthy {_when(d['last_healthy'])}" if d.get("last_healthy") else ""), st["muted"]))
        story.append(Paragraph("What went wrong" if d["findings"] else "Diagnosis", st["h2"]))
        if not d["findings"]:
            story.append(Paragraph(d["headline"], st["body"]))
        for i, x in enumerate(d["findings"]):
            parts = [Paragraph(f"{'<b>Start here:</b> ' if i == 0 and len(d['findings']) > 1 else ''}<b>{x['title']}</b> "
                               f"· {_status_text(x['severity'])}" + (f" · {x['stage'].capitalize()} stage" if x['stage'] else ""), st["body"]),
                     Paragraph(f"<b>What happened.</b> {x['what']}", st["body"])]
            if x["cause"]:
                parts.append(Paragraph(f"<b>Likely cause.</b> {x['cause']}", st["body"]))
            for e in x["evidence"][:4]:
                parts.append(Paragraph(f"• {e}", st["muted"]))
            if x["fix"]:
                parts.append(Paragraph(f"<b>What to do.</b> {x['fix']}", st["body"]))
            parts.append(Spacer(1, 6))
            story.append(KeepTogether(parts))

        story.append(Paragraph("Stages now", st["h2"]))
        srows = [["Stage", "Status", "Rows", "Problems"]]
        for label, cfg in u["stages"]:
            r = db.latest_result(cfg.id)
            probs = "; ".join(f"{CHECK_REGISTRY[o.check].label if o.check in CHECK_REGISTRY else 'Data source'}: {o.message}"
                              for o in (r.issues if r else [])) or ("None" if r else "Not checked")
            srows.append([(label or "output").capitalize(), Paragraph(_status_text(r.status.value) if r else "Not checked", st["cell"]),
                          f"{r.row_count:,}" if r and r.row_count is not None else "–", Paragraph(probs, st["cell"])])
        story.append(_table(srows, [24 * mm, 22 * mm, 18 * mm, 110 * mm]))

        chart = _rows_chart(db, u["stages"])
        if chart:
            story += [Paragraph("Rows at each stage", st["h2"]), chart]

        story.append(Paragraph("Recent checks", st["h2"]))
        hrows = [["Checked", "Stage", "Status", "Rows", "Problems"]]
        hist = sorted(((r, label) for label, c in u["stages"] for r in db.list_results(c.id, 15)),
                      key=lambda x: x[0].checked_at, reverse=True)[:20]
        for r, label in hist:
            hrows.append([_when(r.checked_at), (label or "output").capitalize(), Paragraph(_status_text(r.status.value), st["cell"]),
                          f"{r.row_count:,}" if r.row_count is not None else "–",
                          Paragraph(", ".join(CHECK_REGISTRY[o.check].label if o.check in CHECK_REGISTRY else "Data source"
                                              for o in r.issues) or "None", st["cell"])])
        story.append(_table(hrows, [36 * mm, 20 * mm, 20 * mm, 16 * mm, 82 * mm]))

    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return buf.getvalue()


def build_csv(units: list[dict], db: Database, limit: int = 500) -> str:
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["pipeline", "stage", "checked_at", "status", "row_count", "check_ms", "problem_checks", "problems"])
    for u in units:
        for label, cfg in u["stages"]:
            for r in reversed(db.list_results(cfg.id, limit)):
                w.writerow([u["name"], label or "", r.checked_at, r.status.value, r.row_count, r.duration_ms,
                            ";".join(o.check for o in r.issues), " | ".join(o.message for o in r.issues)])
    return out.getvalue()
