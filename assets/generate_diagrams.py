"""
generate_diagrams.py
Generates dag_dependency_graph.png for Module 10: Automating Data Pipelines with Airflow and Fivetran.
Run from the module root: python3 assets/generate_diagrams.py
"""

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
import os

# ── Color palette ──────────────────────────────────────────────────────────────
BG     = "#0D1117"
CARD   = "#161B22"
BORDER = "#30363D"
BLUE   = "#58A6FF"
GREEN  = "#3FB950"
ORANGE = "#F78166"
PURPLE = "#BC8CFF"
YELLOW = "#E3B341"
WHITE  = "#E6EDF3"
MUTED  = "#8B949E"

# ── Helper: draw a rounded box with centered label ─────────────────────────────
def draw_box(ax, x, y, w, h, label, border_color, fontsize=9):
    box = FancyBboxPatch(
        (x - w / 2, y - h / 2), w, h,
        boxstyle="round,pad=0.04",
        facecolor=CARD,
        edgecolor=border_color,
        linewidth=2,
        zorder=3,
    )
    ax.add_patch(box)
    ax.text(
        x, y, label,
        color=WHITE, fontsize=fontsize, fontweight="bold",
        ha="center", va="center", zorder=4,
        fontfamily="monospace",
    )

# ── Helper: draw an arrow ──────────────────────────────────────────────────────
def draw_arrow(ax, x1, y1, x2, y2, color=MUTED):
    ax.annotate(
        "",
        xy=(x2, y2), xytext=(x1, y1),
        arrowprops=dict(
            arrowstyle="-|>",
            color=color,
            lw=1.5,
            mutation_scale=12,
        ),
        zorder=2,
    )

# ── Figure setup ───────────────────────────────────────────────────────────────
fig = plt.figure(figsize=(16, 10), dpi=180, facecolor=BG)

# Reserve bottom strip height
left_ax   = fig.add_axes([0.02, 0.22, 0.45, 0.73])   # left panel
right_ax  = fig.add_axes([0.53, 0.22, 0.45, 0.73])   # right panel
strip_ax  = fig.add_axes([0.02, 0.02, 0.96, 0.14])   # bottom strip

for ax in (left_ax, right_ax, strip_ax):
    ax.set_facecolor(BG)
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")

# ── LEFT PANEL: Simple Linear DAG ─────────────────────────────────────────────
left_ax.text(
    0.5, 0.96, "Linear Pipeline",
    color=WHITE, fontsize=12, fontweight="bold", ha="center", va="top",
    transform=left_ax.transAxes,
)

linear_tasks = [
    ("extract_data",  BLUE,   0.82),
    ("validate",      ORANGE, 0.64),
    ("transform",     BLUE,   0.46),
    ("load",          GREEN,  0.28),
    ("notify",        PURPLE, 0.10),
]

box_w, box_h = 0.52, 0.10

for label, color, y in linear_tasks:
    draw_box(left_ax, 0.5, y, box_w, box_h, label, color, fontsize=9)

# Arrows between consecutive tasks
ys = [t[2] for t in linear_tasks]
for i in range(len(ys) - 1):
    draw_arrow(left_ax, 0.5, ys[i] - box_h / 2, 0.5, ys[i + 1] + box_h / 2)

# ── RIGHT PANEL: Complex DAG with Dependencies ────────────────────────────────
right_ax.text(
    0.5, 0.96, "Fan-Out / Fan-In DAG",
    color=WHITE, fontsize=12, fontweight="bold", ha="center", va="top",
    transform=right_ax.transAxes,
)

bw, bh = 0.44, 0.10   # box width and height for right panel

# Node positions (x, y)
nodes = {
    "extract_orders":      (0.50, 0.83, BLUE),
    "validate_orders":     (0.22, 0.63, ORANGE),
    "enrich_customers":    (0.78, 0.63, ORANGE),
    "join_datasets":       (0.50, 0.43, PURPLE),
    "load_warehouse":      (0.50, 0.25, GREEN),
    "send_report":         (0.22, 0.08, YELLOW),
    "trigger_downstream":  (0.78, 0.08, YELLOW),
}

for name, (x, y, color) in nodes.items():
    draw_box(right_ax, x, y, bw, bh, name, color, fontsize=7.5)

# Edges
edges = [
    ("extract_orders",   "validate_orders"),
    ("extract_orders",   "enrich_customers"),
    ("validate_orders",  "join_datasets"),
    ("enrich_customers", "join_datasets"),
    ("join_datasets",    "load_warehouse"),
    ("load_warehouse",   "send_report"),
    ("load_warehouse",   "trigger_downstream"),
]

def edge_points(src, dst):
    sx, sy, _ = nodes[src]
    dx, dy, _ = nodes[dst]
    # exit from bottom of src, enter top of dst (if going down)
    if sy > dy:
        return sx, sy - bh / 2, dx, dy + bh / 2
    else:
        return sx, sy + bh / 2, dx, dy - bh / 2

for src, dst in edges:
    x1, y1, x2, y2 = edge_points(src, dst)
    draw_arrow(right_ax, x1, y1, x2, y2)

# ── BOTTOM STRIP: Retry / Monitoring Concepts ──────────────────────────────────
strip_ax.text(
    0.5, 0.90, "Key Retry & Monitoring Configuration",
    color=MUTED, fontsize=9, ha="center", va="top", fontstyle="italic",
)

pills = [
    ("Retries: max_retry=3",              ORANGE),
    ("Retry Delay: 5 min",                YELLOW),
    ("Alerting: on_failure_callback",     BLUE),
    ("SLA Miss: sla=timedelta(hours=2)",  GREEN),
]

pill_w, pill_h = 0.20, 0.35
x_start = 0.05
gap = 0.235

for i, (label, color) in enumerate(pills):
    px = x_start + i * gap
    py = 0.18
    pill = FancyBboxPatch(
        (px, py), pill_w, pill_h,
        boxstyle="round,pad=0.03",
        facecolor=CARD,
        edgecolor=color,
        linewidth=2,
        zorder=3,
        transform=strip_ax.transAxes,
    )
    strip_ax.add_patch(pill)
    strip_ax.text(
        px + pill_w / 2, py + pill_h / 2, label,
        color=color, fontsize=8, fontweight="bold",
        ha="center", va="center", zorder=4,
        fontfamily="monospace",
        transform=strip_ax.transAxes,
    )

# ── Vertical divider between panels ───────────────────────────────────────────
fig.add_artist(
    plt.Line2D(
        [0.495, 0.495], [0.18, 0.96],
        transform=fig.transFigure,
        color=BORDER, linewidth=1.5, zorder=5,
    )
)

# ── Save ───────────────────────────────────────────────────────────────────────
output_path = os.path.join(os.path.dirname(__file__), "dag_dependency_graph.png")
plt.savefig(output_path, facecolor=BG, bbox_inches="tight", dpi=180)
print(f"Saved: {output_path}")
