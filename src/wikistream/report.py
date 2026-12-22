"""Rapport Markdown + figures à partir des fenêtres agrégées (DuckDB)."""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

PARIS = "Europe/Paris"


def build_report(db: Path, out_dir: Path) -> Path:
    con = duckdb.connect(str(db), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    fig_dir = out_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)

    per_min = con.execute(
        f"""SELECT window_start AT TIME ZONE '{PARIS}' AS t,
                   sum(events - bot_events) AS humains, sum(bot_events) AS bots
            FROM window_stats GROUP BY 1 ORDER BY 1"""
    ).df()
    fig, ax = plt.subplots(figsize=(11, 4))
    ax.stackplot(
        per_min.t,
        per_min.humains,
        per_min.bots,
        labels=["humains", "bots"],
        colors=["#4C78A8", "#B0B0B0"],
    )
    ax.set_ylabel("événements / minute")
    ax.set_title("Modifications sur l'ensemble des wikis Wikimedia, par fenêtre d'une minute")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.legend(loc="upper left")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(fig_dir / "debit.png", dpi=120)
    plt.close(fig)

    top = con.execute(
        """SELECT wiki, sum(events) AS events, sum(bot_events) / sum(events) AS bots
           FROM window_stats GROUP BY 1 ORDER BY 2 DESC LIMIT 12"""
    ).df()
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.barh(top.wiki[::-1], (top.events * (1 - top.bots))[::-1], color="#4C78A8", label="humains")
    ax.barh(
        top.wiki[::-1],
        (top.events * top.bots)[::-1],
        left=(top.events * (1 - top.bots))[::-1],
        color="#B0B0B0",
        label="bots",
    )
    ax.set_xlabel("événements sur la période")
    ax.set_title("Wikis les plus actifs")
    ax.legend()
    fig.tight_layout()
    fig.savefig(fig_dir / "top_wikis.png", dpi=120)
    plt.close(fig)

    s = con.execute(
        f"""SELECT strftime(min(window_start) AT TIME ZONE '{PARIS}', '%d/%m/%Y %H:%M'),
                   strftime(max(window_end) AT TIME ZONE '{PARIS}', '%H:%M'),
                   count(DISTINCT window_start), count(DISTINCT wiki), sum(events),
                   sum(events) / count(DISTINCT window_start), sum(bot_events) / sum(events),
                   sum(new_pages), sum(bytes_added), sum(bytes_removed)
            FROM window_stats"""
    ).fetchall()[0]
    state = con.execute("SELECT duplicates, late_events FROM processor_state").fetchall()
    dup, late = state[0] if state else (0, 0)
    fr = con.execute(
        """SELECT sum(events) / count(DISTINCT window_start), sum(bot_events) / sum(events),
                  sum(edits), sum(new_pages)
           FROM window_stats WHERE wiki = 'frwiki'"""
    ).fetchall()[0]
    con.close()

    top_lines = "\n".join(
        f"| {r.wiki} | {int(r.events):,} | {r.bots:.0%} |" for r in top.itertuples()
    )
    md = f"""# Rapport : flux des modifications Wikimedia

*Généré par `python -m wikistream.report` à partir des fenêtres écrites par le consommateur.*

| | |
|---|---|
| Période | {s[0]} → {s[1]} (heure de Paris), {s[2]} fenêtres d'une minute |
| Événements agrégés | {s[4]:,} sur {s[3]} wikis ({s[5]:,.0f} par minute en moyenne) |
| Part des bots | {s[6]:.0%} |
| Nouvelles pages | {s[7]:,} |
| Volume ajouté / retiré | {s[8] / 1e6:.1f} Mo / {s[9] / 1e6:.1f} Mo de wikitexte |
| Doublons écartés | {dup} |
| Événements arrivés trop tard | {late} |

![débit](figures/debit.png)

![top wikis](figures/top_wikis.png)

| wiki | événements | part des bots |
|---|---|---|
{top_lines}

## Wikipédia en français

{fr[0]:.0f} événements par minute en moyenne, dont {fr[1]:.0%} venant de bots ;
{fr[2]:,} modifications et {fr[3]:,} nouvelles pages sur la période.
"""
    path = out_dir / "rapport.md"
    md = re.sub(r"(?<=\d),(?=\d{3}\b)", "\u202f", md)  # séparateur de milliers français
    path.write_text(md, encoding="utf-8")
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/wikistream.duckdb"))
    parser.add_argument("--out", type=Path, default=Path("reports"))
    args = parser.parse_args()
    print(build_report(args.db, args.out))


if __name__ == "__main__":
    main()
