"""Génère docs/DATA_LINEAGE.md à partir de governance/lineage.json.

Usage :
    python governance/generate_lineage.py
"""
from __future__ import annotations

import json
import re
from pathlib import Path


def node_id(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    lineage = json.loads((root / "governance/lineage.json").read_text(encoding="utf-8"))

    lines = [
        "# Data Lineage — du WebSocket Binance aux dashboards",
        "",
        "> Généré depuis `governance/lineage.json` par `governance/generate_lineage.py`.",
        "",
        "```mermaid",
        "flowchart LR",
    ]

    seen = set()
    for edge in lineage["edges"]:
        src, dst = node_id(edge["source"]), node_id(edge["target"])
        src_label = edge["source"].replace('"', "'")
        dst_label = edge["target"].replace('"', "'")
        if edge["source"] not in seen:
            lines.append(f'    {src}["{src_label}"]')
            seen.add(edge["source"])
        if edge["target"] not in seen:
            lines.append(f'    {dst}["{dst_label}"]')
            seen.add(edge["target"])
        lines.append(f"    {src} -->|{edge.get('transformation', '')}| {dst}")
    lines.append("```")
    lines.append("")
    lines.append("## Détail des dépendances")
    lines.append("")
    lines.append("| Source | Cible | Transformation | Propriétaire |")
    lines.append("|---|---|---|---|")
    for edge in lineage["edges"]:
        lines.append(
            f"| `{edge['source']}` | `{edge['target']}` | "
            f"{edge.get('transformation', '')} | {edge.get('owner', '')} |"
        )
    lines.append("")

    output = root / "docs/DATA_LINEAGE.md"
    output.write_text("\n".join(lines), encoding="utf-8")
    print(f"OK {output} ({len(lineage['edges'])} edges)")


if __name__ == "__main__":
    main()
