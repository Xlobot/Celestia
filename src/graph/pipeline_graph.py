"""
Pipeline Dependency Graph Engine
================================
Uses NetworkX to construct a Directed Acyclic Graph (DAG) modeling both:
  - Dataset nodes (e.g. 'raw.customers', 'clean.orders')
  - Job nodes (e.g. 'job_ingest_customers', 'job_build_sales_summary')

Key capabilities:
  1. Build graph dynamically from the `pipeline_jobs` table in PostgreSQL.
  2. Upstream lineage traversal: Find all ancestors that feed a broken dataset.
  3. Downstream impact analysis: Find the "blast radius" if a job or dataset fails.
  4. Path discovery: Find the exact execution path between any two nodes.
"""

import sys
import json
from pathlib import Path
import threading
import time
from typing import Set, List, Dict, Any, Optional
import networkx as nx

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import fetch_all


class PipelineGraph:
    """
    Manages the DAG of data pipeline jobs and datasets.
    """

    def __init__(self, ttl_seconds: int = 60):
        # DiGraph = Directed Graph (edges have direction A -> B)
        self._lock = threading.RLock()
        self._ttl_seconds = max(0, int(ttl_seconds))
        self._last_loaded_monotonic = 0.0
        self.graph = nx.DiGraph()
        self.load_from_db()

    def refresh_if_stale(self, ttl_seconds: Optional[int] = None) -> None:
        """Reload the DAG from PostgreSQL only when the TTL window has elapsed."""
        ttl = self._ttl_seconds if ttl_seconds is None else max(0, int(ttl_seconds))
        if ttl <= 0 or (time.monotonic() - self._last_loaded_monotonic) >= ttl:
            self.load_from_db()

    def load_from_db(self) -> None:
        """
        Queries the `pipeline_jobs` table and populates the graph.
        Creates bipartite edges:
            Input Dataset -> Job -> Output Dataset
        """
        jobs = fetch_all(
            "SELECT job_id, job_name, input_datasets, output_datasets, owner FROM pipeline_jobs"
        )

        with self._lock:
            self.graph.clear()

            for job in jobs:
                job_id = job["job_id"]

                # 1. Add Job Node
                self.graph.add_node(
                    job_id,
                    node_type="job",
                    name=job["job_name"],
                    owner=job.get("owner", "unknown")
                )

                # Parse inputs & outputs
                inputs = job["input_datasets"]
                if isinstance(inputs, str):
                    inputs = json.loads(inputs)

                outputs = job["output_datasets"]
                if isinstance(outputs, str):
                    outputs = json.loads(outputs)

                # 2. Add Input Datasets & Edges: (input_dataset) -> [job]
                for in_ds in inputs:
                    if not self.graph.has_node(in_ds):
                        self.graph.add_node(in_ds, node_type="dataset", name=in_ds)
                    self.graph.add_edge(in_ds, job_id, relationship="read_by")

                # 3. Add Output Datasets & Edges: [job] -> (output_dataset)
                for out_ds in outputs:
                    if not self.graph.has_node(out_ds):
                        self.graph.add_node(out_ds, node_type="dataset", name=out_ds)
                    self.graph.add_edge(job_id, out_ds, relationship="produces")

            self._last_loaded_monotonic = time.monotonic()

    def get_upstream_ancestors(self, node: str, node_type: Optional[str] = None) -> List[str]:
        """
        Finds all upstream predecessors (lineage) that feed into `node`.
        
        Parameters:
            node: Node identifier (e.g. 'analytics.customer_sales_summary')
            node_type: Filter by 'job', 'dataset', or None (both)
            
        Returns:
            List of upstream node IDs sorted topologically (deepest upstream first)
        """
        if not self.graph.has_node(node):
            return []

        # nx.ancestors returns all nodes that have a path directed to `node`
        ancestors = nx.ancestors(self.graph, node)

        # Sort topologically: upstream sources come before downstream consumers
        subgraph = self.graph.subgraph(ancestors.union({node}))
        sorted_nodes = [n for n in nx.topological_sort(subgraph) if n != node]

        if node_type:
            sorted_nodes = [
                n for n in sorted_nodes
                if self.graph.nodes[n].get("node_type") == node_type
            ]

        return sorted_nodes

    def get_downstream_impact(self, node: str, node_type: Optional[str] = None) -> List[str]:
        """
        Finds the "blast radius": all downstream nodes affected if `node` is faulty.
        
        Returns:
            List of downstream node IDs sorted topologically (immediate dependents first)
        """
        if not self.graph.has_node(node):
            return []

        descendants = nx.descendants(self.graph, node)
        subgraph = self.graph.subgraph(descendants.union({node}))
        sorted_nodes = [n for n in nx.topological_sort(subgraph) if n != node]

        if node_type:
            sorted_nodes = [
                n for n in sorted_nodes
                if self.graph.nodes[n].get("node_type") == node_type
            ]

        return sorted_nodes

    def get_direct_parents(self, node: str) -> List[str]:
        """Returns direct 1-step predecessors."""
        if not self.graph.has_node(node):
            return []
        return list(self.graph.predecessors(node))

    def get_direct_children(self, node: str) -> List[str]:
        """Returns direct 1-step successors."""
        if not self.graph.has_node(node):
            return []
        return list(self.graph.successors(node))

    def find_paths(self, source: str, target: str) -> List[List[str]]:
        """Finds all simple paths between source and target."""
        if not self.graph.has_node(source) or not self.graph.has_node(target):
            return []
        try:
            return list(nx.all_simple_paths(self.graph, source, target))
        except nx.NetworkXNoPath:
            return []

    def get_root_sources(self) -> List[str]:
        """Returns entry-point nodes (nodes with in-degree == 0, like raw files)."""
        return [n for n, in_degree in self.graph.in_degree() if in_degree == 0]

    def get_leaf_datasets(self) -> List[str]:
        """Returns final end-product datasets (out-degree == 0, like analytics tables)."""
        return [
            n for n, out_degree in self.graph.out_degree()
            if out_degree == 0 and self.graph.nodes[n].get("node_type") == "dataset"
        ]

    def to_mermaid(self) -> str:
        """Generates a sanitized Mermaid graph string for documentation or dashboard rendering."""
        import re

        def _safe_id(raw: str) -> str:
            return re.sub(r"[^A-Za-z0-9_.\-]", "_", str(raw))

        def _safe_label(raw: str) -> str:
            return re.sub(r'[<>&"`]', "", str(raw))

        lines = ["flowchart TD"]
        for u, v in self.graph.edges():
            u_type = self.graph.nodes[u].get("node_type", "dataset")
            v_type = self.graph.nodes[v].get("node_type", "dataset")

            u_id, v_id = _safe_id(u), _safe_id(v)
            u_lbl, v_lbl = _safe_label(u), _safe_label(v)
            u_repr = f'{u_id}["{u_lbl}"]' if u_type == "job" else f'{u_id}(("{u_lbl}"))'
            v_repr = f'{v_id}["{v_lbl}"]' if v_type == "job" else f'{v_id}(("{v_lbl}"))'

            lines.append(f"    {u_repr} --> {v_repr}")
        return "\n".join(lines)

    def to_svg(self) -> str:
        """
        Render a self-contained Warm Paper + Obsidian topological SVG diagram
        with zero external CDN dependencies.
        """
        import html as _html

        with self._lock:
            if self.graph.number_of_nodes() == 0:
                return (
                    '<svg viewBox="0 0 640 160" width="100%" xmlns="http://www.w3.org/2000/svg">'
                    '<text x="320" y="80" text-anchor="middle" fill="#544d44" '
                    'font-family="IBM Plex Sans, sans-serif" font-size="14">No pipeline nodes registered.</text></svg>'
                )
            generations = [sorted(list(gen)) for gen in nx.topological_generations(self.graph)]
            edges = list(self.graph.edges())
            node_attrs = {n: dict(self.graph.nodes[n]) for n in self.graph.nodes()}

        col_widths = []
        for gen in generations:
            max_len = max((len(str(n)) for n in gen), default=12)
            col_widths.append(max(138, min(250, max_len * 7 + 28)))

        col_gap = 46
        row_h = 46
        row_gap = 34
        pad_x = 24
        pad_y = 26

        max_rows = max((len(gen) for gen in generations), default=1)
        inner_h = max_rows * row_h + max(0, max_rows - 1) * row_gap
        total_w = pad_x * 2 + sum(col_widths) + max(0, len(generations) - 1) * col_gap
        total_h = pad_y * 2 + inner_h

        coords: dict[str, tuple[float, float, float, float]] = {}
        cur_x = pad_x
        for g_idx, gen in enumerate(generations):
            w = col_widths[g_idx]
            col_total_h = len(gen) * row_h + max(0, len(gen) - 1) * row_gap
            start_y = pad_y + (inner_h - col_total_h) / 2.0
            for r_idx, node in enumerate(gen):
                y = start_y + r_idx * (row_h + row_gap)
                coords[node] = (cur_x, y, w, row_h)
            cur_x += w + col_gap

        parts = [
            f'<svg viewBox="0 0 {int(total_w)} {int(total_h)}" width="100%" '
            'style="max-height: 300px; height: auto; display: block;" '
            'xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Pipeline lineage directed acyclic graph">',
            '<defs>',
            '  <marker id="cel-arrow" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">',
            '    <path d="M 1 1.5 L 9 5 L 1 8.5 z" fill="#d9480f" />',
            '  </marker>',
            '</defs>',
        ]

        # Render edges first underneath nodes
        for u, v in edges:
            x1, y1, w1, h1 = coords[u]
            x2, y2, w2, h2 = coords[v]
            sx, sy = x1 + w1, y1 + h1 / 2.0
            tx, ty = x2 - 2, y2 + h2 / 2.0
            dx = max(18.0, (tx - sx) * 0.5)
            parts.append(
                f'<path d="M {sx:.1f} {sy:.1f} C {sx + dx:.1f} {sy:.1f}, {tx - dx:.1f} {ty:.1f}, {tx:.1f} {ty:.1f}" '
                'fill="none" stroke="rgba(217, 72, 15, 0.72)" stroke-width="1.6" marker-end="url(#cel-arrow)" />'
            )

        # Render job & dataset nodes cleanly on top
        for gen in generations:
            for node in gen:
                x, y, w, h = coords[node]
                ntype = node_attrs[node].get("node_type", "dataset")
                label = _html.escape(str(node))
                cx = x + w / 2.0
                cy = y + h / 2.0
                if ntype == "job":
                    parts.append(
                        f'<g><rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="8" '
                        'fill="#141519" stroke="#181512" stroke-width="1.2" />'
                        f'<rect x="{x:.1f}" y="{y + 7:.1f}" width="3.5" height="{h - 14:.1f}" rx="1.5" fill="#d9480f" />'
                        f'<text x="{cx + 2:.1f}" y="{cy:.1f}" dominant-baseline="central" text-anchor="middle" '
                        f'fill="#f1efe9" font-family="JetBrains Mono, ui-monospace, monospace" font-size="11">{label}</text></g>'
                    )
                else:
                    parts.append(
                        f'<g><rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="18" '
                        'fill="#fdfbf7" stroke="rgba(24, 21, 18, 0.3)" stroke-width="1.2" />'
                        f'<text x="{cx:.1f}" y="{cy:.1f}" dominant-baseline="central" text-anchor="middle" '
                        f'fill="#181512" font-family="JetBrains Mono, ui-monospace, monospace" font-size="11">{label}</text></g>'
                    )

        parts.append("</svg>")
        return "".join(parts)


# ─────────────────────────────────────────────────────────────
# Self-test if executed directly
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print("TESTING PIPELINE GRAPH ENGINE")
    print("=" * 60)

    pg = PipelineGraph()

    print(f"\nTotal Nodes in Graph: {pg.graph.number_of_nodes()}")
    print(f"Total Edges in Graph: {pg.graph.number_of_edges()}")

    print("\nRoot Sources (Entry points):", pg.get_root_sources())
    print("Leaf Datasets (End outputs):", pg.get_leaf_datasets())

    target = "analytics.customer_sales_summary"
    print(f"\nLineage for: {target}")
    print("  Upstream Jobs:", pg.get_upstream_ancestors(target, node_type="job"))
    print("  Upstream Datasets:", pg.get_upstream_ancestors(target, node_type="dataset"))

    broken_source = "job_ingest_customers"
    print(f"\nBlast Radius if '{broken_source}' fails:")
    print("  Downstream Datasets:", pg.get_downstream_impact(broken_source, node_type="dataset"))
    print("  Downstream Jobs:", pg.get_downstream_impact(broken_source, node_type="job"))

    print("\nMermaid Diagram Representation:")
    print(pg.to_mermaid())

