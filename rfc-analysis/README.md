# RJDAP — Mini-RFC & Data Analysis Workspace

Working directory for **CSE361 Computer Networks Major Task (Fall 2026) — Project 2: RJDAP (Reliable Job Dispatch & Aggregation Protocol v1)**.

## Directory Structure

```text
rfc-analysis/
├── README.md
├── analysis/
│   ├── analyze_experiments.py       # Reproducible log + PCAP analyzer and plot generator
│   ├── ANALYSIS_REPORT.md           # Summary tables (min/median/max) & variance analysis
│   ├── data/                        # Generated CSV datasets & decoded PCAP excerpts
│   └── plots/                       # 6 plots (300 DPI PNG + vector SVG)
└── mini-rfc/
    ├── main.typ                     # RJDAP v1 Mini-RFC (Sections 1–7 + PCAP Appendix)
    ├── style.typ                    # Template styling (@preview/rubber-article:0.5.2 + pelermaid)
    └── RJDAP_Mini-RFC.pdf           # Compiled Mini-RFC
```

## Phase 2 Analysis & Plotting

Run from repository root using `uv` (requires no manual virtualenv setup):

```powershell
uv run --with matplotlib --with numpy python rfc-analysis/analysis/analyze_experiments.py
```

Reads all 20 runs and 8 `.pcap` traces under `results_20261218_201438/` and outputs CSVs to `rfc-analysis/analysis/data/` and plots to `rfc-analysis/analysis/plots/`.

## Mini-RFC Build Instructions

Requires [Typst](https://typst.app/) `0.15+` (`typst 0.15.1` verified):

```powershell
typst compile --root . rfc-analysis/mini-rfc/main.typ rfc-analysis/mini-rfc/RJDAP_Mini-RFC.pdf
```
