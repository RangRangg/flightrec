# flightrec Design Direction

Direction selected by project owner: **Aviation Logbook Light** (default) with a working **Cockpit Slate** dark mode toggle.

- **Identity:** Chronological flight-data logbook. Warm archival log paper, crisp slate charcoal ink, deliberate cobalt accents, and word-labeled telemetry tags.
- **Personality:** Direct, chronological, mechanical, restrained.
- **Dial:** `ENERGY 2 / RHYTHM 2 / MOTION 1`
  - `ENERGY 2`: 3px cobalt datum bar across the viewport header and detail inspector, solid cobalt primary action (`Fork Session`), clear typographic hierarchy without decoration.
  - `RHYTHM 2`: three distinct functional surfaces (left sessions rail, center step-by-step timeline ledger, right JSON & snapshot detail inspector).
  - `MOTION 1`: static logbook surfaces with brief `120ms` border transitions and drawer slide; no ambient pulsing dots, no color-lagging theme transitions, no floating widgets.

## Palette (verified with WCAG 2.x contrast-check.py)

### Light mode: Aviation Logbook Light (default)

| Token | Hex | Role | Verified contrast |
| --- | --- | --- | --- |
| `--bg` | `#F6F3EC` | Warm logbook canvas | base |
| `--surface` | `#FFFDF9` | Elevated timeline, rail, and inspector sheet | base |
| `--surface-alt` | `#EAE4D8` | Recessed header and row hover band | base |
| `--ink` | `#14191F` | Primary slate charcoal ink | 15.94:1 on `--bg`, 17.39:1 on `--surface` |
| `--ink-muted` | `#475261` | Secondary metadata and timestamps | 7.16:1 on `--bg`, 6.27:1 on `--surface-alt` |
| `--border` | `#636E7C` | Interactive control border | 4.68:1 on `--bg`, 5.10:1 on `--surface` |
| `--rule` | `#D7D0C3` | Non-interactive 1px hairline divider | structural |
| `--accent` | `#1D4ED8` | Technical cobalt (datum bar, primary button, active step) | 6.60:1 on `--surface`, 6.70:1 with `#FFFFFF` |
| `--accent-ink` / `--accent-soft` | `#1E3A8A` / `#DBEAFE` | Active row and badge tint | 8.49:1 |
| `--ok-ink` / `--ok-bg` | `#166534` / `#DCFCE7` | `completed` / `ok` / `create` tag | 6.49:1 |
| `--warn-ink` / `--warn-bg` | `#854D0E` / `#FEF3C7` | `running` / `modify` / `fork` tag | 6.15:1 |
| `--err-ink` / `--err-bg` | `#991B1B` / `#FEE2E2` | `failed` / `error` / `delete` tag | 6.80:1 |
| `--tool-ink` / `--tool-bg` | `#6B21A8` / `#F3E8FF` | MCP `TOOL` / `RES` event tag | 7.39:1 |

### Dark mode: Cockpit Slate (`[data-theme="dark"]`)

| Token | Hex | Role | Verified contrast |
| --- | --- | --- | --- |
| `--bg` | `#11161D` | Deep cockpit slate canvas | base |
| `--surface` | `#18202A` | Elevated plate | base |
| `--surface-alt` | `#202A37` | Recessed header and row hover band | base |
| `--ink` | `#EDF2F7` | Primary chalk ink | 16.12:1 on `--bg`, 14.58:1 on `--surface` |
| `--ink-muted` | `#A0AEC0` | Secondary metadata and timestamps | 8.05:1 on `--bg`, 6.43:1 on `--surface-alt` |
| `--border` | `#7B8A9E` | Interactive control border | 4.67:1 on `--surface` |
| `--rule` | `#2B3748` | Non-interactive 1px hairline divider | structural |
| `--accent` | `#60A5FA` | Luminous blue (datum bar, primary button, active step) | 6.46:1 on `--surface`, 7.02:1 with `#0F172A` |
| `--accent-ink` / `--accent-soft` | `#BFDBFE` / `#1E3354` | Active row and badge tint | 8.92:1 |
| `--ok-ink` / `--ok-bg` | `#86EFAC` / `#132E20` | `completed` / `ok` / `create` tag | 10.39:1 |
| `--warn-ink` / `--warn-bg` | `#FCD34D` / `#33260D` | `running` / `modify` / `fork` tag | 10.23:1 |
| `--err-ink` / `--err-bg` | `#FCA5A5` / `#3B1818` | `failed` / `error` / `delete` tag | 8.32:1 |
| `--tool-ink` / `--tool-bg` | `#D8B4FE` / `#2B1940` | MCP `TOOL` / `RES` event tag | 9.03:1 |

## Typography & Motif

- **UI sans:** `"IBM Plex Sans", "Segoe UI Variable Text", "Segoe UI", system-ui, -apple-system, sans-serif` (zero external font CDN requests).
- **Telemetry mono:** `"IBM Plex Mono", "Cascadia Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace` with `tabular-nums` for sequence numbers (`#001`), timestamps, latencies, token counts, SHA-256 hashes, and JSON payloads.
- **Radii:** Sharp architectural corners (`0px` docked rails, `2px` tags/inputs/pre blocks, `4px` buttons and panels).

## Responsive States (3 bands)

- **Phone (`< 44rem`):** Single compact header row with `Sessions` drawer toggle, stacked 2-line timeline items (zero horizontal overflow), full-viewport `100dvh` detail inspector sheet, all tap targets at least `44px x 44px`.
- **Tablet (`44rem` to `67.99rem`):** Docked sessions sidebar + full timeline + right-hand overlay detail inspector (`min(30rem, 92vw)`) closable via backdrop or `Escape`.
- **Desktop (`>= 68rem`):** Docked sessions sidebar (`18rem`), central step-by-step timeline (`1fr`), and docked detail inspector (`28.5rem`) when a step is selected.
