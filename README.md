# Intercontinental Ballistic Edit (ICBE)

Archived source for a browser map that visualised Wikipedia edits as arcs from editors to article locations. The hosted map and its server-side services have been retired.

## Run locally

From this folder, run `python -m http.server 8080 --bind 127.0.0.1` and visit http://127.0.0.1:8080/. Stop the server with Ctrl+C.

The app connects to external services when run, including Wikimedia, map tile providers, FreeIPAPI for approximate locations of public editor IP addresses, and MyMemory for translations. Availability depends on those services. No API keys or Cloudflare deployment are required.

Run the scoreboard tests with `node --test tests/scoreboard.test.mjs`.

## ⌨️ Controls & Shortcuts

### On phones

The map opens with a compact header and a collapsed **Live edits** sheet. Tap the sheet to browse edits, filter languages, translate, or pause/resume the feed. Scrolling back through older edits freezes insertion; **Resume** returns to the live feed. Opening an edit preserves your scroll position, with secondary telemetry under **More details**.

**Menu** contains sound, location filtering, scoreboard, centering, map styles, 3D, fullscreen (when supported), and Zen mode. Only one mobile panel is shown at a time; **Show interface** exits Zen mode. The mobile layout applies below 768px and stays active on touch phones in landscape up to 1023px wide and 500px tall. Desktop controls retain their existing layout.

| Action | Shortcut / Control |
| :--- | :--- |
| **Global Edit Scoreboard** | Press **`L`** (or click *Scoreboard* in top bar) |
| **Georesolved Only / All Edits** | Press **`G`** (or click *Georesolved Only* in top bar) |
| **Zen Mode (Hide/Show UI)** | Press **`Z`** (or click the *Zen Mode* button) |
| **Browser Fullscreen** | Press **`F`** (or click the *Fullscreen* button) |
| **Pause / Resume Feed** | Press **`Space`** (or hover over feed / click *Pause*) |
| **Close Inspector / Scoreboard / Exit Zen**| Press **`Esc`** |
| **Inspect Edit** | Click on any card in the activity feed |
| **Toggle Ambient Audio** | Click the **Speaker icon** (Hotkey: **`M`**) |
| **Center Map View** | Click the **Crosshair icon** in the top bar (Hotkey: **`C`**) |
| **Toggle Activity Drawer** | Click the **Drawer icon** in the top bar |
| **Themes & 3D Perspective Menu** | Click the **Layers icon** in the bottom-right corner to expand |
| **Toggle 3D Perspective** | Click **"3D Tilt"** in the expanded layers menu |
| **Switch Map Style** | Click **"Dark Matter"**, **"Liberty"**, or **"Carto Midnight"** in the layers menu |

---
