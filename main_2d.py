# main_2d.py — 2D Tron-style live visualizer (ETH)
# Wallets = stars; transfers = moving particles along lines.
# PySide6 + pyqtgraph (2D). Stable on most Windows GPUs.

import os, sys, json, time, math, hashlib, asyncio, threading, queue, collections, random
from typing import Dict, Tuple, Deque, List
import numpy as np

from PySide6 import QtCore, QtWidgets
from PySide6.QtGui import QAction, QFont, QPainterPath, QPen, QColor, QPalette
import pyqtgraph as pg
import websockets
from PySide6.QtWidgets import QGraphicsPathItem

# -------------------- THEME --------------------
THEME = {
    "bg": (0, 0, 0),
    "grid": (0, 220, 255, 40),       # Tron-ish cyan grid (alpha)
    "edge_eth": (0, 255, 255, 160),  # cyan
    "edge_tok": (255, 0, 255, 140),  # magenta
    "particle": (255, 255, 200, 230),# comet color
    "star_core": (220, 245, 255, 240),
    "text": "#cfe7ff"
}

# -------------------- CONFIG --------------------
ETH_WS_URL = os.environ.get("ETH_WS_URL", "").strip()
if not ETH_WS_URL:
    print("Set ETH_WS_URL to an Ethereum WebSocket endpoint (Infura/Alchemy/etc.)."); sys.exit(1)

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
DEFAULT_WINDOW_SEC = 120
DEFAULT_MIN_AMOUNT = 0.05
DEFAULT_TOPN_EDGES = 120
MAX_PARTICLES = 1000

TICK_MS = 30                     # animation frame time (~33 fps)
QUEUE_FLUSH_PER_TICK = 1500

# -------------------- OPTIONAL LABELS --------------------
LABELS: Dict[str, str] = {}
try:
    with open("labels.json", "r", encoding="utf-8") as f:
        LABELS = {k.lower(): v for k, v in json.load(f).items()}
except Exception:
    LABELS = {}

def name_for(addr: str) -> str:
    n = LABELS.get(addr.lower())
    return f"{n} ({addr[:6]}…{addr[-4:]})" if n else f"{addr[:6]}…{addr[-4:]}"

# -------------------- STATE --------------------
event_q: "queue.Queue[dict]" = queue.Queue(maxsize=40000)
events: Deque[dict] = collections.deque()

# addr -> dict(pos=np.array([x,y]), last, vol)
nodes: Dict[str, dict] = {}

# Particle stream (animated transfer dots)
class Particle:
    __slots__ = ("x1","y1","x2","y2","born","dur","c")
    def __init__(self, p1, p2, dur, color):
        self.x1, self.y1 = float(p1[0]), float(p1[1])
        self.x2, self.y2 = float(p2[0]), float(p2[1])
        self.born = time.time()
        self.dur = max(0.2, float(dur))
        self.c = color

particles: List[Particle] = []

# -------------------- helpers --------------------
def pos2d_from_addr(addr: str) -> np.ndarray:
    """Deterministic 2D polar placement for stability (no jumping)."""
    h = hashlib.sha256(addr.encode()).digest()
    a, b = h[0], h[1]
    theta = (a / 255.0) * 2*math.pi
    r = 80 + (b / 255.0) * 120  # radius 80..200
    return np.array([r * math.cos(theta), r * math.sin(theta)], dtype=np.float32)

def star_path(size=1.0) -> QPainterPath:
    """Five-point star path for wallet markers."""
    path = QPainterPath()
    R, r = 1.0*size, 0.42*size
    for i in range(10):
        ang = math.pi/2 + i*math.pi/5
        rad = R if i % 2 == 0 else r
        x, y = rad*math.cos(ang), rad*math.sin(ang)
        if i == 0: path.moveTo(x,y)
        else: path.lineTo(x,y)
    path.closeSubpath()
    return path

# -------------------- ingest (ETH) --------------------
async def eth_loop():
    while True:
        try:
            async with websockets.connect(ETH_WS_URL, ping_interval=20, open_timeout=30) as ws:
                await ws.send(json.dumps({"id":1,"jsonrpc":"2.0","method":"eth_subscribe","params":["newHeads"]}))
                await ws.send(json.dumps({"id":2,"jsonrpc":"2.0","method":"eth_subscribe","params":["logs", {"topics":[TRANSFER_TOPIC]}]}))
                while True:
                    m = json.loads(await ws.recv())

                    # On each new header, ask for the full block to collect ETH transfers
                    if "params" in m and m["params"].get("result", {}).get("hash") and m["params"]["result"].get("number"):
                        await ws.send(json.dumps({"id":100,"jsonrpc":"2.0","method":"eth_getBlockByHash",
                                                  "params":[m['params']['result']['hash'], True]}))
                        continue

                    # ERC-20 Transfer logs
                    if "params" in m and m["params"]["result"].get("topics", [None])[0] == TRANSFER_TOPIC:
                        r = m["params"]["result"]
                        src = "0x" + r["topics"][1][-40:]
                        dst = "0x" + r["topics"][2][-40:]
                        amt = float(int(r["data"],16))
                        if amt > 0:
                            evt = {"chain":"eth","ts":time.time(),"src":src.lower(),"dst":dst.lower(),
                                   "asset":"TOKEN","amount":amt}
                            try: event_q.put_nowait(evt)
                            except queue.Full: pass
                        continue

                    # Full block -> native ETH transfers
                    if m.get("id") == 100 and m.get("result"):
                        b = m["result"]; ts = int(b["timestamp"],16)
                        for tx in b.get("transactions", []):
                            to = tx.get("to")
                            if not to: continue
                            v = int(tx.get("value","0x0"),16)
                            if v <= 0: continue
                            evt = {"chain":"eth","ts":ts,"src":tx["from"].lower(),"dst":to.lower(),
                                   "asset":"ETH","amount":v/1e18}
                            try: event_q.put_nowait(evt)
                            except queue.Full: pass
                        continue
        except Exception as e:
            print("ETH WS error, reconnecting:", e); await asyncio.sleep(3.0)

def start_eth_thread():
    threading.Thread(target=lambda: asyncio.run(eth_loop()), daemon=True).start()

# -------------------- UI: control + tables --------------------
class ControlPanel(QtWidgets.QWidget):
    paramsChanged = QtCore.Signal()
    def __init__(self):
        super().__init__()
        self.setMinimumWidth(320)
        mono = QFont("Cascadia Mono, Consolas, Menlo", 9)

        self.windowSec = QtWidgets.QSpinBox(minimum=10, maximum=600, value=DEFAULT_WINDOW_SEC)
        self.minAmt = QtWidgets.QDoubleSpinBox(); self.minAmt.setDecimals(8); self.minAmt.setRange(0.0, 1e18); self.minAmt.setValue(DEFAULT_MIN_AMOUNT)
        self.topN = QtWidgets.QSpinBox(minimum=20, maximum=1000, value=DEFAULT_TOPN_EDGES)
        self.watch = QtWidgets.QLineEdit(); self.watch.setPlaceholderText("0x… (optional)"); self.watch.setFont(mono)
        self.btnApply = QtWidgets.QPushButton("Apply Filters")

        form = QtWidgets.QFormLayout()
        form.addRow("Time window (sec)", self.windowSec)
        form.addRow("Min amount", self.minAmt)
        form.addRow("Top edges", self.topN)
        form.addRow("Watch wallet", self.watch)
        form.addRow(self.btnApply)
        self.setLayout(form)
        self.btnApply.clicked.connect(self.paramsChanged.emit)

class TablesPanel(QtWidgets.QWidget):
    def __init__(self):
        super().__init__()
        self.setMinimumWidth(520)
        self.edgesTbl = QtWidgets.QTableWidget(0, 5)
        self.edgesTbl.setHorizontalHeaderLabels(["From (wallet)","To (wallet)","Asset","Amount","Last seen (s)"])
        self.edgesTbl.horizontalHeader().setStretchLastSection(True); self.edgesTbl.verticalHeader().setVisible(False)
        self.walletsTbl = QtWidgets.QTableWidget(0, 4)
        self.walletsTbl.setHorizontalHeaderLabels(["Wallet","In","Out","Net"])
        self.walletsTbl.horizontalHeader().setStretchLastSection(True); self.walletsTbl.verticalHeader().setVisible(False)

        lay = QtWidgets.QVBoxLayout(self)
        lay.addWidget(QtWidgets.QLabel("Top Flows (aggregated in window)"))
        lay.addWidget(self.edgesTbl, 1)
        lay.addWidget(QtWidgets.QLabel("Top Movers (by |net| in window)"))
        lay.addWidget(self.walletsTbl, 1)

    def _fill(self, tbl, rows):
        tbl.setRowCount(len(rows))
        for r, row in enumerate(rows):
            for c, text in enumerate(row):
                tbl.setItem(r, c, QtWidgets.QTableWidgetItem(text))
    def set_edges(self, rows): self._fill(self.edgesTbl, rows)
    def set_wallets(self, rows): self._fill(self.walletsTbl, rows)

# -------------------- 2D Visualizer --------------------
class Visual2D(QtWidgets.QWidget):
    def __init__(self, ctrl: ControlPanel, tables: TablesPanel):
        super().__init__()
        self.ctrl, self.tables = ctrl, tables

        pg.setConfigOptions(antialias=True)
        self.plot = pg.PlotWidget()
        self.plot.setBackground(THEME["bg"])
        self.plot.setAspectLocked(True)      # circle stays circle
        self.plot.hideAxis('bottom'); self.plot.hideAxis('left')
        self.plot.setRange(xRange=[-240, 240], yRange=[-240, 240])

        # Grid (draw a custom neon grid)
        self.grid_items = []
        pen = pg.mkPen(QColor(*THEME["grid"]), width=1)
        for x in range(-220, 221, 20):
            li = pg.InfiniteLine(pos=x, angle=90, pen=pen); self.plot.addItem(li); self.grid_items.append(li)
        for y in range(-220, 221, 20):
            li = pg.InfiniteLine(pos=y, angle=0, pen=pen); self.plot.addItem(li); self.grid_items.append(li)

        # Wallet stars
        self.star_symbol = star_path()
        self.star_scatter = pg.ScatterPlotItem(size=14, brush=pg.mkBrush(*THEME["star_core"]), pen=pg.mkPen(0,0,0,0), symbol=self.star_symbol)
        self.plot.addItem(self.star_scatter)

        # Edges path (single QPainterPath for all lines)
        self.edge_item = QGraphicsPathItem()
        self.edge_item.setPen(QPen(QColor(*THEME["edge_eth"]), 1))
        self.plot.addItem(self.edge_item)

        # Particle layer (comets)
        self.p_scatter = pg.ScatterPlotItem(size=6, brush=pg.mkBrush(*THEME["particle"]), pen=pg.mkPen(0,0,0,0), symbol='o')
        self.plot.addItem(self.p_scatter)

        layout = QtWidgets.QVBoxLayout(self); layout.setContentsMargins(0,0,0,0); layout.addWidget(self.plot)

        # timers
        self.anim = QtCore.QTimer(); self.anim.timeout.connect(self.tick); self.anim.start(TICK_MS)
        ctrl.paramsChanged.connect(self.rebuild)

    # ---- data plumbing ----
    def tick(self):
        now = time.time()
        # drain
        for _ in range(QUEUE_FLUSH_PER_TICK):
            try: events.append(event_q.get_nowait())
            except queue.Empty: break

        # prune
        win = max(10, int(self.ctrl.windowSec.value()))
        while events and now - events[0]["ts"] > win: events.popleft()

        # animate particles
        self._step_particles()
        # periodically rebuild static layers
        if int(now*10) % 5 == 0:  # ~5x per second
            self.rebuild()

    def _step_particles(self):
        # remove old, move active, update scatter pos/colors
        now = time.time()
        keep = []
        xs, ys, brushes = [], [], []
        for p in particles:
            t = (now - p.born) / p.dur
            if t >= 1.0: continue
            x = p.x1 + (p.x2 - p.x1)*t
            y = p.y1 + (p.y2 - p.y1)*t
            xs.append(x); ys.append(y); brushes.append(pg.mkBrush(*p.c))
            keep.append(p)
        particles[:] = keep
        if xs:
            spots = [{'pos': (xs[i], ys[i]), 'brush': brushes[i]} for i in range(len(xs))]
            self.p_scatter.setData(spots)
        else:
            self.p_scatter.clear()

    def rebuild(self):
        """Aggregate edges; update node stars, edge lines, and tables. Also spawn comets."""
        now = time.time()
        min_amt = float(self.ctrl.minAmt.value())
        topn = int(self.ctrl.topN.value())
        watch = self.ctrl.watch.text().strip().lower()

        # aggregate
        edges: Dict[Tuple[str,str,str], dict] = {}
        node_stats: Dict[str, dict] = {}
        for e in events:
            if e["amount"] < min_amt: continue
            key = (e["src"], e["dst"], e["asset"])
            rec = edges.get(key) or {"sum":0.0,"count":0,"last":0.0}
            rec["sum"] += float(e["amount"]); rec["count"] += 1; rec["last"] = max(rec["last"], e["ts"])
            edges[key] = rec
            s = node_stats.get(e["src"]) or {"in":0.0,"out":0.0,"last":0.0}
            s["out"] += float(e["amount"]); s["last"] = max(s["last"], e["ts"]); node_stats[e["src"]] = s
            d = node_stats.get(e["dst"]) or {"in":0.0,"out":0.0,"last":0.0}
            d["in"]  += float(e["amount"]); d["last"] = max(d["last"], e["ts"]); node_stats[e["dst"]] = d

        # update global node positions/volumes
        global nodes
        for addr, s in node_stats.items():
            if addr not in nodes: nodes[addr] = {"pos": pos2d_from_addr(addr), "last": now, "vol": 0.0}
            nodes[addr]["last"] = now; nodes[addr]["vol"] = s["in"] + s["out"]
        for a in list(nodes.keys()):
            if now - nodes[a]["last"] > 4*DEFAULT_WINDOW_SEC: del nodes[a]

        # pick top edges
        top_edges = sorted(edges.items(), key=lambda kv: kv[1]["sum"], reverse=True)[:topn]

        # draw edges in one path (cyan for ETH, magenta overlay for tokens)
        path_eth = QPainterPath(); path_tok = QPainterPath()
        for (src, dst, asset), rec in top_edges:
            p1 = nodes.get(src, {"pos": pos2d_from_addr(src)})["pos"]
            p2 = nodes.get(dst, {"pos": pos2d_from_addr(dst)})["pos"]
            if asset == "ETH":
                path_eth.moveTo(p1[0], p1[1]); path_eth.lineTo(p2[0], p2[1])
            else:
                path_tok.moveTo(p1[0], p1[1]); path_tok.lineTo(p2[0], p2[1])

            # emit particles proportional to edge "strength"
            rate = max(1, int(math.log10(rec["sum"] + 1.0) * 2))   # 1..(small integer)
            for _ in range(rate):
                if len(particles) >= MAX_PARTICLES: break
                dur = max(0.4, 2.5 - min(2.0, math.log10(rec["sum"] + 1.0)))  # bigger sum = faster
                color = THEME["edge_eth"] if asset=="ETH" else THEME["edge_tok"]
                particles.append(Particle(p1, p2, dur, color))

        # set path pens
        self.edge_item.setPath(path_eth)
        self.edge_item.setPen(QPen(QColor(*THEME["edge_eth"]), 1))
        # add token overlay as a separate item (once)
        if not hasattr(self, "_edge_tok"):
            self._edge_tok = QGraphicsPathItem()
            self._edge_tok.setPen(QPen(QColor(*THEME["edge_tok"]), 1))
            self.plot.addItem(self._edge_tok)
        self._edge_tok.setPath(path_tok)

        # update star nodes
        if nodes:
            xs, ys, sizes = [], [], []
            for addr, meta in nodes.items():
                xs.append(meta["pos"][0]); ys.append(meta["pos"][1])
                s = 10 + min(18, math.log10(meta["vol"] + 1.0)*5)
                if watch and addr == watch: s = max(s, 18)
                sizes.append(s)
            spots = [{'pos': (xs[i], ys[i]), 'size': sizes[i], 'symbol': self.star_symbol,
                      'brush': pg.mkBrush(*THEME["star_core"]), 'pen': pg.mkPen(0,0,0,0)}
                     for i in range(len(xs))]
            self.star_scatter.setData(spots)
        else:
            self.star_scatter.clear()

        # tables
        edge_rows = [[name_for(k[0]), name_for(k[1]), k[2], f"{v['sum']:.4f}", f"{max(0,int(now - v['last']))}"]
                     for k,v in top_edges]
        self.tables.set_edges(edge_rows)
        wallet_rows = []
        for addr, s in node_stats.items():
            net = s["in"] - s["out"]
            wallet_rows.append([name_for(addr), f"{s['in']:.4f}", f"{s['out']:.4f}", f"{net:+.4f}"])
        wallet_rows.sort(key=lambda r: abs(float(r[3])), reverse=True)
        self.tables.set_wallets(wallet_rows[:24])

# -------------------- Main Window --------------------
class MainWindow(QtWidgets.QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("BlockFlow — 2D Tron View (ETH)")
        self.resize(1500, 900)

        self.ctrl = ControlPanel()
        self.tables = TablesPanel()
        self.canvas = Visual2D(self.ctrl, self.tables)

        central = QtWidgets.QWidget()
        lay = QtWidgets.QHBoxLayout(central)
        lay.addWidget(self.ctrl, 0); lay.addWidget(self.canvas, 1); lay.addWidget(self.tables, 0)
        self.setCentralWidget(central)

        # Toolbar
        tb = QtWidgets.QToolBar("HUD"); self.addToolBar(tb)
        reset = QAction("Reset View", self)
        reset.triggered.connect(lambda: self.canvas.plot.setRange(xRange=[-240,240], yRange=[-240,240]))
        tb.addAction(reset)

        # dark palette for labels/tables
        pal = self.palette()
        pal.setColor(QPalette.WindowText, QColor(THEME["text"]))
        pal.setColor(QPalette.ButtonText, QColor(THEME["text"]))
        pal.setColor(QPalette.Window, QColor(10,10,12))
        pal.setColor(QPalette.Base, QColor(20,20,26))
        pal.setColor(QPalette.Text, QColor(THEME["text"]))
        self.setPalette(pal)

# -------------------- entry --------------------
def main():
    # no need for OpenGL toggles in 2D mode
    start_eth_thread()
    app = QtWidgets.QApplication(sys.argv)
    w = MainWindow(); w.show()
    sys.exit(app.exec())

if __name__ == "__main__":
    main()
