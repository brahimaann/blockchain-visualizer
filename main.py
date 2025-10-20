# main.py — Tron / Retro Galactica styled ETH live visualizer
# PySide6 + PyQtGraph (OpenGL). Aggregated edges, beginner-friendly labels, legend.

import os, sys, json, time, math, hashlib, asyncio, threading, queue, collections
from typing import Dict, Tuple, Deque, List
import numpy as np

from PySide6 import QtCore, QtWidgets
from PySide6.QtGui import QAction, QFont, QColor, QPalette
import pyqtgraph as pg
import pyqtgraph.opengl as gl
import websockets

# -------------------- THEME --------------------
THEME = {
    "bg": (0, 0, 0, 255),
    "grid": (0.0, 0.7, 0.9, 0.12),            # Tron-ish cyan grid (faint)
    "star_color": (1, 1, 1, 0.06),            # starfield dots
    "node_core": (0.95, 0.98, 1.0, 0.95),     # bright core
    "node_halo": (0.1, 0.7, 1.0, 0.08),       # faint glow halo
    "edge_eth": (0.0, 1.0, 1.0, 0.70),        # cyan for ETH
    "edge_tok": (1.0, 0.0, 1.0, 0.60),        # magenta for tokens
    "edge_watch": (1.0, 1.0, 0.3, 0.95),      # yellow highlight
    "text": "#cfe7ff"
}

# -------------------- CONFIG --------------------
ETH_WS_URL = os.environ.get("ETH_WS_URL", "").strip()
if not ETH_WS_URL:
    print("Set ETH_WS_URL to an Ethereum WebSocket endpoint (Infura/Alchemy/etc.).")
    sys.exit(1)

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
DEFAULT_WINDOW_SEC = 120
DEFAULT_MIN_AMOUNT = 0.05
DEFAULT_TOPN_EDGES = 150

EDGE_FADE_SECONDS = 18.0
NODE_IDLE_SECONDS = 180.0
QUEUE_FLUSH_PER_TICK = 900
TICK_MS = 300

# -------------------- OPTIONAL LABELS --------------------
LABELS: Dict[str, str] = {}
try:
    with open("labels.json", "r", encoding="utf-8") as f:
        LABELS = {k.lower(): v for k, v in json.load(f).items()}
except Exception:
    LABELS = {}

def name_for(addr: str) -> str:
    n = LABELS.get(addr.lower())
    if not n:
        return f"{addr[:6]}…{addr[-4:]}"
    return f"{n} ({addr[:6]}…{addr[-4:]})"

# -------------------- STATE --------------------
event_q: "queue.Queue[dict]" = queue.Queue(maxsize=40000)
events: Deque[dict] = collections.deque()
nodes: Dict[str, dict] = {}  # addr -> {"pos": np.array, "last": ts, "vol": float}

# -------------------- helpers --------------------
def pos_from_addr(addr: str) -> np.ndarray:
    h = hashlib.sha256(addr.encode()).digest()
    a, b, c = h[0], h[1], h[2]
    theta = (a / 255.0) * 2 * math.pi
    phi   = (b / 255.0) * math.pi
    r     = 40 + (c / 255.0) * 60  # 40..100
    x = r * math.sin(phi) * math.cos(theta)
    y = r * math.sin(phi) * math.sin(theta)
    z = r * math.cos(phi)
    return np.array([x, y, z], dtype=np.float32)

# -------------------- ingest (ETH) --------------------
async def eth_loop():
    while True:
        try:
            async with websockets.connect(ETH_WS_URL, ping_interval=20, open_timeout=30) as ws:
                await ws.send(json.dumps({"id":1, "jsonrpc":"2.0", "method":"eth_subscribe", "params":["newHeads"]}))
                await ws.send(json.dumps({"id":2, "jsonrpc":"2.0", "method":"eth_subscribe",
                                          "params":["logs", {"topics":[TRANSFER_TOPIC]}]}))
                while True:
                    m = json.loads(await ws.recv())

                    # headers -> fetch full block for native transfers
                    if "params" in m and m["params"].get("result", {}).get("hash") and m["params"]["result"].get("number"):
                        block_hash = m["params"]["result"]["hash"]
                        await ws.send(json.dumps({"id":100,"jsonrpc":"2.0","method":"eth_getBlockByHash",
                                                  "params":[block_hash, True]}))
                        continue

                    # ERC-20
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

                    # full block -> ETH transfers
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
            print("ETH WS error, reconnecting:", e)
            await asyncio.sleep(3.0)

def start_eth_thread():
    threading.Thread(target=lambda: asyncio.run(eth_loop()), daemon=True).start()

# -------------------- balance lookup (ETH) --------------------
async def _get_balance_ws(address: str) -> float:
    try:
        async with websockets.connect(ETH_WS_URL, ping_interval=20, open_timeout=20) as ws:
            await ws.send(json.dumps({"id":777,"jsonrpc":"2.0","method":"eth_getBalance","params":[address,"latest"]}))
            resp = json.loads(await ws.recv())
            return int(resp["result"],16)/1e18
    except Exception:
        return float("nan")

def get_balance(address: str, callback):
    def run():
        bal = asyncio.run(_get_balance_ws(address))
        QtCore.QMetaObject.invokeMethod(callback, "__call__", QtCore.Qt.QueuedConnection, QtCore.Q_ARG(float, bal))
    threading.Thread(target=run, daemon=True).start()

# -------------------- UI: control panel --------------------
class ControlPanel(QtWidgets.QWidget):
    paramsChanged = QtCore.Signal()
    balanceRequested = QtCore.Signal(str)

    def __init__(self):
        super().__init__()
        self.setMinimumWidth(360)
        mono = QFont("Cascadia Mono, Consolas, Menlo", 9)

        self.windowSec = QtWidgets.QSpinBox(minimum=10, maximum=600, value=DEFAULT_WINDOW_SEC)
        self.windowSec.setToolTip("How far back to aggregate activity.")
        self.minAmt = QtWidgets.QDoubleSpinBox()
        self.minAmt.setDecimals(8); self.minAmt.setRange(0.0, 1e18); self.minAmt.setValue(DEFAULT_MIN_AMOUNT)
        self.minAmt.setToolTip("Hide tiny transfers. ETH uses ETH units; tokens show raw units.")
        self.topN = QtWidgets.QSpinBox(minimum=20, maximum=2000, value=DEFAULT_TOPN_EDGES)
        self.topN.setToolTip("Show only the top N most significant flows.")
        self.watch = QtWidgets.QLineEdit(); self.watch.setPlaceholderText("0x… (optional)"); self.watch.setFont(mono)
        self.watch.setToolTip("Enter a wallet to highlight its flows and check balance.")

        self.btnApply = QtWidgets.QPushButton("Apply Filters")
        self.btnBalance = QtWidgets.QPushButton("Lookup Balance")

        form = QtWidgets.QFormLayout()
        form.addRow("Time window (sec)", self.windowSec)
        form.addRow("Min amount", self.minAmt)
        form.addRow("Top edges", self.topN)
        form.addRow("Watch wallet", self.watch)
        form.addRow(self.btnApply)
        form.addRow(self.btnBalance)
        self.setLayout(form)

        self.btnApply.clicked.connect(self.paramsChanged.emit)
        self.btnBalance.clicked.connect(lambda: self.balanceRequested.emit(self.watch.text().strip()))

# -------------------- UI: tables --------------------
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

# -------------------- UI: legend overlay --------------------
class Legend(QtWidgets.QFrame):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setStyleSheet("QFrame { background: rgba(0,0,0,140); border: 1px solid #0ff; border-radius: 8px; }"
                           "QLabel { color: %s }" % THEME["text"])
        lay = QtWidgets.QVBoxLayout(self); lay.setContentsMargins(10,8,10,8)
        def swatch(rgba, text):
            h = QtWidgets.QHBoxLayout()
            c = QtWidgets.QLabel("●"); c.setStyleSheet(f"color: rgba({int(rgba[0]*255)},{int(rgba[1]*255)},{int(rgba[2]*255)},{int(rgba[3]*255)}); font-size:14pt;")
            t = QtWidgets.QLabel(text); h.addWidget(c); h.addWidget(t); h.addStretch(1); lay.addLayout(h)
        swatch(THEME["edge_eth"], "ETH value flow")
        swatch(THEME["edge_tok"], "Token transfer (raw units)")
        swatch(THEME["edge_watch"], "Watch wallet highlight")
        lay.addWidget(QtWidgets.QLabel("Node size = recent volume (in+out)"))
        lay.addWidget(QtWidgets.QLabel("Tables show where value is moving now"))

# -------------------- 3D scene --------------------
class FlowScene(gl.GLViewWidget):
    def __init__(self, ctrl: ControlPanel, tables: TablesPanel):
        super().__init__()
        self.ctrl, self.tables = ctrl, tables

        self.setCameraPosition(distance=200, azimuth=45, elevation=22)
        self.opts["bgcolor"] = THEME["bg"]

        # Tron grid (pyqtgraph's grid has no color control; use lines as stars + faint grid feel)
        self._starfield = gl.GLScatterPlotItem(pos=self._make_stars(), size=1.5, color=THEME["star_color"], pxMode=False)
        self.addItem(self._starfield)

        grid = gl.GLGridItem()
        grid.setSize(260, 260); grid.setSpacing(20, 20)
        self.addItem(grid)

        # two-layer nodes: halo + core for glow
        self.halo = gl.GLScatterPlotItem(pos=np.zeros((0,3),dtype=np.float32),
                                         size=15, color=THEME["node_halo"], pxMode=False)
        self.core = gl.GLScatterPlotItem(pos=np.zeros((0,3),dtype=np.float32),
                                         size=6, color=THEME["node_core"], pxMode=False)
        self.addItem(self.halo); self.addItem(self.core)

        self.lines: List[Tuple[gl.GLLinePlotItem, float]] = []

        self.ctrl.paramsChanged.connect(self.rebuild)
        self.timer = QtCore.QTimer(); self.timer.timeout.connect(self.tick); self.timer.start(TICK_MS)

    def _make_stars(self, n=800):
        rng = np.random.default_rng(42)
        theta = rng.random(n) * 2*np.pi
        phi   = rng.random(n) * np.pi
        r     = rng.random(n) * 300 + 120
        x = r*np.sin(phi)*np.cos(theta); y = r*np.sin(phi)*np.sin(theta); z = r*np.cos(phi)
        return np.vstack([x,y,z]).T.astype(np.float32)

    def tick(self):
        now = time.time()
        # drain queue
        for _ in range(QUEUE_FLUSH_PER_TICK):
            try: events.append(event_q.get_nowait())
            except queue.Empty: break
        # prune by window
        win = max(10, int(self.ctrl.windowSec.value()))
        while events and now - events[0]["ts"] > win: events.popleft()
        self.rebuild()

    def rebuild(self):
        """Aggregate by (src,dst,asset), draw top edges, update nodes + tables."""
        win = max(10, int(self.ctrl.windowSec.value()))
        min_amt = float(self.ctrl.minAmt.value())
        topn = int(self.ctrl.topN.value())
        watch = self.ctrl.watch.text().strip().lower()
        now = time.time()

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

        # update global nodes (stable positions)
        global nodes
        for addr, s in node_stats.items():
            if addr not in nodes: nodes[addr] = {"pos": pos_from_addr(addr), "last": now, "vol": 0.0}
            nodes[addr]["last"] = now; nodes[addr]["vol"] = s["in"] + s["out"]
        for a in list(nodes.keys()):
            if now - nodes[a]["last"] > NODE_IDLE_SECONDS: del nodes[a]

        # choose top edges across assets
        top_edges = sorted(edges.items(), key=lambda kv: kv[1]["sum"], reverse=True)[:topn]

        # clear old lines
        for item, _ in self.lines: self.removeItem(item)
        self.lines.clear()

        for (src, dst, asset), rec in top_edges:
            p1 = nodes.get(src, {"pos": pos_from_addr(src)})["pos"]
            p2 = nodes.get(dst, {"pos": pos_from_addr(dst)})["pos"]
            w = max(1.0, math.log10(rec["sum"] + 1.0))
            if watch and (src==watch or dst==watch): color = THEME["edge_watch"]
            else: color = THEME["edge_eth"] if asset=="ETH" else THEME["edge_tok"]
            pts = np.array([p1, p2], dtype=np.float32, order="C")
            line = gl.GLLinePlotItem(pos=pts, width=w, color=color, antialias=False, mode='lines')
            line._pos_ref = pts
            self.addItem(line); self.lines.append((line, rec["last"]))

        # nodes: halo (big faint) + core (bright)
        if nodes:
            pos = np.vstack([m["pos"] for m in nodes.values()]).astype(np.float32, copy=False)
            core_sizes, halo_sizes = [], []
            for addr, meta in nodes.items():
                v = meta["vol"]
                s = 5 + min(18, math.log10(v + 1.0) * 5)
                if watch and addr == watch: s = max(s, 16)
                core_sizes.append(s)
                halo_sizes.append(s*2.2)
            self.core.setData(pos=pos, size=np.array(core_sizes, dtype=np.float32), color=THEME["node_core"])
            self.halo.setData(pos=pos, size=np.array(halo_sizes, dtype=np.float32), color=THEME["node_halo"])
        else:
            self.core.setData(pos=np.zeros((0,3),dtype=np.float32))
            self.halo.setData(pos=np.zeros((0,3),dtype=np.float32))

        # tables (human labels)
        edge_rows = []
        for (src, dst, asset), v in top_edges:
            edge_rows.append([name_for(src), name_for(dst), asset, f"{v['sum']:.4f}", f"{max(0,int(now - v['last']))}"])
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
        self.setWindowTitle("BlockFlow — Tron View (ETH)")
        self.resize(1600, 920)

        self.ctrl = ControlPanel()
        self.tables = TablesPanel()
        self.view = FlowScene(self.ctrl, self.tables)

        central = QtWidgets.QWidget()
        lay = QtWidgets.QHBoxLayout(central)
        lay.addWidget(self.ctrl, 0); lay.addWidget(self.view, 1); lay.addWidget(self.tables, 0)
        self.setCentralWidget(central)

        # Legend overlay
        self.legend = Legend(self)
        self.legend.setFixedWidth(260)
        self.legend.move(20, 20)
        self.legend.show()

        # Toolbar
        tb = QtWidgets.QToolBar("HUD"); self.addToolBar(tb)
        reset = QAction("Reset Camera", self)
        reset.triggered.connect(lambda: self.view.setCameraPosition(distance=200, azimuth=45, elevation=22))
        tb.addAction(reset)

        aa = QAction("Toggle AA", self); aa.setCheckable(True); aa.setChecked(False)
        def _toggle():
            for item, _ in self.view.lines:
                item.setGLOptions('opaque' if aa.isChecked() else 'translucent')
        aa.triggered.connect(_toggle); tb.addAction(aa)

        # balance lookup
        self.status = self.statusBar()
        self.ctrl.balanceRequested.connect(self.lookup_balance)

        # dark UI palette
        pal = self.palette()
        pal.setColor(QPalette.WindowText, QColor(THEME["text"]))
        pal.setColor(QPalette.ButtonText, QColor(THEME["text"]))
        pal.setColor(QPalette.Window, QColor(10,10,12))
        pal.setColor(QPalette.Base, QColor(20,20,26))
        pal.setColor(QPalette.Text, QColor(THEME["text"]))
        self.setPalette(pal)

    @QtCore.Slot(str)
    def lookup_balance(self, addr: str):
        a = addr.strip()
        if not a.startswith("0x") or len(a) < 10:
            self.status.showMessage("Enter a valid 0x… address", 3000); return
        self.status.showMessage("Querying balance…")
        def done(bal: float):
            if math.isnan(bal): self.status.showMessage("Balance lookup failed", 4000)
            else: self.status.showMessage(f"Balance for {name_for(a)}: {bal:.6f} ETH", 8000)
        get_balance(a, done)

# -------------------- entry --------------------
def main():
    # If you still see driver issues, uncomment the next line:
    # os.environ["QT_OPENGL"] = "software"

    start_eth_thread()
    app = QtWidgets.QApplication(sys.argv)
    w = MainWindow(); w.show()
    sys.exit(app.exec())

if __name__ == "__main__":
    main()
