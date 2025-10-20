# main_globe.py — Globe + HUD Leaderboards (ETH)
# Fixes:
#  - QGraphicsView render hints via QPainter.RenderHints (Qt API)
#  - GLScatterPlotItem cleared with matching empty pos/size arrays
# References: QGraphicsView/QPainter docs; GLScatterPlotItem setData expectations.
# Qt docs: https://doc.qt.io/qtforpython-6/PySide6/QtWidgets/QGraphicsView.html
# QPainter hints: https://doc.qt.io/qt-6/qpainter.html
# PyQtGraph GLScatterPlotItem: https://pyqtgraph.readthedocs.io/en/latest/api_reference/3dgraphics/glscatterplotitem.html

import os, sys, json, time, math, hashlib, asyncio, threading, queue, collections, urllib.request
from typing import Dict, Tuple, Deque, List, Optional
import numpy as np

from PySide6 import QtCore, QtWidgets
from PySide6.QtCore import Qt, QRectF, QPointF
from PySide6.QtGui import (
    QAction, QFont, QColor, QPalette, QPen, QBrush,
    QPainter, QPainterPath
)
import pyqtgraph as pg
import pyqtgraph.opengl as gl
import websockets
import h3  # v4 API

# -------------------- THEME (HUD / Tron) --------------------
THEME = {
    "bg": (0, 0, 0, 255),
    "panel_hex": "#0A0D12",
    "panel": QColor(10, 13, 18),
    "ink": QColor(207,231,255),
    "ink_dim": QColor(150,180,210),
    "accent_cyan": QColor(0,255,255),
    "accent_magenta": QColor(255,0,255),
    "earth": (0.06, 0.10, 0.18, 1.0),
    "grid": (0.0, 0.7, 0.9, 0.20),
    "edge_eth": (0.0, 1.0, 1.0, 0.85),    # cyan
    "edge_tok": (1.0, 0.0, 1.0, 0.78),    # magenta
    "node_core": (0.98, 0.99, 1.0, 0.95),
    "node_halo": (0.15, 0.75, 1.0, 0.12),
    "cell_core": (0.65, 0.85, 1.0, 0.95),
    "cell_halo": (0.15, 0.65, 1.0, 0.12),
    "comet": (1.0, 1.0, 0.82, 1.0),
}

# -------------------- CONFIG --------------------
ETH_WS_URL = os.environ.get("ETH_WS_URL", "").strip()
ETH_HTTP_URL = os.environ.get("ETH_HTTP_URL", "").strip()  # optional for decimals()
if not ETH_WS_URL:
    print("Set ETH_WS_URL to an Ethereum WebSocket endpoint."); sys.exit(1)

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

DEFAULT_WINDOW_SEC = 120
DEFAULT_MIN_AMOUNT = 0.05
DEFAULT_TOPN_EDGES = 80
GLOBE_RADIUS = 280.0

QUEUE_FLUSH_PER_TICK = 1200
TICK_MS = 30
ARC_POINTS = 64
MAX_PARTICLES = 1200

# DETAIL → (baseline H3 res, topK)
DETAIL_PRESETS = {0: (3, 40), 1: (4, 80), 2: (5, 160), 3: (6, 300)}

# -------------------- LABELS (optional address metadata) --------------------
LABELS: Dict[str, dict] = {}
try:
    with open("geo_labels.json", "r", encoding="utf-8") as f:
        LABELS = {k.lower(): v for k, v in json.load(f).items()}
except Exception:
    LABELS = {}

def friendly_name(addr: str) -> str:
    rec = LABELS.get(addr.lower())
    if rec and rec.get("name"):
        return f"{rec['name']} ({addr[:6]}…{addr[-4:]})"
    return f"{addr[:6]}…{addr[-4:]}"

# -------------------- GLOBAL STATE --------------------
event_q: "queue.Queue[dict]" = queue.Queue(maxsize=50000)
events: Deque[dict] = collections.deque()

removed_ids: set[str] = set()
block_event_ids: Dict[str, List[str]] = {}
event_by_id: Dict[str, dict] = {}

_addr_latlon: Dict[str, Tuple[float, float]] = {}
_dec_cache: Dict[str, int] = {}

selected_cells: set[str] = set()

# -------------------- 24h ROLLING INDEX --------------------
class Rolling24hIndex:
    def __init__(self, bucket_secs=60, horizon_sec=24*3600, lateness_sec=180):
        self.bucket_secs = int(bucket_secs)
        self.horizon = int(horizon_sec)
        self.n_buckets = max(1, self.horizon // self.bucket_secs)
        self.lateness = int(lateness_sec)
        self.base_epoch = int(time.time() // self.bucket_secs) - self.n_buckets + 1
        def _bucket(): return {"events": [], "wallet_deltas": []}
        self.buckets = [_bucket() for _ in range(self.n_buckets)]
        self.alive_tx_ids = set()
        self.top_heap = []  # (-amt, ts, eid, evt)
        self.w_count = collections.Counter()
        self.w_invol = collections.Counter()
        self.w_outvol = collections.Counter()
        self.recent_max = 800
        self.recent = collections.deque(maxlen=self.recent_max)
        self.lock = threading.RLock()

    def _idx(self, m): return (m - self.base_epoch) % self.n_buckets

    def _advance_to(self, cur_min):
        with self.lock:
            target_base = cur_min - self.n_buckets + 1
            while self.base_epoch < target_base:
                bi = self._idx(self.base_epoch)
                b = self.buckets[bi]
                for (src, dst, amt, eid) in b["wallet_deltas"]:
                    self.w_count[src] -= 1; self.w_count[dst] -= 1
                    self.w_outvol[src] -= amt; self.w_invol[dst] -= amt
                    self.alive_tx_ids.discard(eid)
                b["events"].clear(); b["wallet_deltas"].clear()
                self.base_epoch += 1

    def ingest_batch(self, evts):
        now = time.time()
        min_allowed = now - self.horizon - self.lateness
        cur_min = int(now // self.bucket_secs)
        self._advance_to(cur_min)
        with self.lock:
            for e in evts:
                ts = int(e.get("ts") or now)
                if ts < min_allowed: continue
                epoch_min = int(ts // self.bucket_secs)
                if epoch_min > cur_min: epoch_min = cur_min
                if epoch_min < self.base_epoch: continue
                bi = self._idx(epoch_min)
                eid = e.get("eid"); amt = float(e.get("amount") or 0.0)
                src = (e.get("src") or "").lower(); dst = (e.get("dst") or "").lower()
                self.buckets[bi]["events"].append(eid)
                self.buckets[bi]["wallet_deltas"].append((src, dst, amt, eid))
                self.w_count[src] += 1; self.w_count[dst] += 1
                self.w_outvol[src] += amt; self.w_invol[dst] += amt
                if eid:
                    self.alive_tx_ids.add(eid)
                    import heapq; heapq.heappush(self.top_heap, (-amt, ts, eid, e))
                self.recent.append(e)

    def mark_removed(self, eid, evt):
        with self.lock:
            if not evt: return
            self.alive_tx_ids.discard(eid)
            amt = float(evt.get("amount") or 0.0)
            src = (evt.get("src") or "").lower()
            dst = (evt.get("dst") or "").lower()
            self.w_count[src] -= 1; self.w_count[dst] -= 1
            self.w_outvol[src] -= amt; self.w_invol[dst] -= amt

    def advance(self):
        cur_min = int(time.time() // self.bucket_secs)
        self._advance_to(cur_min)

    # Queries
    def recent_feed(self, n=50):
        with self.lock: return list(self.recent)[-n:]

    def top_transactions(self, k=20):
        import heapq
        out, stash = [], []
        now = time.time(); min_ts = now - self.horizon - self.lateness
        with self.lock:
            while self.top_heap and len(out) < k:
                neg_amt, ts, eid, e = self.top_heap[0]
                if eid not in self.alive_tx_ids or ts < min_ts:
                    heapq.heappop(self.top_heap); continue
                out.append(e); stash.append(heapq.heappop(self.top_heap))
            for item in stash: heapq.heappush(self.top_heap, item)
        return out

    def top_wallets_by_count(self, k=20):
        with self.lock: return self.w_count.most_common(k)

    def top_wallets_by_volume(self, k=20, which="total"):
        with self.lock:
            if which == "in": ctr = self.w_invol
            elif which == "out": ctr = self.w_outvol
            else:
                ctr = {w: self.w_invol[w] + self.w_outvol[w]
                       for w in set(self.w_invol)|set(self.w_outvol)}
                ctr = collections.Counter(ctr)
            return ctr.most_common(k)

    def sum_top_wallets(self, k=20, by="count", which="total"):
        if by == "count":
            return sum(v for _, v in self.top_wallets_by_count(k))
        else:
            return sum(v for _, v in self.top_wallets_by_volume(k, which=which))

index24 = Rolling24hIndex()

# -------------------- PARTICLES --------------------
class Particle:
    __slots__ = ("path", "born", "dur", "color", "size")
    def __init__(self, path_pts: np.ndarray, dur: float, color, size: float):
        self.path = path_pts; self.born = time.time()
        self.dur = max(0.3, float(dur)); self.color = color; self.size = float(size)

particles: List[Particle] = []

# -------------------- UTILS --------------------
def hex_to_int(h: Optional[str], default: int = 0) -> int:
    if not isinstance(h, str): return default
    h = h.strip()
    if h.lower() in ("0x", "", "0x0"): return 0
    try: return int(h, 16)
    except Exception: return default

def http_eth_call(to_addr: str, data_hex: str) -> Optional[str]:
    if not ETH_HTTP_URL: return None
    payload = {"jsonrpc":"2.0","id":9999,"method":"eth_call",
               "params":[{"to":to_addr, "data":data_hex}, "latest"]}
    req = urllib.request.Request(
        ETH_HTTP_URL, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type":"application/json"})
    try:
        with urllib.request.urlopen(req, timeout=6) as resp:
            out = json.loads(resp.read().decode("utf-8"))
            return out.get("result")
    except Exception:
        return None

def token_decimals(contract: str) -> int:
    c = contract.lower()
    if c in _dec_cache: return _dec_cache[c]
    res = http_eth_call(c, "0x313ce567")  # decimals()
    if isinstance(res, str) and res.startswith("0x") and len(res) >= 3:
        try:
            val = hex_to_int(res)
            if 0 <= val <= 36:
                _dec_cache[c] = val; return val
        except Exception: pass
    _dec_cache[c] = 18; return 18

def hash_to_latlon(addr: str) -> Tuple[float, float]:
    h = hashlib.sha256(addr.encode()).digest()
    lat = ((h[0] / 255.0) * 120.0) - 60.0
    lon = ((h[1] / 255.0) * 360.0) - 180.0
    return float(lat), float(lon)

def get_latlon(addr: str) -> Tuple[float, float]:
    addr = addr.lower()
    if addr in _addr_latlon: return _addr_latlon[addr]
    rec = LABELS.get(addr)
    if rec and {"lat", "lon"} <= rec.keys(): lat, lon = float(rec["lat"]), float(rec["lon"])
    else: lat, lon = hash_to_latlon(addr)
    _addr_latlon[addr] = (lat, lon); return lat, lon

def latlon_to_xyz(lat_deg: float, lon_deg: float, R: float) -> np.ndarray:
    lat = math.radians(lat_deg); lon = math.radians(lon_deg)
    x = R * math.cos(lat) * math.cos(lon)
    y = R * math.cos(lat) * math.sin(lon)
    z = R * math.sin(lat)
    return np.array([x, y, z], dtype=np.float32)

def slerp_great_circle(p1: np.ndarray, p2: np.ndarray, n: int, R: float) -> np.ndarray:
    u = p1 / np.linalg.norm(p1); v = p2 / np.linalg.norm(p2)
    dot = float(np.clip(np.dot(u, v), -1.0, 1.0))
    omega = math.acos(dot) if abs(dot) < 0.999999 else 0.0
    if omega == 0.0: return np.vstack([p1, p2]).astype(np.float32)
    s = np.sin; pts = []
    for i in range(n):
        t = i / (n - 1)
        p = (s((1 - t) * omega) / s(omega)) * u + (s(t * omega) / s(omega)) * v
        p = (p / np.linalg.norm(p)) * R; pts.append(p.astype(np.float32))
    return np.vstack(pts).astype(np.float32)

def build_dashes(points: np.ndarray, dash=4, gap=3) -> List[np.ndarray]:
    segs, i, n = [], 0, len(points)
    while i + dash <= n:
        segs.append(points[i:i+dash].astype(np.float32, copy=True))
        i += dash + gap
    return segs

def time_ago(ts: float) -> str:
    d = max(0, int(time.time() - ts))
    if d < 60: return f"{d}s"
    m = d // 60
    if m < 60: return f"{m}m"
    h = m // 60
    return f"{h}h"

# -------------------- AGGREGATION (shared) --------------------
def aggregate_snapshot(win_sec:int, min_amt:float, show_eth:bool, show_tok:bool,
                       h3_res:int) -> tuple[Dict[str,dict], Dict[tuple,dict]]:
    now = time.time()
    while events and (now - events[0]["ts"] > win_sec or events[0].get("eid") in removed_ids):
        events.popleft()

    cell_stats: Dict[str, dict] = {}
    flows: Dict[Tuple[str,str,str], dict] = {}
    for e in events:
        if e.get("eid") in removed_ids: continue
        amt = float(e["amount"]); asset = e["asset"]
        if amt < min_amt: continue
        if asset == "ETH" and not show_eth: continue
        if asset != "ETH" and not show_tok: continue
        slat, slon = get_latlon(e["src"]); dlat, dlon = get_latlon(e["dst"])
        sc = h3.latlng_to_cell(slat, slon, h3_res)
        dc = h3.latlng_to_cell(dlat, dlon, h3_res)
        for c, is_out in ((sc, True), (dc, False)):
            st = cell_stats.get(c) or {"in":0.0, "out":0.0}
            st["out" if is_out else "in"] += amt; cell_stats[c] = st
        key = (sc, dc, asset)
        rec = flows.get(key) or {"sum":0.0, "count":0, "last":0.0}
        rec["sum"] += amt; rec["count"] += 1; rec["last"] = max(rec["last"], e["ts"])
        flows[key] = rec
    return cell_stats, flows

# -------------------- INGEST (ETH) --------------------
async def eth_loop():
    while True:
        try:
            async with websockets.connect(ETH_WS_URL, ping_interval=20, open_timeout=30) as ws:
                await ws.send(json.dumps({"id":1,"jsonrpc":"2.0","method":"eth_subscribe","params":["newHeads"]}))
                await ws.send(json.dumps({"id":2,"jsonrpc":"2.0","method":"eth_subscribe",
                                          "params":["logs", {"topics":[TRANSFER_TOPIC]}]}))
                while True:
                    msg = json.loads(await ws.recv())

                    if "params" in msg and msg["params"].get("result", {}).get("removed") is True:
                        bh = msg["params"]["result"].get("hash")
                        if bh and bh in block_event_ids:
                            for eid in block_event_ids.pop(bh):
                                removed_ids.add(eid)
                                evt = event_by_id.get(eid)
                                index24.mark_removed(eid, evt)
                        continue

                    if "params" in msg and msg["params"].get("result", {}).get("hash") and msg["params"]["result"].get("number"):
                        block_hash = msg["params"]["result"]["hash"]
                        await ws.send(json.dumps({"id":100,"jsonrpc":"2.0","method":"eth_getBlockByHash",
                                                  "params":[block_hash, True]}))
                        continue

                    if "params" in msg and msg["params"]["result"].get("topics", [None])[0] == TRANSFER_TOPIC:
                        r = msg["params"]["result"]
                        if r.get("removed") is True:
                            eid = f"log:{r.get('transactionHash','')}:{hex_to_int(r.get('logIndex'))}"
                            removed_ids.add(eid)
                            index24.mark_removed(eid, event_by_id.get(eid))
                            continue
                        src = "0x" + r["topics"][1][-40:]; dst = "0x" + r["topics"][2][-40:]
                        raw_amt = hex_to_int(r.get("data"))
                        if raw_amt <= 0: continue
                        decs = token_decimals(r.get("address",""))
                        amt = float(raw_amt) / (10 ** max(0, decs))
                        evt = {"eid": f"log:{r.get('transactionHash','')}:{hex_to_int(r.get('logIndex'))}",
                               "chain":"eth","ts":time.time(),"src":src.lower(),"dst":dst.lower(),
                               "asset":"TOKEN","amount":amt,"blockHash":r.get("blockHash")}
                        try: event_q.put_nowait(evt)
                        except queue.Full: pass
                        continue

                    if msg.get("id") == 100 and msg.get("result"):
                        b = msg["result"]; bh = b.get("hash",""); ts = hex_to_int(b.get("timestamp"))
                        tx_eids = []
                        for tx in b.get("transactions", []):
                            to = tx.get("to"); v = hex_to_int(tx.get("value"))
                            if not to or v <= 0: continue
                            eid = f"eth:{bh}:{tx.get('hash','')}"
                            evt = {"eid":eid,"chain":"eth","ts":ts or time.time(),
                                   "src":tx.get("from","").lower(),"dst":to.lower(),
                                   "asset":"ETH","amount":v/1e18,"blockHash":bh}
                            tx_eids.append(eid)
                            try: event_q.put_nowait(evt)
                            except queue.Full: pass
                        if bh: block_event_ids[bh] = tx_eids
                        continue

        except Exception as e:
            print("ETH WS error, reconnecting:", e)
            await asyncio.sleep(3.0)

def start_eth_thread(): threading.Thread(target=lambda: asyncio.run(eth_loop()), daemon=True).start()

# -------------------- CONTROL --------------------
class ControlPanel(QtWidgets.QWidget):
    paramsChanged = QtCore.Signal()
    def __init__(self):
        super().__init__()
        self.setMinimumWidth(380)
        mono = QFont("Cascadia Mono, Consolas, Menlo", 9)

        self.windowSec = QtWidgets.QSpinBox(minimum=30, maximum=900, value=DEFAULT_WINDOW_SEC)
        self.minAmt = QtWidgets.QDoubleSpinBox(); self.minAmt.setDecimals(8); self.minAmt.setRange(0.0, 1e18); self.minAmt.setValue(DEFAULT_MIN_AMOUNT)
        self.topN = QtWidgets.QSpinBox(minimum=10, maximum=400, value=DEFAULT_TOPN_EDGES)
        self.detail = QtWidgets.QSlider(QtCore.Qt.Orientation.Horizontal); self.detail.setRange(0,3); self.detail.setValue(1)
        self.chkETH = QtWidgets.QCheckBox("Show ETH"); self.chkETH.setChecked(True)
        self.chkTOK = QtWidgets.QCheckBox("Show Tokens"); self.chkTOK.setChecked(True)
        self.chkFront = QtWidgets.QCheckBox("Front hemisphere only"); self.chkFront.setChecked(False)

        self.watch = QtWidgets.QLineEdit(); self.watch.setPlaceholderText("0x… (optional)"); self.watch.setFont(mono)
        self.btnApply = QtWidgets.QPushButton("Apply Filters")

        form = QtWidgets.QFormLayout()
        form.addRow("Time window (sec)", self.windowSec)
        form.addRow("Min amount", self.minAmt)
        form.addRow("Top arcs (cap)", self.topN)
        form.addRow("Detail (bin size)", self.detail)
        form.addRow(self.chkETH); form.addRow(self.chkTOK); form.addRow(self.chkFront)
        form.addRow("Watch wallet", self.watch)
        form.addRow(self.btnApply)
        self.setLayout(form)

        self.btnApply.clicked.connect(self.paramsChanged.emit)
        self.detail.valueChanged.connect(self.paramsChanged.emit)
        self.chkETH.stateChanged.connect(self.paramsChanged.emit)
        self.chkTOK.stateChanged.connect(self.paramsChanged.emit)
        self.chkFront.stateChanged.connect(self.paramsChanged.emit)

# -------------------- TABLES + LEADERBOARDS (HUD panel) --------------------
class TablesPanel(QtWidgets.QTabWidget):
    cellSelected = QtCore.Signal(str)
    def __init__(self):
        super().__init__()
        self.setMinimumWidth(640)
        self.setTabPosition(QtWidgets.QTabWidget.TabPosition.East)

        # --- Explore tab ---
        self.explore = QtWidgets.QWidget()
        self.cellsTbl = QtWidgets.QTableWidget(0, 4)
        self.cellsTbl.setHorizontalHeaderLabels(["Cell", "In", "Out", "Net"])
        self._prep_table(self.cellsTbl)

        self.edgesTbl = QtWidgets.QTableWidget(0, 5)
        self.edgesTbl.setHorizontalHeaderLabels(["From (cell)", "To (cell)", "Asset", "Amount", "Last (s)"])
        self._prep_table(self.edgesTbl)

        self.walletsTbl = QtWidgets.QTableWidget(0, 4)
        self.walletsTbl.setHorizontalHeaderLabels(["Wallet (selected cell)", "In", "Out", "Net"])
        self._prep_table(self.walletsTbl)

        v1 = QtWidgets.QVBoxLayout(self.explore)
        v1.addWidget(QtWidgets.QLabel("Top Cells (by |net| in window)")); v1.addWidget(self.cellsTbl, 1)
        v1.addWidget(QtWidgets.QLabel("Top Flows (aggregated cell→cell)")); v1.addWidget(self.edgesTbl, 1)
        v1.addWidget(QtWidgets.QLabel("Top Wallets in Selected Cell(s)")); v1.addWidget(self.walletsTbl, 1)
        self.addTab(self.explore, "Explore")

        self.cellsTbl.itemSelectionChanged.connect(self._emit_selected)

        # --- Leaderboards tab (24h) ---
        self.leaders = QtWidgets.QWidget()
        self.recentTbl = QtWidgets.QTableWidget(0, 6)
        self.recentTbl.setHorizontalHeaderLabels(["Ago", "Asset", "Amt", "Src", "Dst", "TxID"])
        self._prep_table(self.recentTbl)

        self.topTxTbl = QtWidgets.QTableWidget(0, 5)
        self.topTxTbl.setHorizontalHeaderLabels(["Amt", "Asset", "Ago", "Src", "Dst"])
        self._prep_table(self.topTxTbl)

        self.topCountTbl = QtWidgets.QTableWidget(0, 2)
        self.topCountTbl.setHorizontalHeaderLabels(["Wallet", "Count"])
        self._prep_table(self.topCountTbl)

        self.topVolTbl = QtWidgets.QTableWidget(0, 4)
        self.topVolTbl.setHorizontalHeaderLabels(["Wallet", "In", "Out", "Total"])
        self._prep_table(self.topVolTbl)

        self.sumLabel = QtWidgets.QLabel("—")
        self.sumLabel.setStyleSheet("color:#cfe7ff;")

        v2 = QtWidgets.QGridLayout(self.leaders)
        v2.addWidget(QtWidgets.QLabel("Recent (live)"), 0,0)
        v2.addWidget(self.recentTbl, 1,0)
        v2.addWidget(QtWidgets.QLabel("Biggest transactions (24h)"), 0,1)
        v2.addWidget(self.topTxTbl, 1,1)
        v2.addWidget(QtWidgets.QLabel("Top wallets (24h) by count"), 2,0)
        v2.addWidget(self.topCountTbl, 3,0)
        v2.addWidget(QtWidgets.QLabel("Top wallets (24h) by volume"), 2,1)
        v2.addWidget(self.topVolTbl, 3,1)
        v2.addWidget(self.sumLabel, 4,0,1,2)
        self.addTab(self.leaders, "Leaderboards")

    def _prep_table(self, tbl: QtWidgets.QTableWidget):
        tbl.horizontalHeader().setStretchLastSection(True)
        tbl.verticalHeader().setVisible(False)
        tbl.setSelectionBehavior(QtWidgets.QAbstractItemView.SelectionBehavior.SelectRows)
        tbl.setAlternatingRowColors(True)
        tbl.setStyleSheet("""
            QTableWidget {
              background-color: #0A0D12; alternate-background-color: #0F1620; color:#cfe7ff; gridline-color:#17324a;
              selection-background-color:#17324a; selection-color:#cfe7ff; }
            QHeaderView::section { background-color:#0F1620; color:#cfe7ff; border: 0px; padding: 4px; }
        """)

    def _emit_selected(self):
        items = self.cellsTbl.selectedItems()
        if not items: return
        row = items[0].row()
        cell_id = self.cellsTbl.item(row, 0).text()
        self.cellSelected.emit(cell_id)

    def set_cells(self, rows):   self._fill(self.cellsTbl, rows)
    def set_edges(self, rows):   self._fill(self.edgesTbl, rows)
    def set_wallets(self, rows): self._fill(self.walletsTbl, rows)

    def set_recent(self, rows):  self._fill(self.recentTbl, rows)
    def set_top_tx(self, rows):  self._fill(self.topTxTbl, rows)
    def set_top_count(self, rows): self._fill(self.topCountTbl, rows)
    def set_top_vol(self, rows): self._fill(self.topVolTbl, rows)

    def _fill(self, tbl, rows):
        tbl.setRowCount(len(rows))
        for r, row in enumerate(rows):
            for c, text in enumerate(row):
                item = QtWidgets.QTableWidgetItem(text)
                tbl.setItem(r, c, item)

# -------------------- SCANLINE OVERLAY --------------------
class ScanlineOverlay(QtWidgets.QWidget):
    def __init__(self, parent=None):
        super().__init__(parent); self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.setAttribute(Qt.WidgetAttribute.WA_StyledBackground, False)
        self.timer = QtCore.QTimer(self); self.timer.timeout.connect(self.update); self.timer.start(1000//30)
    def paintEvent(self, ev):
        p = QPainter(self); p.setRenderHint(QPainter.RenderHint.Antialiasing, False)
        h = self.height()
        color = QColor(0, 10, 20, 30)
        for y in range(0, h, 3):
            p.fillRect(0, y, self.width(), 1, color)

# -------------------- GLOBE VIEW --------------------
class GlobeView(gl.GLViewWidget):
    def __init__(self, ctrl: ControlPanel, tables: TablesPanel):
        super().__init__()
        self.ctrl, self.tables = ctrl, tables
        self.setCameraPosition(distance=760, azimuth=35, elevation=20)
        self.opts['bgcolor'] = THEME["bg"]

        md = gl.MeshData.sphere(rows=32, cols=64, radius=GLOBE_RADIUS)
        self.earth = gl.GLMeshItem(meshdata=md, smooth=True, drawFaces=True, drawEdges=False, color=THEME["earth"])
        self.earth.setGLOptions('opaque'); self.addItem(self.earth)

        self.grid_lines: List[gl.GLLinePlotItem] = []
        self._add_latlon_grid(30, 30)

        self.cell_halo = gl.GLScatterPlotItem(pos=np.zeros((0,3), dtype=np.float32), size=np.zeros((0,), dtype=np.float32), color=THEME["cell_halo"], pxMode=False)
        self.cell_halo.setGLOptions('opaque')
        self.cell_core = gl.GLScatterPlotItem(pos=np.zeros((0,3), dtype=np.float32), size=np.zeros((0,), dtype=np.float32), color=THEME["cell_core"], pxMode=False)
        self.cell_core.setGLOptions('opaque')
        self.addItem(self.cell_halo); self.addItem(self.cell_core)

        self.sel_halo = gl.GLScatterPlotItem(pos=np.zeros((0,3), dtype=np.float32), size=np.zeros((0,), dtype=np.float32), color=THEME["node_halo"], pxMode=False)
        self.sel_halo.setGLOptions('opaque')
        self.sel_core = gl.GLScatterPlotItem(pos=np.zeros((0,3), dtype=np.float32), size=np.zeros((0,), dtype=np.float32), color=THEME["node_core"], pxMode=False)
        self.sel_core.setGLOptions('opaque')
        self.addItem(self.sel_halo); self.addItem(self.sel_core)

        self.p_scatter = gl.GLScatterPlotItem(pos=np.zeros((0,3), dtype=np.float32), size=np.zeros((0,), dtype=np.float32), color=THEME["comet"], pxMode=False)
        self.p_scatter.setGLOptions('opaque'); self.addItem(self.p_scatter)

        self.arcs_eth: List[gl.GLLinePlotItem] = []
        self.arcs_tok: List[gl.GLLinePlotItem] = []

        self._last_build = 0.0
        self.timer = QtCore.QTimer(); self.timer.timeout.connect(self.tick); self.timer.start(TICK_MS)

        self.ctrl.paramsChanged.connect(lambda: self._rebuild(force=True))
        tables.cellSelected.connect(self._select_cell)

    def _camera_forward(self):
        az = math.radians(self.opts['azimuth']); el = math.radians(self.opts['elevation'])
        x = math.cos(el) * math.cos(az); y = math.cos(el) * math.sin(az); z = math.sin(el)
        cam_pos = np.array([x, y, z], dtype=np.float32)
        return (-cam_pos / np.linalg.norm(cam_pos)).astype(np.float32)

    def _h3_res_for_camera(self, base_res: int) -> int:
        d = float(self.opts.get('distance', 760))
        if d < 600:  base_res += 1
        elif d > 1100: base_res -= 1
        return int(np.clip(base_res, 2, 7))

    def _add_latlon_grid(self, step_lat=30, step_lon=30):
        for lat in range(-60, 61, step_lat):
            pts = [latlon_to_xyz(lat, lon, GLOBE_RADIUS+0.2) for lon in range(-180, 181, 5)]
            item = gl.GLLinePlotItem(pos=np.asarray(pts, dtype=np.float32), color=THEME["grid"], width=1, antialias=False)
            item.setGLOptions('opaque'); self.addItem(item); self.grid_lines.append(item)
        for lon in range(-180, 181, step_lon):
            pts = [latlon_to_xyz(lat, lon, GLOBE_RADIUS+0.2) for lat in range(-60, 61, 5)]
            item = gl.GLLinePlotItem(pos=np.asarray(pts, dtype=np.float32), color=THEME["grid"], width=1, antialias=False)
            item.setGLOptions('opaque'); self.addItem(item); self.grid_lines.append(item)

    def tick(self):
        now = time.time()
        new_batch = []
        for _ in range(QUEUE_FLUSH_PER_TICK):
            try:
                e = event_q.get_nowait()
                events.append(e)
                if e.get("eid"): event_by_id[e["eid"]] = e
                new_batch.append(e)
            except queue.Empty:
                break

        if new_batch:
            index24.ingest_batch(new_batch)
        index24.advance()

        win = max(30, int(self.ctrl.windowSec.value()))
        while events and (now - events[0]["ts"] > win or events[0].get("eid") in removed_ids):
            events.popleft()

        self._step_particles()
        if now - self._last_build > 0.5:
            self._rebuild(force=False); self._last_build = now

    def _select_cell(self, cell_id: str):
        if cell_id in selected_cells: selected_cells.remove(cell_id)
        else: selected_cells.add(cell_id)
        self._rebuild(force=True)

    def _rebuild(self, force=False):
        now = time.time()
        min_amt = float(self.ctrl.minAmt.value())
        top_cap = int(self.ctrl.topN.value())
        show_eth = self.ctrl.chkETH.isChecked()
        show_tok = self.ctrl.chkTOK.isChecked()
        front_only = self.ctrl.chkFront.isChecked()
        detail = int(self.ctrl.detail.value())
        base_res, base_topK = DETAIL_PRESETS.get(detail, (4, 80))
        h3_res = self._h3_res_for_camera(base_res)
        topK = min(top_cap, base_topK)

        cell_stats, flows = aggregate_snapshot(
            int(self.ctrl.windowSec.value()), min_amt, show_eth, show_tok, h3_res
        )

        # clear old arcs
        for item in self.arcs_eth: self.removeItem(item)
        for item in self.arcs_tok: self.removeItem(item)
        self.arcs_eth.clear(); self.arcs_tok.clear()

        def cell_pos(c):
            clat, clon = h3.cell_to_latlng(c)
            return latlon_to_xyz(clat, clon, GLOBE_RADIUS + 2.5)

        cam_fwd = self._camera_forward()
        top_edges = sorted(flows.items(), key=lambda kv: kv[1]["sum"], reverse=True)[:topK]
        for (sc, dc, asset), rec in top_edges:
            p1 = cell_pos(sc); p2 = cell_pos(dc)
            p1u = (p1 / np.linalg.norm(p1)) * (GLOBE_RADIUS + 6.0)
            p2u = (p2 / np.linalg.norm(p2)) * (GLOBE_RADIUS + 6.0)
            arc = slerp_great_circle(p1u, p2u, ARC_POINTS, GLOBE_RADIUS + 6.0)
            if front_only:
                mid = arc[len(arc)//2]; midn = mid / np.linalg.norm(mid)
                if float(np.dot(midn, cam_fwd)) < 0:
                    continue
            color = THEME["edge_eth"] if asset == "ETH" else THEME["edge_tok"]
            w = max(1.0, math.log10(rec["sum"] + 1.0))
            for seg in build_dashes(arc, dash=5, gap=3):
                li = gl.GLLinePlotItem(pos=seg, color=color, width=w, antialias=False, mode='line_strip')
                li.setGLOptions('opaque'); self.addItem(li)
                (self.arcs_eth if asset == "ETH" else self.arcs_tok).append(li)
            rate = max(1, int(min(4.0, math.log10(rec["sum"] + 1.0) * 2)))
            for _ in range(rate):
                if len(particles) >= MAX_PARTICLES: break
                dur = max(0.5, 2.8 - min(2.0, math.log10(rec["sum"] + 1.0)))
                size = 6.5 if asset == "ETH" else 6.0
                particles.append(Particle(arc, dur, color, size))

        # CELL DOTS
        if cell_stats:
            positions = []
            sizes_core, sizes_halo = [], []
            for c, st in cell_stats.items():
                pos = latlon_to_xyz(*h3.cell_to_latlng(c), GLOBE_RADIUS + 2.5)
                positions.append(pos)
                v = st["in"] + st["out"]
                s = 9 + min(20, math.log10(v + 1.0) * 5.5)
                sizes_core.append(s); sizes_halo.append(s * 2.0)
            pos_arr = np.vstack(positions).astype(np.float32)
            self.cell_core.setData(pos=pos_arr, size=np.array(sizes_core, dtype=np.float32), color=THEME["cell_core"])
            self.cell_halo.setData(pos=pos_arr, size=np.array(sizes_halo, dtype=np.float32), color=THEME["cell_halo"])
        else:
            empty_pos = np.zeros((0, 3), dtype=np.float32)
            empty_size = np.zeros((0,), dtype=np.float32)
            self.cell_core.setData(pos=empty_pos, size=empty_size)
            self.cell_halo.setData(pos=empty_pos, size=empty_size)

        # TABLES (Explore tab)
        cell_rows = []
        for cid, st in cell_stats.items():
            _in, _out = st["in"], st["out"]; net = _in - _out
            cell_rows.append([cid, f"{_in:.4f}", f"{_out:.4f}", f"{net:+.4f}"])
        cell_rows.sort(key=lambda r: abs(float(r[3])), reverse=True)
        self.tables.set_cells(cell_rows[:40])

        edge_rows = [[k[0], k[1], k[2], f"{v['sum']:.4f}", f"{max(0, int(now - v['last']))}"]
                     for k, v in top_edges]
        self.tables.set_edges(edge_rows)
        self.tables.set_wallets([])

    def _step_particles(self):
        if not particles:
            empty_pos = np.zeros((0, 3), dtype=np.float32)
            empty_size = np.zeros((0,), dtype=np.float32)
            self.p_scatter.setData(pos=empty_pos, size=empty_size)
            return
        now = time.time()
        keep, out, sizes = [], [], []
        for p in particles:
            t = (now - p.born) / p.dur
            if t >= 1.0: continue
            idx = min(len(p.path)-1, int(t * (len(p.path)-1)))
            out.append(p.path[idx]); sizes.append(p.size); keep.append(p)
        if out:
            arr = np.vstack(out).astype(np.float32, copy=False)
            self.p_scatter.setData(pos=arr, size=np.array(sizes, dtype=np.float32), color=THEME["comet"])
        else:
            empty_pos = np.zeros((0, 3), dtype=np.float32)
            empty_size = np.zeros((0,), dtype=np.float32)
            self.p_scatter.setData(pos=empty_pos, size=empty_size)
        particles[:] = keep

# -------------------- CHORD / SANKEY / MATRIX --------------------
class ChordView(QtWidgets.QGraphicsView):
    def __init__(self, ctrl: ControlPanel):
        super().__init__()
        self.ctrl = ctrl
        self.setScene(QtWidgets.QGraphicsScene(self))
        self.setRenderHints(self.renderHints() | QPainter.RenderHint.Antialiasing | QPainter.RenderHint.TextAntialiasing)
        self.timer = QtCore.QTimer(); self.timer.timeout.connect(self.rebuild); self.timer.start(700)
        self.setBackgroundBrush(THEME["panel"])

    def rebuild(self):
        scene = self.scene(); scene.clear()
        win = max(30, int(self.ctrl.windowSec.value()))
        min_amt = float(self.ctrl.minAmt.value())
        show_eth = self.ctrl.chkETH.isChecked(); show_tok = self.ctrl.chkTOK.isChecked()
        base_res, _ = DETAIL_PRESETS.get(int(self.ctrl.detail.value()), (4, 80))
        h3_res = max(3, base_res - 1)
        cell_stats, flows = aggregate_snapshot(win, min_amt, show_eth, show_tok, h3_res)

        totals = [(c, st["in"] + st["out"]) for c, st in cell_stats.items()]
        totals.sort(key=lambda x: x[1], reverse=True); top_cells = [c for c,_ in totals[:24]]
        idx = {c:i for i,c in enumerate(top_cells)}; n = len(top_cells)
        if n < 2: return

        M = np.zeros((n,n), dtype=np.float64)
        for (sc, dc, asset), rec in flows.items():
            if sc in idx and dc in idx: M[idx[sc], idx[dc]] += rec["sum"]

        R = 260; cx, cy = 380, 300
        cell_weight = M.sum(axis=1) + M.sum(axis=0)
        if cell_weight.sum() == 0: return
        angles = (cell_weight / cell_weight.sum()) * 2*math.pi
        starts = np.cumsum(np.concatenate([[0], angles[:-1]]))
        pos = [(math.cos((a0+a1)/2)*R+cx, math.sin((a0+a1)/2)*R+cy) for a0,a1 in zip(starts, starts+angles)]

        scene.addEllipse(QRectF(cx-R, cy-R, 2*R, 2*R), QPen(THEME["ink_dim"]))

        for i in range(n):
            for j in range(n):
                v = M[i, j]
                if v <= 0:
                    continue
                w = 1.0 + 6.0 * math.log10(v + 1.0)
                pen = QPen(QColor(0, 255, 255, 200))
                pen.setWidthF(w)
                x1, y1 = pos[i]
                x2, y2 = pos[j]
                c1 = QPointF((x1 + cx) / 2, (y1 + cy) / 2)
                c2 = QPointF((x2 + cx) / 2, (y2 + cy) / 2)
                pp = QPainterPath(QPointF(x1, y1))
                pp.cubicTo(c1, c2, QPointF(x2, y2))
                item = QtWidgets.QGraphicsPathItem()
                item.setPath(pp)
                item.setPen(pen)
                scene.addItem(item)

        font = QFont("Cascadia Mono, Consolas, Menlo", 8)
        for k,(a0,a1) in enumerate(zip(starts, starts+angles)):
            x,y = pos[k]; lab = QtWidgets.QGraphicsTextItem(f"{top_cells[k][:6]}…")
            lab.setDefaultTextColor(THEME["ink"]); lab.setFont(font); lab.setPos(x-12, y-8); scene.addItem(lab)

class SankeyView(QtWidgets.QGraphicsView):
    def __init__(self, ctrl: ControlPanel):
        super().__init__()
        self.ctrl = ctrl
        self.setScene(QtWidgets.QGraphicsScene(self))
        self.setRenderHints(self.renderHints() | QPainter.RenderHint.Antialiasing | QPainter.RenderHint.TextAntialiasing)
        self.timer = QtCore.QTimer(); self.timer.timeout.connect(self.rebuild); self.timer.start(900)
        self.setBackgroundBrush(THEME["panel"])

    def rebuild(self):
        scene = self.scene(); scene.clear()
        win = max(30, int(self.ctrl.windowSec.value())); min_amt = float(self.ctrl.minAmt.value())
        show_eth = self.ctrl.chkETH.isChecked(); show_tok = self.ctrl.chkTOK.isChecked()
        base_res, _ = DETAIL_PRESETS.get(int(self.ctrl.detail.value()), (4, 80)); h3_res = base_res
        cell_stats, flows = aggregate_snapshot(win, min_amt, show_eth, show_tok, h3_res)

        src_tot, dst_tot = collections.Counter(), collections.Counter()
        od = collections.defaultdict(float)
        for (sc, dc, asset), rec in flows.items():
            v = rec["sum"]; src_tot[sc] += v; dst_tot[dc] += v; od[(sc,dc)] += v

        top_src = [c for c,_ in src_tot.most_common(10)]; top_dst = [c for c,_ in dst_tot.most_common(10)]
        if not top_src or not top_dst: return

        W,H = 760,560; Lx,Rx = 100,630; top = 60
        scene.addRect(QRectF(0,0,W,H), QPen(Qt.NoPen), QBrush(THEME["panel"]))

        totL = sum(src_tot[c] for c in top_src) or 1.0; totR = sum(dst_tot[c] for c in top_dst) or 1.0

        def blocks(cells,total,x):
            y=top
            for c in cells:
                h=420.0*(src_tot[c] if x==Lx else dst_tot[c])/total
                yield c, QRectF(x,y,14,h); y += h+6

        font = QFont("Cascadia Mono, Consolas, Menlo", 8)
        left_blocks=list(blocks(top_src,totL,Lx)); right_blocks=list(blocks(top_dst,totR,Rx))

        for c,r in left_blocks+right_blocks:
            scene.addRect(r, QPen(QColor(0,255,255)), QBrush(QColor(0,255,255,60)))
            t = QtWidgets.QGraphicsTextItem(c[:6]+"…"); t.setDefaultTextColor(THEME["ink"]); t.setFont(font); t.setPos(r.x()-4, r.y()-16); scene.addItem(t)

        left_map={c:r for c,r in left_blocks}; right_map={c:r for c,r in right_blocks}

        def midy(d, cell): return d[cell].center().y()

        for (sc,dc),v in od.items():
            if sc in left_map and dc in right_map:
                w = max(1.0, 10.0*math.log10(v+1.0))
                pen = QPen(QColor(255,0,255,200)); pen.setWidthF(w)
                y1=midy(left_map,sc); y2=midy(right_map,dc)
                pp = QPainterPath(QPointF(Lx+14,y1))
                pp.cubicTo(QPointF((Lx+Rx)/2,y1), QPointF((Lx+Rx)/2,y2), QPointF(Rx,y2))
                g = QtWidgets.QGraphicsPathItem(pp); g.setPen(pen); scene.addItem(g)

class MatrixView(pg.PlotWidget):
    def __init__(self, ctrl: ControlPanel):
        super().__init__(background=THEME["panel"])
        self.ctrl = ctrl
        self.img = pg.ImageItem(); self.addItem(self.img)
        self.getPlotItem().hideAxis('left'); self.getPlotItem().hideAxis('bottom')
        self.timer = QtCore.QTimer(); self.timer.timeout.connect(self.rebuild); self.timer.start(800)

        x = np.linspace(0,1,256)
        lut = np.column_stack([
            (x<0.5)*(x*2*0) + (x>=0.5)*((x-0.5)*2*255),
            (x<0.5)*((x)*2*255) + (x>=0.5)*0,
            (x<0.5)*255 + (x>=0.5)*((1-(x-0.5)*2)*255)
        ]).astype(np.ubyte)
        self.img.setLookupTable(lut)

    def rebuild(self):
        win = max(30, int(self.ctrl.windowSec.value())); min_amt = float(self.ctrl.minAmt.value())
        show_eth = self.ctrl.chkETH.isChecked(); show_tok = self.ctrl.chkTOK.isChecked()
        base_res, _ = DETAIL_PRESETS.get(int(self.ctrl.detail.value()), (4, 80)); h3_res = base_res
        cell_stats, flows = aggregate_snapshot(win, min_amt, show_eth, show_tok, h3_res)

        totals = [(c, st["in"] + st["out"]) for c, st in cell_stats.items()]
        totals.sort(key=lambda x: x[1], reverse=True); top_cells = [c for c,_ in totals[:30]]
        n = len(top_cells)
        if n < 2:
            self.img.setImage(np.zeros((2,2)))
            return

        idx = {c:i for i,c in enumerate(top_cells)}; M = np.zeros((n,n), dtype=np.float32)
        for (sc,dc,asset), rec in flows.items():
            if sc in idx and dc in idx: M[idx[sc], idx[dc]] += rec["sum"]
        M = np.log1p(M); self.img.setImage(M.T, autoLevels=True)

# -------------------- MAIN WINDOW --------------------
class MainWindow(QtWidgets.QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("BlockFlow HUD — Globe + Leaderboards (ETH)")
        self.resize(1880, 1080)

        self.ctrl = ControlPanel()
        self.tables = TablesPanel()

        self.stack = QtWidgets.QStackedWidget()
        self.globe = GlobeView(self.ctrl, self.tables)
        self.chord = ChordView(self.ctrl)
        self.sankey = SankeyView(self.ctrl)
        self.matrix = MatrixView(self.ctrl)
        self.stack.addWidget(self.globe); self.stack.addWidget(self.chord); self.stack.addWidget(self.sankey); self.stack.addWidget(self.matrix)

        central = QtWidgets.QWidget(); lay = QtWidgets.QHBoxLayout(central)
        lay.addWidget(self.ctrl, 0); lay.addWidget(self.stack, 1); lay.addWidget(self.tables, 0)
        self.setCentralWidget(central)

        # Scanline overlay
        self.overlay = ScanlineOverlay(self)
        self.overlay.setGeometry(self.rect())
        self.resizeEvent = lambda e: (self.overlay.setGeometry(self.rect()), QtWidgets.QMainWindow.resizeEvent(self, e))

        # toolbar
        tb = QtWidgets.QToolBar("HUD"); self.addToolBar(tb)
        reset = QAction("Reset Camera", self); reset.triggered.connect(lambda: self.globe.setCameraPosition(distance=760, azimuth=35, elevation=20)); tb.addAction(reset)
        clear_sel = QAction("Clear Selection", self); clear_sel.triggered.connect(self._clear_selection); tb.addAction(clear_sel)
        tb.addSeparator()
        tb.addWidget(QtWidgets.QLabel("View: "))
        self.viewPick = QtWidgets.QComboBox(); self.viewPick.addItems(["Globe", "Chord", "Sankey", "Matrix"])
        self.viewPick.currentIndexChanged.connect(self.stack.setCurrentIndex); tb.addWidget(self.viewPick)

        self._apply_palette()

        # Leaderboards refresh timer
        self.lb_timer = QtCore.QTimer(); self.lb_timer.timeout.connect(self._refresh_leaderboards); self.lb_timer.start(1000)

    def _apply_palette(self):
        pal = self.palette()
        pal.setColor(QPalette.Window, THEME["panel"])
        pal.setColor(QPalette.Base, QColor("#0F1620"))
        pal.setColor(QPalette.WindowText, THEME["ink"])
        pal.setColor(QPalette.ButtonText, THEME["ink"])
        pal.setColor(QPalette.Text, THEME["ink"])
        self.setPalette(pal)
        self.setStyleSheet(f"""
            QWidget {{ background-color:{THEME['panel_hex']}; color:#cfe7ff; }}
            QToolBar {{ background:#0F1620; border:0px; }}
            QPushButton {{ background:#0F1620; border:1px solid #17324a; padding:6px; }}
            QLineEdit, QSpinBox, QDoubleSpinBox, QComboBox {{
               background:#0F1620; border:1px solid #17324a; padding:4px; }}
        """)

    def _clear_selection(self):
        selected_cells.clear()
        self.globe._rebuild(force=True)

    def _refresh_leaderboards(self):
        # Recent
        recent = index24.recent_feed(60)
        rec_rows = []
        for e in reversed(recent):
            rec_rows.append([
                time_ago(float(e.get("ts", time.time()))),
                e.get("asset","?"),
                f"{float(e.get('amount',0.0)):.6f}",
                friendly_name(e.get("src","")),
                friendly_name(e.get("dst","")),
                (e.get("eid","")[-16:] if e.get("eid") else "")
            ])
        self.tables.set_recent(rec_rows)

        # Top tx
        top_tx = index24.top_transactions(25)
        tx_rows = []
        for e in top_tx:
            tx_rows.append([
                f"{float(e.get('amount',0.0)):.6f}",
                e.get("asset","?"),
                time_ago(float(e.get("ts", time.time()))),
                friendly_name(e.get("src","")),
                friendly_name(e.get("dst","")),
            ])
        self.tables.set_top_tx(tx_rows)

        # Top wallets
        k = 25
        top_count = index24.top_wallets_by_count(k)
        self.tables.set_top_count([[friendly_name(w), str(c)] for (w,c) in top_count])

        top_vol_total = index24.top_wallets_by_volume(k, which="total")
        top_vol_in    = index24.top_wallets_by_volume(k, which="in")
        top_vol_out   = index24.top_wallets_by_volume(k, which="out")
        tot_map = {w: v for (w,v) in top_vol_total}
        in_map  = {w: v for (w,v) in top_vol_in}
        out_map = {w: v for (w,v) in top_vol_out}
        merged = sorted(tot_map.items(), key=lambda kv: kv[1], reverse=True)[:k]
        self.tables.set_top_vol([[friendly_name(w), f"{in_map.get(w,0):.6f}", f"{out_map.get(w,0):.6f}", f"{tot:.6f}"] for w,tot in merged])

        sum_top10_counts = index24.sum_top_wallets(10, by="count")
        sum_top10_vol    = index24.sum_top_wallets(10, by="volume", which="total")
        self.tables.sumLabel.setText(
            f"Top 10 wallets — count sum: {sum_top10_counts:,}   |   volume sum: {sum_top10_vol:.6f}"
        )

# -------------------- entry --------------------
def main():
    start_eth_thread()
    app = QtWidgets.QApplication(sys.argv)
    w = MainWindow(); w.show()
    sys.exit(app.exec())

if __name__ == "__main__":
    main()
