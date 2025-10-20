# rolling_index.py
import time, threading, math, heapq, collections

class Rolling24hIndex:
    """
    Maintains 24h rolling leaderboards:
      - recent feed (tail of events)
      - biggest tx (by amount)
      - top wallets by tx count and by volume (in/out/total)

    Design:
      * Minute-bucket ring buffer (default 1,440 buckets).
      * Global counters (exact) + a lazy-deletion heap for top transactions.
      * Event 'ts' should be block timestamp (seconds). We allow a small lateness.
    """
    def __init__(self, bucket_secs=60, horizon_sec=24*3600, lateness_sec=180):
        self.bucket_secs = int(bucket_secs)
        self.horizon = int(horizon_sec)
        self.n_buckets = max(1, self.horizon // self.bucket_secs)
        self.lateness = int(lateness_sec)

        # base_epoch = oldest minute currently represented in the ring
        self.base_epoch = int(time.time() // self.bucket_secs) - self.n_buckets + 1

        def _bucket():
            # store just enough to reverse on expire
            return {
                "events": [],  # list of event ids in this bucket
                "wallet_deltas": [],  # (src, dst, amount)
            }
        self.buckets = [_bucket() for _ in range(self.n_buckets)]

        # GLOBAL STATE
        self.alive_tx_ids = set()  # ids still inside 24h horizon
        self.top_heap = []         # max-heap via (-amount, ts, eid, evt_dict)

        self.w_count = collections.Counter()     # each occurrence counts: src+=1, dst+=1
        self.w_invol = collections.Counter()     # dst volume
        self.w_outvol = collections.Counter()    # src volume

        # a small recent deque for a UI “recent” feed (keep last N)
        self.recent_max = 500
        self.recent = collections.deque(maxlen=self.recent_max)

        self.lock = threading.RLock()

    def _idx_for_ts(self, ts_minute):
        return (ts_minute - self.base_epoch) % self.n_buckets

    def _advance_to(self, cur_epoch_minute):
        """Advance base_epoch up to keep ring covering [cur- (n_buckets-1) .. cur]"""
        with self.lock:
            target_base = cur_epoch_minute - self.n_buckets + 1
            while self.base_epoch < target_base:
                # expire the oldest bucket at base_epoch
                bi = self._idx_for_ts(self.base_epoch)
                b = self.buckets[bi]
                # reverse wallet deltas
                for (src, dst, amt, eid) in b["wallet_deltas"]:
                    if eid in self.alive_tx_ids:
                        # shouldn't happen (we drop ids when expiring), but double-sure
                        self.alive_tx_ids.discard(eid)
                    # decrement counts/volumes
                    self.w_count[src] -= 1;  self.w_count[dst] -= 1
                    self.w_outvol[src] -= amt; self.w_invol[dst] -= amt
                    # allow counters to drop to 0 naturally; no need to delete keys
                # remove tx ids from alive set
                for eid in b["events"]:
                    self.alive_tx_ids.discard(eid)
                # reset bucket
                b["events"].clear(); b["wallet_deltas"].clear()
                # slide window
                self.base_epoch += 1

    def ingest_batch(self, evts):
        """evts: iterable of dicts with keys: eid, ts (sec), src, dst, amount, asset"""
        now = time.time()
        min_allowed = now - self.horizon - self.lateness
        cur_epoch_min = int(now // self.bucket_secs)
        self._advance_to(cur_epoch_min)

        with self.lock:
            for e in evts:
                ts = int(e.get("ts") or now)
                if ts < min_allowed:  # too old
                    continue
                # map to minute
                epoch_min = int(ts // self.bucket_secs)
                # If it's in the future, clamp to current minute
                if epoch_min > cur_epoch_min:
                    epoch_min = cur_epoch_min
                # If it's older than horizon, skip
                if epoch_min < self.base_epoch:
                    continue

                bi = self._idx_for_ts(epoch_min)
                eid = e.get("eid")
                amt = float(e.get("amount") or 0.0)
                src = (e.get("src") or "").lower()
                dst = (e.get("dst") or "").lower()

                # record into bucket
                self.buckets[bi]["events"].append(eid)
                self.buckets[bi]["wallet_deltas"].append((src, dst, amt, eid))

                # update global counters
                self.w_count[src] += 1; self.w_count[dst] += 1
                self.w_outvol[src] += amt; self.w_invol[dst] += amt

                # biggest tx heap (lazy deletion)
                if eid:
                    self.alive_tx_ids.add(eid)
                    heapq.heappush(self.top_heap, (-amt, ts, eid, e))

                # maintain recent feed
                self.recent.append(e)

    def mark_removed(self, eid, evt):
        """
        Reverse an event due to a chain reorg (log 'removed': true).
        Call with the same fields used in ingest.
        """
        with self.lock:
            if eid in self.alive_tx_ids:
                self.alive_tx_ids.discard(eid)
            amt = float(evt.get("amount") or 0.0)
            src = (evt.get("src") or "").lower()
            dst = (evt.get("dst") or "").lower()
            self.w_count[src] -= 1; self.w_count[dst] -= 1
            self.w_outvol[src] -= amt; self.w_invol[dst] -= amt
            # no need to find & remove from heap: lazy deletion will skip it later

    def advance(self):
        """Call every ~30–60s to rotate the ring and expire old buckets."""
        cur_epoch_min = int(time.time() // self.bucket_secs)
        self._advance_to(cur_epoch_min)

    # ----- Queries -----
    def recent_feed(self, n=50):
        with self.lock:
            return list(self.recent)[-n:]

    def top_transactions(self, k=20):
        """Return top-k by amount in last 24h (skips expired/removed via lazy pop)."""
        out, popped = [], []
        now = time.time()
        min_ts = now - self.horizon - self.lateness
        with self.lock:
            while self.top_heap and len(out) < k:
                neg_amt, ts, eid, e = self.top_heap[0]
                if eid not in self.alive_tx_ids or ts < min_ts:
                    heapq.heappop(self.top_heap)  # discard dead/expired
                    continue
                out.append(e)
                popped.append(heapq.heappop(self.top_heap))
            # push popped back
            for item in popped:
                heapq.heappush(self.top_heap, item)
        return out

    def top_wallets_by_count(self, k=20):
        with self.lock:
            return collections.Counter(self.w_count).most_common(k)

    def top_wallets_by_volume(self, k=20, which="total"):
        with self.lock:
            if which == "in":
                ctr = self.w_invol
            elif which == "out":
                ctr = self.w_outvol
            else:
                # total = in + out
                ctr = {w: self.w_invol[w] + self.w_outvol[w] for w in set(self.w_invol)|set(self.w_outvol)}
            if isinstance(ctr, dict):
                ctr = collections.Counter(ctr)
            return ctr.most_common(k)

    def sum_top_wallets(self, k=20, by="count", which="total"):
        """
        Sum a metric over the top-k wallets (e.g., sum of counts or volumes).
        by="count" -> uses top by count
        by="volume" -> uses top by volume (parameter which: in/out/total)
        """
        if by == "count":
            top = self.top_wallets_by_count(k)
            return sum(v for _, v in top)
        else:
            top = self.top_wallets_by_volume(k, which=which)
            return sum(v for _, v in top)
